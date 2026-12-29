use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, RwLock};
use tokio::time::{interval, sleep, Duration};
use uuid::Uuid;

use crate::api::auth::TokenHandle;
use crate::api::orders::{OrderClient, StopModifyReport};
use crate::api::positions::{close_action_from_side, direction_from_side, search_open};
use crate::config::{CONTRACTS, MAX_DAILY_LOSS, MAX_INITIAL_STOP_POINTS, SYNC_INTERVAL_SECS, TICK_SIZE};
use crate::strategy::position_store::{
    decide_reconcile, positions_match, BracketCheck, PersistedPosition, PositionStore,
    ReconcileDecision,
};
use crate::types::{
    AppState, Direction, FillEvent, ServerPositionState, StopModifyPurpose, TradeCommand,
};

/// Cap a close order at the bot's configured position size. Nov 18, 2026:
/// the exit path re-read the server position on every retry and ordered
/// that size, so wrong-way fills escalated the close 1 → 2 → 4 contracts.
/// A close attempt must never exceed the size the bot itself opened.
fn capped_close_size(server_size: u32) -> u32 {
    server_size.min(CONTRACTS).max(1)
}

/// Decide how to close a server-reported open position.
/// Returns None when the side value is not a recognized broker position
/// type (1 = Long, 2 = Short) — the caller must refuse rather than guess,
/// because a guessed direction doubles the position instead of closing it.
fn decide_close(
    side: &Option<serde_json::Value>,
    server_size: u32,
) -> Option<(Direction, &'static str, u32)> {
    let side = side.as_ref()?;
    let dir = direction_from_side(side)?;
    let action = close_action_from_side(side)?;
    Some((dir, action, capped_close_size(server_size)))
}

/// True when an order-placement response reports success. Anything else
/// (success=false, e.g. the Nov 18 stop rejection "Order price is outside
/// allowed range", or a missing field) is a rejection.
fn order_succeeded(resp: &serde_json::Value) -> bool {
    resp["success"].as_bool().unwrap_or(false)
}

/// Reprice a rejected stop once, from the live quote (Dec 4, 2026 fix).
/// The venue rejects a stop bracket when the stale bracket price is no
/// longer on the valid side of the live market ("Order price is outside
/// allowed range. Please set price below best ask.") — seen Nov 18 (ES),
/// Dec 2 and Dec 4, 2026 (NQ, long filled @ 27038.75, SL @ 27037.50
/// rejected ~140 ms after the fill). The original stop distance from the
/// fill is preserved, re-anchored to the live price instead of the stale
/// bracket price, then clamped to a level the venue accepts: a long stop
/// must sit below best ask, a short stop above best bid. A final clamp
/// bounds the retry to MAX_INITIAL_STOP_POINTS from the fill (Dec 14,
/// 2026 — the companion to the initial-stop cap in bot.rs): preserving
/// the distance of a far VWAP-anchored stop would otherwise re-create
/// exactly the unbounded exposure the cap removes. Returns None when
/// no valid repriced stop exists — no usable quote, the reprice lands on
/// the rejected price again, it would sit on the wrong side of the
/// fill, or the entry-distance clamp pushes it back onto the wrong side
/// of the live book (the market has already run past where a capped
/// stop would sit) — and the caller falls through to flatten-and-halt
/// unchanged.
fn repriced_stop(
    dir: Direction,
    sl_price: f64,
    fill_price: f64,
    bid: f64,
    ask: f64,
    last: f64,
) -> Option<f64> {
    // No usable live quote — cannot reprice reliably.
    if bid <= 0.0 || ask <= 0.0 || last <= 0.0 {
        return None;
    }
    let dist = (sl_price - fill_price).abs();
    // A stop less than one tick from the fill is not a real stop.
    if dist < TICK_SIZE {
        return None;
    }
    let mut candidate = match dir {
        Direction::Long => ((last - dist) / TICK_SIZE).floor() * TICK_SIZE,
        Direction::Short => ((last + dist) / TICK_SIZE).ceil() * TICK_SIZE,
    };
    // Venue-validity clamp: `last` can be a stale print above the current
    // ask (or below the bid), so clamp against the live book.
    match dir {
        Direction::Long => {
            if candidate >= ask {
                candidate = ((ask - TICK_SIZE) / TICK_SIZE).floor() * TICK_SIZE;
            }
            if candidate >= fill_price {
                return None;
            }
        }
        Direction::Short => {
            if candidate <= bid {
                candidate = ((bid + TICK_SIZE) / TICK_SIZE).ceil() * TICK_SIZE;
            }
            if candidate <= fill_price {
                return None;
            }
        }
    }
    // Entry-distance clamp (Dec 14, 2026): the retry may never sit more
    // than MAX_INITIAL_STOP_POINTS from the fill. Snapped to the tick
    // grid toward the fill so the snapped distance stays within the cap.
    // The clamp only ever tightens the retry toward the fill; a retry
    // already within the cap is returned unchanged. After clamping, the
    // level must still be venue-valid and on the right side of the fill —
    // if the market has already run past the capped level, no valid
    // retry exists and the caller flattens.
    match dir {
        Direction::Long => {
            let cap_floor = fill_price - MAX_INITIAL_STOP_POINTS;
            if candidate < cap_floor {
                candidate = (cap_floor / TICK_SIZE).ceil() * TICK_SIZE;
                if candidate >= ask || candidate >= fill_price {
                    return None;
                }
            }
        }
        Direction::Short => {
            let cap_ceiling = fill_price + MAX_INITIAL_STOP_POINTS;
            if candidate > cap_ceiling {
                candidate = (cap_ceiling / TICK_SIZE).floor() * TICK_SIZE;
                if candidate <= bid || candidate <= fill_price {
                    return None;
                }
            }
        }
    }
    // Repricing to the same price is futile — the venue already rejected it.
    if (candidate - sl_price).abs() < TICK_SIZE / 2.0 {
        return None;
    }
    Some(candidate)
}

/// Single repriced retry of a rejected stop placement. Returns the
/// effective stop price and the placed order id on success, None when
/// no retry was possible or the retry was also rejected. Exactly one
/// attempt, never a loop; a second failure falls through to the
/// existing flatten-and-halt path.
/// Transport errors are NOT retried here — the caller only invokes this on
/// a venue rejection (Ok + success=false). A lost response may mean the
/// stop already exists server-side, and a duplicate stop could orphan a
/// close order.
async fn retry_stop_once(
    oc: &OrderClient<'_>,
    state: &Arc<RwLock<AppState>>,
    dir: Direction,
    sl_price: f64,
    fill_price: f64,
    close_action: &str,
) -> Option<(f64, i64)> {
    let (bid, ask, last, feed_age_secs) = {
        let st = state.read().await;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        (
            st.live.bid,
            st.live.ask,
            st.live.last,
            now.saturating_sub(st.last_feed_secs),
        )
    };
    // A stale feed means the quote cannot be trusted to reprice from.
    if feed_age_secs > 10 {
        tracing::warn!("SL retry skipped: live feed stale ({feed_age_secs}s since last message)");
        return None;
    }
    let new_sl = match repriced_stop(dir, sl_price, fill_price, bid, ask, last) {
        Some(p) => p,
        None => {
            tracing::warn!(
                "SL retry skipped: no valid repriced stop (rejected SL={sl_price:.2} fill={fill_price:.2} bid={bid:.2} ask={ask:.2} last={last:.2})"
            );
            return None;
        }
    };
    tracing::info!("SL rejected — retrying once at repriced stop {new_sl:.2} (was {sl_price:.2})");
    match oc.place_stop(close_action, CONTRACTS, new_sl).await {
        Ok(resp) if order_succeeded(&resp) => {
            tracing::info!("SL retry placed @ {new_sl:.2} (id={})", resp["orderId"]);
            Some((new_sl, resp["orderId"].as_i64().unwrap_or(0)))
        }
        Ok(resp) => {
            tracing::warn!("SL retry rejected: {resp}");
            None
        }
        Err(e) => {
            tracing::warn!("SL retry error: {e}");
            None
        }
    }
}

/// Kill-switch trigger, ported from the unified bot (Nov 30, 2026).
/// True when the broker-rebased daily P&L is at or below the bot's own
/// daily halt (-MAX_DAILY_LOSS, -$1,000). None — no rebase has landed
/// yet, or dry-run, where the rebase never runs — never trips. The
/// unified bot uses -$500 for its combined halt; this bot keeps its own
/// -$1,000 halt. A one-constant change if the tighter posture is wanted.
/// Scope note, same as the unified bot: the rebased P&L is realized
/// only (closed trades). A single open position's unrealized drawdown
/// is still governed by its SL bracket and the gutter, not this switch.
fn kill_switch_breached(broker_pnl: Option<f64>) -> bool {
    matches!(broker_pnl, Some(pnl) if pnl <= -MAX_DAILY_LOSS)
}

/// Exit-halt recheck cadence (Dec 18, 2026 fix): while exits are halted
/// after a failed position check, the manager loop re-runs the position
/// check at most about once per this interval and clears the halt on the
/// first definitive answer. Live Dec 18, 2026: a single garbled response
/// ("error decoding response body") latched exits off at 09:44 and again
/// at 11:13, and only a process restart could clear it.
const EXIT_HALT_RECHECK_SECS: u64 = 60;

/// Bookkeeping for the exit-halt auto-clear recheck. The throttle is
/// anchored at the moment the halt is first observed, so the first
/// recheck lands ~EXIT_HALT_RECHECK_SECS after the trip and later
/// attempts are spaced by the same interval.
#[derive(Default)]
struct ExitHaltRecheck {
    halt_since: Option<std::time::Instant>,
    last_attempt: Option<std::time::Instant>,
}

impl ExitHaltRecheck {
    /// Track the halt flag each manager-loop pass: a rising edge starts
    /// the throttle clock; the halt clearing (here or anywhere) resets it.
    fn observe(&mut self, halted: bool, now: std::time::Instant) {
        if halted {
            if self.halt_since.is_none() {
                self.halt_since = Some(now);
                self.last_attempt = None;
            }
        } else {
            self.halt_since = None;
            self.last_attempt = None;
        }
    }

    fn due(&self, now: std::time::Instant) -> bool {
        let Some(since) = self.halt_since else { return false };
        let anchor = self.last_attempt.unwrap_or(since);
        now.duration_since(anchor) >= Duration::from_secs(EXIT_HALT_RECHECK_SECS)
    }

    fn record_attempt(&mut self, now: std::time::Instant) {
        self.last_attempt = Some(now);
    }
}

/// True only when a position recheck produced a definitive answer —
/// Flat or Open. A transport/decode failure (None here) or the
/// ambiguous Unknown state must never clear the exit halt: the halt
/// exists precisely because the bot could not trust the last check.
fn exit_halt_clears_on(check: Option<&ServerPositionState>) -> bool {
    matches!(
        check,
        Some(ServerPositionState::Flat) | Some(ServerPositionState::Open { .. })
    )
}

/// Update the persisted position record in place (stop/TP modify,
/// scale-out). No-op when no record exists or its uuid does not match —
/// the record belongs to the trade that opened it, and a modify for any
/// other uuid must not rewrite it.
fn update_persisted(store: &PositionStore, pos_uuid: Uuid, f: impl FnOnce(&mut PersistedPosition)) {
    if let Some(mut rec) = store.current() {
        if rec.pos_uuid == pos_uuid {
            f(&mut rec);
            if let Err(e) = store.save(&rec) {
                tracing::warn!("Position store: failed to update persisted position: {e}");
            }
        }
    }
}

/// Bracket integrity for adoption: the persisted stop order must still
/// be working on the venue. A failed lookup is Unverifiable (adoption
/// proceeds — the tick handler's local bracket-breach fallback watches
/// the SL/TP levels); a successful lookup with the stop gone is
/// Missing, and the position is held instead of adopted. A missing TP
/// only warns: target exits fall back to local monitoring.
async fn check_brackets(
    oc: &OrderClient<'_>,
    contract_id: &str,
    rec: &PersistedPosition,
) -> BracketCheck {
    let Some(sl_id) = rec.sl_order_id else {
        return BracketCheck::Unverifiable;
    };
    match oc.active_orders().await {
        Err(e) => {
            tracing::warn!("Adoption bracket check failed ({e}) — proceeding unverified");
            BracketCheck::Unverifiable
        }
        Ok(orders) => {
            let open: Vec<i64> = orders
                .iter()
                .filter(|o| {
                    o["contractId"].as_str().unwrap_or("") == contract_id
                        && matches!(o["status"].as_i64(), Some(0) | Some(1))
                })
                .map(|o| o["id"].as_i64().unwrap_or(0))
                .collect();
            if !open.contains(&sl_id) {
                return BracketCheck::Missing;
            }
            if let Some(tp_id) = rec.tp_order_id {
                if !open.contains(&tp_id) {
                    tracing::warn!(
                        "Adoption: persisted TP order {tp_id} no longer working — adopting anyway; target exits fall back to local monitoring"
                    );
                }
            }
            BracketCheck::Verified
        }
    }
}

pub async fn run(
    client: Arc<reqwest::Client>,
    token: Arc<RwLock<TokenHandle>>,
    account_id: i64,
    contract_id: String,
    mut cmd_rx: mpsc::Receiver<TradeCommand>,
    fill_tx: mpsc::Sender<FillEvent>,
    state: Arc<RwLock<AppState>>,
) {
    let mut sync_interval = interval(Duration::from_secs(SYNC_INTERVAL_SECS));
    // Skip the first immediate tick
    sync_interval.tick().await;

    // Startup sweep: a previous instance may have died after a bracket filled
    // (or with a stale entry limit working), leaving working orders on a flat
    // account. Cancel them before trading so nothing survives from the dead
    // instance. Live only.
    startup_sweep(&client, &token, account_id, &contract_id, &state).await;
    tracing::info!("Protective-modify fix active (Dec 24, 2026): breakeven/trailing stop modifies are verified at the broker; a modify that cannot land with the market through the intended stop exits at market (BE_MODIFY_REJECTED_MARKET_EXIT / TRAIL_MODIFY_REJECTED_MARKET_EXIT) — refined Dec 24, 2026: no market exit while the verified live stop is already at/better than breakeven (MODIFY_REJECTED_LIVE_STOP_PROTECTIVE), and never an exit on an unknown live stop");

    // Track orphan position confirmations: (consecutive_confirmations, last_avg_price)
    let mut orphan_confirm: u32 = 0;
    // Track the current known position uuid (set on Entered, cleared on Closed)
    let mut active_pos_uuid: Option<Uuid> = None;
    // Broker P&L rebase throttle (once per 60s). Ported from the unified
    // bot (Nov 30, 2026): the rebase now runs on EVERY sync, not only
    // while flat, so the daily halt reads broker P&L even while a position
    // is open. The last rebased value also drives the kill switch below.
    let mut last_rebase = std::time::Instant::now() - std::time::Duration::from_secs(60);
    // Last broker-rebased daily P&L (realized, from closed trades). None
    // until the first live rebase lands; never set in dry-run.
    let mut last_broker_pnl: Option<f64> = None;
    // Nov 18, 2026 patch — day-scoped safety halts, set by handle_command:
    // entries_halted: a stop placement was rejected after an entry fill; the
    //   position was flattened at market and no new entries are allowed today.
    // exits_halted: a position check failed to decode; the exit retry loop is
    //   stopped so no further close orders are sent blind.
    // Dec 18, 2026 fix: exits_halted is no longer restart-only. The sync
    //   branch below re-runs the (read-only) position check about once a
    //   minute while the halt is set and clears it on the first definitive
    //   answer — see ExitHaltRecheck. entries_halted is unchanged.
    // The kill switch below also sets entries_halted when it arms.
    let mut entries_halted = false;
    let mut exits_halted = false;
    let mut exit_recheck = ExitHaltRecheck::default();

    // Adopt-and-resume (Dec 14, 2026): persisted open-position state.
    // Loaded once here; sync adopts a matching server position from it
    // or holds an unmatched one. orphan_held latches once a foreign
    // position has been held so sync does not re-alert every cycle.
    let store = PositionStore::new(PositionStore::default_path());
    store.init();
    let mut orphan_held = false;

    loop {
        tokio::select! {
            Some(cmd) = cmd_rx.recv() => {
                maybe_refresh(&client, &token).await;
                handle_command(
                    &client, &token, account_id, &contract_id,
                    cmd, &fill_tx, &state, &store, &mut active_pos_uuid, &mut orphan_confirm,
                    &mut entries_halted, &mut exits_halted,
                ).await;
            }
            _ = sync_interval.tick() => {
                maybe_refresh(&client, &token).await;
                // Dec 18, 2026 fix — exit-halt auto-clear. While exits are
                // halted, re-run the position check at most about once a
                // minute and clear the halt on the first definitive answer.
                // The recheck is READ-ONLY (search_open only): it never
                // sends a close order or any other order, and a failed or
                // ambiguous check leaves the halt exactly as it was. The
                // position's server-side SL/TP brackets are unaffected
                // either way.
                exit_recheck.observe(exits_halted, std::time::Instant::now());
                if exits_halted && exit_recheck.due(std::time::Instant::now()) {
                    exit_recheck.record_attempt(std::time::Instant::now());
                    let bearer = token.read().await.bearer();
                    match search_open(&client, &bearer, account_id, &contract_id).await {
                        Ok(state_now) if exit_halt_clears_on(Some(&state_now)) => {
                            exits_halted = false;
                            exit_recheck.observe(false, std::time::Instant::now());
                            tracing::warn!(
                                "Exit halt CLEARED: position check succeeded again ({state_now:?}) — exit attempts resumed. The recheck sent no orders."
                            );
                        }
                        Ok(state_now) => {
                            tracing::warn!(
                                "Exit halt recheck: position state still ambiguous ({state_now:?}) — exits remain halted"
                            );
                        }
                        Err(e) => {
                            tracing::warn!(
                                "Exit halt recheck: position check still failing ({e}) — exits remain halted"
                            );
                        }
                    }
                }
                sync_from_server(
                    &client, &token, account_id, &contract_id,
                    &fill_tx, &state, &store, &mut active_pos_uuid, &mut orphan_confirm,
                    &mut last_rebase, &mut last_broker_pnl, &mut entries_halted,
                    &mut orphan_held,
                ).await;
            }
        }
    }
}

async fn startup_sweep(
    client: &reqwest::Client,
    token: &Arc<RwLock<TokenHandle>>,
    account_id: i64,
    contract_id: &str,
    state: &Arc<RwLock<AppState>>,
) {
    if state.read().await.dry_run {
        return;
    }
    let bearer = token.read().await.bearer();
    let oc = OrderClient {
        client,
        bearer: bearer.clone(),
        account_id,
        contract_id: contract_id.to_string(),
    };
    match search_open(client, &bearer, account_id, contract_id).await {
        Ok(ServerPositionState::Flat) => match oc.cancel_all_working_orders().await {
            Ok(ids) if !ids.is_empty() => tracing::warn!(
                "Startup sweep: cancelled {} working order(s) left on flat account: {:?}",
                ids.len(), ids
            ),
            Ok(_) => tracing::info!("Startup sweep: flat account, no working orders"),
            Err(e) => tracing::warn!("Startup sweep: order lookup failed: {e}"),
        },
        Ok(ServerPositionState::Open { .. }) => {
            tracing::warn!("Startup sweep: server has an open position — leaving it for sync reconcile");
        }
        _ => tracing::warn!("Startup sweep: position state unknown — skipping"),
    }
}

async fn maybe_refresh(client: &reqwest::Client, token: &Arc<RwLock<TokenHandle>>) {
    let needs = token.read().await.needs_refresh();
    if needs {
        match crate::api::auth::login(client).await {
            Ok(new_handle) => {
                *token.write().await = new_handle;
                tracing::info!("Token refreshed in OrderManager");
            }
            Err(e) => tracing::warn!("Token refresh failed: {e}"),
        }
    }
}

/// What to do after a protective stop modify attempt (Dec 24, 2026
/// fix — see the ModifyStop handler in handle_command).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProtectiveDecision {
    /// The broker's working stop verified at the intended price.
    Landed,
    /// Not landed, but the exit is not due yet: retry (bounded in the
    /// handler, then continuously via the strategy's per-tick re-issue).
    Retry,
    /// Not landed and the market is through the intended stop, BUT
    /// the stop already live at the broker is at/better than
    /// breakeven — it is already doing the protective job, so the
    /// rejected modify is a failed TIGHTENING, not a lost protection:
    /// retry only, never exit (Dec 24, 2026 refinement; the Dec 24
    /// trade-2 give-back, where the fix exited at +$30 in front of a
    /// live trailed stop at +1.00 locked that went on to pay
    /// +$70..+$105).
    RetryProtective,
    /// The market is already through the intended stop and the
    /// verified live stop is still the wide original bracket (or no
    /// working stop exists at all): the exit that stop represents is
    /// already due, and a modify to that level can never be placed
    /// (the venue rejects marketable stops) — exit at market instead
    /// of riding the original wide server stop.
    MarketExit,
}

/// What the post-attempt verification lookup established about the
/// stop ALREADY working at the broker (Dec 24, 2026 refinement).
/// Only a KNOWN state can ground a market exit: `At` is read against
/// the breakeven level, `Absent` means the position has no working
/// stop at all, and `Unknown` (the lookup itself failed) can only
/// ever mean retry — never a blind exit.
#[derive(Debug, Clone, Copy, PartialEq)]
enum LiveStopState {
    At(f64),
    Absent,
    Unknown,
}

impl LiveStopState {
    fn from_report(report: &StopModifyReport) -> Self {
        match (report.live_stop_known, report.live_stop) {
            (_, Some(p)) => LiveStopState::At(p),
            (true, None) => LiveStopState::Absent,
            (false, None) => LiveStopState::Unknown,
        }
    }
}

/// The breakeven stop level for a position: entry ∓ 1 tick — the
/// level the breakeven modify targets (bot.rs BREAKEVEN_TICKS).
fn breakeven_level(dir: Direction, entry: f64) -> f64 {
    match dir {
        Direction::Long => entry + TICK_SIZE,
        Direction::Short => entry - TICK_SIZE,
    }
}

/// A live stop is PROTECTIVE when it sits at or better than the
/// breakeven level: a long's sell stop at/above entry + 1 tick, a
/// short's buy stop at/below entry − 1 tick. Trailed stops beyond
/// breakeven qualify by construction. Prices ride the 0.25 tick
/// grid (exact binary fractions), so the comparisons are exact.
fn live_stop_is_protective(dir: Direction, entry: f64, live_stop: f64) -> bool {
    let be = breakeven_level(dir, entry);
    match dir {
        Direction::Long => live_stop >= be,
        Direction::Short => live_stop <= be,
    }
}

fn protective_decision(
    dir: Direction,
    entry: f64,
    intended_stop: f64,
    verified_landed: bool,
    live_stop: LiveStopState,
    market_last: Option<f64>,
) -> ProtectiveDecision {
    if verified_landed {
        return ProtectiveDecision::Landed;
    }
    if let Some(px) = market_last {
        // A stop is through the market when the last print is at/past
        // the stop level on the adverse side: for a long's sell stop,
        // price at or below it; for a short's buy stop, at or above it.
        let through = match dir {
            Direction::Long => px <= intended_stop,
            Direction::Short => px >= intended_stop,
        };
        if through {
            // The market is through the stop we TRIED to place. What
            // happens next depends on the stop ALREADY live at the
            // broker (Dec 24, 2026 refinement):
            // - Protective live stop → the working stop governs; the
            //   rejection cost us a tightening step, not the
            //   protection. Retry only.
            // - Unprotective or verified-absent live stop → the
            //   trade is riding the wide bracket (or nothing) with
            //   the exit already due. Exit at market.
            // - Unknown live stop → never a blind exit. Retry; a
            //   later verified attempt decides with full information.
            return match live_stop {
                LiveStopState::At(p) if live_stop_is_protective(dir, entry, p) => {
                    ProtectiveDecision::RetryProtective
                }
                LiveStopState::At(_) | LiveStopState::Absent => {
                    ProtectiveDecision::MarketExit
                }
                LiveStopState::Unknown => ProtectiveDecision::Retry,
            };
        }
    }
    ProtectiveDecision::Retry
}

/// Freshest trustworthy market print for the through-the-stop
/// decision: the live quote's last price, only while the feed is
/// current (the same 10s staleness rule as the Dec 4, 2026
/// repriced-stop retry). A stale or missing quote yields None, which
/// decides Retry — never a blind market exit.
async fn fresh_market_last(state: &Arc<RwLock<AppState>>) -> Option<f64> {
    let st = state.read().await;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let age = now.saturating_sub(st.last_feed_secs);
    if st.live.last > 0.0 && age <= 10 {
        Some(st.live.last)
    } else {
        None
    }
}

/// Bounded in-handler retries for a protective stop modify that has
/// not landed. The bound is per command; the strategy re-issuing the
/// modify on every tick until it lands is what keeps the position
/// under active protection management across commands.
const PROTECTIVE_MODIFY_ATTEMPTS: usize = 3;
const PROTECTIVE_MODIFY_RETRY_MS: u64 = 100;

/// Exit a position at market because its protective stop modify could
/// not land and the market is already through the intended stop
/// (Dec 24, 2026 fix). Reached ONLY from the decision's MarketExit
/// branch, which (Dec 24, 2026 refinement) additionally requires the
/// verified live stop to be known-unprotective or verified absent —
/// never on a protective or unknown live stop. Goes through execute_market_exit — the normal
/// close path — under a distinct close reason so the close is
/// identifiable in the CLOSED lines and the trades archive. Two guards
/// bind before any order is sent: the command must still belong to
/// the position the strategy currently holds (a stale queued command
/// must never exit a newer trade), and the Nov 18 exit halt still
/// blocks close orders after a position-check failure (surfaced at
/// ERROR here; the halt auto-clears on the next successful check and
/// the strategy keeps re-issuing the modify, so the exit is retried).
#[allow(clippy::too_many_arguments)]
async fn exit_for_failed_modify(
    client: &reqwest::Client,
    bearer: &str,
    oc: &OrderClient<'_>,
    account_id: i64,
    contract_id: &str,
    fill_tx: &mpsc::Sender<FillEvent>,
    state: &Arc<RwLock<AppState>>,
    store: &PositionStore,
    active_pos_uuid: &mut Option<Uuid>,
    orphan_confirm: &mut u32,
    exits_halted: &mut bool,
    is_dry: bool,
    pos_uuid: Uuid,
    purpose: StopModifyPurpose,
    new_stop: f64,
    market: Option<f64>,
) {
    let snap = state.read().await.bot.pos.clone();
    match &snap {
        Some(p) if p.uuid == pos_uuid => {}
        _ => {
            tracing::warn!(
                "Protective modify ({purpose:?}) to {new_stop:.2}: market is through the intended stop, but the current position no longer matches this command (snapshot uuid: {:?}) — NOT exiting; the live position's own management continues",
                snap.as_ref().map(|p| p.uuid)
            );
            return;
        }
    }
    let reason = match purpose {
        StopModifyPurpose::Breakeven => "BE_MODIFY_REJECTED_MARKET_EXIT",
        StopModifyPurpose::Trailing => "TRAIL_MODIFY_REJECTED_MARKET_EXIT",
    };
    if *exits_halted {
        tracing::error!(
            "Protective modify ({purpose:?}) to {new_stop:.2} cannot land and the market is through the intended stop (market={market:?}) — market exit DUE ({reason}) but exits are HALTED after a position-check failure; will re-attempt when the halt clears"
        );
        return;
    }
    let ref_price = market.unwrap_or(new_stop);
    let bar_idx = state
        .read()
        .await
        .session
        .as_ref()
        .map(|s| s.bars.len() as i64)
        .unwrap_or(0);
    tracing::error!(
        "Protective modify ({purpose:?}) to {new_stop:.2} rejected / not landed and the market ({ref_price:.2}) is already through the intended stop — exiting at market ({reason}); leaving the trade on the original server stop is how Dec 22/23, 2026 lost ~$1,000 per trade"
    );
    execute_market_exit(
        client, bearer, oc, account_id, contract_id, fill_tx, store,
        active_pos_uuid, orphan_confirm, exits_halted, is_dry, pos_uuid,
        reason.to_string(), ref_price, bar_idx,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn handle_command(
    client: &reqwest::Client,
    token: &Arc<RwLock<TokenHandle>>,
    account_id: i64,
    contract_id: &str,
    cmd: TradeCommand,
    fill_tx: &mpsc::Sender<FillEvent>,
    state: &Arc<RwLock<AppState>>,
    store: &PositionStore,
    active_pos_uuid: &mut Option<Uuid>,
    orphan_confirm: &mut u32,
    entries_halted: &mut bool,
    exits_halted: &mut bool,
) {
    let is_dry = state.read().await.dry_run;
    let bearer = token.read().await.bearer();
    let oc = OrderClient {
        client,
        bearer: bearer.clone(),
        account_id,
        contract_id: contract_id.to_string(),
    };

    match cmd {
        TradeCommand::Enter {
            dir, sl_price, tp_price, entry_price, entry_vwap,
            tp_buffer_ticks, bar_idx, atr: _,
        } => {
            // Day halt (Nov 18 patch): a stop placement was rejected earlier
            // today and the position had to be flattened — no new entries.
            if *entries_halted {
                tracing::error!("Enter: refused — entries are HALTED for the day (stop placement rejected earlier)");
                let _ = fill_tx.send(FillEvent::Error("entries halted for the day (stop rejected)".into())).await;
                return;
            }

            // Local guard: active_pos_uuid is set immediately when we place an order,
            // long before the API propagates the fill — prevents duplicate entries
            // from rapid bar events while the first fill is still in-flight.
            if active_pos_uuid.is_some() {
                tracing::warn!("Enter: duplicate blocked — already tracking position {:?}", active_pos_uuid);
                let _ = fill_tx.send(FillEvent::Error("duplicate entry blocked".into())).await;
                return;
            }

            // Secondary check: verify server is flat before entering
            match search_open(client, &bearer, account_id, contract_id).await {
                Err(e) => {
                    tracing::warn!("Enter: position check failed ({e}) — aborting entry");
                    let _ = fill_tx.send(FillEvent::Error(format!("position check failed: {e}"))).await;
                    // Reset entry_pending in bot via Error
                    return;
                }
                Ok(ServerPositionState::Unknown) => {
                    tracing::warn!("Enter: position state unknown — aborting entry");
                    let _ = fill_tx.send(FillEvent::Error("position state unknown before entry".into())).await;
                    return;
                }
                Ok(ServerPositionState::Open { .. }) => {
                    tracing::warn!("Enter: server shows open position — aborting entry");
                    let _ = fill_tx.send(FillEvent::Error("server already has position".into())).await;
                    return;
                }
                Ok(ServerPositionState::Flat) => {}
            }

            let action = match dir {
                Direction::Long => "BUY",
                Direction::Short => "SELL",
            };

            let pos_uuid = Uuid::new_v4();

            // Reserve the UUID immediately — any subsequent Enter command will be
            // blocked by the active_pos_uuid guard above, even before the fill lands.
            *active_pos_uuid = Some(pos_uuid);
            *orphan_confirm = 0;

            if is_dry {
                tracing::info!("[DRY RUN] Enter {dir:?} @ ~{entry_price:.2} SL={sl_price:.2} TP={tp_price:.2}");
                // Snap simulated fill to the tick grid — real fills only occur at tick increments
                let fill_price = (entry_price / TICK_SIZE).round() * TICK_SIZE;
                let _ = fill_tx.send(FillEvent::Entered {
                    pos_uuid,
                    fill_price,
                    dir,
                    sl: sl_price,
                    tp: tp_price,
                    bar_idx,
                    entry_vwap,
                    tp_buffer_ticks,
                }).await;
                return;
            }

            // Place limit entry at signal price — fills at exact price, zero slippage.
            let entry_order_id = match oc.place_entry_limit(action, CONTRACTS, entry_price).await {
                Err(e) => {
                    tracing::error!("place_entry_limit failed: {e}");
                    *active_pos_uuid = None;
                    let _ = fill_tx.send(FillEvent::Error(format!("place_entry_limit: {e}"))).await;
                    return;
                }
                Ok(resp) if !resp["success"].as_bool().unwrap_or(false) => {
                    tracing::warn!("Entry limit rejected: {resp}");
                    *active_pos_uuid = None;
                    let _ = fill_tx.send(FillEvent::Error(format!("entry rejected: {resp}"))).await;
                    return;
                }
                Ok(resp) => resp["orderId"].as_i64().unwrap_or(0),
            };

            // Poll active_orders every 500 ms until fill confirmed (max 60 s).
            // On each tick we check whether the entry order_id has left the open-orders
            // list (status Filled/Cancelled/Expired/Rejected) and then read the actual
            // fill price from the open position.
            let fill_price = 'poll: {
                for attempt in 0usize..120 {
                    sleep(Duration::from_millis(500)).await;

                    let orders = match oc.active_orders().await {
                        Ok(o) => o,
                        Err(e) => {
                            tracing::warn!("active_orders poll failed (attempt {attempt}): {e}");
                            continue;
                        }
                    };

                    match orders.iter().find(|o| o["id"].as_i64().unwrap_or(0) == entry_order_id) {
                        // Order gone from open list — check whether position opened
                        None => {
                            match search_open(client, &bearer, account_id, contract_id).await {
                                Ok(ServerPositionState::Open { avg_price, .. }) => {
                                    tracing::info!("Entry filled @ {avg_price:?}");
                                    break 'poll avg_price.unwrap_or(entry_price);
                                }
                                _ => {
                                    // Small race: order disappeared but position not visible yet.
                                    // Give the server one more tick.
                                    if attempt + 1 < 120 { continue; }
                                    break 'poll entry_price; // best-effort fallback
                                }
                            }
                        }
                        // Order explicitly filled
                        Some(o) if o["status"].as_i64() == Some(2) => {
                            let fp = o["filledPrice"].as_f64().unwrap_or(entry_price);
                            tracing::info!("Entry filled (status=2) @ {fp:.2}");
                            break 'poll fp;
                        }
                        // Cancelled / expired / rejected — give up on this signal
                        Some(o) if matches!(o["status"].as_i64(), Some(3) | Some(4) | Some(5)) => {
                            let st = o["status"].as_i64().unwrap_or(-1);
                            tracing::warn!("Entry limit not filled: order_status={st}");
                            *active_pos_uuid = None;
                            *orphan_confirm = 0;
                            let _ = fill_tx.send(FillEvent::Error(format!("entry order status={st}"))).await;
                            return;
                        }
                        // Still open (status 0/1/6) — keep polling
                        _ => continue,
                    }
                }

                // 60-second timeout — cancel the stale entry order and abort
                tracing::warn!("Entry limit timed out — cancelling order {entry_order_id}");
                let _ = oc.cancel(entry_order_id).await;
                *active_pos_uuid = None;
                *orphan_confirm = 0;
                let _ = fill_tx.send(FillEvent::Error("entry limit timed out".into())).await;
                return;
            };

            tracing::info!("ENTERED {dir:?} @ {fill_price:.2} (uuid={pos_uuid})");

            // Place SL and TP as explicit orders — no Auto OCO dependency.
            let close_action = if dir == Direction::Long { "SELL" } else { "BUY" };
            // effective_sl is the stop the venue actually holds: the signal
            // stop, or the repriced stop when the first placement was
            // rejected and the single retry succeeded. The bot's trailing
            // logic keys off Position.sl, so the Entered event below must
            // carry this value, not the rejected price. sl_order_id tracks
            // the working stop order for the persisted position record.
            let mut effective_sl = sl_price;
            let mut sl_order_id: Option<i64> = None;
            let sl_ok = match oc.place_stop(close_action, CONTRACTS, sl_price).await {
                Ok(resp) if order_succeeded(&resp) => {
                    tracing::info!("SL placed @ {sl_price:.2} (id={})", resp["orderId"]);
                    sl_order_id = resp["orderId"].as_i64();
                    true
                }
                Ok(resp) => {
                    // Venue rejection (not a transport error): one repriced
                    // retry from the live quote (Dec 4, 2026 fix). A second
                    // failure returns false and falls through to the
                    // flatten-and-halt path below, unchanged.
                    tracing::warn!("SL order failed: {resp}");
                    match retry_stop_once(&oc, state, dir, sl_price, fill_price, close_action).await {
                        Some((new_sl, new_id)) => {
                            effective_sl = new_sl;
                            sl_order_id = Some(new_id);
                            true
                        }
                        None => false,
                    }
                }
                Err(e) => {
                    tracing::warn!("SL order error: {e}");
                    false
                }
            };

            if !sl_ok {
                // Nov 18 patch (spec item 2): a rejected/failed stop must
                // NEVER leave the position sitting unprotected. Cancel any
                // working orders, flatten at market immediately, halt new
                // entries for the rest of the day, and surface it. On
                // Nov 18, 2026 the SL @ 7348.00 was rejected ("Order price
                // is outside allowed range") and the old code placed the TP
                // anyway and traded on with no stop at all.
                tracing::error!(
                    "SL placement failed for {dir:?} @ {fill_price:.2} — flattening immediately and halting entries for the day"
                );
                match oc.cancel_all_working_orders().await {
                    Ok(ids) if !ids.is_empty() => tracing::info!(
                        "SL-failure flatten: cancelled {} working order(s): {:?}",
                        ids.len(), ids
                    ),
                    Ok(_) => {}
                    Err(e) => tracing::warn!("SL-failure flatten: cancel of working orders failed: {e}"),
                }
                // Single flatten attempt with the direction the bot itself
                // opened (known, not guessed) — never a blind retry loop.
                match oc.place_market(close_action, CONTRACTS, None, None, fill_price).await {
                    Ok(resp) if order_succeeded(&resp) => {
                        tracing::error!("Emergency flatten placed (id={})", resp["orderId"]);
                    }
                    Ok(resp) => {
                        tracing::error!("Emergency flatten REJECTED: {resp} — position may still be open and UNPROTECTED");
                    }
                    Err(e) => {
                        tracing::error!("Emergency flatten error: {e} — position may still be open and UNPROTECTED");
                    }
                }
                sleep(Duration::from_millis(500)).await;
                match search_open(client, &bearer, account_id, contract_id).await {
                    Ok(ServerPositionState::Flat) => {
                        tracing::error!("Emergency flatten verified: account flat");
                    }
                    Ok(ServerPositionState::Open { size, .. }) => {
                        tracing::error!(
                            "Emergency flatten FAILED: server still shows open size={size} — manual intervention required"
                        );
                    }
                    Ok(ServerPositionState::Unknown) => {
                        tracing::error!("Emergency flatten verification inconclusive (unknown state) — check the account manually");
                    }
                    Err(e) => {
                        tracing::error!("Emergency flatten verification failed ({e}) — check the account manually");
                    }
                }
                *entries_halted = true;
                *active_pos_uuid = None;
                *orphan_confirm = 0;
                let _ = fill_tx.send(FillEvent::Error(
                    "stop placement rejected — position flattened at market, entries halted for the day".into(),
                )).await;
                return;
            }

            let mut tp_order_id: Option<i64> = None;
            match oc.place_limit(close_action, CONTRACTS, tp_price).await {
                Ok(resp) if resp["success"].as_bool().unwrap_or(false) => {
                    tracing::info!("TP placed @ {tp_price:.2} (id={})", resp["orderId"]);
                    tp_order_id = resp["orderId"].as_i64();
                }
                Ok(resp) => tracing::warn!("TP order failed: {resp}"),
                Err(e)   => tracing::warn!("TP order error: {e}"),
            }

            // Persist the open position (Dec 14, 2026, adopt-and-resume):
            // if this process dies, the next one adopts this trade from
            // the record instead of auto-closing it as an orphan. A
            // failed write only degrades this trade to the hold path on
            // restart — it never blocks trading.
            {
                let rec = PersistedPosition {
                    version: 1,
                    pos_uuid,
                    account_id,
                    contract_id: contract_id.to_string(),
                    dir,
                    size: CONTRACTS,
                    contracts_remaining: CONTRACTS,
                    entry_price: fill_price,
                    sl: effective_sl,
                    tp: tp_price,
                    entry_order_id: Some(entry_order_id),
                    sl_order_id,
                    tp_order_id,
                    entry_ts_secs: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs(),
                    bar_idx,
                    entry_vwap,
                    tp_buffer_ticks,
                    scale1_done: false,
                };
                if let Err(e) = store.save(&rec) {
                    tracing::error!("Position store: failed to persist open position: {e}");
                }
            }

            let _ = fill_tx.send(FillEvent::Entered {
                pos_uuid,
                fill_price,
                dir,
                sl: effective_sl,
                tp: tp_price,
                bar_idx,
                entry_vwap,
                tp_buffer_ticks,
            }).await;

            publish_active_orders(&oc, fill_tx, state).await;
        }

        TradeCommand::Exit { pos_uuid, reason, price: ref_price, bar_idx } => {
            // Nov 18 patch (spec item 3): once a position check has failed
            // to decode, exit attempts stop. The strategy keeps
            // sending Exit on every tick while it holds a position; dropping
            // the commands here is what stops the retry loop — no position
            // checks, no orders. The trip itself was logged once, loudly.
            // Dec 18, 2026 fix: the halt now auto-clears — the manager
            // loop's throttled read-only recheck (see ExitHaltRecheck)
            // clears it on the first position check that succeeds again.
            if *exits_halted {
                tracing::debug!("Exit: dropped — exits halted after a position-check failure");
                return;
            }
            execute_market_exit(
                client, &bearer, &oc, account_id, contract_id,
                fill_tx, store, active_pos_uuid, orphan_confirm, exits_halted,
                is_dry, pos_uuid, reason, ref_price, bar_idx,
            )
            .await;
        }

        TradeCommand::ModifyStop { pos_uuid, new_stop, purpose } => {
            // Protective stop modify (breakeven / trailing) — Dec 24,
            // 2026 root-cause fix. The old handler trusted the modify
            // call: a venue rejection (success=false) collapsed into
            // Ok(false), was logged at DEBUG as "no matching order
            // found", and never reached the strategy — so on Dec 22/23,
            // 2026, two trades whose breakeven modifies were rejected
            // (the market was already through the BE level, and TopstepX
            // rejects marketable stop modifies) rode the 50-pt server
            // stop to ~-$1,000 exits. Now every attempt is VERIFIED
            // against the broker's working stop, failures are logged at
            // WARN/ERROR, transient failures retry a bounded number of
            // times in this handler (and the strategy keeps re-issuing
            // the command on every tick until a StopModified lands, so
            // the position stays under active protection management),
            // and a modify that cannot land because the market is
            // already through the intended stop exits the position at
            // market through the normal close path — the exit that
            // stop represents is already due. REFINEMENT (later on
            // Dec 24, 2026, Steve's direction after the trade-2
            // counterfactual): that exit now also requires the stop
            // ALREADY live at the broker to be unprotective or absent
            // — if a previously landed breakeven/trailed stop is
            // already at/better than breakeven, the rejection cost a
            // tightening step, not the protection, and the handler
            // retries only (MODIFY_REJECTED_LIVE_STOP_PROTECTIVE);
            // and an exit is never taken while the live stop is
            // unknown (verification lookup failed / transport error).
            let snap_pos = state.read().await.bot.pos.clone();
            let dir = snap_pos.as_ref().map(|p| {
                if p.dir == "LONG" { Direction::Long } else { Direction::Short }
            });

            if is_dry {
                // Dry-run has no server brackets to verify against;
                // preserve the pre-fix simulated behavior (the strategy
                // advances its local stop on StopModified; a transport
                // error only warns, as before).
                match dir {
                    Some(d) => match oc.update_stop(d, new_stop).await {
                        Ok(_) => {
                            let _ = fill_tx.send(FillEvent::StopModified { pos_uuid, new_stop }).await;
                        }
                        Err(e) => tracing::warn!("update_stop failed: {e}"),
                    },
                    None => {
                        let _ = fill_tx.send(FillEvent::StopModified { pos_uuid, new_stop }).await;
                    }
                }
                return;
            }

            let Some(dir) = dir else {
                // No position in the strategy snapshot — nothing to
                // protect; sync reconciles any server-side state.
                tracing::debug!("ModifyStop: no position in snapshot — ignoring");
                return;
            };
            // Entry of the snapshot position (the same snapshot the
            // direction came from; exit_for_failed_modify re-verifies
            // the uuid before any exit) — the refinement reads the
            // verified live stop against this position's breakeven
            // level.
            let entry = snap_pos.as_ref().map(|p| p.ep).unwrap_or(0.0);

            let mut attempt = 0usize;
            loop {
                attempt += 1;
                let report = match oc.update_stop(dir, new_stop).await {
                    Ok(r) => r,
                    Err(e) => {
                        // Transport/decode failure (Dec 23's first BE
                        // attempt died exactly this way, in a 429
                        // window). NO verification exists on this
                        // path, so the live stop is UNKNOWN — and
                        // under the Dec 24, 2026 refinement an unknown
                        // live stop can never ground an exit (the same
                        // rule as a stale quote: it may decide "retry",
                        // never an exit). Retry, bounded here and then
                        // via the strategy's per-tick re-issue; the
                        // first attempt whose verification succeeds
                        // decides with full information — on Dec 23's
                        // shape the follow-up attempts verify the
                        // original 50-pt stop still live and take the
                        // market-exit branch there.
                        tracing::warn!(
                            "Protective stop modify ({purpose:?}) to {new_stop:.2} FAILED (attempt {attempt}/{PROTECTIVE_MODIFY_ATTEMPTS}): {e} — live stop unknown; retrying (an exit is never taken on an unknown live stop)"
                        );
                        if attempt >= PROTECTIVE_MODIFY_ATTEMPTS {
                            tracing::error!(
                                "Protective stop modify ({purpose:?}) to {new_stop:.2} still not landed after {attempt} attempts (last error: {e}) — live stop UNKNOWN; the position rides whatever stop the broker already has working; the strategy keeps re-issuing the modify on every tick"
                            );
                            return;
                        }
                        sleep(Duration::from_millis(PROTECTIVE_MODIFY_RETRY_MS)).await;
                        continue;
                    }
                };

                let market = fresh_market_last(state).await;
                let live_state = LiveStopState::from_report(&report);
                match protective_decision(dir, entry, new_stop, report.verified, live_state, market) {
                    ProtectiveDecision::Landed => {
                        if attempt > 1 {
                            tracing::info!(
                                "Protective stop modify ({purpose:?}) to {new_stop:.2} landed on attempt {attempt} (verified at broker)"
                            );
                        }
                        update_persisted(store, pos_uuid, |rec| rec.sl = new_stop);
                        let _ = fill_tx.send(FillEvent::StopModified { pos_uuid, new_stop }).await;
                        return;
                    }
                    ProtectiveDecision::MarketExit => {
                        exit_for_failed_modify(
                            client, &bearer, &oc, account_id, contract_id,
                            fill_tx, state, store, active_pos_uuid,
                            orphan_confirm, exits_halted, is_dry,
                            pos_uuid, purpose, new_stop, market,
                        )
                        .await;
                        return;
                    }
                    ProtectiveDecision::RetryProtective => {
                        // The market is through the stop we tried to
                        // place, but the stop ALREADY live at the
                        // broker is at/better than breakeven — the
                        // working stop governs (if price reaches it,
                        // the server fills it), so the rejection cost
                        // a tightening step, not the protection. Never
                        // exit here (Dec 24, 2026 refinement; the
                        // trade-2 give-back).
                        let live_p = match live_state {
                            LiveStopState::At(p) => p,
                            _ => f64::NAN,
                        };
                        tracing::warn!(
                            "MODIFY_REJECTED_LIVE_STOP_PROTECTIVE ({purpose:?}): modify to {new_stop:.2} not landed and the market ({market:?}) is through the intended stop, but the verified live stop {live_p:.2} is already at/better than breakeven {:.2} — NOT exiting; the working stop governs and the modify stays on the retry path (attempt {attempt}/{PROTECTIVE_MODIFY_ATTEMPTS})",
                            breakeven_level(dir, entry)
                        );
                        if attempt >= PROTECTIVE_MODIFY_ATTEMPTS {
                            tracing::error!(
                                "MODIFY_REJECTED_LIVE_STOP_PROTECTIVE ({purpose:?}): modify to {new_stop:.2} still not landed after {attempt} attempts — the position continues under its verified protective live stop {live_p:.2}; the strategy keeps re-issuing the modify on every tick"
                            );
                            return;
                        }
                        sleep(Duration::from_millis(PROTECTIVE_MODIFY_RETRY_MS)).await;
                    }
                    ProtectiveDecision::Retry => {
                        tracing::warn!(
                            "Protective stop modify ({purpose:?}) to {new_stop:.2} NOT landed (attempt {attempt}/{PROTECTIVE_MODIFY_ATTEMPTS}): outcome={:?} live_stop={:?} live_stop_known={} market={:?}",
                            report.outcome, report.live_stop, report.live_stop_known, market
                        );
                        if attempt >= PROTECTIVE_MODIFY_ATTEMPTS {
                            tracing::error!(
                                "Protective stop modify ({purpose:?}) to {new_stop:.2} still not landed after {attempt} attempts (outcome={:?}, live_stop={:?}, live_stop_known={}) — position rides its previous server stop; the strategy keeps re-issuing the modify on every tick",
                                report.outcome, report.live_stop, report.live_stop_known
                            );
                            return;
                        }
                        sleep(Duration::from_millis(PROTECTIVE_MODIFY_RETRY_MS)).await;
                    }
                }
            }
        }

        TradeCommand::ModifyTp { pos_uuid, new_tp } => {
            let dir = {
                let st = state.read().await;
                st.bot.pos.as_ref().map(|p| {
                    if p.dir == "LONG" { Direction::Long } else { Direction::Short }
                })
            };
            if let Some(dir) = dir {
                match oc.update_tp(dir, new_tp).await {
                    Ok(true) => {
                        if !is_dry {
                            update_persisted(store, pos_uuid, |rec| rec.tp = new_tp);
                        }
                        let _ = fill_tx.send(FillEvent::TpModified { pos_uuid, new_tp }).await;
                    }
                    Ok(false) => {
                        tracing::debug!("update_tp: no matching order found");
                        if is_dry {
                            let _ = fill_tx.send(FillEvent::TpModified { pos_uuid, new_tp }).await;
                        }
                    }
                    Err(e) => tracing::warn!("update_tp failed: {e}"),
                }
            } else if is_dry {
                let _ = fill_tx.send(FillEvent::TpModified { pos_uuid, new_tp }).await;
            }
        }

        TradeCommand::CancelAllBrackets { dir } => {
            if let Err(e) = oc.cancel_all_brackets(dir).await {
                tracing::warn!("cancel_all_brackets failed: {e}");
            }
        }

        TradeCommand::ScaleOut { pos_uuid, price, bar_idx } => {
            let dir = {
                let st = state.read().await;
                st.bot.pos.as_ref().map(|p| {
                    if p.dir == "LONG" { Direction::Long } else { Direction::Short }
                })
            };

            if is_dry {
                let _ = fill_tx.send(FillEvent::ScaledOut {
                    pos_uuid,
                    fill_price: price,
                    contracts_sold: 1,
                    bar_idx,
                }).await;
                return;
            }

            // Cancel TP bracket
            if let Some(dir) = dir {
                let orders = oc.active_orders().await.unwrap_or_default();
                let expected_close_side = if dir == Direction::Long { 1i64 } else { 0i64 };
                for o in &orders {
                    if o["contractId"].as_str().unwrap_or("") == contract_id
                        && o["type"].as_i64() == Some(1)
                        && o["side"].as_i64() == Some(expected_close_side)
                        && matches!(o["status"].as_i64(), Some(0) | Some(1))
                    {
                        let oid = o["id"].as_i64().unwrap_or(0);
                        let _ = oc.cancel(oid).await;
                    }
                }
            }

            // Place 1-lot market close
            let close_action = match dir {
                Some(Direction::Long) => "SELL",
                Some(Direction::Short) => "BUY",
                None => {
                    tracing::warn!("ScaleOut: unknown direction");
                    return;
                }
            };

            match oc.place_market(close_action, 1, None, None, price).await {
                Ok(resp) if resp["success"].as_bool().unwrap_or(false) => {
                    update_persisted(store, pos_uuid, |rec| {
                        rec.contracts_remaining = rec.contracts_remaining.saturating_sub(1);
                        rec.scale1_done = true;
                    });
                    let _ = fill_tx.send(FillEvent::ScaledOut {
                        pos_uuid,
                        fill_price: price,
                        contracts_sold: 1,
                        bar_idx,
                    }).await;
                }
                Ok(resp) => tracing::warn!("ScaleOut market order failed: {resp}"),
                Err(e) => tracing::warn!("ScaleOut place_market error: {e}"),
            }
        }

        TradeCommand::ToggleGutterWin => {
            state.write().await.bot.gutter_win = !state.read().await.bot.gutter_win;
            tracing::info!("gutter_win toggled to {}", state.read().await.bot.gutter_win);
        }

        TradeCommand::ToggleGutterLoss => {
            state.write().await.bot.gutter_loss = !state.read().await.bot.gutter_loss;
            tracing::info!("gutter_loss toggled to {}", state.read().await.bot.gutter_loss);
        }
    }
}

/// The normal market-exit close path, shared by the strategy's Exit
/// command and the protective-modify failure branch (Dec 24, 2026):
/// verify the server position, cancel the brackets, close at market,
/// verify flat, and report FillEvent::Closed so the strategy books
/// the close (book_close, MAE fields, trades archive) exactly like
/// any other exit. A position-check failure latches the Nov 18 exit
/// halt; an already-flat server is reported as an external
/// (SERVER FILL) close after cancelling any surviving bracket leg.
#[allow(clippy::too_many_arguments)]
async fn execute_market_exit(
    client: &reqwest::Client,
    bearer: &str,
    oc: &OrderClient<'_>,
    account_id: i64,
    contract_id: &str,
    fill_tx: &mpsc::Sender<FillEvent>,
    store: &PositionStore,
    active_pos_uuid: &mut Option<Uuid>,
    orphan_confirm: &mut u32,
    exits_halted: &mut bool,
    is_dry: bool,
    pos_uuid: Uuid,
    reason: String,
    ref_price: f64,
    bar_idx: i64,
) {
    // Check if we actually have a position
    match search_open(client, &bearer, account_id, contract_id).await {
        Err(e) => {
            // Nov 18 patch (spec item 3): a failed position check
            // (Nov 18: 397× "error decoding response body") must STOP
            // the exit retry loop instead of skipping and letting the
            // next tick fire another attempt blind. The position's
            // server-side SL/TP brackets remain in place; surface the
            // halt for the watch/human and send no further closes.
            *exits_halted = true;
            tracing::error!(
                "Exit: position check failed ({e}) — HALTING all exit attempts; no further close orders will be sent until a position check succeeds again (auto-recheck ~1/min) or the bot is restarted."
            );
            let _ = fill_tx.send(FillEvent::Error(
                format!("position check failed — exits halted until a check succeeds again: {e}"),
            )).await;
            return;
        }
        Ok(ServerPositionState::Unknown) => {
            tracing::warn!("Exit: unknown position state — skip");
            return;
        }
        Ok(ServerPositionState::Flat) => {
            // Position already closed externally (SL/TP bracket filled).
            // Cancel the surviving bracket leg FIRST: SL and TP are
            // independent explicit orders, so the unfilled leg is still
            // working on a flat account and can open an unintended
            // position if left behind. (Live only: in dry-run the
            // server is always flat and no real orders exist.)
            if !is_dry {
                match oc.cancel_all_working_orders().await {
                    Ok(ids) if !ids.is_empty() => tracing::info!(
                        "Exit: server already flat — cancelled {} surviving working order(s): {:?}",
                        ids.len(), ids
                    ),
                    Ok(_) => tracing::debug!("Exit: server already flat — no working orders to cancel"),
                    Err(e) => tracing::warn!("Exit: cancel of surviving orders failed: {e}"),
                }
            }
            tracing::info!("Exit: server already flat (external close detected)");
            *active_pos_uuid = None;
            *orphan_confirm = 0;
            store.clear();
            let _ = fill_tx.send(FillEvent::ExternalClose {
                fill_price: ref_price,
                reason: "SERVER FILL".to_string(),
                bar_idx,
                size: CONTRACTS,
            }).await;
            return;
        }
        Ok(ServerPositionState::Open { size, side, .. }) => {
            // Nov 18 patch (spec items 1 + 4): derive direction and
            // close action from the broker position type with the
            // corrected mapping (1 = Long → SELL, 2 = Short → BUY).
            // The old code read type 1 (a real long) as Short and
            // "closed" it with BUY orders, doubling the position.
            // An unrecognized side value is a hard refuse: a guessed
            // direction can double the position instead of closing
            // it, so send NO order and leave the brackets in place.
            let (dir, close_action, close_size) = match decide_close(&side, size) {
                Some(v) => v,
                None => {
                    tracing::error!(
                        "Exit: unrecognized server position side {side:?} — refusing to guess a direction; no close order sent"
                    );
                    return;
                }
            };

            // Cancel brackets first (correct direction now, so the
            // right legs are cancelled)
            if let Err(e) = oc.cancel_all_brackets(dir).await {
                tracing::warn!("cancel_all_brackets failed: {e}");
            }

            if is_dry {
                tracing::info!("[DRY RUN] Exit @ {ref_price:.2} reason={reason}");
                *active_pos_uuid = None;
                *orphan_confirm = 0;
                store.clear();
                let _ = fill_tx.send(FillEvent::Closed {
                    pos_uuid,
                    fill_price: ref_price,
                    reason,
                    bar_idx,
                    size: close_size,
                }).await;
                return;
            }

            if let Err(e) = oc.place_market(close_action, close_size, None, None, ref_price).await {
                tracing::error!("Exit market order failed: {e}");
                return;
            }

            // Wait and verify flat
            sleep(Duration::from_millis(500)).await;
            match search_open(client, &bearer, account_id, contract_id).await {
                Ok(ServerPositionState::Flat) => {
                    *active_pos_uuid = None;
                    *orphan_confirm = 0;
                    store.clear();
                    tracing::info!("CLOSED @ {ref_price:.2} ({reason})");
                    let _ = fill_tx.send(FillEvent::Closed {
                        pos_uuid,
                        fill_price: ref_price,
                        reason,
                        bar_idx,
                        size: close_size,
                    }).await;
                }
                Ok(ServerPositionState::Unknown) => {
                    tracing::warn!("Exit: verification returned Unknown — will retry next sync");
                }
                Ok(ServerPositionState::Open { .. }) => {
                    tracing::warn!("Exit: still showing open after close attempt — will retry next sync");
                }
                Err(e) => {
                    tracing::warn!("Exit: verification failed ({e}) — will retry next sync");
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn sync_from_server(
    client: &reqwest::Client,
    token: &Arc<RwLock<TokenHandle>>,
    account_id: i64,
    contract_id: &str,
    fill_tx: &mpsc::Sender<FillEvent>,
    state: &Arc<RwLock<AppState>>,
    store: &PositionStore,
    active_pos_uuid: &mut Option<Uuid>,
    orphan_confirm: &mut u32,
    last_rebase: &mut std::time::Instant,
    last_broker_pnl: &mut Option<f64>,
    entries_halted: &mut bool,
    orphan_held: &mut bool,
) {
    let is_dry = state.read().await.dry_run;
    let bearer = token.read().await.bearer();
    let oc = OrderClient {
        client,
        bearer: bearer.clone(),
        account_id,
        contract_id: contract_id.to_string(),
    };

    // Broker P&L rebase — runs on EVERY sync (throttled to once per 60s),
    // whether or not positions are open. Ported from the unified bot
    // (Nov 30, 2026). The old code rebased only while flat, so the daily
    // halt (which reads the bot's daily_pnl) was blind to an intraday
    // blowup while a position was open (Nov 17: the bot thought it was
    // +$387.50 while the broker showed -$1,736.34). The rebased value is
    // also what the kill switch below reads.
    // Live mode only: in dry-run there are no broker fills, so rebasing
    // would wipe the simulated P&L back to zero every minute.
    if !is_dry && last_rebase.elapsed() >= std::time::Duration::from_secs(60) {
        *last_rebase = std::time::Instant::now();
        let today_start = chrono::Utc::now().format("%Y-%m-%dT00:00:00.000Z").to_string();
        match crate::api::trades::search(client, &bearer, account_id, &today_start, None).await {
            Ok(trades) => {
                let pnl: f64 = trades.iter()
                    .filter_map(|t| {
                        let gross = t["profitAndLoss"].as_f64()?;
                        let fees  = t["fees"].as_f64().unwrap_or(0.0);
                        let comm  = t["commissions"].as_f64().unwrap_or(0.0);
                        Some(gross - fees - comm)
                    })
                    .sum();
                let completed = trades.iter()
                    .filter(|t| !t["profitAndLoss"].is_null())
                    .count() as u32;
                *last_broker_pnl = Some(pnl);
                let _ = fill_tx.send(FillEvent::Rebase { pnl, trades: completed }).await;
            }
            Err(e) => tracing::debug!("P&L rebase fetch failed: {e}"),
        }
    }

    // Kill-switch arming — ported from the unified bot (Nov 30, 2026).
    // Once the broker-rebased daily P&L is at or below the daily halt
    // (-MAX_DAILY_LOSS, -$1,000), new entries are halted for the rest of
    // the day. The bot's own entry gate (bot.rs) blocks entries on the
    // same rebased P&L once the Rebase event lands; this flag is the
    // order-manager backstop, and the flatten below fires from it.
    // Never arms in dry-run: last_broker_pnl stays None there because the
    // rebase above is live-only.
    let kill_breached = kill_switch_breached(*last_broker_pnl);
    if kill_breached && !*entries_halted {
        *entries_halted = true;
        tracing::error!(
            "KILL SWITCH ARMED: broker daily P&L ${:.2} <= -${:.0} — entries halted for the rest of the day",
            last_broker_pnl.unwrap_or(0.0), MAX_DAILY_LOSS
        );
    }

    // Publish active orders
    publish_active_orders(&oc, fill_tx, state).await;

    // Check if bot thinks it has a position
    let bot_has_pos = state.read().await.bot.pos.is_some();

    match search_open(client, &bearer, account_id, contract_id).await {
        Err(e) => {
            tracing::debug!("sync_from_server: position check error ({e}) — skipping");
        }
        Ok(ServerPositionState::Unknown) => {
            tracing::debug!("sync_from_server: unknown state — skipping");
        }
        Ok(ServerPositionState::Flat) => {
            // (Broker P&L rebase now runs at the top of this function on
            // every sync, not only while flat — see above.)

            if !is_dry && bot_has_pos {
                // Bot thinks open, server is flat — SL or TP bracket filled externally.
                // Cancel the surviving bracket leg before notifying the bot.
                // (Live mode only: in dry-run the server is always flat because no
                // real orders are sent, so this would force-close every simulated
                // position within seconds.)
                tracing::info!("sync_from_server: server flat but bot has position → ExternalClose");
                let dir = state.read().await.bot.pos.as_ref().map(|p| {
                    if p.dir == "LONG" { Direction::Long } else { Direction::Short }
                });
                if let Some(dir) = dir {
                    if let Err(e) = oc.cancel_all_brackets(dir).await {
                        tracing::warn!("cancel_all_brackets on external close failed: {e}");
                    }
                }
                let bar_idx = state.read().await
                    .session.as_ref().map(|s| s.bars.len() as i64).unwrap_or(0);
                let last_price = state.read().await.live.last;
                *active_pos_uuid = None;
                *orphan_confirm = 0;
                store.clear();
                let _ = fill_tx.send(FillEvent::ExternalClose {
                    fill_price: last_price,
                    reason: "SERVER FILL".to_string(),
                    bar_idx,
                    size: CONTRACTS,
                }).await;
            }

            // Adopt-and-resume bookkeeping: with the server flat there
            // is nothing to adopt or hold. A leftover record is stale —
            // the trade closed while this process was down (e.g. its
            // bracket filled) — so clear it rather than let a later
            // sync try to adopt a ghost.
            if store.current().is_some() {
                tracing::info!("sync_from_server: server flat — clearing stale persisted position state");
                store.clear();
            }
            *orphan_held = false;
        }
        Ok(ServerPositionState::Open { size, avg_price, side }) => {
            // Adopt-and-resume reconcile (Dec 14, 2026) — this replaces
            // the orphan auto-close. A server position this process did
            // not open is either (a) this bot's own trade from before a
            // restart, proven against the persisted record, and ADOPTED
            // with its server brackets left in place, or (b) foreign /
            // manual, and HELD: never closed, its orders never
            // cancelled, entries halted, ORPHAN-HOLD alert logged. The
            // old behavior — auto-close at market after 3 confirms —
            // closed the live bot's own short on Dec 14, 2026 for
            // -$1,293.78 when a watcher restart found it "orphaned".
            // The 3-confirm gate is kept so a transient inconsistent
            // read never triggers either outcome.
            let owned = bot_has_pos || active_pos_uuid.is_some();
            if owned {
                *orphan_confirm = 0;
            } else if *orphan_held {
                // Already held: leave the position and its orders
                // untouched and do not re-alert every sync.
                *orphan_confirm = 0;
            } else {
                *orphan_confirm += 1;
                tracing::warn!(
                    "sync_from_server: server position not opened by this process (confirm={orphan_confirm}/3) size={size} — reconciling against persisted state; it will NOT be auto-closed"
                );
                if *orphan_confirm >= 3 {
                    *orphan_confirm = 0;
                    let persisted = store.current();
                    let server_dir = side.as_ref().and_then(|s| direction_from_side(s));
                    // Bracket integrity only matters for adoption; a
                    // hold decision does not need the lookup.
                    let brackets = match &persisted {
                        Some(rec) if positions_match(rec, server_dir, size, avg_price) => {
                            check_brackets(&oc, contract_id, rec).await
                        }
                        _ => BracketCheck::Unverifiable,
                    };
                    match decide_reconcile(
                        persisted.as_ref(), account_id, contract_id,
                        server_dir, size, avg_price, brackets,
                    ) {
                        ReconcileDecision::Adopt(rec) => {
                            *active_pos_uuid = Some(rec.pos_uuid);
                            tracing::warn!(
                                "sync_from_server: ADOPTED persisted {:?} position @ {:.2} (uuid={}) — resuming management; server brackets left in place",
                                rec.dir, rec.entry_price, rec.pos_uuid
                            );
                            let _ = fill_tx.send(FillEvent::Adopted {
                                pos_uuid: rec.pos_uuid,
                                fill_price: rec.entry_price,
                                dir: rec.dir,
                                sl: rec.sl,
                                tp: rec.tp,
                                bar_idx: rec.bar_idx,
                                entry_vwap: rec.entry_vwap,
                                tp_buffer_ticks: rec.tp_buffer_ticks,
                                contracts_remaining: rec.contracts_remaining,
                                scale1_done: rec.scale1_done,
                                created_at_secs: rec.entry_ts_secs,
                            }).await;
                        }
                        ReconcileDecision::Hold(reason) => {
                            *entries_halted = true;
                            *orphan_held = true;
                            tracing::error!(
                                "ORPHAN-HOLD: server position (size={size}) cannot be adopted ({reason}) — position and its orders left UNTOUCHED, entries HALTED for the day; manual review required"
                            );
                        }
                    }
                }
            }

            // Kill-switch flatten — ported from the unified bot (Nov 30,
            // 2026). The entry gate blocks NEW entries, but it does not
            // close what is already open: if the broker-rebased daily P&L
            // is already at or below the halt, flatten the open position
            // at market now. Only for a position this bot owns (opened
            // by this process or adopted): a held foreign position is
            // never closed by any path (Dec 14, 2026). Re-fires on later
            // syncs only while the server still shows the position open
            // and the breach persists (same as the unified kill-switch,
            // which re-fires per tick); each attempt is one capped order,
            // verified flat after, so it cannot escalate like Nov 17.
            if kill_breached && (bot_has_pos || active_pos_uuid.is_some()) {
                kill_switch_flatten(
                    &oc, client, &bearer, account_id, contract_id,
                    state, store, size, avg_price, &side,
                    active_pos_uuid, orphan_confirm,
                ).await;
            }
        }
    }
}

/// Kill-switch flatten — ported from the unified bot (Nov 30, 2026).
/// Flattens the server-reported open position at market with a single
/// capped order, then verifies flat. Direction comes from the position
/// the bot itself opened when known; otherwise from the server side via
/// decide_close; unrecognized in both cases means NO order is sent.
/// Re-checks the server position immediately before ordering, so a
/// position closed by its SL/TP bracket in the meantime is never
/// "closed" again (a close order on a flat account opens a position).
/// Live only: in dry-run there is no broker P&L, the switch cannot arm,
/// and this returns without ordering.
#[allow(clippy::too_many_arguments)]
async fn kill_switch_flatten(
    oc: &OrderClient<'_>,
    client: &reqwest::Client,
    bearer: &str,
    account_id: i64,
    contract_id: &str,
    state: &Arc<RwLock<AppState>>,
    store: &PositionStore,
    size: u32,
    avg_price: Option<f64>,
    side: &Option<serde_json::Value>,
    active_pos_uuid: &mut Option<Uuid>,
    orphan_confirm: &mut u32,
) {
    if state.read().await.dry_run {
        tracing::info!("[DRY RUN] Kill switch would flatten the open position here");
        return;
    }

    // Re-check the server position immediately before ordering.
    match search_open(client, bearer, account_id, contract_id).await {
        Ok(ServerPositionState::Flat) => {
            tracing::info!("Kill switch: server already flat — nothing to flatten");
            return;
        }
        Ok(ServerPositionState::Unknown) => {
            tracing::warn!("Kill switch: position state unknown — refusing to flatten blind");
            return;
        }
        Err(e) => {
            tracing::warn!("Kill switch: position re-check failed ({e}) — refusing to flatten blind");
            return;
        }
        Ok(ServerPositionState::Open { .. }) => {}
    }

    // Direction: the bot's own open direction first (known, not guessed).
    let bot_dir = state.read().await.bot.pos.as_ref().map(|p| {
        if p.dir == "LONG" { Direction::Long } else { Direction::Short }
    });
    let (close_action, close_size) = match bot_dir {
        Some(Direction::Long) => ("SELL", capped_close_size(size)),
        Some(Direction::Short) => ("BUY", capped_close_size(size)),
        None => match decide_close(side, size) {
            Some((_dir, action, sz)) => (action, sz),
            None => {
                tracing::error!(
                    "Kill switch: cannot determine close direction (bot has no position, server side {side:?} unrecognized) — refusing to guess; no close order sent"
                );
                return;
            }
        },
    };

    // Cancel brackets first: the position's SL/TP are still working, and
    // a market close alone leaves them behind on a flat account.
    match oc.cancel_all_working_orders().await {
        Ok(ids) if !ids.is_empty() => tracing::info!(
            "Kill switch: cancelled {} surviving working order(s): {:?}",
            ids.len(), ids
        ),
        Ok(_) => {}
        Err(e) => tracing::warn!("Kill switch: cancel of working orders failed: {e}"),
    }

    let ref_price = match avg_price {
        Some(p) => p,
        None => state.read().await.live.last,
    };

    // Single flatten attempt — never a retry loop.
    match oc.place_market(close_action, close_size, None, None, ref_price).await {
        Ok(resp) if order_succeeded(&resp) => {
            tracing::error!("Kill switch: flatten placed (id={})", resp["orderId"]);
        }
        Ok(resp) => {
            tracing::error!("Kill switch: flatten REJECTED: {resp} — position may still be open");
            return;
        }
        Err(e) => {
            tracing::error!("Kill switch: flatten error: {e} — position may still be open");
            return;
        }
    }

    sleep(Duration::from_millis(500)).await;
    match search_open(client, bearer, account_id, contract_id).await {
        Ok(ServerPositionState::Flat) => {
            tracing::error!("Kill switch: flatten verified — account flat");
            *active_pos_uuid = None;
            *orphan_confirm = 0;
            store.clear();
        }
        Ok(ServerPositionState::Open { size: s, .. }) => {
            tracing::error!(
                "Kill switch: flatten FAILED — server still shows open size={s}; will re-fire next sync while the breach persists, manual intervention required if it does not clear"
            );
        }
        Ok(ServerPositionState::Unknown) => {
            tracing::error!("Kill switch: flatten verification inconclusive (unknown state) — check the account manually");
        }
        Err(e) => {
            tracing::error!("Kill switch: flatten verification failed ({e}) — check the account manually");
        }
    }
}

async fn publish_active_orders(
    oc: &OrderClient<'_>,
    fill_tx: &mpsc::Sender<FillEvent>,
    state: &Arc<RwLock<AppState>>,
) {
    match oc.active_orders().await {
        Ok(orders) => {
            state.write().await.bot.active_orders = orders.clone();
            let _ = fill_tx.send(FillEvent::ActiveOrders(orders)).await;
        }
        Err(e) => tracing::debug!("active_orders poll failed: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// MOCK_API_URL is process-global: every mock-venue test must hold
    /// this lock for its whole run, or parallel tests steal each other's
    /// venue (Dec 14, 2026 — added with the stateful-venue tests).
    static MOCK_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn forced_long_exit_closes_with_sell() {
        // Broker position type 1 = Long → close SELL, size 1.
        let side = Some(json!(1));
        assert_eq!(decide_close(&side, 1), Some((Direction::Long, "SELL", 1)));
    }

    #[test]
    fn forced_short_exit_closes_with_buy() {
        // Broker position type 2 = Short → close BUY, size 1.
        let side = Some(json!(2));
        assert_eq!(decide_close(&side, 1), Some((Direction::Short, "BUY", 1)));
    }

    #[test]
    fn grown_server_size_never_escalates_the_close() {
        // Nov 18, 2026: retries re-read the grown position and ordered
        // 1 → 2 → 4. The close size is capped at the configured size.
        let side = Some(json!(1));
        assert_eq!(decide_close(&side, 4), Some((Direction::Long, "SELL", 1)));
        assert_eq!(capped_close_size(0), 1);
        assert_eq!(capped_close_size(1), 1);
        assert_eq!(capped_close_size(2), 1);
        assert_eq!(capped_close_size(4), 1);
    }

    #[test]
    fn unknown_side_refuses_to_close() {
        // No order may be sent when the direction cannot be determined.
        assert_eq!(decide_close(&Some(json!(0)), 1), None);
        assert_eq!(decide_close(&Some(json!(3)), 1), None);
        assert_eq!(decide_close(&Some(json!("SIDEWAYS")), 1), None);
        assert_eq!(decide_close(&None, 1), None);
    }

    #[test]
    fn string_side_forms_close_correctly() {
        assert_eq!(
            decide_close(&Some(json!("LONG")), 1),
            Some((Direction::Long, "SELL", 1))
        );
        assert_eq!(
            decide_close(&Some(json!("SHORT")), 1),
            Some((Direction::Short, "BUY", 1))
        );
    }

    #[test]
    fn kill_switch_fires_at_the_daily_halt() {
        // Threshold is the bot's own -$1,000 halt (MAX_DAILY_LOSS).
        // None (no rebase yet / dry-run) never trips.
        assert!(!kill_switch_breached(None));
        assert!(!kill_switch_breached(Some(0.0)));
        assert!(!kill_switch_breached(Some(-999.99)));
        assert!(kill_switch_breached(Some(-1000.0)));
        assert!(kill_switch_breached(Some(-1000.01)));
        assert!(kill_switch_breached(Some(-2500.0)));
    }

    #[test]
    fn exit_halt_clears_only_on_a_definitive_recheck() {
        // Dec 18, 2026 fix: the throttled recheck clears the exit halt
        // only when the position check produces a definitive answer.
        assert!(exit_halt_clears_on(Some(&ServerPositionState::Flat)));
        assert!(exit_halt_clears_on(Some(&ServerPositionState::Open {
            size: 1,
            avg_price: Some(27000.0),
            side: Some(json!(1)),
        })));
        // Ambiguous state and outright failure (None = Err) keep the halt.
        assert!(!exit_halt_clears_on(Some(&ServerPositionState::Unknown)));
        assert!(!exit_halt_clears_on(None));
    }

    #[test]
    fn exit_halt_recheck_is_throttled_to_about_once_a_minute() {
        // Dec 18, 2026 fix: first recheck lands ~60s after the trip,
        // later attempts are spaced by the same interval, and clearing
        // the halt resets the throttle.
        let t0 = std::time::Instant::now();
        let mut recheck = ExitHaltRecheck::default();
        assert!(!recheck.due(t0));

        recheck.observe(true, t0);
        assert!(!recheck.due(t0));
        assert!(!recheck.due(t0 + Duration::from_secs(EXIT_HALT_RECHECK_SECS - 1)));
        assert!(recheck.due(t0 + Duration::from_secs(EXIT_HALT_RECHECK_SECS)));

        let t1 = t0 + Duration::from_secs(EXIT_HALT_RECHECK_SECS);
        recheck.record_attempt(t1);
        assert!(!recheck.due(t1 + Duration::from_secs(EXIT_HALT_RECHECK_SECS - 1)));
        assert!(recheck.due(t1 + Duration::from_secs(EXIT_HALT_RECHECK_SECS)));

        // Halt cleared (by a successful recheck or anything else): the
        // throttle resets, and a fresh halt starts a fresh clock.
        recheck.observe(false, t1);
        assert!(!recheck.due(t1 + Duration::from_secs(3600)));
        recheck.observe(true, t1);
        assert!(!recheck.due(t1 + Duration::from_secs(EXIT_HALT_RECHECK_SECS - 1)));
        assert!(recheck.due(t1 + Duration::from_secs(EXIT_HALT_RECHECK_SECS)));
    }

    #[test]
    fn rejected_stop_payload_is_not_success() {
        // The actual Nov 18, 2026 SL rejection shape — this is the payload
        // that must trigger the flatten-and-halt path in the Enter handler.
        let rejected = json!({
            "errorCode": 2,
            "errorMessage": "Order price is outside allowed range. Please set price below best ask.",
            "orderId": 3779486499i64,
            "success": false,
        });
        assert!(!order_succeeded(&rejected));
        assert!(order_succeeded(&json!({ "success": true, "orderId": 123 })));
        assert!(!order_succeeded(&json!({})));
    }

    #[test]
    fn repriced_stop_dec4_long_case() {
        // Dec 4, 2026: long filled @ 27038.75, SL @ 27037.50 rejected
        // (5-tick stop, market already at/below it). Live quote
        // bid 27037.00 / ask 27037.25 / last 27037.25 → the 5-tick
        // distance re-anchored to the live price: 27036.00.
        assert_eq!(
            repriced_stop(Direction::Long, 27037.50, 27038.75, 27037.00, 27037.25, 27037.25),
            Some(27036.00)
        );
    }

    #[test]
    fn repriced_stop_short_case() {
        // Mirror image: short filled @ 27038.75, SL @ 27040.00 rejected,
        // market up at bid 27039.00 / ask 27039.25 / last 27039.25 →
        // 27040.50, 5 ticks above the live price.
        assert_eq!(
            repriced_stop(Direction::Short, 27040.00, 27038.75, 27039.00, 27039.25, 27039.25),
            Some(27040.50)
        );
    }

    #[test]
    fn repriced_stop_clamps_to_live_book() {
        // `last` is a stale print above the current ask: anchoring on it
        // would put the long stop at 27037.75, still >= best ask 27037.25
        // and rejected again. Clamp to one tick below best ask: 27037.00.
        assert_eq!(
            repriced_stop(Direction::Long, 27037.50, 27038.75, 27037.00, 27037.25, 27039.00),
            Some(27037.00)
        );
        // Mirror for a short: stale last below the bid clamps to one tick
        // above best bid.
        assert_eq!(
            repriced_stop(Direction::Short, 27040.00, 27038.75, 27039.00, 27039.25, 27037.50),
            Some(27039.25)
        );
    }

    #[test]
    fn repriced_stop_refuses_when_no_valid_level() {
        // No usable quote.
        assert_eq!(repriced_stop(Direction::Long, 27037.50, 27038.75, 0.0, 0.0, 0.0), None);
        // Reprice lands on the rejected price again — retrying it is futile.
        // (ask above the rejected stop, so no clamp fires first.)
        assert_eq!(
            repriced_stop(Direction::Long, 27037.50, 27038.75, 27037.50, 27037.75, 27038.75),
            None
        );
        // Market ran so far the distance-preserving stop is on the wrong
        // side of the fill: long stop at/above the fill, short at/below it.
        assert_eq!(
            repriced_stop(Direction::Long, 27037.50, 27038.75, 27039.75, 27040.00, 27040.00),
            None
        );
        assert_eq!(
            repriced_stop(Direction::Short, 27040.00, 27038.75, 27037.00, 27037.25, 27037.25),
            None
        );
        // A stop less than one tick from the fill is not a real stop.
        assert_eq!(
            repriced_stop(Direction::Long, 27038.75, 27038.75, 27037.00, 27037.25, 27037.25),
            None
        );
    }

    // --- Retry clamp (Dec 14, 2026): a repriced retry may never sit
    // more than MAX_INITIAL_STOP_POINTS (50) from the fill. ---

    #[test]
    fn repriced_stop_retry_clamped_at_50_long() {
        // Long filled @ 27000.00, original stop 26900.00 (100 points of
        // VWAP-anchored distance) rejected. Market pulled back to
        // bid 26959.75 / ask 26960.00 / last 26960.00: preserving the
        // 100-point distance would retry at 26860.00 — 140 points from
        // the fill. The clamp binds at exactly fill - 50.
        assert_eq!(
            repriced_stop(Direction::Long, 26900.00, 27000.00, 26959.75, 26960.00, 26960.00),
            Some(26950.00)
        );
    }

    #[test]
    fn repriced_stop_retry_clamped_at_50_short() {
        // Dec 14, 2026 live shape: short filled @ 26538.00, VWAP-anchored
        // stop 26835.88 (297.88 points) rejected. Market at
        // bid 26559.75 / ask 26560.00 / last 26560.00: preserving the
        // distance would retry at 26858.00 — 320 points from the fill.
        // The clamp binds at exactly fill + 50.
        assert_eq!(
            repriced_stop(Direction::Short, 26835.88, 26538.00, 26559.75, 26560.00, 26560.00),
            Some(26588.00)
        );
    }

    #[test]
    fn repriced_stop_retry_within_cap_unchanged() {
        // Distance-preserving retry already within 50 of the fill is
        // returned exactly as computed: long filled @ 27000.00, stop
        // distance 40, market at 26995.00 → retry 26955.00 (45 from fill).
        assert_eq!(
            repriced_stop(Direction::Long, 26960.00, 27000.00, 26994.75, 26995.00, 26995.00),
            Some(26955.00)
        );
        // Mirror for a short: filled @ 27000.00, distance 40, market at
        // 27005.00 → retry 27045.00 (45 from fill), unchanged.
        assert_eq!(
            repriced_stop(Direction::Short, 27040.00, 27000.00, 27005.00, 27005.25, 27005.00),
            Some(27045.00)
        );
    }

    #[test]
    fn repriced_stop_retry_cap_conflict_returns_none() {
        // The market has already run past where a capped stop would sit:
        // long filled @ 27000.00, market down at ask 26900.00. The
        // distance-preserving retry (26800.00) is venue-valid, but
        // clamping it to fill - 50 (26950.00) puts it back above the ask
        // — no valid retry exists, so the caller flattens.
        assert_eq!(
            repriced_stop(Direction::Long, 26900.00, 27000.00, 26899.75, 26900.00, 26900.00),
            None
        );
        // Mirror for a short: filled @ 27000.00, market up at bid
        // 27100.00; clamping to fill + 50 (27050.00) lands below the bid.
        assert_eq!(
            repriced_stop(Direction::Short, 27100.00, 27000.00, 27100.00, 27100.25, 27100.00),
            None
        );
    }

    /// Mock-venue harness for retry_stop_once (Dec 8, 2026 port test, same
    /// standard as the Dec 4 fix: three scenarios, exact Dec 4 numbers).
    /// A local mock order server scripts /Order/place responses; the test
    /// drives the real retry path (live quote -> repriced stop -> wire
    /// price) through the real OrderClient, not a stub.
    #[tokio::test]
    #[ignore = "live-path test: set DRY_RUN=false in src/config.rs (when binding your own account) and run with --ignored"]
    async fn retry_stop_once_mock_venue_dec4_numbers() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::{Arc, Mutex};
        let _env_guard = MOCK_ENV_LOCK.lock().unwrap();

        // Minimal mock venue: serves scripted JSON per /Order/place call,
        // records every stopPrice it receives.
        struct MockVenue {
            script: Mutex<std::collections::VecDeque<serde_json::Value>>,
            seen_prices: Mutex<Vec<f64>>,
        }
        fn find_subslice(hay: &[u8], needle: &[u8]) -> Option<usize> {
            hay.windows(needle.len()).position(|w| w == needle)
        }
        fn serve(listener: TcpListener, venue: Arc<MockVenue>) {
            for stream in listener.incoming() {
                let mut s = match stream {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                let _ = s.set_read_timeout(Some(std::time::Duration::from_secs(5)));
                let mut buf: Vec<u8> = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                while header_end.is_none() {
                    match s.read(&mut tmp) {
                        Ok(0) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&tmp[..n]);
                            if let Some(p) = find_subslice(&buf, b"\r\n\r\n") {
                                header_end = Some(p + 4);
                            }
                        }
                        Err(_) => break,
                    }
                }
                let header_end = match header_end {
                    Some(p) => p,
                    None => continue,
                };
                let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let len: usize = headers
                    .lines()
                    .find(|l| l.to_lowercase().starts_with("content-length:"))
                    .and_then(|l| l.split(':').nth(1).map(|v| v.trim().parse().unwrap_or(0)))
                    .unwrap_or(0);
                while buf.len() < header_end + len {
                    match s.read(&mut tmp) {
                        Ok(0) => break,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        Err(_) => break,
                    }
                }
                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf[header_end..]) {
                    if let Some(p) = v.get("stopPrice").and_then(|x| x.as_f64()) {
                        venue.seen_prices.lock().unwrap().push(p);
                    }
                }
                let resp = venue
                    .script
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| serde_json::json!({"success": false}));
                let body = serde_json::to_string(&resp).unwrap();
                let _ = s.write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                    .as_bytes(),
                );
                let _ = s.flush();
            }
        }
        fn now_secs() -> u64 {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
        }

        // One scenario: script the mock venue, run the Enter-handler flow
        // (original SL placement, then retry on rejection) with the Dec 4
        // numbers, return (retry result, stop prices seen on the wire).
        async fn run_scenario(
            script: Vec<serde_json::Value>,
            feed_age_secs: u64,
        ) -> (Option<(f64, i64)>, Vec<f64>) {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let venue = Arc::new(MockVenue {
                script: Mutex::new(script.into()),
                seen_prices: Mutex::new(Vec::new()),
            });
            let v2 = venue.clone();
            std::thread::spawn(move || serve(listener, v2));
            std::env::set_var("MOCK_API_URL", format!("http://127.0.0.1:{port}"));
            let http = reqwest::Client::builder().no_proxy().build().unwrap();
            let oc = crate::api::orders::OrderClient {
                client: &http,
                bearer: "mock".to_string(),
                account_id: 12345678,
                contract_id: "CON.F.US.ENQ.H27".to_string(),
            };
            let mut st = AppState::default();
            st.live.bid = 27037.00;
            st.live.ask = 27037.25;
            st.live.last = 27037.25;
            st.last_feed_secs = now_secs().saturating_sub(feed_age_secs);
            let state = Arc::new(RwLock::new(st));
            // Step 1: the original SL @ 27037.50 (Dec 4 numbers).
            let first = oc.place_stop("SELL", CONTRACTS, 27037.50).await.unwrap();
            assert!(!order_succeeded(&first));
            // Step 2: the retry from the live quote.
            let out =
                retry_stop_once(&oc, &state, Direction::Long, 27037.50, 27038.75, "SELL").await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            let seen = venue.seen_prices.lock().unwrap().clone();
            (out, seen)
        }

        // Scenario 1 — exact Dec 4 numbers: original SL rejected, repriced
        // SL @ 27036.00 accepted. Wire must carry 27037.50 then 27036.00.
        let (out, seen) = run_scenario(
            vec![
                serde_json::json!({"success": false, "error": "Order price is outside allowed range"}),
                serde_json::json!({"success": true, "orderId": 4242}),
            ],
            0,
        )
        .await;
        assert_eq!(out, Some((27036.00, 4242)));
        assert_eq!(seen, vec![27037.50, 27036.00]);

        // Scenario 2 — retry also rejected: no stop, caller flattens.
        let (out, seen) = run_scenario(
            vec![
                serde_json::json!({"success": false, "error": "Order price is outside allowed range"}),
                serde_json::json!({"success": false, "error": "Order price is outside allowed range"}),
            ],
            0,
        )
        .await;
        assert_eq!(out, None);
        assert_eq!(seen, vec![27037.50, 27036.00]);

        // Scenario 3 — stale feed: retry makes no HTTP call at all. The
        // scripted acceptance must go unused; only the original SL is seen.
        let (out, seen) = run_scenario(
            vec![
                serde_json::json!({"success": false, "error": "Order price is outside allowed range"}),
                serde_json::json!({"success": true, "orderId": 1}),
            ],
            30,
        )
        .await;
        assert_eq!(out, None);
        assert_eq!(seen, vec![27037.50]);
    }

    // ── Adopt-and-resume stateful mock venue (Dec 14, 2026) ─────────
    // Positions/orders live in shared state; placements mutate it like
    // the real venue (an entry limit fills immediately, a market order
    // flattens). Every /Order/place and /Order/cancel is recorded so
    // the reconcile scenarios can prove they send NOTHING.
    struct StatefulVenue {
        position: std::sync::Mutex<Option<serde_json::Value>>,
        orders: std::sync::Mutex<Vec<serde_json::Value>>,
        placed: std::sync::Mutex<Vec<serde_json::Value>>,
        cancelled: std::sync::Mutex<Vec<i64>>,
        // Dec 24, 2026: protective-modify tests script modify answers.
        reject_modify: std::sync::Mutex<bool>,
        modify_calls: std::sync::Mutex<u32>,
        // Dec 24, 2026 (refinement tests): when set, /Order/searchOpen
        // answers with an undecodable body, so the bot's verification
        // lookup fails exactly as a transport/decode error does live.
        garble_order_search: std::sync::Mutex<bool>,
    }

    fn stateful_dispatch(
        venue: &StatefulVenue,
        path: &str,
        body: &serde_json::Value,
    ) -> serde_json::Value {
        match path {
            "/Position/searchOpen" => {
                let positions = match &*venue.position.lock().unwrap() {
                    Some(p) => vec![p.clone()],
                    None => vec![],
                };
                json!({ "positions": positions })
            }
            "/Order/searchOpen" => {
                json!({ "orders": venue.orders.lock().unwrap().clone() })
            }
            "/Order/cancel" => {
                let oid = body["orderId"].as_i64().unwrap_or(0);
                venue.cancelled.lock().unwrap().push(oid);
                venue.orders
                    .lock()
                    .unwrap()
                    .retain(|o| o["id"].as_i64().unwrap_or(0) != oid);
                json!({ "success": true })
            }
            "/Order/modify" => {
                // Dec 24, 2026: scripted for the protective-modify
                // tests. Rejection mode returns the venue's real
                // marketable-stop rejection shape and leaves the order
                // untouched; acceptance rewrites the order's price.
                *venue.modify_calls.lock().unwrap() += 1;
                if *venue.reject_modify.lock().unwrap() {
                    return json!({
                        "success": false,
                        "errorCode": 2,
                        "errorMessage": "Invalid price. Price is outside allowed range",
                    });
                }
                let oid = body["orderId"].as_i64().unwrap_or(0);
                let mut orders = venue.orders.lock().unwrap();
                for o in orders.iter_mut() {
                    if o["id"].as_i64().unwrap_or(0) == oid {
                        if let Some(sp) = body["stopPrice"].as_f64() {
                            o["stopPrice"] = json!(sp);
                        }
                        if let Some(lp) = body["limitPrice"].as_f64() {
                            o["limitPrice"] = json!(lp);
                        }
                    }
                }
                json!({ "success": true })
            }
            "/Order/place" => {
                venue.placed.lock().unwrap().push(body.clone());
                let tag = body["customTag"].as_str().unwrap_or("");
                let side = body["side"].as_i64().unwrap_or(0);
                let cid = body["contractId"].as_str().unwrap_or("").to_string();
                if tag.starts_with("ENTRY") {
                    *venue.position.lock().unwrap() = Some(json!({
                        "contractId": cid,
                        "size": body["size"].as_u64().unwrap_or(1),
                        "averagePrice": body["limitPrice"].as_f64().unwrap_or(0.0),
                        "type": if side == 0 { 1 } else { 2 },
                    }));
                    json!({ "success": true, "orderId": 111 })
                } else if tag.starts_with("SL") {
                    venue.orders.lock().unwrap().push(json!({
                        "id": 222, "contractId": cid, "type": 4, "side": side,
                        "status": 1, "stopPrice": body["stopPrice"],
                    }));
                    json!({ "success": true, "orderId": 222 })
                } else if tag.starts_with("TP") {
                    venue.orders.lock().unwrap().push(json!({
                        "id": 333, "contractId": cid, "type": 1, "side": side,
                        "status": 1, "limitPrice": body["limitPrice"],
                    }));
                    json!({ "success": true, "orderId": 333 })
                } else {
                    // Market order (customTag "B_..."): flattens.
                    *venue.position.lock().unwrap() = None;
                    json!({ "success": true, "orderId": 444 })
                }
            }
            _ => json!({ "success": true }),
        }
    }

    fn serve_stateful(listener: std::net::TcpListener, venue: Arc<StatefulVenue>) {
        use std::io::{Read, Write};
        fn find_subslice(hay: &[u8], needle: &[u8]) -> Option<usize> {
            hay.windows(needle.len()).position(|w| w == needle)
        }
        for stream in listener.incoming() {
            let mut s = match stream {
                Ok(s) => s,
                Err(_) => continue,
            };
            let _ = s.set_read_timeout(Some(std::time::Duration::from_secs(5)));
            let mut buf: Vec<u8> = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut header_end = None;
            while header_end.is_none() {
                match s.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(p) = find_subslice(&buf, b"\r\n\r\n") {
                            header_end = Some(p + 4);
                        }
                    }
                    Err(_) => break,
                }
            }
            let header_end = match header_end {
                Some(p) => p,
                None => continue,
            };
            let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
            let path = headers
                .split_whitespace()
                .nth(1)
                .unwrap_or("")
                .to_string();
            let len: usize = headers
                .lines()
                .find(|l| l.to_lowercase().starts_with("content-length:"))
                .and_then(|l| l.split(':').nth(1).map(|v| v.trim().parse().unwrap_or(0)))
                .unwrap_or(0);
            while buf.len() < header_end + len {
                match s.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    Err(_) => break,
                }
            }
            let body: serde_json::Value =
                serde_json::from_slice(&buf[header_end..]).unwrap_or(serde_json::Value::Null);
            let text = if path == "/Order/searchOpen"
                && *venue.garble_order_search.lock().unwrap()
            {
                // Undecodable on purpose (refinement test F): the
                // client's .json()/from_str fails, so update_stop
                // returns Err and the live stop stays UNKNOWN.
                "not-json".to_string()
            } else {
                let resp = stateful_dispatch(&venue, &path, &body);
                serde_json::to_string(&resp).unwrap()
            };
            let _ = s.write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    text.len(),
                    text
                )
                .as_bytes(),
            );
            let _ = s.flush();
        }
    }

    fn start_stateful_venue() -> Arc<StatefulVenue> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let venue = Arc::new(StatefulVenue {
            position: std::sync::Mutex::new(None),
            orders: std::sync::Mutex::new(Vec::new()),
            placed: std::sync::Mutex::new(Vec::new()),
            cancelled: std::sync::Mutex::new(Vec::new()),
            reject_modify: std::sync::Mutex::new(false),
            modify_calls: std::sync::Mutex::new(0),
            garble_order_search: std::sync::Mutex::new(false),
        });
        let v2 = venue.clone();
        std::thread::spawn(move || serve_stateful(listener, v2));
        std::env::set_var("MOCK_API_URL", format!("http://127.0.0.1:{port}"));
        venue
    }

    fn temp_store(tag: &str) -> (PositionStore, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("om-test-{}-{}", tag, Uuid::new_v4()));
        let path = dir.join("open_position.json");
        (PositionStore::new(path.clone()), path)
    }

    /// The Dec 14, 2026 live incident shape: a short @ 26468.75 whose
    /// repriced stop 26727.25 and target 26322.00 survived on the venue
    /// while the bot process died and was restarted.
    fn dec14_record() -> PersistedPosition {
        PersistedPosition {
            version: 1,
            pos_uuid: Uuid::new_v4(),
            account_id: 18447721,
            contract_id: "CON.F.US.ENQ.H27".to_string(),
            dir: Direction::Short,
            size: 1,
            contracts_remaining: 1,
            entry_price: 26468.75,
            sl: 26727.25,
            tp: 26322.00,
            entry_order_id: Some(101),
            sl_order_id: Some(3885418941),
            tp_order_id: Some(3885418955),
            entry_ts_secs: 1797274200,
            bar_idx: 180,
            entry_vwap: 26520.50,
            tp_buffer_ticks: 24.0,
            scale1_done: false,
        }
    }

    #[tokio::test]
    #[ignore = "live-path test: set DRY_RUN=false in src/config.rs (when binding your own account) and run with --ignored"]
    async fn adopt_and_resume_mock_venue() {
        let _env_guard = MOCK_ENV_LOCK.lock().unwrap();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let token = Arc::new(RwLock::new(crate::api::auth::TokenHandle::new("mock".to_string())));
        const ACCT: i64 = 18447721;
        const CONTRACT: &str = "CON.F.US.ENQ.H27";

        // ── Scenario A: entry persists state; exit clears it ──
        let venue = start_stateful_venue();
        let (store, path) = temp_store("enter-exit");
        store.init();
        let state = Arc::new(RwLock::new(AppState::default()));
        let (fill_tx, mut fill_rx) = mpsc::channel::<FillEvent>(64);
        let mut active: Option<Uuid> = None;
        let mut confirms = 0u32;
        let mut eh = false;
        let mut xh = false;

        handle_command(
            &http, &token, ACCT, CONTRACT,
            TradeCommand::Enter {
                dir: Direction::Long,
                sl_price: 26950.00,
                tp_price: 27030.00,
                entry_price: 27000.00,
                entry_vwap: 26980.00,
                tp_buffer_ticks: 120.0,
                bar_idx: 42,
                atr: 10.0,
            },
            &fill_tx, &state, &store, &mut active, &mut confirms, &mut eh, &mut xh,
        )
        .await;

        let mut entered_uuid = None;
        while let Ok(ev) = fill_rx.try_recv() {
            if let FillEvent::Entered { pos_uuid, fill_price, sl, tp, .. } = ev {
                assert_eq!(fill_price, 27000.00);
                assert_eq!(sl, 26950.00);
                assert_eq!(tp, 27030.00);
                entered_uuid = Some(pos_uuid);
            }
        }
        let entered_uuid = entered_uuid.expect("entry must fill on the mock venue");
        assert_eq!(active, Some(entered_uuid));
        let rec = store.current().expect("entry must persist position state");
        assert_eq!(rec.pos_uuid, entered_uuid);
        assert_eq!(rec.dir, Direction::Long);
        assert_eq!(rec.entry_price, 27000.00);
        assert_eq!(rec.sl, 26950.00);
        assert_eq!(rec.tp, 27030.00);
        assert_eq!(rec.entry_order_id, Some(111));
        assert_eq!(rec.sl_order_id, Some(222));
        assert_eq!(rec.tp_order_id, Some(333));
        assert!(path.exists(), "state file must exist while the position is open");

        handle_command(
            &http, &token, ACCT, CONTRACT,
            TradeCommand::Exit {
                pos_uuid: entered_uuid,
                reason: "TARGET".to_string(),
                price: 27030.00,
                bar_idx: 50,
            },
            &fill_tx, &state, &store, &mut active, &mut confirms, &mut eh, &mut xh,
        )
        .await;
        let mut closed = false;
        while let Ok(ev) = fill_rx.try_recv() {
            if matches!(ev, FillEvent::Closed { .. }) {
                closed = true;
            }
        }
        assert!(closed, "exit must close on the mock venue");
        assert_eq!(store.current(), None, "exit must clear persisted state");
        assert!(!path.exists(), "state file must be removed on exit");
        let mut cancelled = venue.cancelled.lock().unwrap().clone();
        cancelled.sort_unstable();
        assert_eq!(cancelled, vec![222, 333], "exit cancels both bracket legs");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());

        // ── Scenario B: restart adopts the persisted position ──
        let venue_b = start_stateful_venue();
        *venue_b.position.lock().unwrap() = Some(json!({
            "contractId": CONTRACT, "size": 1, "averagePrice": 26468.75, "type": 2
        }));
        *venue_b.orders.lock().unwrap() = vec![
            json!({ "id": 3885418941i64, "contractId": CONTRACT, "type": 4, "side": 0, "status": 1, "stopPrice": 26727.25 }),
            json!({ "id": 3885418955i64, "contractId": CONTRACT, "type": 1, "side": 0, "status": 1, "limitPrice": 26322.00 }),
        ];
        let (store_b, path_b) = temp_store("adopt");
        let rec_b = dec14_record();
        store_b.save(&rec_b).unwrap();
        // Fresh process: bot flat, nothing tracked, store loaded from disk.
        let store_b2 = PositionStore::new(path_b.clone());
        store_b2.init();
        let state_b = Arc::new(RwLock::new(AppState::default()));
        let (tx_b, mut rx_b) = mpsc::channel::<FillEvent>(64);
        let mut active_b: Option<Uuid> = None;
        let mut confirms_b = 0u32;
        let mut rebase_b = std::time::Instant::now();
        let mut pnl_b: Option<f64> = None;
        let mut eh_b = false;
        let mut held_b = false;
        for _ in 0..3 {
            sync_from_server(
                &http, &token, ACCT, CONTRACT, &tx_b, &state_b, &store_b2,
                &mut active_b, &mut confirms_b, &mut rebase_b, &mut pnl_b,
                &mut eh_b, &mut held_b,
            )
            .await;
        }
        let mut adopted = None;
        while let Ok(ev) = rx_b.try_recv() {
            if let FillEvent::Adopted {
                pos_uuid, fill_price, dir, sl, tp, contracts_remaining, created_at_secs, ..
            } = ev
            {
                adopted = Some((pos_uuid, fill_price, dir, sl, tp, contracts_remaining, created_at_secs));
            }
        }
        let (uuid_b, fill_b, dir_b, sl_b, tp_b, rem_b, ts_b) =
            adopted.expect("matching persisted position must be adopted");
        assert_eq!(uuid_b, rec_b.pos_uuid);
        assert_eq!(fill_b, 26468.75);
        assert_eq!(dir_b, Direction::Short);
        assert_eq!(sl_b, 26727.25);
        assert_eq!(tp_b, 26322.00);
        assert_eq!(rem_b, 1);
        assert_eq!(ts_b, 1797274200);
        assert_eq!(active_b, Some(rec_b.pos_uuid));
        assert!(!eh_b && !held_b, "adoption must not halt or hold");
        assert!(
            venue_b.placed.lock().unwrap().is_empty(),
            "adoption must place NO orders"
        );
        assert!(
            venue_b.cancelled.lock().unwrap().is_empty(),
            "adoption must cancel NO orders — the brackets stay working"
        );
        assert_eq!(store_b2.current(), Some(rec_b), "record survives adoption");
        let _ = std::fs::remove_dir_all(path_b.parent().unwrap());

        // ── Scenario C: foreign position, no state file → hold ──
        let venue_c = start_stateful_venue();
        *venue_c.position.lock().unwrap() = Some(json!({
            "contractId": CONTRACT, "size": 1, "averagePrice": 26500.00, "type": 1
        }));
        let (store_c, path_c) = temp_store("hold-foreign");
        store_c.init();
        let state_c = Arc::new(RwLock::new(AppState::default()));
        let (tx_c, mut rx_c) = mpsc::channel::<FillEvent>(64);
        let mut active_c: Option<Uuid> = None;
        let mut confirms_c = 0u32;
        let mut rebase_c = std::time::Instant::now();
        let mut pnl_c: Option<f64> = None;
        let mut eh_c = false;
        let mut held_c = false;
        // A 4th sync proves the hold latches and stays silent.
        for _ in 0..4 {
            sync_from_server(
                &http, &token, ACCT, CONTRACT, &tx_c, &state_c, &store_c,
                &mut active_c, &mut confirms_c, &mut rebase_c, &mut pnl_c,
                &mut eh_c, &mut held_c,
            )
            .await;
        }
        let mut adopted_c = false;
        while let Ok(ev) = rx_c.try_recv() {
            if matches!(ev, FillEvent::Adopted { .. }) {
                adopted_c = true;
            }
        }
        assert!(!adopted_c, "foreign position must not be adopted");
        assert!(eh_c, "hold must halt entries");
        assert!(held_c, "hold must latch");
        assert_eq!(active_c, None);
        assert!(
            venue_c.placed.lock().unwrap().is_empty(),
            "hold must place NO orders — the position is never closed"
        );
        assert!(
            venue_c.cancelled.lock().unwrap().is_empty(),
            "hold must cancel NO orders — its brackets stay untouched"
        );
        let _ = std::fs::remove_dir_all(path_c.parent().unwrap());

        // ── Scenario D: persisted state does not match → hold ──
        let venue_d = start_stateful_venue();
        *venue_d.position.lock().unwrap() = Some(json!({
            "contractId": CONTRACT, "size": 1, "averagePrice": 26510.00, "type": 2
        }));
        let (store_d, path_d) = temp_store("hold-mismatch");
        store_d.save(&dec14_record()).unwrap();
        let state_d = Arc::new(RwLock::new(AppState::default()));
        let (tx_d, mut rx_d) = mpsc::channel::<FillEvent>(64);
        let mut active_d: Option<Uuid> = None;
        let mut confirms_d = 0u32;
        let mut rebase_d = std::time::Instant::now();
        let mut pnl_d: Option<f64> = None;
        let mut eh_d = false;
        let mut held_d = false;
        for _ in 0..3 {
            sync_from_server(
                &http, &token, ACCT, CONTRACT, &tx_d, &state_d, &store_d,
                &mut active_d, &mut confirms_d, &mut rebase_d, &mut pnl_d,
                &mut eh_d, &mut held_d,
            )
            .await;
        }
        let mut adopted_d = false;
        while let Ok(ev) = rx_d.try_recv() {
            if matches!(ev, FillEvent::Adopted { .. }) {
                adopted_d = true;
            }
        }
        assert!(!adopted_d, "mismatched position must not be adopted");
        assert!(eh_d && held_d, "mismatch must hold and halt entries");
        assert!(
            venue_d.placed.lock().unwrap().is_empty()
                && venue_d.cancelled.lock().unwrap().is_empty(),
            "hold must not touch the position or its orders"
        );
        let _ = std::fs::remove_dir_all(path_d.parent().unwrap());
    }

    // ── Protective-modify fix (Dec 24, 2026) ─────────────────────────
    // The Dec 22/23, 2026 failure: breakeven stop modifies rejected by
    // the venue (market already through the BE level) were swallowed as
    // Ok(false) at debug level, and both trades rode the 50-pt server
    // stop to ~-$1,000 exits. The decision function is the heart of the
    // fix; the mock-venue test below drives the full handler.

    #[test]
    fn protective_decision_landed_wins_over_market() {
        // A verified landing is final even if the market has since run
        // through the level — the server stop is live and will do the
        // exiting itself. The live-stop state is irrelevant once the
        // intended stop verifies as landed (pass the worst case: an
        // unknown live stop).
        assert_eq!(
            protective_decision(Direction::Short, 27849.50, 27849.25, true, LiveStopState::Unknown, Some(27861.00)),
            ProtectiveDecision::Landed
        );
        assert_eq!(
            protective_decision(Direction::Long, 7000.00, 7000.25, true, LiveStopState::Absent, None),
            ProtectiveDecision::Landed
        );
    }

    #[test]
    fn protective_decision_market_through_exits() {
        // Dec 22, 2026 shape: short @ 27649.25, BE stop 27649.00,
        // modify rejected, live stop verified still the original
        // 27699.25 bracket, market back up at 27653.50 (the entry bar
        // had already closed adverse) → the exit is due.
        assert_eq!(
            protective_decision(Direction::Short, 27649.25, 27649.00, false, LiveStopState::At(27699.25), Some(27653.50)),
            ProtectiveDecision::MarketExit
        );
        // Dec 23, 2026 shape: short @ 27849.50, BE stop 27849.25,
        // live stop verified still 27899.25, market at 27861.00 when
        // the modify path ran → due.
        assert_eq!(
            protective_decision(Direction::Short, 27849.50, 27849.25, false, LiveStopState::At(27899.25), Some(27861.00)),
            ProtectiveDecision::MarketExit
        );
        // Dec 24, 2026 trade-3 shape: short @ 28255.75, BE stop
        // 28255.50 never landed, live stop verified still the
        // original 28305.75 bracket, market 28256.62 through the
        // intended stop → due.
        assert_eq!(
            protective_decision(Direction::Short, 28255.75, 28255.50, false, LiveStopState::At(28305.75), Some(28256.62)),
            ProtectiveDecision::MarketExit
        );
        // Verified ABSENT live stop (lookup succeeded, no working
        // stop exists) + market through → the position is completely
        // unprotected; the exit is due.
        assert_eq!(
            protective_decision(Direction::Short, 28255.75, 28255.50, false, LiveStopState::Absent, Some(28256.62)),
            ProtectiveDecision::MarketExit
        );
        // Long mirror, and the at-the-level print counts as through
        // (a landed stop fills when price trades at it). Live stop is
        // the long's original bracket, 50 pts below entry.
        assert_eq!(
            protective_decision(Direction::Long, 7000.00, 7000.25, false, LiveStopState::At(6950.00), Some(7000.00)),
            ProtectiveDecision::MarketExit
        );
        assert_eq!(
            protective_decision(Direction::Long, 7000.00, 7000.25, false, LiveStopState::At(6950.00), Some(7000.25)),
            ProtectiveDecision::MarketExit
        );
        assert_eq!(
            protective_decision(Direction::Short, 7000.00, 7000.75, false, LiveStopState::At(7050.00), Some(7000.75)),
            ProtectiveDecision::MarketExit
        );
    }

    #[test]
    fn protective_decision_not_through_retries() {
        // Short still in favor (market below the BE stop): the modify
        // failure is transient — retry, never exit a healthy trade,
        // whatever the live stop state.
        assert_eq!(
            protective_decision(Direction::Short, 27849.50, 27849.25, false, LiveStopState::At(27899.25), Some(27847.00)),
            ProtectiveDecision::Retry
        );
        // Long still in favor (market above the BE stop).
        assert_eq!(
            protective_decision(Direction::Long, 7000.00, 7000.25, false, LiveStopState::At(6950.00), Some(7001.50)),
            ProtectiveDecision::Retry
        );
        // No trustworthy quote → Retry, never a blind exit.
        assert_eq!(
            protective_decision(Direction::Short, 27849.50, 27849.25, false, LiveStopState::Unknown, None),
            ProtectiveDecision::Retry
        );
        assert_eq!(
            protective_decision(Direction::Long, 7000.00, 7000.25, false, LiveStopState::Absent, None),
            ProtectiveDecision::Retry
        );
    }

    // ── Protective-modify REFINEMENT (Dec 24, 2026) ────────────────
    // The fix's market-exit branch originally fired on "modify
    // rejected + market through the INTENDED stop" alone. Dec 24
    // trade 2 proved the cost: its trailing modify was rejected with
    // a previously landed trailed stop (+1.00 locked) live and
    // working, and the fix exited in front of it. The refinement
    // reads the VERIFIED LIVE STOP before deciding.

    #[test]
    fn protective_decision_live_stop_protective_retries() {
        // (a) Dec 24, 2026 trade 2, exact: short @ 28253.25, trailing
        // modify to 28251.50 rejected, market 28251.75 through the
        // intended stop — but the verified live stop is the landed
        // trail at 28252.25 (+1.00 locked, better than the 28253.00
        // breakeven level) → NO exit; retry only.
        assert_eq!(
            protective_decision(Direction::Short, 28253.25, 28251.50, false, LiveStopState::At(28252.25), Some(28251.75)),
            ProtectiveDecision::RetryProtective
        );
        // (e) Long mirror of (a): long @ 28253.25, live trailed stop
        // 28254.25 (+1.00 locked, better than the 28253.50 breakeven
        // level), intended trail 28255.00 rejected, market 28254.75
        // through it → NO exit.
        assert_eq!(
            protective_decision(Direction::Long, 28253.25, 28255.00, false, LiveStopState::At(28254.25), Some(28254.75)),
            ProtectiveDecision::RetryProtective
        );
        // A live stop exactly AT the breakeven level qualifies as
        // protective ("at or better than breakeven").
        assert_eq!(
            protective_decision(Direction::Short, 28253.25, 28251.50, false, LiveStopState::At(28253.00), Some(28251.75)),
            ProtectiveDecision::RetryProtective
        );
        assert_eq!(
            protective_decision(Direction::Long, 28253.25, 28255.00, false, LiveStopState::At(28253.50), Some(28254.75)),
            ProtectiveDecision::RetryProtective
        );
        // Boundary: a live stop sitting exactly at the BE level is
        // protective. (In the live flow that state normally verifies
        // as Landed before this branch is reached; if it ever
        // arrived here as not-landed, protective is the safe answer —
        // the server stop at breakeven does the exiting itself.)
        assert_eq!(
            protective_decision(Direction::Short, 27849.50, 27849.25, false, LiveStopState::At(27849.25), Some(27861.00)),
            ProtectiveDecision::RetryProtective
        );
    }

    #[test]
    fn protective_decision_live_stop_one_tick_short_of_breakeven_exits() {
        // One tick WORSE than breakeven is not protective: a short
        // whose live stop sits at entry (28253.25) when breakeven is
        // 28253.00 has not locked breakeven — with the market through
        // the intended stop, the exit is still due.
        assert_eq!(
            protective_decision(Direction::Short, 28253.25, 28251.50, false, LiveStopState::At(28253.25), Some(28251.75)),
            ProtectiveDecision::MarketExit
        );
        // Long mirror: live stop at entry (28253.25) vs breakeven
        // 28253.50.
        assert_eq!(
            protective_decision(Direction::Long, 28253.25, 28255.00, false, LiveStopState::At(28253.25), Some(28254.75)),
            ProtectiveDecision::MarketExit
        );
    }

    #[test]
    fn protective_decision_live_stop_unknown_never_exits() {
        // (d) The verification lookup itself failed: even with the
        // market deep through the intended stop (the exact Dec 22/23
        // through-prices), an UNKNOWN live stop decides Retry — never
        // a blind exit. A later verified attempt decides for real.
        assert_eq!(
            protective_decision(Direction::Short, 27649.25, 27649.00, false, LiveStopState::Unknown, Some(27653.50)),
            ProtectiveDecision::Retry
        );
        assert_eq!(
            protective_decision(Direction::Short, 27849.50, 27849.25, false, LiveStopState::Unknown, Some(27861.00)),
            ProtectiveDecision::Retry
        );
        assert_eq!(
            protective_decision(Direction::Long, 7000.00, 7000.25, false, LiveStopState::Unknown, Some(6999.00)),
            ProtectiveDecision::Retry
        );
    }

    #[test]
    fn live_stop_state_from_report_distinguishes_absent_from_unknown() {
        // The refinement's branch 2 vs branch 3 hinge on this split:
        // a successful lookup that finds no stop is ABSENT (can
        // ground an exit); a failed lookup is UNKNOWN (cannot).
        let absent = StopModifyReport {
            outcome: crate::api::orders::ModifyOutcome::NoMatchingOrder,
            live_stop: None,
            live_stop_known: true,
            verified: false,
        };
        assert_eq!(LiveStopState::from_report(&absent), LiveStopState::Absent);
        let unknown = StopModifyReport {
            outcome: crate::api::orders::ModifyOutcome::NoMatchingOrder,
            live_stop: None,
            live_stop_known: false,
            verified: false,
        };
        assert_eq!(LiveStopState::from_report(&unknown), LiveStopState::Unknown);
        let at = StopModifyReport {
            outcome: crate::api::orders::ModifyOutcome::Rejected("x".to_string()),
            live_stop: Some(28252.25),
            live_stop_known: true,
            verified: false,
        };
        assert_eq!(LiveStopState::from_report(&at), LiveStopState::At(28252.25));
    }

    /// Drive the ModifyStop handler against the stateful mock venue in
    /// the shapes that matter (Dec 24, 2026 fix + refinement):
    /// A) BE modify rejected + market through + live stop still the
    ///    wide bracket → market exit, BE_MODIFY_REJECTED_MARKET_EXIT.
    /// B) Modify rejected + market NOT through → bounded retries, the
    ///    position is left completely alone.
    /// C) Modify accepted → verified landed → StopModified, no exit.
    /// D) Trailing modify rejected + market through + live stop still
    ///    the wide bracket → market exit,
    ///    TRAIL_MODIFY_REJECTED_MARKET_EXIT.
    /// E) REFINEMENT: trailing modify rejected + market through, but
    ///    the verified live stop is a landed trail at +1.00 locked
    ///    (Dec 24 trade 2) → NO exit, no orders, position untouched.
    /// F) REFINEMENT: the verification lookup itself fails (garbled
    ///    order search) → live stop UNKNOWN → bounded retries, NO
    ///    exit, even with the market through the intended stop.
    #[tokio::test]
    #[ignore = "live-path test: set DRY_RUN=false in src/config.rs (when binding your own account) and run with --ignored"]
    async fn protective_modify_fix_mock_venue() {
        let _env_guard = MOCK_ENV_LOCK.lock().unwrap();
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let token = Arc::new(RwLock::new(crate::api::auth::TokenHandle::new("mock".to_string())));
        const ACCT: i64 = 18447721;
        const CONTRACT: &str = "CON.F.US.ENQ.H27";

        // Shared setup: an open short @ `entry` with its server stop
        // `stop` and TP `tp` working on the venue, mirrored in the
        // strategy snapshot and the persisted record. A–D/F use the
        // Dec 23, 2026 trade (27849.50 / 27899.25 / 27804.50); E uses
        // Dec 24 trade 2's trailed state (28253.25 / 28252.25 /
        // 28225.00).
        async fn setup_short(
            tag: &str,
            entry: f64,
            stop: f64,
            tp: f64,
            last: f64,
        ) -> (
            Arc<StatefulVenue>,
            Arc<RwLock<AppState>>,
            PositionStore,
            std::path::PathBuf,
            Uuid,
        ) {
            const C: &str = "CON.F.US.ENQ.H27";
            let venue = start_stateful_venue();
            *venue.position.lock().unwrap() = Some(json!({
                "contractId": C, "size": 1, "averagePrice": entry, "type": 2
            }));
            *venue.orders.lock().unwrap() = vec![
                json!({ "id": 222, "contractId": C, "type": 4, "side": 0, "status": 1, "stopPrice": stop }),
                json!({ "id": 333, "contractId": C, "type": 1, "side": 0, "status": 1, "limitPrice": tp }),
            ];
            let uuid = Uuid::new_v4();
            let (store, path) = temp_store(tag);
            let mut rec = dec14_record();
            rec.pos_uuid = uuid;
            rec.account_id = 18447721;
            rec.contract_id = C.to_string();
            rec.dir = Direction::Short;
            rec.entry_price = entry;
            rec.sl = stop;
            rec.tp = tp;
            rec.sl_order_id = Some(222);
            rec.tp_order_id = Some(333);
            store.save(&rec).unwrap();
            let state = Arc::new(RwLock::new(AppState::default()));
            {
                let mut st = state.write().await;
                st.bot.pos = Some(crate::types::PositionSnapshot {
                    uuid,
                    dir: "SHORT".to_string(),
                    ep: entry,
                    sl: stop,
                    tp: tp,
                    contracts_remaining: 1,
                    bar_idx: 100,
                });
                st.live.last = last;
                st.live.bid = last - 0.25;
                st.live.ask = last + 0.25;
                st.last_feed_secs = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
            }
            (venue, state, store, path, uuid)
        }

        // ── A: BE rejected, market through → market exit ──
        {
            let (venue, state, store, path, uuid) = setup_short("be-exit", 27849.50, 27899.25, 27804.50, 27861.00).await;
            *venue.reject_modify.lock().unwrap() = true;
            let (fill_tx, mut fill_rx) = mpsc::channel::<FillEvent>(64);
            let mut active = Some(uuid);
            let mut confirms = 0u32;
            let mut eh = false;
            let mut xh = false;
            handle_command(
                &http, &token, ACCT, CONTRACT,
                TradeCommand::ModifyStop {
                    pos_uuid: uuid,
                    new_stop: 27849.25,
                    purpose: StopModifyPurpose::Breakeven,
                },
                &fill_tx, &state, &store, &mut active, &mut confirms, &mut eh, &mut xh,
            )
            .await;
            let mut closed_reason = None;
            while let Ok(ev) = fill_rx.try_recv() {
                if let FillEvent::Closed { reason, .. } = ev {
                    closed_reason = Some(reason);
                }
            }
            assert_eq!(
                closed_reason.as_deref(),
                Some("BE_MODIFY_REJECTED_MARKET_EXIT"),
                "rejected BE modify with the market through must exit at market under the distinct reason"
            );
            assert!(
                venue.position.lock().unwrap().is_none(),
                "the market exit must flatten the venue position"
            );
            assert!(
                venue.placed.lock().unwrap().iter().any(|o| {
                    o["customTag"].as_str().unwrap_or("").starts_with("B")
                        && o["side"].as_i64() == Some(0)
                }),
                "the exit must be a BUY market order closing the short"
            );
            assert_eq!(active, None, "the closed position must be untracked");
            assert_eq!(store.current(), None, "the close must clear persisted state");
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }

        // ── B: modify rejected, market NOT through → retries, no exit ──
        {
            let (venue, state, store, path, uuid) = setup_short("be-retry", 27849.50, 27899.25, 27804.50, 27847.00).await;
            *venue.reject_modify.lock().unwrap() = true;
            let (fill_tx, mut fill_rx) = mpsc::channel::<FillEvent>(64);
            let mut active = Some(uuid);
            let mut confirms = 0u32;
            let mut eh = false;
            let mut xh = false;
            handle_command(
                &http, &token, ACCT, CONTRACT,
                TradeCommand::ModifyStop {
                    pos_uuid: uuid,
                    new_stop: 27849.25,
                    purpose: StopModifyPurpose::Breakeven,
                },
                &fill_tx, &state, &store, &mut active, &mut confirms, &mut eh, &mut xh,
            )
            .await;
            let mut any_event = false;
            while let Ok(_ev) = fill_rx.try_recv() {
                any_event = true;
            }
            assert!(!any_event, "a retry outcome must not emit fill events");
            assert_eq!(
                *venue.modify_calls.lock().unwrap(),
                PROTECTIVE_MODIFY_ATTEMPTS as u32,
                "retries must be bounded at PROTECTIVE_MODIFY_ATTEMPTS"
            );
            assert!(
                venue.placed.lock().unwrap().is_empty(),
                "no order may be placed while the market is not through the intended stop"
            );
            assert!(
                venue.position.lock().unwrap().is_some(),
                "the position must be left open"
            );
            assert_eq!(active, Some(uuid));
            assert!(store.current().is_some(), "persisted state must survive a retry outcome");
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }

        // ── C: modify accepted → verified landed → StopModified ──
        {
            let (venue, state, store, path, uuid) = setup_short("be-landed", 27849.50, 27899.25, 27804.50, 27861.00).await;
            let (fill_tx, mut fill_rx) = mpsc::channel::<FillEvent>(64);
            let mut active = Some(uuid);
            let mut confirms = 0u32;
            let mut eh = false;
            let mut xh = false;
            handle_command(
                &http, &token, ACCT, CONTRACT,
                TradeCommand::ModifyStop {
                    pos_uuid: uuid,
                    new_stop: 27849.25,
                    purpose: StopModifyPurpose::Breakeven,
                },
                &fill_tx, &state, &store, &mut active, &mut confirms, &mut eh, &mut xh,
            )
            .await;
            let mut stopped = None;
            while let Ok(ev) = fill_rx.try_recv() {
                if let FillEvent::StopModified { new_stop, .. } = ev {
                    stopped = Some(new_stop);
                }
            }
            assert_eq!(stopped, Some(27849.25), "a landed modify must report StopModified");
            assert_eq!(*venue.modify_calls.lock().unwrap(), 1);
            assert!(
                venue.placed.lock().unwrap().is_empty(),
                "a landed modify must never exit — even with the market through the level, the live server stop does the exiting"
            );
            assert!(venue.position.lock().unwrap().is_some());
            assert_eq!(
                store.current().map(|r| r.sl),
                Some(27849.25),
                "a landed modify must update the persisted stop"
            );
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }

        // ── D: trailing rejected, market through → market exit ──
        {
            let (venue, state, store, path, uuid) = setup_short("trail-exit", 27849.50, 27899.25, 27804.50, 27855.00).await;
            *venue.reject_modify.lock().unwrap() = true;
            let (fill_tx, mut fill_rx) = mpsc::channel::<FillEvent>(64);
            let mut active = Some(uuid);
            let mut confirms = 0u32;
            let mut eh = false;
            let mut xh = false;
            handle_command(
                &http, &token, ACCT, CONTRACT,
                TradeCommand::ModifyStop {
                    pos_uuid: uuid,
                    new_stop: 27847.25,
                    purpose: StopModifyPurpose::Trailing,
                },
                &fill_tx, &state, &store, &mut active, &mut confirms, &mut eh, &mut xh,
            )
            .await;
            let mut closed_reason = None;
            while let Ok(ev) = fill_rx.try_recv() {
                if let FillEvent::Closed { reason, .. } = ev {
                    closed_reason = Some(reason);
                }
            }
            assert_eq!(
                closed_reason.as_deref(),
                Some("TRAIL_MODIFY_REJECTED_MARKET_EXIT"),
                "a rejected trailing modify with the market through the trailed stop must exit at market"
            );
            assert!(venue.position.lock().unwrap().is_none());
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }

        // ── E: REFINEMENT — trailing modify rejected, market through,
        // but the live stop is a landed trail at +1.00 locked (Dec 24,
        // 2026 trade 2, exact numbers) → NO exit ──
        {
            // Short @ 28253.25; the venue's working stop is the
            // previously landed trail at 28252.25 (breakeven level is
            // 28253.00, so the live stop is already protective). The
            // next trail step, to 28251.50, is rejected and the market
            // (28251.75) is already through THAT level — the pre-
            // refinement fix exited here at +$30; the refinement must
            // leave the trade to its working stop.
            let (venue, state, store, path, uuid) =
                setup_short("trail-protective", 28253.25, 28252.25, 28225.00, 28251.75).await;
            *venue.reject_modify.lock().unwrap() = true;
            let (fill_tx, mut fill_rx) = mpsc::channel::<FillEvent>(64);
            let mut active = Some(uuid);
            let mut confirms = 0u32;
            let mut eh = false;
            let mut xh = false;
            handle_command(
                &http, &token, ACCT, CONTRACT,
                TradeCommand::ModifyStop {
                    pos_uuid: uuid,
                    new_stop: 28251.50,
                    purpose: StopModifyPurpose::Trailing,
                },
                &fill_tx, &state, &store, &mut active, &mut confirms, &mut eh, &mut xh,
            )
            .await;
            let mut any_event = false;
            while let Ok(_ev) = fill_rx.try_recv() {
                any_event = true;
            }
            assert!(
                !any_event,
                "a protective live stop must produce no fill events — above all no market exit"
            );
            assert_eq!(
                *venue.modify_calls.lock().unwrap(),
                PROTECTIVE_MODIFY_ATTEMPTS as u32,
                "the rejected modify still retries, bounded"
            );
            assert!(
                venue.placed.lock().unwrap().is_empty(),
                "no order may be placed when the live stop is already protective"
            );
            assert!(
                venue.position.lock().unwrap().is_some(),
                "the position must be left open under its working trailed stop"
            );
            assert_eq!(active, Some(uuid));
            assert_eq!(
                store.current().map(|r| r.sl),
                Some(28252.25),
                "persisted state must keep the landed trail, untouched"
            );
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }

        // ── F: REFINEMENT — verification lookup fails (garbled order
        // search) → live stop UNKNOWN → retries, NO exit, even with
        // the market through the intended stop (Dec 23 numbers) ──
        {
            let (venue, state, store, path, uuid) =
                setup_short("be-unknown", 27849.50, 27899.25, 27804.50, 27861.00).await;
            *venue.garble_order_search.lock().unwrap() = true;
            let (fill_tx, mut fill_rx) = mpsc::channel::<FillEvent>(64);
            let mut active = Some(uuid);
            let mut confirms = 0u32;
            let mut eh = false;
            let mut xh = false;
            handle_command(
                &http, &token, ACCT, CONTRACT,
                TradeCommand::ModifyStop {
                    pos_uuid: uuid,
                    new_stop: 27849.25,
                    purpose: StopModifyPurpose::Breakeven,
                },
                &fill_tx, &state, &store, &mut active, &mut confirms, &mut eh, &mut xh,
            )
            .await;
            let mut any_event = false;
            while let Ok(_ev) = fill_rx.try_recv() {
                any_event = true;
            }
            assert!(
                !any_event,
                "an unknown live stop must never produce an exit (or any fill event)"
            );
            assert_eq!(
                *venue.modify_calls.lock().unwrap(),
                0,
                "update_stop fails at its first order lookup, so no modify is ever attempted"
            );
            assert!(
                venue.placed.lock().unwrap().is_empty(),
                "no order may be placed while the live stop is unknown"
            );
            assert!(venue.position.lock().unwrap().is_some(), "the position must be left open");
            assert_eq!(active, Some(uuid));
            assert!(store.current().is_some(), "persisted state must survive an unknown-stop outcome");
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }
    }
}
