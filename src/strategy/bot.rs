use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, mpsc};
use crate::config::*;
use crate::types::*;

pub struct BotState {
    pub pos: Option<Position>,
    pub daily_pnl: f64,
    pub total_pnl: f64,
    pub trade_history: Vec<TradeRecord>,
    pub pnl_history: VecDeque<(std::time::Instant, f64)>,
    pub equity_history: VecDeque<(std::time::Instant, f64)>,
    pub peak_pnl: f64,
    pub max_dd: f64,
    pub peak_eod_balance: f64,
    pub trades_today: u32,
    pub lockdown_until: Option<std::time::Instant>,
    pub last_exit_bar: i64,
    pub cooldown_long_until: i64,
    pub cooldown_short_until: i64,
    pub entry_pending: bool,
    pub gutter_win: bool,
    pub gutter_loss: bool,
    pub account_name: Option<String>,
    #[allow(dead_code)] pub account_id: Option<i64>,
    #[allow(dead_code)] pub contract_id: Option<String>,
    pub open_pnl: f64,
    pub instrument: InstrumentCfg,
    pub strategy: LiveStrategy,
    // vwap_reclaim state
    pub prev_above_vwap: bool,
    // first_pullback state
    pub prev_z: f64,
    pub prev_close: f64,
    // execution quality
    pub entry_signal_price: f64,   // price at which signal fired (for slippage calc)
    pub slippage_ticks: Vec<f64>,  // rolling last-20 trades; positive = filled better than signal
    pub last_bar_idx: i64,         // most recent bar seen (for cooldown display)
}

impl BotState {
    pub fn new(strategy: LiveStrategy, instrument: InstrumentCfg, seed_pnl: f64, seed_trades: u32, account_name: String, account_id: i64, contract_id: String) -> Self {
        Self {
            pos: None,
            daily_pnl: seed_pnl, total_pnl: seed_pnl,
            trade_history: vec![],
            pnl_history: VecDeque::new(),
            equity_history: VecDeque::new(),
            peak_pnl: seed_pnl, max_dd: 0.0,
            peak_eod_balance: ACCOUNT_START_BALANCE,
            trades_today: seed_trades,
            lockdown_until: None,
            last_exit_bar: -999,
            cooldown_long_until: -999,
            cooldown_short_until: -999,
            entry_pending: false,
            gutter_win: true, gutter_loss: true,
            account_name: Some(account_name), account_id: Some(account_id), contract_id: Some(contract_id),
            open_pnl: 0.0,
            instrument,
            strategy,
            prev_above_vwap: false,
            prev_z: 0.0,
            prev_close: 0.0,
            entry_signal_price: 0.0,
            slippage_ticks: Vec::new(),
            last_bar_idx: 0,
        }
    }

    pub fn account_balance(&self) -> f64 { ACCOUNT_START_BALANCE + self.total_pnl }
    pub fn account_balance_with_open(&self) -> f64 { self.account_balance() + self.open_pnl }
    pub fn mll_floor(&self) -> f64 { self.peak_eod_balance - TRAILING_MLL_DISTANCE }
    pub fn mll_remaining(&self) -> f64 { self.account_balance_with_open() - self.mll_floor() }

    pub fn snapshot(&self, price: f64) -> BotSnapshot {
        let open_pnl = if let Some(ref pos) = self.pos {
            let ticks = match pos.dir {
                Direction::Long => (price - pos.ep) / self.instrument.tick_size,
                Direction::Short => (pos.ep - price) / self.instrument.tick_size,
            };
            ticks * self.instrument.tick_value * pos.contracts_remaining as f64
        } else { 0.0 };

        let (hourly_pnl, _) = self.hourly_stats();
        let is_locked_down = self.lockdown_until
            .map(|u| u > std::time::Instant::now())
            .unwrap_or(false);

        let bot_state = if is_locked_down {
            "HALTED".to_string()
        } else if self.entry_pending {
            "ENTERING".to_string()
        } else if let Some(ref pos) = self.pos {
            let trailing = match pos.dir {
                Direction::Long  => pos.sl > pos.ep,
                Direction::Short => pos.sl < pos.ep,
            };
            if trailing { format!("TRAILING_{}", pos.dir.as_str()) }
            else        { format!("MANAGING_{}", pos.dir.as_str()) }
        } else if self.cooldown_long_until >= self.last_bar_idx
               || self.cooldown_short_until >= self.last_bar_idx
        {
            "COOLDOWN".to_string()
        } else {
            "HUNTING".to_string()
        };

        let avg_slippage_ticks = if self.slippage_ticks.is_empty() { 0.0 }
            else { self.slippage_ticks.iter().sum::<f64>() / self.slippage_ticks.len() as f64 };

        let pos_age_secs = self.pos.as_ref().map(|pos| {
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
            now.saturating_sub(pos.created_at_secs)
        }).unwrap_or(0);

        BotSnapshot {
            account_name: self.account_name.clone(),
            total_pnl: self.total_pnl,
            daily_pnl: self.daily_pnl,
            open_pnl,
            max_dd: self.max_dd,
            trades_today: self.trades_today,
            pos: self.pos.as_ref().map(|p| PositionSnapshot {
                uuid: p.uuid,
                dir: p.dir.as_str().to_string(),
                ep: p.ep, sl: p.sl, tp: p.tp,
                contracts_remaining: p.contracts_remaining,
                bar_idx: p.bar_idx,
            }),
            trade_history: self.trade_history.iter().rev().take(50).cloned().collect(),
            active_orders: vec![],
            account_balance: self.account_balance_with_open(),
            mll_floor: self.mll_floor(),
            mll_remaining: self.mll_remaining(),
            peak_eod_balance: self.peak_eod_balance,
            gutter_win: self.gutter_win,
            gutter_loss: self.gutter_loss,
            equity_curve: self.equity_history.iter()
                .map(|(t, v)| (t.elapsed().as_secs_f64(), *v))
                .collect(),
            z_history: vec![],
            delta_history: vec![],
            atr_sparkline: vec![],
            hourly_pnl,
            is_locked_down,
            strategy: self.strategy.name().to_string(),
            bot_state,
            avg_slippage_ticks,
            pos_age_secs,
        }
    }

    fn prune_history(&mut self) {
        let cutoff = std::time::Instant::now() - Duration::from_secs(7200);
        self.pnl_history.retain(|(t, _)| *t > cutoff);
        self.equity_history.retain(|(t, _)| *t > cutoff);
    }

    fn hourly_stats(&self) -> (f64, f64) {
        let now = std::time::Instant::now();
        let cutoff = now - Duration::from_secs(3600);
        let hourly_pnl: f64 = self.pnl_history.iter()
            .filter(|(t, _)| *t > cutoff).map(|(_, p)| p).sum();
        let h_eq: Vec<f64> = self.equity_history.iter()
            .filter(|(t, _)| *t > cutoff).map(|(_, e)| *e).collect();
        let h_dd = if h_eq.is_empty() { 0.0 } else {
            h_eq.iter().cloned().fold(f64::NEG_INFINITY, f64::max) - self.total_pnl
        };
        (hourly_pnl, h_dd)
    }

    fn check_lockdown(&mut self, hourly_pnl: f64, h_dd: f64) {
        let trigger = if HOURLY_GUARD_TYPE == "PL" { hourly_pnl } else { -h_dd };
        if trigger <= -MAX_HOURLY_LOSS {
            self.lockdown_until = Some(std::time::Instant::now() + Duration::from_secs(3600));
            tracing::warn!("LOCKDOWN: hourly guard hit — trading disabled for 60 mins");
        }
    }

    /// Max adverse / favorable excursion of the open position in
    /// points, including the given exit price (the exit fill itself can
    /// be the extreme print, e.g. a stop fill past the last tick).
    /// Returns (mae_points, mfe_points, mae_partial). Excursions are
    /// tracked tick-by-tick in `Position::wp` / `Position::bp` by
    /// handle_tick_event (Dec 24, 2026, at Steve's direction).
    fn excursion(&self, exit_price: f64) -> (f64, f64, bool) {
        let Some(ref pos) = self.pos else { return (0.0, 0.0, false) };
        let (mae, mfe) = match pos.dir {
            Direction::Long => (
                (pos.ep - pos.wp).max(pos.ep - exit_price).max(0.0),
                (pos.bp - pos.ep).max(exit_price - pos.ep).max(0.0),
            ),
            Direction::Short => (
                (pos.wp - pos.ep).max(exit_price - pos.ep).max(0.0),
                (pos.ep - pos.bp).max(pos.ep - exit_price).max(0.0),
            ),
        };
        (mae, mfe, pos.mae_partial)
    }

    pub fn book_close(&mut self, price: f64, reason: &str, bar_idx: i64, size: u32, dir: &str) {
        // Snap to the tick grid — real fills only occur at tick increments, so
        // P&L must land on whole-tick multiples (e.g. $12.50 for ES)
        let price = (price / self.instrument.tick_size).round() * self.instrument.tick_size;
        let normalized = normalize_exit_reason(reason);
        // Excursion of the trade being closed, measured before the
        // position is cleared (Dec 24, 2026).
        let (mae_points, mfe_points, mae_partial) = self.excursion(price);
        let mae_usd = mae_points / self.instrument.tick_size
            * self.instrument.tick_value * size as f64;
        let pos_ep = self.pos.as_ref().map(|p| p.ep).unwrap_or(price);
        let ticks = if dir == "LONG" { (price - pos_ep) / self.instrument.tick_size } else { (pos_ep - price) / self.instrument.tick_size };
        let gross_pnl = ticks * self.instrument.tick_value * size as f64;
        let net_pnl = gross_pnl - COMMISSION_RT * size as f64;

        // Direction cooldown
        if matches!(normalized.as_str(), "STOP LOSS" | "TRAIL STOP") {
            match dir {
                "LONG" => self.cooldown_long_until = bar_idx + DIR_COOLDOWN_BARS,
                _ => self.cooldown_short_until = bar_idx + DIR_COOLDOWN_BARS,
            }
        }

        self.total_pnl += gross_pnl;
        self.daily_pnl += gross_pnl;
        self.trade_history.push(TradeRecord {
            action: "EXIT".to_string(), dir: dir.to_string(),
            price, pnl: net_pnl, bar_idx, reason: normalized.clone(), size, sl: 0.0, tp: 0.0,
            mae_points, mae_usd, mfe_points, mae_partial,
        });

        let now = std::time::Instant::now();
        self.pnl_history.push_back((now, net_pnl));
        self.equity_history.push_back((now, self.total_pnl));
        self.prune_history();

        let (hourly_pnl, h_dd) = self.hourly_stats();
        self.check_lockdown(hourly_pnl, h_dd);
        self.last_exit_bar = bar_idx;
        self.pos = None;

        tracing::info!(
            "CLOSED {dir} @ {price:.2} ({normalized}) | Net: ${net_pnl:.2} | Total: ${:.2} | mae_points={mae_points:.2} mae_usd=${mae_usd:.2} mfe_points={mfe_points:.2}{}",
            self.total_pnl,
            if mae_partial { " mae_partial=1" } else { "" }
        );
    }

    /// Apply a broker-authoritative P&L rebase (FillEvent::Rebase).
    ///
    /// Dec 18, 2026 fix — hourly-guard phantom drawdown: the rebase used
    /// to overwrite total_pnl/daily_pnl but leave equity_history (and
    /// peak_pnl) on the old internal basis. The hourly guard measures
    /// drawdown as (max equity in the last hour) − total_pnl, so when a
    /// correction landed — e.g. a trade the bot had booked internally at
    /// +$802 that the broker settled at +$355 gross — the stale internal
    /// peak survived in the history and the correction itself read as a
    /// $200+ giveback, tripping the 60-minute lockdown on a winning
    /// session (Dec 18, 09:46 and ~11:20). Shifting every history point
    /// and the peak by the same delta as the total puts the whole curve
    /// on the broker basis: a pure bookkeeping correction then moves
    /// peak and current together (zero measured drawdown), while a
    /// genuine peak-to-trough move on broker-consistent numbers keeps
    /// its full size and still trips the guard exactly as before.
    pub fn apply_rebase(&mut self, pnl: f64, trades: u32) {
        let delta = pnl - self.total_pnl;
        if delta != 0.0 {
            for (_, v) in self.equity_history.iter_mut() {
                *v += delta;
            }
            self.peak_pnl += delta;
        }
        self.daily_pnl = pnl;
        self.total_pnl = pnl;
        self.trades_today = trades;
        if pnl > self.peak_pnl { self.peak_pnl = pnl; }
    }

    #[allow(dead_code)]
    pub fn reset_for_new_day(&mut self) {
        self.trades_today = 0;
        self.daily_pnl = 0.0;
        let balance = self.account_balance();
        if balance > self.peak_eod_balance {
            self.peak_eod_balance = balance;
        }
    }
}

// ── Main bot loop ──────────────────────────────────────────────────────────────

pub async fn run(
    mut bar_rx: broadcast::Receiver<BarEvent>,
    mut tick_rx: broadcast::Receiver<TickEvent>,
    cmd_tx: mpsc::Sender<TradeCommand>,
    mut fill_rx: mpsc::Receiver<FillEvent>,
    state: std::sync::Arc<tokio::sync::RwLock<AppState>>,
    strategy: LiveStrategy,
    instrument: InstrumentCfg,
    seed_pnl: f64,
    seed_trades: u32,
    account_name: String,
    account_id: i64,
    contract_id: String,
) {
    let mut bot = BotState::new(strategy, instrument, seed_pnl, seed_trades, account_name, account_id, contract_id);

    loop {
        tokio::select! {
            Ok(bar) = bar_rx.recv() => {
                // Process any pending fills first
                while let Ok(fill) = fill_rx.try_recv() {
                    handle_fill(&mut bot, fill).await;
                }
                handle_bar_event(&mut bot, bar, &cmd_tx, &state).await;
                // Publish snapshot
                let price = state.read().await.live.last;
                let snap = bot.snapshot(price);
                state.write().await.bot = snap;
            }
            Ok(tick) = tick_rx.recv() => {
                // Process any pending fills first
                while let Ok(fill) = fill_rx.try_recv() {
                    handle_fill(&mut bot, fill).await;
                }
                handle_tick_event(&mut bot, tick, &cmd_tx).await;
                // Update open P&L in snapshot
                let price = state.read().await.live.last;
                let snap = bot.snapshot(price);
                state.write().await.bot = snap;
            }
            Some(fill) = fill_rx.recv() => {
                handle_fill(&mut bot, fill).await;
            }
        }
    }
}

async fn handle_fill(bot: &mut BotState, fill: FillEvent) {
    match fill {
        FillEvent::Entered { pos_uuid, fill_price, dir, sl, tp, bar_idx, entry_vwap, tp_buffer_ticks } => {
            if bot.pos.is_some() {
                tracing::warn!("Got Entered fill but already have position — ignoring");
                return;
            }
            // Slippage: positive = filled better than signal, negative = paid more than signal
            if bot.entry_signal_price > 0.0 {
                let slip = match dir {
                    Direction::Long  => (bot.entry_signal_price - fill_price) / bot.instrument.tick_size,
                    Direction::Short => (fill_price - bot.entry_signal_price) / bot.instrument.tick_size,
                };
                bot.slippage_ticks.push(slip);
                if bot.slippage_ticks.len() > 20 { bot.slippage_ticks.remove(0); }
                bot.entry_signal_price = 0.0;
            }
            let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
            bot.pos = Some(Position {
                uuid: pos_uuid, dir, ep: fill_price, sl, tp, bp: fill_price,
                wp: fill_price, mae_partial: false,
                bar_idx, contracts: CONTRACTS, contracts_remaining: CONTRACTS,
                fill_synced: true, entry_vwap, tp_buffer_ticks, scale1_done: false,
                created_at_secs: now_secs,
            });
            bot.trades_today += 1;
            bot.entry_pending = false;
            bot.trade_history.push(TradeRecord {
                action: "ENTER".to_string(), dir: dir.as_str().to_string(),
                price: fill_price, pnl: 0.0, bar_idx, reason: String::new(), size: CONTRACTS,
                sl, tp,
                mae_points: 0.0, mae_usd: 0.0, mfe_points: 0.0, mae_partial: false,
            });
            tracing::info!("ENTERED {dir:?} @ {fill_price:.2} SL={sl:.2} TP={tp:.2}");
        }
        FillEvent::Adopted { pos_uuid, fill_price, dir, sl, tp, bar_idx, entry_vwap, tp_buffer_ticks, contracts_remaining, scale1_done, created_at_secs } => {
            // Adopt-and-resume (Dec 14, 2026): the order manager matched
            // the server position to the persisted record after a
            // restart. Rebuild the in-memory position and resume normal
            // management — the server brackets never stopped working.
            // trades_today is NOT incremented: the previous process
            // counted this trade when it entered, and the broker P&L
            // rebase re-seeds the count within a minute regardless.
            // bp restarts at the entry price (best-price progress is not
            // persisted), so trailing re-derives from new price action;
            // the working stop is the persisted sl, already trailed if
            // it had trailed before the restart.
            if bot.pos.is_some() {
                tracing::warn!("Got Adopted fill but already have position — ignoring");
                return;
            }
            bot.pos = Some(Position {
                uuid: pos_uuid, dir, ep: fill_price, sl, tp, bp: fill_price,
                // wp restarts at the entry price on adoption (it is not
                // persisted — same limitation as bp), so this trade's
                // MAE covers only the post-restart portion and its close
                // record is flagged mae_partial (Dec 24, 2026).
                wp: fill_price, mae_partial: true,
                bar_idx, contracts: CONTRACTS.max(contracts_remaining), contracts_remaining,
                fill_synced: true, entry_vwap, tp_buffer_ticks, scale1_done,
                created_at_secs,
            });
            bot.entry_pending = false;
            bot.trade_history.push(TradeRecord {
                action: "ENTER".to_string(), dir: dir.as_str().to_string(),
                price: fill_price, pnl: 0.0, bar_idx, reason: "ADOPTED AFTER RESTART".to_string(),
                size: contracts_remaining, sl, tp,
                mae_points: 0.0, mae_usd: 0.0, mfe_points: 0.0, mae_partial: true,
            });
            tracing::warn!(
                "ADOPTED {dir:?} @ {fill_price:.2} SL={sl:.2} TP={tp:.2} — resuming management after restart"
            );
        }
        FillEvent::Closed { pos_uuid, fill_price, reason, bar_idx, size } => {
            if bot.pos.as_ref().map(|p| p.uuid) != Some(pos_uuid) { return; }
            let dir = bot.pos.as_ref().map(|p| p.dir.as_str().to_string()).unwrap_or_default();
            bot.book_close(fill_price, &reason, bar_idx, size, &dir);
        }
        FillEvent::ExternalClose { fill_price, reason, bar_idx, size } => {
            if let Some(ref pos) = bot.pos {
                let dir = pos.dir.as_str().to_string();
                bot.book_close(fill_price, &reason, bar_idx, size, &dir);
            }
        }
        FillEvent::StopModified { pos_uuid, new_stop } => {
            if let Some(ref mut pos) = bot.pos {
                if pos.uuid == pos_uuid { pos.sl = new_stop; }
            }
        }
        FillEvent::TpModified { pos_uuid, new_tp } => {
            if let Some(ref mut pos) = bot.pos {
                if pos.uuid == pos_uuid { pos.tp = new_tp; }
            }
        }
        FillEvent::ScaledOut { pos_uuid, fill_price, contracts_sold, bar_idx } => {
            // Excursion so far for the scaled-out portion, computed
            // before the mutable borrow of the position below.
            let (s_mae, s_mfe, s_partial) = bot.excursion(fill_price);
            let s_mae_usd = s_mae / bot.instrument.tick_size
                * bot.instrument.tick_value * contracts_sold as f64;
            if let Some(ref mut pos) = bot.pos {
                if pos.uuid == pos_uuid {
                    let ticks = (fill_price - pos.ep) / bot.instrument.tick_size;
                    let gross = ticks * bot.instrument.tick_value * contracts_sold as f64;
                    let net = gross - COMMISSION_RT * contracts_sold as f64;
                    bot.total_pnl += gross; bot.daily_pnl += gross;
                    pos.contracts_remaining -= contracts_sold;
                    pos.scale1_done = true;
                    if pos.sl < pos.ep { pos.sl = pos.ep; } // move to BE on scale-out
                    bot.trade_history.push(TradeRecord {
                        action: "EXIT".to_string(), dir: pos.dir.as_str().to_string(),
                        price: fill_price, pnl: net, bar_idx, reason: "SCALE OUT".to_string(),
                        size: contracts_sold, sl: 0.0, tp: 0.0,
                        mae_points: s_mae, mae_usd: s_mae_usd, mfe_points: s_mfe,
                        mae_partial: s_partial,
                    });
                    tracing::info!("SCALE OUT {contracts_sold} @ {fill_price:.2} | Net: ${net:.2}");
                }
            }
        }
        FillEvent::ActiveOrders(_orders) => {
            // Stored in AppState by order manager — nothing to do here
        }
        FillEvent::Error(e) => {
            tracing::warn!("OrderManager error: {e}");
            bot.entry_pending = false;
        }
        FillEvent::Rebase { pnl, trades } => {
            if (pnl - bot.daily_pnl).abs() > 0.01 {
                tracing::info!("P&L rebase: ${:.2} → ${:.2} (broker authoritative)", bot.daily_pnl, pnl);
            }
            // apply_rebase also shifts equity_history/peak_pnl by the
            // correction delta so the hourly guard never reads a pure
            // rebase as a drawdown (Dec 18, 2026 fix — see BotState).
            bot.apply_rebase(pnl, trades);
        }
    }
}

async fn handle_bar_event(
    bot: &mut BotState,
    bar: BarEvent,
    cmd_tx: &mpsc::Sender<TradeCommand>,
    state: &std::sync::Arc<tokio::sync::RwLock<AppState>>,
) {
    bot.last_bar_idx = bar.bar_idx;
    if !bar.rth { return; }
    if bar.bar_idx < 15 || bar.std < 0.01 { return; }

    // Sync runtime control flags from AppState (TUI-writable)
    {
        let st = state.read().await;
        if !st.bot_enabled { return; }
        bot.gutter_win  = st.bot.gutter_win;
        bot.gutter_loss = st.bot.gutter_loss;
    }

    // Update regime crossings
    {
        let mut st = state.write().await;
        let (prices, vwaps, atr, bars_clone) = if let Some(s) = st.session.as_ref() {
            let p: Vec<f64> = s.bars.iter().rev().take(20).map(|b| b.c).collect();
            let v: Vec<f64> = s.bars.iter().rev().take(20).map(|b| b.vwap).collect();
            let a = s.current_atr();
            let bc = s.bars.clone();
            (p, v, a, bc)
        } else {
            (vec![], vec![], 0.0, vec![])
        };
        if !prices.is_empty() {
            st.regime.update_vwap_crossings(&vwaps, &prices, 20);
            st.regime.classify_session(&bars_clone, bar.bar_idx as usize, atr);
        }
    }

    // Lockdown check
    if let Some(until) = bot.lockdown_until {
        if std::time::Instant::now() < until { return; }
        bot.lockdown_until = None;
    }

    // Daily profit cap — disabled since Dec 20, 2026 (Steve removed it for the XFA;
    // InstrumentCfg sets daily_profit_cap = f64::MAX, so this never triggers).
    if bot.daily_pnl >= bot.instrument.daily_profit_cap { return; }

    // Advance tracking state unconditionally so crossing/z-score detection
    // is accurate even after lunch gaps or ETH bars where we don't trade.
    let vwap_prev_above = bot.prev_above_vwap;
    let vwap_curr_above = bar.price >= bar.vwap;
    bot.prev_above_vwap = vwap_curr_above;
    let fp_prev_z     = bot.prev_z;
    let fp_prev_close = bot.prev_close;
    let fp_z = if bar.std > 0.01 { (bar.price - bar.vwap) / bar.std } else { 0.0 };
    bot.prev_z     = fp_z;
    bot.prev_close = bar.price;

    // Session filters
    if bar.tod_mins < 0 || bar.tod_mins >= POWER_HOUR_START { return; }
    if bot.trades_today >= MAX_TRADES { return; }
    if bot.entry_pending { return; }
    if bot.pos.is_some() { return; }

    // hard daily loss limit — no new entries once hit
    if bot.daily_pnl <= -MAX_DAILY_LOSS { return; }

    // Gutter daily loss guard
    let effective_dd = if bot.gutter_loss {
        let mll_room = bot.account_balance() - bot.mll_floor();
        if mll_room < GUTTER_DD { (mll_room - 100.0).max(0.0) } else { GUTTER_DD }
    } else { f64::MAX };
    if bot.daily_pnl <= -effective_dd { return; }

    // Strategy dispatch — use pre-captured tracking values from above
    let strategy = bot.strategy.clone();
    match strategy {
        LiveStrategy::VwapReclaim => {
            // Only act on crossover bars
            let dir = if !vwap_prev_above && vwap_curr_above {
                Direction::Short  // crossed above VWAP — fade the push up
            } else if vwap_prev_above && !vwap_curr_above {
                Direction::Long   // crossed below VWAP — fade the push down
            } else {
                return;
            };

            if bot.entry_pending || bot.pos.is_some() { return; }
            // Cooldown
            if dir == Direction::Long && bar.bar_idx <= bot.cooldown_long_until { return; }
            if dir == Direction::Short && bar.bar_idx <= bot.cooldown_short_until { return; }

            let atr = bar.atr.max(bar.std * 0.5);
            let tick_size = bot.instrument.tick_size;
            let (sl_price, tp_price) = match dir {
                Direction::Short => {
                    let sl = bar.prev_h + 2.0 * tick_size;
                    let tp = ((bar.vwap - atr) / tick_size).round() * tick_size;
                    (sl, tp)
                }
                Direction::Long => {
                    let sl = bar.prev_l - 2.0 * tick_size;
                    let tp = ((bar.vwap + atr) / tick_size).round() * tick_size;
                    (sl, tp)
                }
            };

            let tp_buffer_ticks = (tp_price - bar.price).abs() / tick_size;
            if tp_buffer_ticks < EXIT_MIN_TICKS { return; }
            // Validate stop is on correct side
            match dir {
                Direction::Short => { if sl_price <= bar.price { return; } }
                Direction::Long  => { if sl_price >= bar.price { return; } }
            }
            // Skip entries whose structural stop is too wide (Nov 21, 2026 —
            // fills analysis: the >=$100 loss tail came from wide prev-bar stops)
            let stop_ticks = stop_ticks(sl_price, bar.price, tick_size);
            if stop_ticks > MAX_ENTRY_STOP_TICKS {
                tracing::info!("VWAP RECLAIM {dir:?} SKIPPED — stop {stop_ticks:.1} ticks exceeds max {MAX_ENTRY_STOP_TICKS:.0}");
                return;
            }

            tracing::info!("VWAP RECLAIM {dir:?} | SL={sl_price:.2} TP={tp_price:.2} atr={atr:.2}");
            bot.entry_signal_price = bar.price;
            bot.entry_pending = true;
            let _ = cmd_tx.send(TradeCommand::Enter {
                dir, sl_price, tp_price, entry_price: bar.price,
                entry_vwap: bar.vwap, tp_buffer_ticks, bar_idx: bar.bar_idx, atr,
            }).await;
        }

        LiveStrategy::FirstPullback => {
            // Use pre-captured values (fp_prev_z, fp_prev_close, fp_z from above)
            if bot.entry_pending || bot.pos.is_some() { return; }

            let z_thresh = Z_THRESH;
            let atr = bar.atr.max(bar.std * 0.5);
            let tick_size = bot.instrument.tick_size;
            let sl_dist = (atr * ATR_STOP_RATIO)
                .max(MIN_STOP_TICKS as f64 * tick_size)
                .min(MAX_STOP_TICKS as f64 * tick_size);

            let entry = if fp_prev_z > z_thresh * 1.5 && fp_z < fp_prev_z && fp_z > 0.1 {
                // Was extended above VWAP, now pulling back toward VWAP → LONG
                let sl = bar.vwap - sl_dist;
                let raw_tp = fp_prev_close.max(bar.price + atr * 1.5);
                let tp = (raw_tp / tick_size).round() * tick_size;
                Some((Direction::Long, sl, tp))
            } else if fp_prev_z < -z_thresh * 1.5 && fp_z > fp_prev_z && fp_z < -0.1 {
                // Was extended below VWAP, now pulling back toward VWAP → SHORT
                let sl = bar.vwap + sl_dist;
                let raw_tp = fp_prev_close.min(bar.price - atr * 1.5);
                let tp = (raw_tp / tick_size).round() * tick_size;
                Some((Direction::Short, sl, tp))
            } else {
                None
            };

            let Some((dir, sl_price, tp_price)) = entry else { return; };

            // Cap the initial stop at MAX_INITIAL_STOP_POINTS from entry
            // (Dec 14, 2026): extended entries otherwise anchor the stop
            // hundreds of points away at VWAP and the venue rejects it.
            let sl_price = cap_initial_stop(dir, sl_price, bar.price, tick_size);

            // Validate
            match dir {
                Direction::Short => { if sl_price <= bar.price { return; } }
                Direction::Long  => { if sl_price >= bar.price { return; } }
            }
            let tp_buffer_ticks = (tp_price - bar.price).abs() / tick_size;
            if tp_buffer_ticks < EXIT_MIN_TICKS { return; }

            if dir == Direction::Long && bar.bar_idx <= bot.cooldown_long_until { return; }
            if dir == Direction::Short && bar.bar_idx <= bot.cooldown_short_until { return; }

            tracing::info!("FIRST PULLBACK {dir:?} | z={fp_z:.2} prev_z={fp_prev_z:.2} | SL={sl_price:.2} TP={tp_price:.2}");
            bot.entry_signal_price = bar.price;
            bot.entry_pending = true;
            let _ = cmd_tx.send(TradeCommand::Enter {
                dir, sl_price, tp_price, entry_price: bar.price,
                entry_vwap: bar.vwap, tp_buffer_ticks, bar_idx: bar.bar_idx, atr,
            }).await;
        }
    }
}

async fn handle_tick_event(
    bot: &mut BotState,
    tick: TickEvent,
    cmd_tx: &mpsc::Sender<TradeCommand>,
) {
    if !tick.rth {
        if bot.pos.is_some() {
            let _ = cmd_tx.send(TradeCommand::Exit {
                pos_uuid: bot.pos.as_ref().unwrap().uuid,
                reason: "END OF RTH".to_string(),
                price: tick.price,
                bar_idx: tick.bar_idx,
            }).await;
        }
        return;
    }

    // Update open PnL and drawdown tracking
    if let Some(ref pos) = bot.pos {
        let ticks = match pos.dir {
            Direction::Long => (tick.price - pos.ep) / bot.instrument.tick_size,
            Direction::Short => (pos.ep - tick.price) / bot.instrument.tick_size,
        };
        let epnl = ticks * bot.instrument.tick_value * pos.contracts_remaining as f64;
        bot.open_pnl = epnl;
        let cur_eq = bot.total_pnl + epnl;
        if cur_eq > bot.peak_pnl { bot.peak_pnl = cur_eq; }
        let dd = bot.peak_pnl - cur_eq;
        if dd > bot.max_dd { bot.max_dd = dd; }
    }

    let Some(ref pos) = bot.pos else { return; };
    let pos_uuid = pos.uuid;
    let dir = pos.dir;
    let ep = pos.ep;
    let sl = pos.sl;
    let tp = pos.tp;
    let _bp = pos.bp;
    let bt = tick.bar_idx - pos.bar_idx;
    let sz = pos.contracts_remaining;
    let scale1_done = pos.scale1_done;
    let entry_vwap = pos.entry_vwap;
    let tp_buffer_ticks = pos.tp_buffer_ticks;
    let price = tick.price;
    let tick_size = bot.instrument.tick_size;
    let tick_value = bot.instrument.tick_value;

    // Update best price
    if let Some(ref mut p) = bot.pos {
        match dir {
            Direction::Long => { if price > p.bp { p.bp = price; } }
            Direction::Short => { if price < p.bp { p.bp = price; } }
        }
    }

    // Update worst price (MAE tracking, Dec 24, 2026)
    if let Some(ref mut p) = bot.pos {
        match dir {
            Direction::Long => { if price < p.wp { p.wp = price; } }
            Direction::Short => { if price > p.wp { p.wp = price; } }
        }
    }

    let bp = bot.pos.as_ref().map(|p| p.bp).unwrap_or(ep);
    let ur = match dir {
        Direction::Long => (bp - ep) / tick_size,
        Direction::Short => (ep - bp) / tick_size,
    };
    let cur = match dir {
        Direction::Long => (price - ep) / tick_size,
        Direction::Short => (ep - price) / tick_size,
    };

    // Gutter logic
    let effective_dd = if bot.gutter_loss {
        let mll_room = bot.account_balance() - bot.mll_floor();
        if mll_room < GUTTER_DD { (mll_room - 100.0).max(0.0) } else { GUTTER_DD }
    } else { f64::MAX };

    match dir {
        Direction::Long => {
            // Gutter win
            if bot.gutter_win && bot.daily_pnl < GUTTER_GOAL {
                let gut_tp = ep + ((GUTTER_GOAL - bot.daily_pnl) / (sz as f64 * tick_value)) * tick_size;
                if price >= gut_tp {
                    let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "GUTTER WIN".to_string(), price: gut_tp, bar_idx: tick.bar_idx }).await;
                    return;
                }
            }
            // Gutter loss
            if bot.gutter_loss && bot.daily_pnl > -effective_dd {
                let remaining = (bot.daily_pnl + effective_dd) / (sz as f64 * tick_value);
                if remaining > 0.0 {
                    let gut_sl = ep - remaining * tick_size;
                    if price <= gut_sl {
                        let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "GUTTER LOSS".to_string(), price: gut_sl, bar_idx: tick.bar_idx }).await;
                        return;
                    }
                }
            }
            // Stop loss (local fallback)
            if !SERVER_BRACKETS_PRIMARY && price <= sl {
                let reason = classify_stop("LONG", ep, sl, tick_size);
                let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason, price, bar_idx: tick.bar_idx }).await;
                return;
            }
            // Target (local fallback)
            if !SERVER_BRACKETS_PRIMARY && price >= tp && cur >= EXIT_MIN_TICKS {
                let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "TARGET".to_string(), price, bar_idx: tick.bar_idx }).await;
                return;
            }
            // Backup: bracket didn't fire
            if SERVER_BRACKETS_PRIMARY {
                let sl_breach = (sl - price) / tick_size;
                if sl_breach >= 2.0 {
                    let reason = classify_stop("LONG", ep, sl, tick_size);
                    let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason, price, bar_idx: tick.bar_idx }).await;
                    return;
                }
                if price >= tp + 2.0 * tick_size && cur >= EXIT_MIN_TICKS {
                    let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "TARGET".to_string(), price, bar_idx: tick.bar_idx }).await;
                    return;
                }
            }
            // Scale out
            if SCALE_OUT_ENABLED && sz > 1 && !scale1_done && price >= tp && cur >= EXIT_MIN_TICKS {
                let _ = cmd_tx.send(TradeCommand::ScaleOut { pos_uuid, price, bar_idx: tick.bar_idx }).await;
            }
            // Trailing stop
            if ur >= TRAIL_ACTIVATE {
                let tl = ((bp - TRAIL_DISTANCE * tick_size) / tick_size).round() * tick_size;
                if tl > sl {
                    let _ = cmd_tx.send(TradeCommand::ModifyStop { pos_uuid, new_stop: tl, purpose: StopModifyPurpose::Trailing }).await;
                }
            }
            // Breakeven — one tick past entry (Nov 21, 2026: exact-entry BE
            // exits were 8 of 52 trades at $0.00 gross / -$3.78 net)
            if ur >= BREAKEVEN_TICKS && sl < ep {
                let _ = cmd_tx.send(TradeCommand::ModifyStop { pos_uuid, new_stop: breakeven_stop(Direction::Long, ep, tick_size), purpose: StopModifyPurpose::Breakeven }).await;
            }
            // TP drift update (LONG only) — Dec 8, 2026 drift guard:
            // never let the drifted TP fall to/below the entry. A LONG
            // that entered above VWAP (FirstPullback) would otherwise get
            // a TP below its entry — a marketable sell limit that fills
            // at a loss (410 drift-kills, -$486,450 in the backtest).
            // When the guard blocks, the existing TP is held and the
            // entry-VWAP reference is NOT advanced.
            if let Some(new_tp) = drift_tp_long(tick.vwap, entry_vwap, tp_buffer_ticks, tick_size, ep, tp) {
                let _ = cmd_tx.send(TradeCommand::ModifyTp { pos_uuid, new_tp }).await;
                if let Some(ref mut p) = bot.pos { p.entry_vwap = tick.vwap; }
            }
            // Time stops
            if bt > TIME_STOP_MINS * 2 {
                let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "TIME STOP".to_string(), price, bar_idx: tick.bar_idx }).await;
            } else if bt > TIME_STOP_MINS {
                let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "TIME STOP".to_string(), price, bar_idx: tick.bar_idx }).await;
            } else if bt > TIME_STOP_MINS / 2 && cur < -4.0 {
                let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "TIME STOP".to_string(), price, bar_idx: tick.bar_idx }).await;
            }
        }
        Direction::Short => {
            // Gutter win
            if bot.gutter_win && bot.daily_pnl < GUTTER_GOAL {
                let gut_tp = ep - ((GUTTER_GOAL - bot.daily_pnl) / (sz as f64 * tick_value)) * tick_size;
                if price <= gut_tp {
                    let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "GUTTER WIN".to_string(), price: gut_tp, bar_idx: tick.bar_idx }).await;
                    return;
                }
            }
            // Gutter loss
            if bot.gutter_loss && bot.daily_pnl > -effective_dd {
                let remaining = (bot.daily_pnl + effective_dd) / (sz as f64 * tick_value);
                if remaining > 0.0 {
                    let gut_sl = ep + remaining * tick_size;
                    if price >= gut_sl {
                        let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "GUTTER LOSS".to_string(), price: gut_sl, bar_idx: tick.bar_idx }).await;
                        return;
                    }
                }
            }
            if !SERVER_BRACKETS_PRIMARY && price >= sl {
                let reason = classify_stop("SHORT", ep, sl, tick_size);
                let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason, price, bar_idx: tick.bar_idx }).await;
                return;
            }
            if !SERVER_BRACKETS_PRIMARY && price <= tp && cur >= EXIT_MIN_TICKS {
                let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "TARGET".to_string(), price, bar_idx: tick.bar_idx }).await;
                return;
            }
            if SERVER_BRACKETS_PRIMARY {
                let sl_breach = (price - sl) / tick_size;
                if sl_breach >= 2.0 {
                    let reason = classify_stop("SHORT", ep, sl, tick_size);
                    let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason, price, bar_idx: tick.bar_idx }).await;
                    return;
                }
                if price <= tp - 2.0 * tick_size && cur >= EXIT_MIN_TICKS {
                    let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "TARGET".to_string(), price, bar_idx: tick.bar_idx }).await;
                    return;
                }
            }
            if SCALE_OUT_ENABLED && sz > 1 && !scale1_done && price <= tp && cur >= EXIT_MIN_TICKS {
                let _ = cmd_tx.send(TradeCommand::ScaleOut { pos_uuid, price, bar_idx: tick.bar_idx }).await;
            }
            if ur >= TRAIL_ACTIVATE {
                let tl = ((bp + TRAIL_DISTANCE * tick_size) / tick_size).round() * tick_size;
                if tl < sl {
                    let _ = cmd_tx.send(TradeCommand::ModifyStop { pos_uuid, new_stop: tl, purpose: StopModifyPurpose::Trailing }).await;
                }
            }
            if ur >= BREAKEVEN_TICKS && sl > ep {
                let _ = cmd_tx.send(TradeCommand::ModifyStop { pos_uuid, new_stop: breakeven_stop(Direction::Short, ep, tick_size), purpose: StopModifyPurpose::Breakeven }).await;
            }
            if bt > TIME_STOP_MINS * 2 || bt > TIME_STOP_MINS || (bt > TIME_STOP_MINS / 2 && cur < -4.0) {
                let _ = cmd_tx.send(TradeCommand::Exit { pos_uuid, reason: "TIME STOP".to_string(), price, bar_idx: tick.bar_idx }).await;
            }
        }
    }
}

/// TP drift for a LONG: the take-profit follows VWAP + buffer once VWAP
/// has drifted >= 3 ticks from the entry VWAP. Returns the new TP when
/// the drift applies, else None.
///
/// Dec 8, 2026 drift guard (FirstPullback drift-kill fix — mirrors the
/// backtest engine's `drift_guard`): the drifted TP must stay ABOVE the
/// entry price. A LONG that entered above VWAP (FirstPullback pullback
/// entries) gets VWAP + buffer BELOW its entry, and the server-bracket
/// TP becomes a marketable sell limit that fills at a loss. When the
/// drifted level would be at or below the entry, the drift is skipped
/// entirely — the existing TP is held and the entry-VWAP reference is
/// not advanced, so a later recovery still measures from the original
/// entry VWAP. SHORT side has no drift (unchanged).
fn drift_tp_long(
    vwap: f64,
    entry_vwap: f64,
    tp_buffer_ticks: f64,
    tick_size: f64,
    entry_price: f64,
    current_tp: f64,
) -> Option<f64> {
    if entry_vwap <= 0.0 || tp_buffer_ticks <= 0.0 {
        return None;
    }
    let drift_ticks = (vwap - entry_vwap).abs() / tick_size;
    if drift_ticks < 3.0 {
        return None;
    }
    let new_tp = ((vwap + tp_buffer_ticks * tick_size) / tick_size).round() * tick_size;
    if (new_tp - current_tp).abs() < tick_size {
        return None;
    }
    if new_tp <= entry_price {
        return None;
    }
    Some(new_tp)
}

/// Breakeven stop target: one tick past entry in the trade's favor
/// (Nov 21, 2026 fills-analysis fix — exact-entry exits bled $3.78 each).
fn breakeven_stop(dir: Direction, ep: f64, tick_size: f64) -> f64 {
    match dir {
        Direction::Long => ep + tick_size,
        Direction::Short => ep - tick_size,
    }
}

/// Initial stop width in ticks (entry price to stop price).
fn stop_ticks(sl_price: f64, entry_price: f64, tick_size: f64) -> f64 {
    (sl_price - entry_price).abs() / tick_size
}

/// Cap the FirstPullback initial stop at MAX_INITIAL_STOP_POINTS from
/// entry (Dec 14, 2026 — see config.rs for the venue-rejection history).
/// The VWAP anchor is kept whenever it is already within the cap; the cap
/// only ever tightens the stop toward entry, never widens it past the
/// anchor, and never crosses to the wrong side of entry. Entry is a limit
/// order at the signal price, so the fill is at or better than
/// `entry_price` and the distance from the actual fill is at most the
/// distance from `entry_price`. When the cap binds, the capped price is
/// snapped to the tick grid toward entry so the snapped distance stays
/// within the cap; when it does not bind, the anchored price is returned
/// unchanged (existing unsnapped behavior preserved).
fn cap_initial_stop(dir: Direction, anchored_stop: f64, entry_price: f64, tick_size: f64) -> f64 {
    match dir {
        Direction::Long => {
            let cap_floor = entry_price - MAX_INITIAL_STOP_POINTS;
            if anchored_stop >= cap_floor {
                anchored_stop
            } else {
                (cap_floor / tick_size).ceil() * tick_size
            }
        }
        Direction::Short => {
            let cap_ceiling = entry_price + MAX_INITIAL_STOP_POINTS;
            if anchored_stop <= cap_ceiling {
                anchored_stop
            } else {
                (cap_ceiling / tick_size).floor() * tick_size
            }
        }
    }
}

fn classify_stop(dir: &str, ep: f64, sl: f64, tick_size: f64) -> String {
    let tol = tick_size * 0.25;
    if (sl - ep).abs() <= tol { return "BREAKEVEN STOP".to_string(); }
    // The breakeven stop sits 1 tick past entry — still a breakeven exit,
    // not a trail stop (Nov 21, 2026).
    if dir == "LONG" && sl > ep && sl <= ep + tick_size + tol { return "BREAKEVEN STOP".to_string(); }
    if dir != "LONG" && sl < ep && sl >= ep - tick_size - tol { return "BREAKEVEN STOP".to_string(); }
    match dir {
        "LONG" => if sl > ep { "TRAIL STOP" } else { "STOP LOSS" },
        _ => if sl < ep { "TRAIL STOP" } else { "STOP LOSS" },
    }.to_string()
}

pub fn normalize_exit_reason(reason: &str) -> String {
    let r = reason.trim().to_uppercase();
    let aliases: &[(&str, &str)] = &[("SL","STOP LOSS"),("TP","TARGET"),("STOP","STOP LOSS"),("SERVER","SERVER FILL")];
    let r = aliases.iter().find(|(k,_)| *k == r).map(|(_,v)| *v).unwrap_or(r.as_str());
    let valid = ["STOP LOSS","TRAIL STOP","BREAKEVEN STOP","TARGET","TIME STOP",
                 "END OF RTH","GUTTER WIN","GUTTER LOSS","SERVER FILL","END OF DATA","UNKNOWN","SCALE OUT"];
    if valid.contains(&r) { r.to_string() } else { "UNKNOWN".to_string() }
}

#[cfg(test)]
mod fills_fix_tests {
    use super::*;

    #[tokio::test]
    async fn adopted_fill_rebuilds_position() {
        // Adopt-and-resume (Dec 14, 2026): after a restart the order
        // manager sends Adopted with the persisted fields; the strategy
        // must rebuild the full management state (trail/BE key off sl,
        // TP drift off entry_vwap + tp_buffer_ticks, time stop off
        // bar_idx, age off created_at_secs).
        let mut bot = BotState::new(
            LiveStrategy::FirstPullback,
            InstrumentCfg::nq(),
            0.0,
            0,
            "PRAC-V2-TEST".to_string(),
            18447721,
            "CON.F.US.ENQ.H27".to_string(),
        );
        let uuid = uuid::Uuid::new_v4();
        handle_fill(&mut bot, FillEvent::Adopted {
            pos_uuid: uuid,
            fill_price: 26468.75,
            dir: Direction::Short,
            sl: 26727.25,
            tp: 26322.00,
            bar_idx: 180,
            entry_vwap: 26520.50,
            tp_buffer_ticks: 24.0,
            contracts_remaining: 1,
            scale1_done: false,
            created_at_secs: 1797274200,
        })
        .await;
        let pos = bot.pos.expect("adopted position must be rebuilt");
        assert_eq!(pos.uuid, uuid);
        assert_eq!(pos.dir, Direction::Short);
        assert_eq!(pos.ep, 26468.75);
        assert_eq!(pos.sl, 26727.25);
        assert_eq!(pos.tp, 26322.00);
        assert_eq!(pos.bar_idx, 180);
        assert_eq!(pos.entry_vwap, 26520.50);
        assert_eq!(pos.tp_buffer_ticks, 24.0);
        assert_eq!(pos.contracts_remaining, 1);
        assert_eq!(pos.created_at_secs, 1797274200);
        assert!(!bot.entry_pending);
        // The trade was already counted by the process that opened it.
        assert_eq!(bot.trades_today, 0);
    }

    #[test]
    fn breakeven_stop_is_one_tick_past_entry() {
        assert_eq!(breakeven_stop(Direction::Long, 7000.00, 0.25), 7000.25);
        assert_eq!(breakeven_stop(Direction::Short, 7000.00, 0.25), 6999.75);
    }

    #[test]
    fn classify_stop_breakeven_band_covers_one_tick_past_entry() {
        // New BE placement (1 tick past entry) still classifies as breakeven.
        assert_eq!(classify_stop("LONG", 7000.00, 7000.25, 0.25), "BREAKEVEN STOP");
        assert_eq!(classify_stop("SHORT", 7000.00, 6999.75, 0.25), "BREAKEVEN STOP");
        // Exact entry remains breakeven; genuine trails/stops unaffected.
        assert_eq!(classify_stop("LONG", 7000.00, 7000.00, 0.25), "BREAKEVEN STOP");
        assert_eq!(classify_stop("LONG", 7000.00, 7001.00, 0.25), "TRAIL STOP");
        assert_eq!(classify_stop("SHORT", 7000.00, 6999.00, 0.25), "TRAIL STOP");
        assert_eq!(classify_stop("LONG", 7000.00, 6998.00, 0.25), "STOP LOSS");
        assert_eq!(classify_stop("SHORT", 7000.00, 7002.00, 0.25), "STOP LOSS");
    }

    #[test]
    fn stop_ticks_math() {
        assert_eq!(stop_ticks(7003.50, 7000.00, 0.25), 14.0);
        assert_eq!(stop_ticks(6996.50, 7000.00, 0.25), 14.0);
        assert!(stop_ticks(7003.75, 7000.00, 0.25) > MAX_ENTRY_STOP_TICKS);
        assert!(stop_ticks(7002.00, 7000.00, 0.25) < MAX_ENTRY_STOP_TICKS);
    }

    // --- Initial-stop cap (Dec 14, 2026 — 50-point cap, practice first) ---
    // All prices in NQ points, tick_size 0.25.

    #[test]
    fn cap_initial_stop_long_far_above_vwap() {
        // Long filled 300 points above the VWAP-anchored stop: capped to
        // exactly entry - 50, still below entry.
        let capped = cap_initial_stop(Direction::Long, 26500.00, 26800.00, 0.25);
        assert_eq!(capped, 26750.00);
        assert!(capped < 26800.00);
    }

    #[test]
    fn cap_initial_stop_short_far_below_vwap() {
        // Dec 14, 2026 live shape: short @ 26538.00, VWAP-anchored stop
        // 26835.88 (~298 points above entry, venue-rejected). Capped to
        // exactly entry + 50, still above entry.
        let capped = cap_initial_stop(Direction::Short, 26835.88, 26538.00, 0.25);
        assert_eq!(capped, 26588.00);
        assert!(capped > 26538.00);
    }

    #[test]
    fn cap_initial_stop_long_near_vwap_unchanged() {
        // Anchor 20 points below entry, inside the cap: kept as-is,
        // including its unsnapped fractional part.
        assert_eq!(cap_initial_stop(Direction::Long, 26680.13, 26700.00, 0.25), 26680.13);
    }

    #[test]
    fn cap_initial_stop_short_near_vwap_unchanged() {
        // Anchor 20 points above entry, inside the cap: kept as-is.
        assert_eq!(cap_initial_stop(Direction::Short, 26720.13, 26700.00, 0.25), 26720.13);
    }

    #[test]
    fn cap_initial_stop_never_widens() {
        // Anchor closer than the cap is never pushed out to 50 points,
        // and an anchor exactly at the cap boundary is left alone.
        assert_eq!(cap_initial_stop(Direction::Long, 26670.00, 26700.00, 0.25), 26670.00);
        assert_eq!(cap_initial_stop(Direction::Short, 26730.00, 26700.00, 0.25), 26730.00);
        assert_eq!(cap_initial_stop(Direction::Long, 26650.00, 26700.00, 0.25), 26650.00);
        assert_eq!(cap_initial_stop(Direction::Short, 26750.00, 26700.00, 0.25), 26750.00);
        // One tick past the boundary binds the cap.
        assert_eq!(cap_initial_stop(Direction::Long, 26649.75, 26700.00, 0.25), 26650.00);
        assert_eq!(cap_initial_stop(Direction::Short, 26750.25, 26700.00, 0.25), 26750.00);
    }

    #[test]
    fn cap_initial_stop_snaps_to_tick_grid_within_cap() {
        // Off-grid entry price: the capped stop snaps toward entry onto
        // the 0.25 grid and the snapped distance stays within 50 points.
        let long = cap_initial_stop(Direction::Long, 26500.00, 26800.10, 0.25);
        assert_eq!(long, 26750.25);
        assert_eq!((long / 0.25).fract(), 0.0);
        assert!(26800.10 - long <= MAX_INITIAL_STOP_POINTS);
        assert!(26800.10 - long > MAX_INITIAL_STOP_POINTS - 0.25);

        let short = cap_initial_stop(Direction::Short, 26835.88, 26537.90, 0.25);
        assert_eq!(short, 26587.75);
        assert_eq!((short / 0.25).fract(), 0.0);
        assert!(short - 26537.90 <= MAX_INITIAL_STOP_POINTS);
        assert!(short - 26537.90 > MAX_INITIAL_STOP_POINTS - 0.25);
    }

    // --- TP drift guard (Dec 8, 2026 — FirstPullback drift-kill fix) ---
    // All prices in NQ points, tick_size 0.25 ($5/tick), buffer 6 ticks.

    #[test]
    fn drift_tp_long_applies_when_drifted_tp_above_entry() {
        // VwapReclaim shape: LONG entered BELOW VWAP, VWAP drifts up.
        // entry 7000.00, entry VWAP 7005.00, VWAP now 7008.00 (12 ticks
        // drift), current TP 7010.00 -> new TP 7008.00 + 1.50 = 7009.50,
        // above the 7000.00 entry, so the drift applies.
        assert_eq!(
            drift_tp_long(7008.00, 7005.00, 6.0, 0.25, 7000.00, 7010.00),
            Some(7009.50)
        );
    }

    #[test]
    fn drift_tp_long_blocked_when_drifted_tp_below_entry() {
        // FirstPullback drift-kill shape: LONG entered ABOVE VWAP.
        // entry 7010.00, entry VWAP 7000.00, VWAP now 7001.00 (4 ticks
        // drift), current TP 7015.00 -> new TP 7001.00 + 1.50 = 7002.50,
        // BELOW the 7010.00 entry. Guard blocks it; TP is held.
        assert_eq!(
            drift_tp_long(7001.00, 7000.00, 6.0, 0.25, 7010.00, 7015.00),
            None
        );
    }

    #[test]
    fn drift_tp_long_blocked_when_drifted_tp_equals_entry() {
        // Boundary: drifted TP exactly at the entry is also blocked —
        // a TP at entry is a $0.00 gross / -$3.78 net exit, never a profit.
        assert_eq!(
            drift_tp_long(7001.00, 7000.00, 6.0, 0.25, 7002.50, 7015.00),
            None
        );
    }

    #[test]
    fn drift_tp_long_no_drift_below_three_ticks() {
        // Drift < 3 ticks: no drift at all, including on the first bar.
        assert_eq!(
            drift_tp_long(7000.50, 7000.00, 6.0, 0.25, 6990.00, 7010.00),
            None
        );
        // Exactly 3.0 ticks of drift: the drift fires (guard permitting).
        assert_eq!(
            drift_tp_long(7000.75, 7000.00, 6.0, 0.25, 6990.00, 7010.00),
            Some(7002.25)
        );
    }

    #[test]
    fn drift_tp_long_noop_when_new_tp_unchanged_or_disabled() {
        // Drifted TP within one tick of the current TP: no ModifyTp.
        assert_eq!(
            drift_tp_long(7008.00, 7005.00, 6.0, 0.25, 7000.00, 7009.50),
            None
        );
        // Disabled inputs: no entry VWAP yet, or zero buffer.
        assert_eq!(
            drift_tp_long(7008.00, 0.0, 6.0, 0.25, 7000.00, 7010.00),
            None
        );
        assert_eq!(
            drift_tp_long(7008.00, 7005.00, 0.0, 0.25, 7000.00, 7010.00),
            None
        );
    }

    #[test]
    fn drift_guard_mock_drift_kill_sequence() {
        // Mock harness: replay the exact drift-kill shape over a VWAP
        // series for a FirstPullback LONG entered above VWAP. State
        // (tp, entry_vwap) advances exactly as the call site does —
        // only when drift_tp_long returns Some. The TP must never fall
        // to/below the entry; without the guard, bar 2 would have set
        // the TP to 26982.50 — below the 27000.00 entry, a marketable
        // sell limit that fills at a loss (the backtest's drift-kill:
        // 410 trades, -$486,450, 78.2% of losing-trade dollars).
        let tick = 0.25;
        let ep = 27000.00;
        let mut tp = 27015.00; // FirstPullback target: entry + ATR x 1.5
        let mut entry_vwap = 26980.00;
        // (vwap, expected tp, expected entry_vwap) after each bar.
        let bars = [
            (26980.50, 27015.00, 26980.00), // drift 2 ticks: no drift
            (26981.00, 27015.00, 26980.00), // drift 4 ticks, TP 26982.50 <= ep: BLOCKED
            (26982.00, 27015.00, 26980.00), // drift 8 ticks, TP 26983.50 <= ep: BLOCKED
            (27005.00, 27006.50, 27005.00), // VWAP recovers; TP 27006.50 > ep: APPLIES
            (27005.00, 27006.50, 27005.00), // drift 0 ticks: no drift
        ];
        for (vwap, want_tp, want_ev) in bars {
            if let Some(new_tp) = drift_tp_long(vwap, entry_vwap, 6.0, tick, ep, tp) {
                tp = new_tp;
                entry_vwap = vwap;
            }
            assert_eq!(tp, want_tp);
            assert_eq!(entry_vwap, want_ev);
            assert!(tp > ep, "TP must stay above entry, got {tp} vs ep {ep}");
        }
    }

    fn rebase_test_bot() -> BotState {
        BotState::new(
            LiveStrategy::FirstPullback,
            InstrumentCfg::nq(),
            0.0,
            0,
            "PRAC-V2-TEST".to_string(),
            18447721,
            "CON.F.US.ENQ.H27".to_string(),
        )
    }

    #[test]
    fn rebase_correction_does_not_trip_hourly_guard() {
        // Dec 18, 2026 (09:44–09:46): the bot booked a trade at its
        // internal estimate (day total $833.11); the broker rebase then
        // corrected the day total down (the trade had settled at +$355
        // gross). Before the fix, equity_history kept the stale $833.11
        // peak, so the correction alone measured as a $455 drawdown and
        // the next close tripped the $200 hourly lockdown.
        let mut bot = rebase_test_bot();
        let now = std::time::Instant::now();
        bot.daily_pnl = 833.11;
        bot.total_pnl = 833.11;
        bot.peak_pnl = 833.11;
        bot.equity_history.push_back((now, 26.22));
        bot.equity_history.push_back((now, 833.11));

        // Broker-authoritative total after the correction.
        bot.apply_rebase(377.44, 2);
        assert_eq!(bot.total_pnl, 377.44);

        // The whole curve moved with the total: measured hourly
        // drawdown from a pure bookkeeping correction is ~zero.
        let (_, h_dd) = bot.hourly_stats();
        assert!(h_dd < 0.01, "pure rebase read as ${h_dd:.2} drawdown");

        // And a scratch close right after the rebase (Dec 18's trade 3)
        // must not trip the lockdown.
        bot.book_close(27686.75, "SERVER FILL", 200, 1, "LONG");
        assert!(bot.lockdown_until.is_none());
    }

    #[test]
    fn genuine_hourly_drawdown_still_trips_the_guard() {
        // The rebase fix must not blunt the guard: a real $250 hourly
        // peak-to-trough drawdown on broker-consistent numbers still
        // trips the $200 lockdown exactly as before.
        let mut bot = rebase_test_bot();
        let now = std::time::Instant::now();
        bot.daily_pnl = 500.0;
        bot.total_pnl = 500.0;
        bot.peak_pnl = 500.0;
        bot.equity_history.push_back((now, 500.0));

        // A rebase that agrees with the book is a no-op for the curve.
        bot.apply_rebase(500.0, 3);
        let (_, h_dd) = bot.hourly_stats();
        assert!(h_dd < 0.01);

        // Genuine loss: long from 27000.00 stopped at 26987.50
        // (50 ticks x $5 = -$250 gross) inside the same hour.
        bot.pos = Some(Position {
            uuid: uuid::Uuid::new_v4(),
            dir: Direction::Long,
            ep: 27000.0,
            sl: 26987.50,
            tp: 27015.0,
            bp: 27000.0,
            wp: 27000.0,
            mae_partial: false,
            bar_idx: 200,
            contracts: 1,
            contracts_remaining: 1,
            fill_synced: true,
            entry_vwap: 26990.0,
            tp_buffer_ticks: 0.0,
            scale1_done: false,
            created_at_secs: 0,
        });
        bot.book_close(26987.50, "STOP LOSS", 201, 1, "LONG");
        assert_eq!(bot.total_pnl, 250.0);
        assert!(bot.lockdown_until.is_some());
    }

    #[test]
    fn book_close_records_mae_and_mfe() {
        // Dec 24, 2026 (Steve's direction): every close records how far
        // the trade went against entry (MAE) and in favor (MFE).
        // Long from 27000.00: worst tick 26990.00 (10 pts against),
        // best tick 27008.00 (8 pts in favor), closed at TP 27015.00 —
        // the exit print itself extends MFE to 15 pts.
        let mut bot = rebase_test_bot();
        bot.pos = Some(Position {
            uuid: uuid::Uuid::new_v4(),
            dir: Direction::Long,
            ep: 27000.0,
            sl: 26987.50,
            tp: 27015.0,
            bp: 27008.0,
            wp: 26990.0,
            mae_partial: false,
            bar_idx: 200,
            contracts: 1,
            contracts_remaining: 1,
            fill_synced: true,
            entry_vwap: 26990.0,
            tp_buffer_ticks: 0.0,
            scale1_done: false,
            created_at_secs: 0,
        });
        bot.book_close(27015.0, "TAKE PROFIT", 210, 1, "LONG");
        let rec = bot.trade_history.last().unwrap();
        assert_eq!(rec.mae_points, 10.0);
        assert_eq!(rec.mae_usd, 200.0); // 10 pts × $20/pt (ENQ) × 1
        assert_eq!(rec.mfe_points, 15.0);
        assert!(!rec.mae_partial);

        // Short mirror: worst tick above entry dominates MAE, and a
        // stop fill past the worst tick extends it.
        let mut bot = rebase_test_bot();
        bot.pos = Some(Position {
            uuid: uuid::Uuid::new_v4(),
            dir: Direction::Short,
            ep: 27000.0,
            sl: 27012.50,
            tp: 26985.0,
            bp: 26995.0,
            wp: 27006.0,
            mae_partial: true,
            bar_idx: 200,
            contracts: 1,
            contracts_remaining: 1,
            fill_synced: true,
            entry_vwap: 27010.0,
            tp_buffer_ticks: 0.0,
            scale1_done: false,
            created_at_secs: 0,
        });
        bot.book_close(27012.50, "STOP LOSS", 210, 1, "SHORT");
        let rec = bot.trade_history.last().unwrap();
        assert_eq!(rec.mae_points, 12.5);
        assert_eq!(rec.mae_usd, 250.0);
        assert_eq!(rec.mfe_points, 5.0);
        assert!(rec.mae_partial);
    }
}
