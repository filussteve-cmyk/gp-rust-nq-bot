use anyhow::Result;
use chrono::{Datelike, NaiveTime, Timelike, Utc, Weekday};
use chrono_tz::America::New_York;
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, RwLock};
use tokio_tungstenite::tungstenite::Message;

use crate::api::history::backfill;
use crate::config::HUB;
use crate::market::session::Session;
use crate::types::{AppState, BarEvent, DomLevel, LiveQuote, TickEvent};

const SIGNALR_SEP: char = '\x1e';

/// Seconds without ANY message on the market WebSocket (data, SignalR
/// type-6 keepalive, or ping) before the stream is declared dead and
/// re-negotiated. The bot answers server pings but never sends its own
/// and never checked liveness, so a silent drop (no FIN/RST/Close — proxy
/// or server just stops delivering) left `read.next()` blocked forever
/// while `connected` still read true: Dec 7, 2026 the feed froze ~5–6 min
/// after start twice (09:15 start → stall ~09:20; 09:27 restart → stall
/// ~09:33), and Dec 2, 2026 it was dead 15:13–15:42 ET while the log
/// stayed fresh. SignalR sends type-6 keepalives every ~15s (server
/// default) and market data is near-continuous during RTH, so 90s of
/// total silence is far outside normal operation — and well under the
/// external watcher's 5-min feed-stall rule, so the bot now heals itself
/// in ~90s instead of waiting for a process restart.
const FEED_SILENCE_TIMEOUT_SECS: u64 = 90;

/// True when the feed has been silent at least the timeout, given the
/// instant of the last received message (any frame counts as liveness).
fn feed_is_silent(last_msg: std::time::Instant, now: std::time::Instant) -> bool {
    now.duration_since(last_msg).as_secs() >= FEED_SILENCE_TIMEOUT_SECS
}

/// Seconds without a TRADE message (GatewayTrade) on the market
/// WebSocket during RTH before the stream is declared dead and
/// re-negotiated. v1 watched ANY frame: SignalR type-6 keepalives reset
/// its timer, so when the server kept sending keepalives while market
/// data stopped, v1 never fired — Dec 7, 2026 PID 11727 (~7 min stall)
/// and PID 12772 (~8 min stall) both sat with a frozen feed,
/// connected=true, no "feed silent" line, until the external watcher
/// restarted them. The first v2 draft keyed on ANY data message, but
/// live evidence at ~10:23 ET Dec 7 showed the failure is narrower
/// still: the new instance's tape froze within ~1 minute of starting
/// while DOM bid/ask kept updating — the TRADES stream dies while
/// quotes/depth keep flowing. Quotes and depth therefore must NOT reset
/// the timer, or the fix fails exactly the way v1 did. Trades are what
/// form bars and drive signals, and NQ trades flow near-continuously
/// during RTH, so 60s of zero trades in market hours is a genuine
/// stall. 60s is under v1's 90s backstop and well under the watcher's
/// 5-min rule. Outside RTH data is legitimately sparse, so the trade
/// timeout is only armed during RTH (the anchor is kept fresh while
/// outside RTH so the first minutes of RTH get a full grace period,
/// not an immediate trip on a pre-open anchor).
const TRADE_SILENCE_TIMEOUT_SECS: u64 = 60;

/// Seconds to wait for SignalR type-3 completion messages for the three
/// subscribes before treating the subscription as failed. A missing
/// completion is only fatal when no trade has arrived since subscribing:
/// if trades ARE flowing the subscription plainly worked and a missing
/// completion is a server protocol quirk, not a failure — reconnecting a
/// healthy stream over that would loop forever. Outside RTH a missing
/// completion is likewise not fatal (the RTH trade timeout catches a dead
/// feed at the open). An explicit error inside a completion is always
/// fatal immediately.
const SUB_COMPLETION_TIMEOUT_SECS: u64 = 30;

/// True when no trade message has arrived for at least the trade timeout.
fn trade_is_silent(last_trade: std::time::Instant, now: std::time::Instant) -> bool {
    now.duration_since(last_trade).as_secs() >= TRADE_SILENCE_TIMEOUT_SECS
}

/// True when the parsed SignalR payload is a trade invocation
/// (server-to-client GatewayTrade call) with a non-empty arguments
/// array. Keepalives (type 6), completions (type 3), quotes, depth,
/// pings and anything else are NOT trades — the timer keys on trades
/// alone because the Dec 7 stalls killed the trades stream while
/// quotes/depth kept flowing.
fn is_trade_message(val: &serde_json::Value) -> bool {
    if val["type"].as_i64() != Some(1) {
        return false;
    }
    val["target"].as_str().unwrap_or("") == "GatewayTrade"
        && val["arguments"]
            .as_array()
            .map(|a| !a.is_empty())
            .unwrap_or(false)
}

/// Parse a SignalR completion message (type 3). Returns
/// (invocation_id, error) — error is Some(text) when the server
/// rejected the invocation, None on success. Returns None for
/// non-completion messages.
fn parse_completion(val: &serde_json::Value) -> Option<(String, Option<String>)> {
    if val["type"].as_i64() != Some(3) {
        return None;
    }
    let id = val["invocationId"].as_str()?.to_string();
    let err = val.get("error").and_then(|e| {
        if e.is_null() {
            None
        } else if let Some(s) = e.as_str() {
            Some(s.to_string())
        } else {
            Some(e.to_string())
        }
    });
    Some((id, err))
}

/// Topstep Gateway real-time events (Dec 9, 2026 — "Update to ProjectX
/// Gateway Real-Time Connections"). These arrive as SignalR invocations
/// on the MarketHub connection, usually with EMPTY arguments — so they
/// must be classified BEFORE the empty-args skip in the message loop,
/// or they are silently dropped and the bot sits on a dead feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayEvent {
    None,
    /// Another API-key session connected to MarketHub: market data
    /// stops but the session stays signed in. The fix is a fresh
    /// MarketHub connection + re-subscribe — exactly what run()'s
    /// reconnect loop does when connect_and_stream returns Err.
    MarketDataReplaced,
    /// Session revoked: the connection closes and the token is dead.
    /// The fix is re-authentication BEFORE reconnecting — run()
    /// invalidates the token so the loop-top refresh logs in again.
    SessionLogout,
}

/// Classify a parsed SignalR payload by its target. Matches on the
/// target string alone (any message type): these notifications carry
/// no data payload, and keepalives/completions carry no target.
pub fn classify_gateway_event(val: &serde_json::Value) -> GatewayEvent {
    match val["target"].as_str().unwrap_or("") {
        "GatewayMarketDataReplaced" => GatewayEvent::MarketDataReplaced,
        "GatewayLogout" => GatewayEvent::SessionLogout,
        _ => GatewayEvent::None,
    }
}

/// Backoff (seconds) after a MarketHub HTTP 429 before retrying.
/// The gateway caps connections per user; hammering it at the normal
/// 3s backoff would keep tripping the limit. 60s is above the normal
/// 30s backoff cap and far below the watcher's 5-min stall rule.
pub const RATE_LIMIT_BACKOFF_SECS: u64 = 60;

/// True when any error in the chain carries the HTTP 429 marker.
/// The marker is set by the negotiate check and by the WS handshake
/// mapper in proxy_ws; both sites write the literal "HTTP 429".
pub fn is_rate_limited_error(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.to_string().contains("HTTP 429"))
}

/// True when any error in the chain carries the GatewayLogout marker,
/// set when a GatewayLogout invocation is received.
pub fn is_session_revoked_error(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.to_string().contains("GatewayLogout"))
}

/// What run()'s reconnect loop does after connect_and_stream fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconnectAction {
    /// Normal failure: doubling backoff (3s, cap 30s).
    Backoff,
    /// MarketHub HTTP 429: fixed 60s backoff; do not hammer the limit.
    /// The old connection is already closed — connect_and_stream's
    /// socket halves drop when it returns, so at most one MarketHub
    /// connection is ever held.
    RateLimited,
    /// GatewayLogout: token revoked; invalidate + re-authenticate.
    SessionRevoked,
}

/// Pure decision table for the reconnect loop, so the three gateway
/// cases are unit-testable without a live server. Revocation wins
/// over rate-limiting: a dead token must never be retried as if the
/// connection were merely busy.
pub fn decide_reconnect_action(e: &anyhow::Error) -> ReconnectAction {
    if is_session_revoked_error(e) {
        ReconnectAction::SessionRevoked
    } else if is_rate_limited_error(e) {
        ReconnectAction::RateLimited
    } else {
        ReconnectAction::Backoff
    }
}

pub async fn run(
    client: Arc<Client>,
    token: Arc<tokio::sync::RwLock<crate::api::auth::TokenHandle>>,
    state: Arc<RwLock<AppState>>,
    bar_tx: broadcast::Sender<BarEvent>,
    tick_tx: broadcast::Sender<TickEvent>,
    contract: &'static str,
) {
    let mut backoff = 3u64;
    loop {
        {
            let mut th = token.write().await;
            if th.needs_refresh() {
                match crate::api::auth::login(&client).await {
                    Ok(new) => { *th = new; tracing::info!("Token refreshed"); }
                    Err(e) => { tracing::error!("Token refresh failed: {e}"); }
                }
            }
        }

        let bearer = token.read().await.bearer();
        let tok_str = token.read().await.token.clone();

        match connect_and_stream(&client, &bearer, &tok_str, &state, &bar_tx, &tick_tx, contract).await {
            Ok(_) => { backoff = 3; }
            Err(e) => {
                state.write().await.connected = false;
                match decide_reconnect_action(&e) {
                    ReconnectAction::SessionRevoked => {
                        // Session revoked: the token is dead even though
                        // it has not expired by time. Invalidate it so
                        // the loop-top refresh re-authenticates instead
                        // of reconnecting with the dead token.
                        token.write().await.invalidate();
                        tracing::warn!("GatewayLogout: session revoked — forcing re-authentication before reconnect");
                        backoff = 3;
                        tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
                    }
                    ReconnectAction::RateLimited => {
                        tracing::warn!("MarketHub rate limited (HTTP 429): {e} — backing off {RATE_LIMIT_BACKOFF_SECS}s");
                        backoff = 3;
                        tokio::time::sleep(tokio::time::Duration::from_secs(RATE_LIMIT_BACKOFF_SECS)).await;
                    }
                    ReconnectAction::Backoff => {
                        tracing::warn!("WS error: {e} — reconnecting in {backoff}s");
                        tokio::time::sleep(tokio::time::Duration::from_secs(backoff)).await;
                        backoff = (backoff * 2).min(30);
                    }
                }
            }
        }
    }
}

async fn connect_and_stream(
    client: &Client,
    bearer: &str,
    token: &str,
    state: &Arc<RwLock<AppState>>,
    bar_tx: &broadcast::Sender<BarEvent>,
    tick_tx: &broadcast::Sender<TickEvent>,
    contract: &str,
) -> Result<()> {
    // SignalR negotiate. MarketHub returns HTTP 429 past the per-user
    // connection limit (Dec 9, 2026 gateway change) — check the status
    // before parsing, or a 429 error body decodes as a negotiate
    // response with no connection token and the WS connect fails
    // opaquely. The 429 marker drives the 60s backoff in run().
    let resp = client
        .post(format!("{HUB}/negotiate?negotiateVersion=1&access_token={token}"))
        .send()
        .await?;
    if resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
        return Err(anyhow::anyhow!(
            "MarketHub negotiate rate limited (HTTP 429) — over the per-user connection limit"
        ));
    }
    let nego: serde_json::Value = resp.json().await?;

    let ct = nego["connectionToken"]
        .as_str()
        .or_else(|| nego["connectionId"].as_str())
        .unwrap_or("")
        .to_string();

    let ws_url = format!("wss://rtc.topstepx.com/hubs/market?id={ct}&access_token={token}");
    let (mut write, mut read) = crate::feed::proxy_ws::connect_ws_split(&ws_url).await?;

    // Handshake
    write.send(Message::Text(format!(r#"{{"protocol":"json","version":1}}{SIGNALR_SEP}"#))).await?;
    let _ = read.next().await; // consume handshake response

    state.write().await.connected = true;
    tracing::info!("WebSocket connected, running backfill...");

    // Backfill missed bars
    {
        let bearer_owned = bearer.to_string();
        let client_ref = client.clone();
        backfill(&client_ref, &bearer_owned, contract).await.ok();
    }

    // Subscribe (NQ bot, Nov 30: was hardcoded to config::CONTRACT = ES)
    let subs = [
        format!(r#"{{"type":1,"target":"SubscribeContractQuotes","arguments":["{contract}"],"invocationId":"1"}}{SIGNALR_SEP}"#),
        format!(r#"{{"type":1,"target":"SubscribeContractTrades","arguments":["{contract}"],"invocationId":"2"}}{SIGNALR_SEP}"#),
        format!(r#"{{"type":1,"target":"SubscribeContractMarketDepth","arguments":["{contract}"],"invocationId":"3"}}{SIGNALR_SEP}"#),
    ];
    for s in &subs { write.send(Message::Text(s.clone())).await?; }
    tracing::info!("✓ Live stream active ({}) + DOM", contract);
    let subs_sent_at = std::time::Instant::now();
    let mut pending_subs: std::collections::HashSet<&'static str> =
        ["1", "2", "3"].into_iter().collect();

    // Message loop — three liveness deadlines, earliest first. (v1) ANY
    // frame resets the 90s total-silence timer. (v2) Only TRADE messages
    // reset the 60s trade timer, armed during RTH: keepalives prove the
    // socket and quotes/depth prove their own streams, not the tape —
    // bars form from trades alone, so the trades stream is the ground
    // truth. (v2) The subscribe completions are watched for 30s. On any
    // deadline the connection is dropped so run()'s reconnect loop
    // re-negotiates a fresh session. `last_trade` starts at connect
    // time, so the trade timer also covers the startup watchdog: no
    // trade within 60s of "Live stream active" in RTH reconnects (the
    // ~1-min-after-start death pattern of Dec 7).
    let mut last_msg = std::time::Instant::now();
    let mut last_trade = std::time::Instant::now();
    let mut trade_seen = false;
    loop {
        // Outside RTH data is legitimately sparse: keep the anchor
        // fresh so RTH open gets a full grace period instead of an
        // immediate trip on a pre-open anchor.
        if !is_rth() {
            last_trade = std::time::Instant::now();
        }
        // Enforce the deadlines HERE, on every iteration — not only when
        // the read times out. A stream of keepalives/quotes returns from
        // read.next() before the timeout ever elapses, so a check that
        // lives only in the timeout branch would never run while the
        // trades stream is dead (caught by the v2 harness: the trade
        // timer fired once, then a phase-locked 1s keepalive cadence
        // starved it for 60s). The timeout below is only a wakeup to
        // guarantee the loop iterates when nothing arrives.
        if !pending_subs.is_empty()
            && subs_sent_at.elapsed().as_secs() >= SUB_COMPLETION_TIMEOUT_SECS
        {
            if trade_seen {
                // Trades are flowing: the subscription worked; the
                // server just doesn't send completions. Don't churn a
                // healthy stream over a protocol quirk.
                tracing::warn!(
                    "subscribe completions never arrived ({:?}) but trades are flowing — continuing",
                    pending_subs
                );
                pending_subs.clear();
            } else if is_rth() {
                tracing::warn!(
                    "no subscription completion in {}s and no trades during RTH — dropping connection to re-negotiate",
                    SUB_COMPLETION_TIMEOUT_SECS
                );
                return Err(anyhow::anyhow!("subscription completion timeout"));
            } else {
                // Outside RTH: don't churn. The RTH trade timeout
                // will catch a dead feed at the open.
                tracing::warn!(
                    "subscribe completions never arrived ({:?}) outside RTH — continuing",
                    pending_subs
                );
                pending_subs.clear();
            }
        } else if is_rth() && trade_is_silent(last_trade, std::time::Instant::now()) {
            let silent = last_trade.elapsed().as_secs();
            tracing::warn!("no trades for {silent}s during RTH — dropping connection to re-negotiate");
            return Err(anyhow::anyhow!("no trades for {silent}s"));
        } else if feed_is_silent(last_msg, std::time::Instant::now()) {
            let silent = last_msg.elapsed().as_secs();
            tracing::warn!("feed silent for {silent}s — dropping connection to re-negotiate");
            return Err(anyhow::anyhow!("feed silent for {silent}s"));
        }
        let v1_rem = FEED_SILENCE_TIMEOUT_SECS.saturating_sub(last_msg.elapsed().as_secs());
        let trade_rem = if is_rth() {
            TRADE_SILENCE_TIMEOUT_SECS.saturating_sub(last_trade.elapsed().as_secs())
        } else {
            u64::MAX
        };
        let completion_rem = if pending_subs.is_empty() {
            u64::MAX
        } else {
            SUB_COMPLETION_TIMEOUT_SECS.saturating_sub(subs_sent_at.elapsed().as_secs())
        };
        let wait_secs = v1_rem.min(trade_rem).min(completion_rem).max(1);
        let next = tokio::time::timeout(
            Duration::from_secs(wait_secs),
            read.next(),
        )
        .await;
        let msg = match next {
            Ok(Some(m)) => m,
            Ok(None) => break, // stream ended cleanly — reconnect via Ok path
            Err(_) => continue, // deadlines are enforced at the loop top
        };
        last_msg = std::time::Instant::now();
        let text = match msg? {
            Message::Text(t) => t,
            Message::Ping(d) => { write.send(Message::Pong(d)).await?; continue; }
            Message::Close(_) => return Err(anyhow::anyhow!("WS closed by server")),
            _ => continue,
        };

        for chunk in text.split(SIGNALR_SEP) {
            let chunk = chunk.trim();
            if chunk.is_empty() { continue; }
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(chunk) {
                // Subscription completions (type 3).
                if let Some((id, err)) = parse_completion(&val) {
                    if let Some(err) = err {
                        tracing::error!("subscription {id} rejected: {err} — dropping connection to re-negotiate");
                        return Err(anyhow::anyhow!("subscription {id} rejected: {err}"));
                    }
                    if pending_subs.remove(id.as_str()) {
                        tracing::info!("subscription {id} confirmed");
                    }
                    continue;
                }
                if val["type"].as_i64() == Some(6) { continue; } // keepalive — NOT a trade
                if is_trade_message(&val) {
                    last_trade = std::time::Instant::now();
                    trade_seen = true;
                }
                let target = val["target"].as_str().unwrap_or("");
                let args = val["arguments"].as_array().cloned().unwrap_or_default();

                // Topstep Gateway events (Dec 9, 2026): these
                // notifications usually carry EMPTY arguments — check
                // BEFORE the empty-args skip below, or they are
                // silently dropped. Replaced data stops the feed while
                // the socket stays up, so the only correct response is
                // to drop this connection: run() re-negotiates a fresh
                // MarketHub connection and re-subscribes. A logout
                // revokes the session: run() invalidates the token and
                // re-authenticates before reconnecting.
                match classify_gateway_event(&val) {
                    GatewayEvent::MarketDataReplaced => {
                        tracing::warn!("GatewayMarketDataReplaced: another API-key session took over MarketHub — data stopped, session still signed in; dropping this connection to re-negotiate and re-subscribe");
                        return Err(anyhow::anyhow!("market data replaced (GatewayMarketDataReplaced) — reconnecting to re-subscribe"));
                    }
                    GatewayEvent::SessionLogout => {
                        tracing::warn!("GatewayLogout: session revoked — dropping connection to re-authenticate");
                        return Err(anyhow::anyhow!("session revoked (GatewayLogout) — re-authenticating"));
                    }
                    GatewayEvent::None => {}
                }

                if args.is_empty() { continue; }

                let rth = is_rth();
                match target {
                    "GatewayTrade" => on_trade(args, rth, state, bar_tx, tick_tx).await,
                    "GatewayQuote" => on_quote(args, rth, state).await,
                    "GatewayDepth" => on_depth(args, state).await,
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

async fn on_trade(
    args: Vec<serde_json::Value>,
    rth: bool,
    state: &Arc<RwLock<AppState>>,
    bar_tx: &broadcast::Sender<BarEvent>,
    tick_tx: &broadcast::Sender<TickEvent>,
) {
    let dicts: Vec<&serde_json::Value> = args.iter().flat_map(|a| {
        if a.is_object() { vec![a] }
        else if let Some(arr) = a.as_array() { arr.iter().filter(|x| x.is_object()).collect() }
        else { vec![] }
    }).collect();

    let now = Utc::now();
    let mut st = state.write().await;
    st.last_feed_secs = now.timestamp() as u64;

    // Update live last price even outside RTH
    for td in &dicts {
        if let Some(p) = td["price"].as_f64() {
            st.live.last = p;
        }
    }

    st.rth = rth;

    // Ensure session exists
    let today = now.with_timezone(&New_York).format("%Y-%m-%d").to_string();
    if st.session.as_ref().map(|s| s.date != today).unwrap_or(true) {
        let loaded = Session::load(&today).ok();
        let sess = loaded.unwrap_or_else(|| Session::new(&today));
        st.session = Some(sess);
    }

    let sess = st.session.as_mut().unwrap();

    for td in &dicts {
        let price = match td["price"].as_f64() { Some(p) if p > 0.0 => p, _ => continue };
        let vol = td["volume"].as_f64().unwrap_or(1.0).max(1.0);
        let side = parse_side(&td["side"]);
        sess.add_trade(price, vol, &side, now);
    }

    let snap_price = sess.last;
    let snap_vwap = sess.vwap;
    let snap_vpoc = sess.vpoc;
    let snap_std = sess.vwap_std;
    let bar_idx = sess.bars.len() as i64 + if sess.cur_bar.is_some() { 1 } else { 0 };
    let bar_close_event = sess.bar_just_closed;
    sess.bar_just_closed = false;

    let spread = if sess.ask > 0.0 && sess.bid > 0.0 { sess.ask - sess.bid } else { 0.0 };
    let tod_mins = tod_minutes(&now);

    // TickEvent — every trade
    let tick_ev = TickEvent {
        price: snap_price, vwap: snap_vwap, vpoc: snap_vpoc, std: snap_std,
        bar_idx, rth, tod_mins, spread,
    };
    let _ = tick_tx.send(tick_ev);

    // BarEvent — only on bar close
    if bar_close_event && sess.bars.len() >= 2 {
        let bars = &sess.bars;
        let atr = sess.current_atr();
        let atr_slope = sess.get_atr_slope(10);
        let stable = sess.is_session_stable();

        let mom_5 = if bars.len() >= 5 { snap_price - bars[bars.len()-5].c } else { 0.0 };
        let velocity_10 = if bars.len() >= 10 { snap_price - bars[bars.len()-10].c } else { 0.0 };
        let recent5: Vec<_> = bars.iter().rev().take(5).collect();
        let av_v = recent5.iter().map(|b| b.v).sum::<f64>() / recent5.len() as f64;
        let av_r = recent5.iter().map(|b| b.h - b.l).sum::<f64>() / recent5.len() as f64;
        let cur_v = sess.cur_bar.as_ref().map(|b| b.v).unwrap_or(0.0);
        let cur_range = sess.cur_bar.as_ref().map(|b| b.h - b.l).unwrap_or(0.0);
        let vol_rel = if av_v > 0.0 { cur_v / av_v } else { 1.0 };
        let rng_rel = if av_r > 0.0 { cur_range / av_r } else { 1.0 };
        let cum_vol = sess.total_volume;
        let vol_60 = bars.iter().rev().take(60).map(|b| b.v).sum();
        let s_high = bars.iter().map(|b| b.h).fold(f64::NEG_INFINITY, f64::max).max(snap_price);
        let s_low = bars.iter().map(|b| b.l).fold(f64::INFINITY, f64::min).min(snap_price);
        let sess_pct = if s_high > s_low { (snap_price - s_low) / (s_high - s_low) } else { 0.5 };
        let poc_mig = {
            let hist: Vec<f64> = bars.iter().rev().take(20).map(|b| b.vpoc).collect();
            if hist.len() >= 2 { (hist[0] - hist[hist.len()-1]).abs() / 20.0 } else { 0.0 }
        };
        let sigma_exp = if sess.std_history.len() >= 5 && sess.std_history[sess.std_history.len()-5] > 0.0 {
            snap_std / sess.std_history[sess.std_history.len()-5]
        } else { 1.0 };
        let (prev_bar_o, prev_bar_h, prev_bar_l) = bars.last()
            .map(|b| (b.o, b.h, b.l))
            .unwrap_or((snap_price, snap_price, snap_price));
        let vpoc60 = sess.compute_vpoc60();
        let cum_delta_pct = sess.cum_delta / sess.total_volume.max(1.0);
        let vwap_slope = snap_vwap - bars.iter().rev().nth(1).map(|b| b.vwap).unwrap_or(snap_vwap);

        // Release write lock before sending
        drop(st);

        let bar_ev = BarEvent {
            bar_idx, price: snap_price, vwap: snap_vwap, vpoc: snap_vpoc,
            vpoc60, std: snap_std, vol: cur_v, bar_range: cur_range,
            tod_mins, vwap_dist: snap_price - snap_vwap,
            vpoc_dist: snap_price - snap_vpoc,
            vwap_slope, vwap_vpoc_dist: (snap_vwap - snap_vpoc).abs(),
            mom_5, velocity_10, vol_rel, rng_rel,
            cum_vol, vol_60, poc_mig, sess_pct,
            body_size: snap_price - prev_bar_o,
            wick_low: snap_price.min(prev_bar_l) - prev_bar_l,
            wick_high: prev_bar_h - snap_price.max(prev_bar_h),
            sigma_exp, prev_h: prev_bar_h, prev_l: prev_bar_l,
            atr_slope, atr, spread, cum_delta_pct, stable, rth,
        };
        let _ = bar_tx.send(bar_ev);
        return;
    }

    // Update live quote display
    st.live = LiveQuote { bid: sess.bid, ask: sess.ask, last: sess.last };
}

async fn on_quote(args: Vec<serde_json::Value>, _rth: bool, state: &Arc<RwLock<AppState>>) {
    let now = Utc::now();
    let mut st = state.write().await;
    st.last_feed_secs = now.timestamp() as u64;
    for item in &args {
        if !item.is_object() { continue; }
        if let Some(b) = item["bestBid"].as_f64() { if b > 0.0 { st.live.bid = b; } }
        if let Some(a) = item["bestAsk"].as_f64() { if a > 0.0 { st.live.ask = a; } }
        if st.live.bid > 0.0 && st.live.ask > 0.0 { st.live.last = (st.live.bid + st.live.ask) / 2.0; }
    }
    if let Some(ref mut sess) = st.session {
        for item in &args {
            if item.is_object() {
                let b = item["bestBid"].as_f64().unwrap_or(0.0);
                let a = item["bestAsk"].as_f64().unwrap_or(0.0);
                if b > 0.0 || a > 0.0 { sess.add_quote(b, a, now); }
            }
        }
    }
}

fn parse_side(val: &serde_json::Value) -> String {
    if let Some(n) = val.as_i64() {
        return match n { 1 => "BUY", 2 => "SELL", _ => "" }.to_string();
    }
    if let Some(s) = val.as_str() {
        let u = s.to_uppercase();
        return if ["B","BUY"].contains(&u.as_str()) { "BUY".to_string() }
            else if ["S","SELL","A"].contains(&u.as_str()) { "SELL".to_string() }
            else { u };
    }
    String::new()
}

async fn on_depth(args: Vec<serde_json::Value>, state: &Arc<RwLock<AppState>>) {
    // GatewayDepth payload: { timestamp, type, price, volume, currentVolume }
    // type: 1=Ask 2=Bid 3=BestAsk 4=BestBid 6=Reset 9=NewBestBid 10=NewBestAsk
    let mut st = state.write().await;
    for item in &args {
        if !item.is_object() { continue; }
        let dom_type = item["type"].as_i64().unwrap_or(0);
        let price = match item["price"].as_f64() { Some(p) if p > 0.0 => p, _ => continue };
        let volume = item["volume"].as_f64().unwrap_or(0.0);

        if dom_type == 6 {
            // Reset — clear the DOM
            st.dom.clear();
            continue;
        }

        let is_bid = matches!(dom_type, 2 | 4 | 9);
        let is_ask = matches!(dom_type, 1 | 3 | 10);
        if !is_bid && !is_ask { continue; }

        if let Some(level) = st.dom.iter_mut().find(|l| (l.price - price).abs() < 0.001) {
            if is_bid { level.bid_vol = volume; }
            if is_ask { level.ask_vol = volume; }
        } else {
            let mut level = DomLevel { price, bid_vol: 0.0, ask_vol: 0.0 };
            if is_bid { level.bid_vol = volume; }
            if is_ask { level.ask_vol = volume; }
            st.dom.push(level);
            // Keep DOM bounded — top 20 price levels sorted by price desc
            if st.dom.len() > 40 {
                st.dom.sort_by(|a, b| b.price.partial_cmp(&a.price).unwrap_or(std::cmp::Ordering::Equal));
                st.dom.truncate(40);
            }
        }
    }
}

pub fn is_rth() -> bool {
    // Harness-only: the e2e feed test forces RTH so the data-silence
    // timeout is armed regardless of wall-clock time.
    #[cfg(test)]
    if std::env::var_os("FEED_TEST_FORCE_RTH").is_some() {
        return true;
    }
    let now_et = Utc::now().with_timezone(&New_York);
    let t = now_et.time();
    let wd = now_et.weekday();
    let open = NaiveTime::from_hms_opt(9, 30, 0).unwrap();
    let close = NaiveTime::from_hms_opt(16, 0, 0).unwrap();
    !matches!(wd, Weekday::Sat | Weekday::Sun) && t >= open && t < close
}

fn tod_minutes(now: &chrono::DateTime<Utc>) -> i64 {
    let et = now.with_timezone(&New_York);
    let mins = et.hour() as i64 * 60 + et.minute() as i64;
    mins - (9 * 60 + 30)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feed_silence_boundary() {
        let now = std::time::Instant::now();
        assert!(!feed_is_silent(now, now));
        assert!(!feed_is_silent(now - Duration::from_secs(1), now));
        assert!(!feed_is_silent(now - Duration::from_secs(89), now));
        // Exactly at the timeout: silent.
        assert!(feed_is_silent(now - Duration::from_secs(90), now));
        assert!(feed_is_silent(now - Duration::from_secs(300), now));
    }

    #[test]
    fn silence_timeout_is_above_normal_cadence_and_below_watcher_rule() {
        // 1-min bars and ~15s SignalR keepalives: 90s of total silence is
        // far outside normal operation, and well under the external
        // watcher's 5-min feed-stall rule — the bot heals itself first.
        assert!(FEED_SILENCE_TIMEOUT_SECS > 60);
        assert!(FEED_SILENCE_TIMEOUT_SECS < 300);
    }

    #[test]
    fn trade_silence_boundary() {
        let now = std::time::Instant::now();
        assert!(!trade_is_silent(now, now));
        assert!(!trade_is_silent(now - Duration::from_secs(59), now));
        // Exactly at the timeout: silent.
        assert!(trade_is_silent(now - Duration::from_secs(60), now));
        assert!(trade_is_silent(now - Duration::from_secs(300), now));
    }

    #[test]
    fn trade_timeout_is_shorter_than_any_message_timeout() {
        // Trade silence must trip before the v1 total-silence backstop,
        // otherwise keepalives-only stalls would still wait 90s.
        assert!(TRADE_SILENCE_TIMEOUT_SECS < FEED_SILENCE_TIMEOUT_SECS);
        assert!(TRADE_SILENCE_TIMEOUT_SECS < 300);
        assert!(SUB_COMPLETION_TIMEOUT_SECS < TRADE_SILENCE_TIMEOUT_SECS);
    }

    #[test]
    fn keepalive_is_not_a_trade() {
        let ka = serde_json::json!({"type": 6});
        assert!(!is_trade_message(&ka));
    }

    #[test]
    fn trade_message_classification() {
        let trade = serde_json::json!({"type": 1, "target": "GatewayTrade", "arguments": [{"price": 27000.0}]});
        assert!(is_trade_message(&trade));
        // Quotes and depth are NOT trades: on Dec 7 the trades stream
        // died while DOM bid/ask kept updating, so letting quotes or
        // depth reset the timer would reproduce the v1 failure.
        let quote = serde_json::json!({"type": 1, "target": "GatewayQuote", "arguments": [{"bestBid": 1.0}]});
        assert!(!is_trade_message(&quote));
        let depth = serde_json::json!({"type": 1, "target": "GatewayDepth", "arguments": [{"price": 1.0}]});
        assert!(!is_trade_message(&depth));
        // Empty args: no trade.
        let empty = serde_json::json!({"type": 1, "target": "GatewayTrade", "arguments": []});
        assert!(!is_trade_message(&empty));
        // Unknown target: not a trade.
        let other = serde_json::json!({"type": 1, "target": "SomethingElse", "arguments": [{"x": 1}]});
        assert!(!is_trade_message(&other));
        // Completion: not a trade.
        let completion = serde_json::json!({"type": 3, "invocationId": "1"});
        assert!(!is_trade_message(&completion));
    }

    #[test]
    fn completion_parsing() {
        let ok = serde_json::json!({"type": 3, "invocationId": "2", "result": null});
        assert_eq!(parse_completion(&ok), Some(("2".to_string(), None)));
        let err = serde_json::json!({"type": 3, "invocationId": "1", "error": "unauthorized"});
        assert_eq!(
            parse_completion(&err),
            Some(("1".to_string(), Some("unauthorized".to_string())))
        );
        let not_completion =
            serde_json::json!({"type": 1, "target": "GatewayTrade", "arguments": [{}]});
        assert_eq!(parse_completion(&not_completion), None);
        let no_id = serde_json::json!({"type": 3, "result": null});
        assert_eq!(parse_completion(&no_id), None);
    }

    // --- Topstep Gateway change (Dec 9, 2026) ---

    #[test]
    fn gateway_event_classification() {
        // Both notifications usually arrive with EMPTY arguments —
        // the classifier must fire on the target alone, or the
        // message-loop empty-args skip would drop them.
        let replaced = serde_json::json!({"type": 1, "target": "GatewayMarketDataReplaced", "arguments": []});
        assert_eq!(classify_gateway_event(&replaced), GatewayEvent::MarketDataReplaced);
        let logout = serde_json::json!({"type": 1, "target": "GatewayLogout", "arguments": []});
        assert_eq!(classify_gateway_event(&logout), GatewayEvent::SessionLogout);
        // With arguments, and without a type field: still classified.
        let replaced_args = serde_json::json!({"type": 1, "target": "GatewayMarketDataReplaced", "arguments": [{}]});
        assert_eq!(classify_gateway_event(&replaced_args), GatewayEvent::MarketDataReplaced);
        let logout_no_type = serde_json::json!({"target": "GatewayLogout"});
        assert_eq!(classify_gateway_event(&logout_no_type), GatewayEvent::SessionLogout);
        // Data messages and protocol frames are NOT gateway events.
        let trade = serde_json::json!({"type": 1, "target": "GatewayTrade", "arguments": [{"price": 27000.0}]});
        assert_eq!(classify_gateway_event(&trade), GatewayEvent::None);
        let quote = serde_json::json!({"type": 1, "target": "GatewayQuote", "arguments": [{"bestBid": 1.0}]});
        assert_eq!(classify_gateway_event(&quote), GatewayEvent::None);
        let keepalive = serde_json::json!({"type": 6});
        assert_eq!(classify_gateway_event(&keepalive), GatewayEvent::None);
        let completion = serde_json::json!({"type": 3, "invocationId": "1"});
        assert_eq!(classify_gateway_event(&completion), GatewayEvent::None);
        let empty = serde_json::json!({});
        assert_eq!(classify_gateway_event(&empty), GatewayEvent::None);
    }

    #[test]
    fn reconnect_decision_table() {
        use anyhow::Context as _;
        // Plain failure: normal doubling backoff.
        let plain = anyhow::anyhow!("WS closed by server");
        assert_eq!(decide_reconnect_action(&plain), ReconnectAction::Backoff);
        assert!(!is_rate_limited_error(&plain));
        assert!(!is_session_revoked_error(&plain));
        // HTTP 429 (negotiate or WS handshake): 60s backoff.
        let limited = anyhow::anyhow!("MarketHub negotiate rate limited (HTTP 429) — over the per-user connection limit");
        assert_eq!(decide_reconnect_action(&limited), ReconnectAction::RateLimited);
        assert!(is_rate_limited_error(&limited));
        assert!(!is_session_revoked_error(&limited));
        // GatewayLogout: invalidate + re-authenticate.
        let revoked = anyhow::anyhow!("session revoked (GatewayLogout) — re-authenticating");
        assert_eq!(decide_reconnect_action(&revoked), ReconnectAction::SessionRevoked);
        assert!(is_session_revoked_error(&revoked));
        assert!(!is_rate_limited_error(&revoked));
        // Markers survive anyhow context wrapping (run() receives the
        // error after .await? propagation, which wraps it).
        let wrapped = anyhow::anyhow!("handshake failed")
            .context("MarketHub connection rate limited (HTTP 429) — over the per-user connection limit");
        let wrapped = wrapped.context("connect failed");
        assert_eq!(decide_reconnect_action(&wrapped), ReconnectAction::RateLimited);
        // Revocation wins over rate-limiting when both markers appear.
        let both = anyhow::anyhow!("session revoked (GatewayLogout) after HTTP 429");
        assert_eq!(decide_reconnect_action(&both), ReconnectAction::SessionRevoked);
    }

    #[test]
    fn rate_limit_backoff_bounds() {
        // 60s: above the normal 30s backoff cap (so a 429 is not
        // retried at the hot-loop pace) and far below the external
        // watcher's 5-min feed-stall rule.
        assert!(RATE_LIMIT_BACKOFF_SECS > 30);
        assert!(RATE_LIMIT_BACKOFF_SECS < 300);
    }
}
