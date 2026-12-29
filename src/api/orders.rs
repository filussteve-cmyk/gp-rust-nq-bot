use anyhow::Result;
use reqwest::Client;
use uuid::Uuid;
use crate::config::{API, DRY_RUN};
use crate::types::Direction;

/// Build a custom order tag that is unique per attempt. The broker rejects a
/// reused tag ("Specified custom tag is already in use"), and the old
/// second-resolution timestamp tags collided whenever two orders landed in
/// the same second (seen Nov 18, 2026 during the exit retry storm). Millis
/// plus a random suffix make collisions practically impossible.
fn unique_tag(prefix: &str) -> String {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let suffix = Uuid::new_v4().simple().to_string();
    format!("{prefix}_{millis}_{}", &suffix[..8])
}

/// Test hook (Dec 8, 2026): when MOCK_API_URL is set (mock-harness tests
/// only), order calls go to the mock server instead of the venue. Unset in
/// production — behavior identical to before.
fn api_base() -> String {
    std::env::var("MOCK_API_URL").unwrap_or_else(|_| API.to_string())
}

/// The venue's answer to a single order modify (Dec 24, 2026).
/// `Rejected` carries the venue's error message — TopstepX rejects a
/// stop modify whose price is already through the market ("Invalid
/// price. Price is outside allowed range"), and that case must be
/// distinguishable from "no working order found": the first means the
/// exit the stop represents is already due, the second is usually
/// transient (bracket not yet visible / already filled).
#[derive(Debug, Clone, PartialEq)]
pub enum ModifyOutcome {
    Accepted,
    Rejected(String),
    NoMatchingOrder,
}

/// Result of a protective stop modify attempt, verified at the broker
/// (Dec 24, 2026). `verified` is the ground truth the strategy acts on:
/// a fresh open-orders lookup after the attempt showed the working
/// stop at the intended price. `outcome` is what the venue said to the
/// modify call itself; `live_stop` is the working stop price the
/// verification lookup found. `live_stop_known` says whether the
/// verification lookup itself succeeded (Dec 24, 2026 refinement):
/// `live_stop = Some(p)` with known=true = a working stop sits at p;
/// `live_stop = None` with known=true = the lookup succeeded and NO
/// working stop exists (verified absent); `live_stop = None` with
/// known=false = the lookup failed, so the live stop is UNKNOWN —
/// never read as "landed", and never ground for an exit decision.
#[derive(Debug, Clone, PartialEq)]
pub struct StopModifyReport {
    pub outcome: ModifyOutcome,
    pub live_stop: Option<f64>,
    pub live_stop_known: bool,
    pub verified: bool,
}

/// The working stop price for a position's close side in an
/// open-orders payload: the type-4 (stop) order on this contract whose
/// side closes a position in `dir` (a long closes with a sell, side 1;
/// a short with a buy, side 0), still working (status 0/1).
pub fn working_stop_price_in(
    orders: &[serde_json::Value],
    contract_id: &str,
    dir: Direction,
) -> Option<f64> {
    let expected_close_side = if dir == Direction::Long { 1 } else { 0 };
    orders
        .iter()
        .find(|o| {
            o["contractId"].as_str().unwrap_or("") == contract_id
                && o["type"].as_i64() == Some(4)
                && o["side"].as_i64() == Some(expected_close_side)
                && matches!(o["status"].as_i64(), Some(0) | Some(1))
        })
        .and_then(|o| o["stopPrice"].as_f64())
}

pub struct OrderClient<'a> {
    pub client: &'a Client,
    pub bearer: String,
    pub account_id: i64,
    pub contract_id: String,
}

impl<'a> OrderClient<'a> {
    pub async fn place_market(
        &self,
        action: &str,
        size: u32,
        sl_price: Option<f64>,
        tp_price: Option<f64>,
        ref_price: f64,
    ) -> Result<serde_json::Value> {
        let side = if action.to_uppercase() == "BUY" { 0 } else { 1 };

        // Account has Auto OCO Brackets enabled — sending bracket fields in the
        // order request is rejected by the platform ("Brackets cannot be used
        // with Position Brackets"). Place a plain market order; Auto OCO will
        // create the brackets automatically, and we immediately modify them to
        // the strategy's desired SL/TP prices (see update_stop / update_tp calls
        // in order_manager after entry).
        let p = serde_json::json!({
            "accountId": self.account_id,
            "contractId": self.contract_id,
            "type": 2,
            "side": side,
            "size": size,
            "customTag": unique_tag("B"),
        });

        tracing::info!("ORDER -> {action} {size} @ MKT | ref={ref_price:.2} sl={sl_price:?} tp={tp_price:?}");

        if DRY_RUN {
            tracing::info!("[DRY RUN] {p}");
            return Ok(serde_json::json!({ "success": true, "orderId": 999 }));
        }

        let resp: serde_json::Value = self
            .client
            .post(format!("{}/Order/place", api_base()))
            .header("Authorization", &self.bearer)
            .json(&p)
            .send()
            .await?
            .json()
            .await?;

        if resp["success"].as_bool().unwrap_or(false) {
            tracing::info!("Order placed: {}", resp["orderId"]);
        } else {
            tracing::warn!("Order failed: {resp}");
        }
        Ok(resp)
    }

    /// Place a limit entry order. Unlike market orders this fills at the exact
    /// signal price (zero slippage when filled). The caller must poll
    /// `active_orders()` until the order disappears (filled/cancelled) and then
    /// read the fill price from the open position.
    pub async fn place_entry_limit(
        &self,
        action: &str,
        size: u32,
        limit_price: f64,
    ) -> Result<serde_json::Value> {
        let side = if action.to_uppercase() == "BUY" { 0 } else { 1 };
        let p = serde_json::json!({
            "accountId": self.account_id,
            "contractId": self.contract_id,
            "type": 1,   // Limit
            "side": side,
            "size": size,
            "limitPrice": limit_price,
            "customTag": unique_tag("ENTRY"),
        });
        tracing::info!("ENTRY LIMIT -> {action} {size} @ {limit_price:.2}");
        if DRY_RUN {
            return Ok(serde_json::json!({ "success": true, "orderId": 996 }));
        }
        let resp: serde_json::Value = self.client
            .post(format!("{}/Order/place", api_base()))
            .header("Authorization", &self.bearer)
            .json(&p)
            .send().await?.json().await?;
        if resp["success"].as_bool().unwrap_or(false) {
            tracing::info!("Entry limit placed: order_id={}", resp["orderId"]);
        } else {
            tracing::warn!("Entry limit rejected: {resp}");
        }
        Ok(resp)
    }

    pub async fn place_stop(
        &self,
        action: &str,
        size: u32,
        stop_price: f64,
    ) -> Result<serde_json::Value> {
        let side = if action.to_uppercase() == "BUY" { 0 } else { 1 };
        let p = serde_json::json!({
            "accountId": self.account_id,
            "contractId": self.contract_id,
            "type": 4,
            "side": side,
            "size": size,
            "stopPrice": stop_price,
            "customTag": unique_tag("SL"),
        });
        tracing::info!("BRACKET SL -> {action} {size} Stop @ {stop_price:.2}");
        if DRY_RUN {
            return Ok(serde_json::json!({ "success": true, "orderId": 998 }));
        }
        let resp: serde_json::Value = self.client
            .post(format!("{}/Order/place", api_base()))
            .header("Authorization", &self.bearer)
            .json(&p)
            .send().await?.json().await?;
        if resp["success"].as_bool().unwrap_or(false) {
            tracing::info!("SL bracket placed: {}", resp["orderId"]);
        } else {
            tracing::warn!("SL bracket failed: {resp}");
        }
        Ok(resp)
    }

    pub async fn place_limit(
        &self,
        action: &str,
        size: u32,
        limit_price: f64,
    ) -> Result<serde_json::Value> {
        let side = if action.to_uppercase() == "BUY" { 0 } else { 1 };
        let p = serde_json::json!({
            "accountId": self.account_id,
            "contractId": self.contract_id,
            "type": 1,
            "side": side,
            "size": size,
            "limitPrice": limit_price,
            "customTag": unique_tag("TP"),
        });
        tracing::info!("BRACKET TP -> {action} {size} Limit @ {limit_price:.2}");
        if DRY_RUN {
            return Ok(serde_json::json!({ "success": true, "orderId": 997 }));
        }
        let resp: serde_json::Value = self.client
            .post(format!("{}/Order/place", api_base()))
            .header("Authorization", &self.bearer)
            .json(&p)
            .send().await?.json().await?;
        if resp["success"].as_bool().unwrap_or(false) {
            tracing::info!("TP bracket placed: {}", resp["orderId"]);
        } else {
            tracing::warn!("TP bracket failed: {resp}");
        }
        Ok(resp)
    }

    pub async fn cancel(&self, order_id: i64) -> Result<bool> {
        if DRY_RUN {
            return Ok(true);
        }
        let resp: serde_json::Value = self
            .client
            .post(format!("{}/Order/cancel", api_base()))
            .header("Authorization", &self.bearer)
            .json(&serde_json::json!({ "accountId": self.account_id, "orderId": order_id }))
            .send()
            .await?
            .json()
            .await?;
        Ok(resp["success"].as_bool().unwrap_or(false))
    }

    /// Modify a working order, reporting the venue's answer faithfully
    /// (Dec 24, 2026). The old bool return collapsed a venue rejection
    /// (success=false, e.g. "Invalid price. Price is outside allowed
    /// range" — TopstepX rejects a stop modify whose price is already
    /// through the market) into the same `false` as "no order found",
    /// and the caller logged it at debug only. That silence is what let
    /// the Dec 22/23, 2026 breakeven modifies fail unnoticed while the
    /// trades rode the 50-pt server stop. A rejection now carries the
    /// venue's error message so the caller can surface it.
    pub async fn modify(&self, order_id: i64, stop_price: Option<f64>, limit_price: Option<f64>) -> Result<ModifyOutcome> {
        if DRY_RUN {
            return Ok(ModifyOutcome::Accepted);
        }
        let mut p = serde_json::json!({ "accountId": self.account_id, "orderId": order_id });
        if let Some(sp) = stop_price { p["stopPrice"] = sp.into(); }
        if let Some(lp) = limit_price { p["limitPrice"] = lp.into(); }

        let resp: serde_json::Value = self
            .client
            .post(format!("{}/Order/modify", api_base()))
            .header("Authorization", &self.bearer)
            .json(&p)
            .send()
            .await?
            .json()
            .await?;
        if resp["success"].as_bool().unwrap_or(false) {
            Ok(ModifyOutcome::Accepted)
        } else {
            let msg = resp["errorMessage"]
                .as_str()
                .map(|s| s.to_string())
                .unwrap_or_else(|| resp.to_string());
            Ok(ModifyOutcome::Rejected(msg))
        }
    }

    pub async fn active_orders(&self) -> Result<Vec<serde_json::Value>> {
        let resp = self
            .client
            .post(format!("{}/Order/searchOpen", api_base()))
            .header("Authorization", &self.bearer)
            .json(&serde_json::json!({ "accountId": self.account_id }))
            .send()
            .await?;

        if resp.status().as_u16() == 401 {
            tracing::warn!("active_orders: 401 Unauthorized");
            return Ok(vec![]);
        }

        let text = resp.text().await?;
        if text.trim().is_empty() {
            return Ok(vec![]);
        }

        let val: serde_json::Value = serde_json::from_str(&text)?;
        Ok(val["orders"].as_array().cloned().unwrap_or_default())
    }

    #[allow(dead_code)]
    pub async fn search_orders(
        &self,
        start_ts: &str,
        end_ts: Option<&str>,
    ) -> Result<Vec<serde_json::Value>> {
        let mut body = serde_json::json!({
            "accountId": self.account_id,
            "startTimestamp": start_ts,
        });
        if let Some(end) = end_ts {
            body["endTimestamp"] = end.into();
        }
        let resp: serde_json::Value = self
            .client
            .post(format!("{}/Order/search", api_base()))
            .header("Authorization", &self.bearer)
            .json(&body)
            .send()
            .await?
            .json()
            .await?;
        Ok(resp["orders"].as_array().cloned().unwrap_or_default())
    }

    /// Find and modify the SL bracket order for the current position
    /// direction, then VERIFY at the broker that the working stop
    /// actually sits at the intended price (Dec 24, 2026 fix — see
    /// StopModifyReport). The old bool version trusted the modify call
    /// and treated every failure the same; a rejected breakeven modify
    /// on Dec 22/23, 2026 left two trades riding the 50-pt stop to
    /// ~-$1,000 exits because nobody checked whether the stop had moved.
    pub async fn update_stop(&self, dir: Direction, new_stop: f64) -> Result<StopModifyReport> {
        let orders = self.active_orders().await?;
        let expected_close_side = if dir == Direction::Long { 1 } else { 0 };
        let mut outcome = ModifyOutcome::NoMatchingOrder;
        for o in &orders {
            if o["contractId"].as_str().unwrap_or("") == self.contract_id
                && o["type"].as_i64() == Some(4)
                && o["side"].as_i64() == Some(expected_close_side)
                && matches!(o["status"].as_i64(), Some(0) | Some(1))
            {
                let oid = o["id"].as_i64().unwrap_or(0);
                match self.modify(oid, Some(new_stop), None).await? {
                    ModifyOutcome::Accepted => {
                        tracing::info!("Server stop updated to {new_stop:.2}");
                        outcome = ModifyOutcome::Accepted;
                        break;
                    }
                    rejected => {
                        // Keep the rejection (a later matching order —
                        // there should be exactly one working stop — may
                        // still accept), but never let it pass silently.
                        outcome = rejected;
                    }
                }
            }
        }
        // Verify with a fresh lookup: the venue's working stop price is
        // the only trustworthy answer to "did the modify land?". A
        // failed lookup leaves the live stop UNKNOWN (live_stop None,
        // live_stop_known false) — the caller treats that as not
        // landed, never as landed, and (refinement) never as grounds
        // for an exit: only a KNOWN live stop can ground one.
        let (live_stop, live_stop_known) = match self.active_orders().await {
            Ok(fresh) => (working_stop_price_in(&fresh, &self.contract_id, dir), true),
            Err(e) => {
                tracing::warn!("update_stop: verification lookup failed: {e}");
                (None, false)
            }
        };
        let verified = live_stop
            .map(|p| (p - new_stop).abs() < crate::config::TICK_SIZE / 2.0)
            .unwrap_or(false);
        if matches!(outcome, ModifyOutcome::Accepted) && !verified {
            tracing::warn!(
                "update_stop: venue accepted the modify to {new_stop:.2} but the working stop verifies as {live_stop:?} — treating as NOT landed"
            );
        }
        Ok(StopModifyReport { outcome, live_stop, live_stop_known, verified })
    }

    /// Find and modify the TP bracket order for the current position direction.
    pub async fn update_tp(&self, dir: Direction, new_tp: f64) -> Result<bool> {
        let orders = self.active_orders().await?;
        let expected_close_side = if dir == Direction::Long { 1 } else { 0 };
        for o in &orders {
            if o["contractId"].as_str().unwrap_or("") == self.contract_id
                && o["type"].as_i64() == Some(1)
                && o["side"].as_i64() == Some(expected_close_side)
                && matches!(o["status"].as_i64(), Some(0) | Some(1))
            {
                let oid = o["id"].as_i64().unwrap_or(0);
                match self.modify(oid, None, Some(new_tp)).await? {
                    ModifyOutcome::Accepted => {
                        tracing::info!("Server TP updated to {new_tp:.2}");
                        return Ok(true);
                    }
                    ModifyOutcome::Rejected(msg) => {
                        tracing::warn!("Server TP modify to {new_tp:.2} rejected by venue: {msg}");
                    }
                    ModifyOutcome::NoMatchingOrder => {}
                }
            }
        }
        Ok(false)
    }

    /// Cancel all bracket orders (SL + TP) for the given position direction.
    pub async fn cancel_all_brackets(&self, dir: Direction) -> Result<()> {
        let orders = self.active_orders().await?;
        let expected_close_side = if dir == Direction::Long { 1 } else { 0 };
        for o in &orders {
            if o["contractId"].as_str().unwrap_or("") == self.contract_id
                && matches!(o["type"].as_i64(), Some(1) | Some(4))
                && o["side"].as_i64() == Some(expected_close_side)
                && matches!(o["status"].as_i64(), Some(0) | Some(1))
            {
                let oid = o["id"].as_i64().unwrap_or(0);
                let _ = self.cancel(oid).await;
            }
        }
        Ok(())
    }

    /// Cancel every working order for this contract on this account, any
    /// side/type (SL + TP brackets, plus any stale entry limit). Used when a
    /// position closes by any path and at startup: SL and TP are independent
    /// explicit orders, so a flat account must have zero working orders or the
    /// survivor can open an unintended position. Returns the cancelled ids.
    pub async fn cancel_all_working_orders(&self) -> Result<Vec<i64>> {
        let orders = self.active_orders().await?;
        let mut cancelled = Vec::new();
        for o in &orders {
            if o["contractId"].as_str().unwrap_or("") == self.contract_id
                && matches!(o["status"].as_i64(), Some(0) | Some(1))
            {
                let oid = o["id"].as_i64().unwrap_or(0);
                let otype = o["type"].as_i64().unwrap_or(-1);
                let side = o["side"].as_i64().unwrap_or(-1);
                match self.cancel(oid).await {
                    Ok(true) => {
                        tracing::info!("Cancelled surviving working order id={oid} type={otype} side={side}");
                        cancelled.push(oid);
                    }
                    Ok(false) => tracing::warn!(
                        "Cancel rejected for surviving working order id={oid} type={otype} side={side}"
                    ),
                    Err(e) => tracing::warn!(
                        "Cancel failed for surviving working order id={oid}: {e}"
                    ),
                }
            }
        }
        Ok(cancelled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unique_tags_never_collide_within_same_second() {
        // Nov 18, 2026: two close orders inside one second reused the tag
        // "B_<secs>" and the second was rejected as a duplicate. Tags must
        // be unique per attempt even in rapid succession.
        let a = unique_tag("B");
        let b = unique_tag("B");
        let c = unique_tag("B");
        assert_ne!(a, b);
        assert_ne!(b, c);
        assert_ne!(a, c);
        assert!(a.starts_with("B_"));
    }

    #[test]
    fn working_stop_price_finds_the_close_side_stop() {
        // Dec 24, 2026: the modify verification lookup. A long closes
        // with a SELL stop (side 1); a short with a BUY stop (side 0).
        let orders = vec![
            json!({ "id": 1, "contractId": "CON.F.US.ENQ.H27", "type": 1, "side": 1, "status": 1, "limitPrice": 27030.0 }),
            json!({ "id": 2, "contractId": "CON.F.US.ENQ.H27", "type": 4, "side": 1, "status": 1, "stopPrice": 26950.0 }),
            json!({ "id": 3, "contractId": "CON.F.US.ENQ.H27", "type": 4, "side": 0, "status": 1, "stopPrice": 27060.0 }),
        ];
        assert_eq!(
            working_stop_price_in(&orders, "CON.F.US.ENQ.H27", Direction::Long),
            Some(26950.0)
        );
        assert_eq!(
            working_stop_price_in(&orders, "CON.F.US.ENQ.H27", Direction::Short),
            Some(27060.0)
        );
    }

    #[test]
    fn working_stop_price_ignores_filled_wrong_contract_and_tp() {
        // A filled stop (status 2), a stop on another contract, and a
        // TP limit must never read as the working stop — verification
        // would otherwise report a dead modify as landed.
        let orders = vec![
            json!({ "id": 1, "contractId": "CON.F.US.ENQ.H27", "type": 4, "side": 1, "status": 2, "stopPrice": 26950.0 }),
            json!({ "id": 2, "contractId": "CON.F.US.ES.Z26", "type": 4, "side": 1, "status": 1, "stopPrice": 6900.0 }),
            json!({ "id": 3, "contractId": "CON.F.US.ENQ.H27", "type": 1, "side": 1, "status": 0, "limitPrice": 27030.0 }),
        ];
        assert_eq!(
            working_stop_price_in(&orders, "CON.F.US.ENQ.H27", Direction::Long),
            None
        );
        assert_eq!(working_stop_price_in(&[], "CON.F.US.ENQ.H27", Direction::Short), None);
    }
}
