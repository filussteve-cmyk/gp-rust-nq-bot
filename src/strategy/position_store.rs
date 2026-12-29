//! Persisted open-position state (Dec 14, 2026 — adopt-and-resume).
//!
//! The bot's position state normally lives only in process memory, so a
//! restart used to make every open server position look like a foreign
//! "orphan" — and the sync loop auto-closed it at market. On Dec 14,
//! 2026 the live bot died mid-trade (WebSocket reset); the watcher
//! restart's sync closed the surviving short for -$1,293.78 and
//! cancelled its server-side stop/target brackets.
//!
//! This store fixes that: the order manager writes the open position to
//! disk on every change (entry, stop/TP modify, scale-out) and clears it
//! on close. After a restart, sync compares the server position against
//! the persisted record. A match is ADOPTED — management resumes with
//! the server brackets left in place. A mismatch is NEVER closed: the
//! position and its orders are left untouched, entries halt, and an
//! ORPHAN-HOLD alert is logged for manual review.
//!
//! What adoption can and cannot reconstruct: direction, size, entry,
//! current SL/TP, bracket order ids, entry VWAP / TP buffer (so TP
//! drift resumes), scale-out state, and entry bar/timestamp (so the
//! time stop keeps its age) all persist. The best-price-since-entry
//! (`bp`) does NOT: it restarts at the entry price, so trailing-stop
//! progression re-derives from post-restart price action. The working
//! server stop is the persisted (possibly already trailed) SL, so no
//! protection is lost — only further tightening waits for price to make
//! a new best versus entry. Intraday P&L/equity series are not
//! persisted either; the broker P&L rebase rebuilds daily P&L, and the
//! hourly-lockdown window restarts empty.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::{DATA_DIR, TICK_SIZE};
use crate::types::Direction;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PersistedPosition {
    pub version: u32,
    pub pos_uuid: Uuid,
    pub account_id: i64,
    pub contract_id: String,
    pub dir: Direction,
    /// Contracts originally opened.
    pub size: u32,
    /// Contracts still open (drops on scale-out; this is what the
    /// server reports, so the adoption match compares against it).
    pub contracts_remaining: u32,
    pub entry_price: f64,
    /// Current stop/target as last placed or modified — the levels the
    /// server brackets should be sitting at.
    pub sl: f64,
    pub tp: f64,
    pub entry_order_id: Option<i64>,
    pub sl_order_id: Option<i64>,
    pub tp_order_id: Option<i64>,
    pub entry_ts_secs: u64,
    pub bar_idx: i64,
    pub entry_vwap: f64,
    pub tp_buffer_ticks: f64,
    pub scale1_done: bool,
}

/// On-disk store for the single open position (the bot trades one
/// position at a time). Writes are atomic — temp file in the same
/// directory, fsync, rename — so a crash mid-write can never leave a
/// torn record behind. The in-memory cache is the runtime source; the
/// file is loaded once at startup.
pub struct PositionStore {
    path: PathBuf,
    cache: Mutex<Option<PersistedPosition>>,
}

impl PositionStore {
    pub fn new(path: PathBuf) -> Self {
        Self { path, cache: Mutex::new(None) }
    }

    /// The live store location: the bot's data dir (created by main).
    pub fn default_path() -> PathBuf {
        Path::new(DATA_DIR).join("open_position.json")
    }

    /// Load the state file into the cache. A missing file is normal
    /// (flat). A corrupt file is logged and treated as no state — the
    /// position, if any, then takes the hold path, never a close.
    pub fn init(&self) {
        let loaded = match std::fs::read_to_string(&self.path) {
            Ok(text) => match serde_json::from_str::<PersistedPosition>(&text) {
                Ok(rec) => {
                    tracing::info!(
                        "Position store: loaded persisted {:?} position (uuid={}, entry {:.2}, SL {:.2}, TP {:.2}) — adoption candidate on first sync",
                        rec.dir, rec.pos_uuid, rec.entry_price, rec.sl, rec.tp
                    );
                    Some(rec)
                }
                Err(e) => {
                    tracing::error!(
                        "Position store: state file {} is unreadable ({e}) — treating as no state; any open position will be HELD, not closed",
                        self.path.display()
                    );
                    None
                }
            },
            Err(_) => None,
        };
        *self.cache.lock().unwrap() = loaded;
    }

    pub fn current(&self) -> Option<PersistedPosition> {
        self.cache.lock().unwrap().clone()
    }

    /// Persist a position change. On write failure the cache is left
    /// unchanged and the error returned — the caller logs it; trading
    /// continues, degraded to hold-on-restart for this trade.
    pub fn save(&self, rec: &PersistedPosition) -> std::io::Result<()> {
        write_atomic(&self.path, &serde_json::to_string_pretty(rec).unwrap_or_default())?;
        *self.cache.lock().unwrap() = Some(rec.clone());
        Ok(())
    }

    /// Clear the record (position closed by any path). Idempotent.
    pub fn clear(&self) {
        *self.cache.lock().unwrap() = None;
        match std::fs::remove_file(&self.path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => tracing::warn!("Position store: failed to remove {}: {e}", self.path.display()),
        }
    }
}

fn write_atomic(path: &Path, contents: &str) -> std::io::Result<()> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let tmp = path.with_extension("json.tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(contents.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)
}

/// True when the server-reported position is the persisted one: same
/// direction, same open size, and an average price within one tick of
/// the recorded entry (fills land on the tick grid; the recorded entry
/// IS the fill, so anything beyond a tick is a different trade).
pub fn positions_match(
    rec: &PersistedPosition,
    server_dir: Option<Direction>,
    server_size: u32,
    server_avg_price: Option<f64>,
) -> bool {
    let (Some(dir), Some(avg)) = (server_dir, server_avg_price) else {
        return false;
    };
    dir == rec.dir
        && server_size == rec.contracts_remaining
        && (avg - rec.entry_price).abs() <= TICK_SIZE + 1e-9
}

/// Whether the persisted bracket orders are still working on the venue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BracketCheck {
    /// The recorded stop order is among the open orders.
    Verified,
    /// Could not check (lookup failed, or no stop id was recorded) —
    /// adoption proceeds; the bot's local bracket-breach fallback in
    /// the tick handler still watches the SL/TP levels.
    Unverifiable,
    /// The lookup succeeded and the recorded stop order is gone —
    /// the brackets are not intact, so the position is not adopted.
    Missing,
}

/// The reconcile decision for a server position the running process did
/// not open. There is deliberately no Close outcome: an unmatched
/// position is held for manual review, never auto-closed.
#[derive(Debug, Clone, PartialEq)]
pub enum ReconcileDecision {
    Adopt(PersistedPosition),
    Hold(&'static str),
}

pub fn decide_reconcile(
    persisted: Option<&PersistedPosition>,
    account_id: i64,
    contract_id: &str,
    server_dir: Option<Direction>,
    server_size: u32,
    server_avg_price: Option<f64>,
    brackets: BracketCheck,
) -> ReconcileDecision {
    let Some(rec) = persisted else {
        return ReconcileDecision::Hold("no persisted position state on disk");
    };
    if rec.account_id != account_id || rec.contract_id != contract_id {
        return ReconcileDecision::Hold("persisted state is for a different account/contract");
    }
    if server_dir.is_none() {
        return ReconcileDecision::Hold("server position side is not a recognized direction");
    }
    if server_avg_price.is_none() {
        return ReconcileDecision::Hold("server position reports no average price to verify against");
    }
    if !positions_match(rec, server_dir, server_size, server_avg_price) {
        return ReconcileDecision::Hold("server position does not match persisted state");
    }
    if brackets == BracketCheck::Missing {
        return ReconcileDecision::Hold("persisted stop order is no longer working on the venue");
    }
    ReconcileDecision::Adopt(rec.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_record() -> PersistedPosition {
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

    fn temp_store(tag: &str) -> (PositionStore, PathBuf) {
        let dir = std::env::temp_dir().join(format!("posstore-test-{}-{}", tag, Uuid::new_v4()));
        let path = dir.join("open_position.json");
        (PositionStore::new(path.clone()), path)
    }

    #[test]
    fn store_roundtrip_write_load_clear() {
        let (store, path) = temp_store("roundtrip");
        let rec = sample_record();
        assert_eq!(store.current(), None);

        store.save(&rec).unwrap();
        assert!(path.exists(), "state file must exist after save");
        assert_eq!(store.current(), Some(rec.clone()));

        // A fresh store over the same path (the restart case) loads it.
        let store2 = PositionStore::new(path.clone());
        store2.init();
        assert_eq!(store2.current(), Some(rec));

        store2.clear();
        assert!(!path.exists(), "state file must be gone after clear");
        assert_eq!(store2.current(), None);
        // Clearing again is a no-op, not an error.
        store2.clear();
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn store_write_is_atomic_and_leaves_no_tmp() {
        let (store, path) = temp_store("atomic");
        let mut rec = sample_record();
        store.save(&rec).unwrap();
        rec.sl = 26600.00;
        store.save(&rec).unwrap();
        assert!(path.exists());
        assert!(
            !path.with_extension("json.tmp").exists(),
            "temp file must be renamed away, not left behind"
        );
        // The file on disk parses back to the latest record.
        let text = std::fs::read_to_string(&path).unwrap();
        let back: PersistedPosition = serde_json::from_str(&text).unwrap();
        assert_eq!(back.sl, 26600.00);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn store_corrupt_file_loads_as_no_state() {
        let (store, path) = temp_store("corrupt");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "{not json").unwrap();
        store.init();
        assert_eq!(store.current(), None);
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn match_exact_and_within_one_tick() {
        let rec = sample_record();
        assert!(positions_match(&rec, Some(Direction::Short), 1, Some(26468.75)));
        // One tick of average-price wobble still matches.
        assert!(positions_match(&rec, Some(Direction::Short), 1, Some(26469.00)));
        assert!(positions_match(&rec, Some(Direction::Short), 1, Some(26468.50)));
    }

    #[test]
    fn match_rejects_different_trade() {
        let rec = sample_record();
        // Two ticks away is a different fill.
        assert!(!positions_match(&rec, Some(Direction::Short), 1, Some(26469.25)));
        // Wrong direction, wrong size, unreadable side, no price.
        assert!(!positions_match(&rec, Some(Direction::Long), 1, Some(26468.75)));
        assert!(!positions_match(&rec, Some(Direction::Short), 2, Some(26468.75)));
        assert!(!positions_match(&rec, None, 1, Some(26468.75)));
        assert!(!positions_match(&rec, Some(Direction::Short), 1, None));
    }

    #[test]
    fn reconcile_adopts_on_match() {
        let rec = sample_record();
        let d = decide_reconcile(
            Some(&rec), 18447721, "CON.F.US.ENQ.H27",
            Some(Direction::Short), 1, Some(26468.75), BracketCheck::Verified,
        );
        assert_eq!(d, ReconcileDecision::Adopt(rec.clone()));
        // Unverifiable brackets do not block adoption (the local
        // bracket-breach fallback still watches the levels).
        let d = decide_reconcile(
            Some(&rec), 18447721, "CON.F.US.ENQ.H27",
            Some(Direction::Short), 1, Some(26468.75), BracketCheck::Unverifiable,
        );
        assert_eq!(d, ReconcileDecision::Adopt(rec));
    }

    #[test]
    fn reconcile_holds_without_match() {
        let rec = sample_record();
        // No state file at all — the foreign/manual position case.
        assert!(matches!(
            decide_reconcile(None, 18447721, "CON.F.US.ENQ.H27",
                Some(Direction::Short), 1, Some(26468.75), BracketCheck::Verified),
            ReconcileDecision::Hold(_)
        ));
        // State for another account.
        assert!(matches!(
            decide_reconcile(Some(&rec), 12345678, "CON.F.US.ENQ.H27",
                Some(Direction::Short), 1, Some(26468.75), BracketCheck::Verified),
            ReconcileDecision::Hold(_)
        ));
        // Entry price does not match.
        assert!(matches!(
            decide_reconcile(Some(&rec), 18447721, "CON.F.US.ENQ.H27",
                Some(Direction::Short), 1, Some(26500.00), BracketCheck::Verified),
            ReconcileDecision::Hold(_)
        ));
        // Brackets gone even though the position matches.
        assert!(matches!(
            decide_reconcile(Some(&rec), 18447721, "CON.F.US.ENQ.H27",
                Some(Direction::Short), 1, Some(26468.75), BracketCheck::Missing),
            ReconcileDecision::Hold(_)
        ));
    }
}
