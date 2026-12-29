# GP Rust NQ — guarded FirstPullback bot for NQ (E-mini), Rust, TopstepX via ProjectX Gateway API

The GP strategy: session VWAP with sigma bands. When price stretches beyond
±1.8σ and prints its first pullback back toward VWAP, the bot enters in the
direction of the extension. Stop is anchored just beyond VWAP (clamped 4–12
ticks, hard-capped at 50 points from entry); target is the prior bar's extreme
or 1.5×ATR, whichever is further. Once a trade works +1.5 points, the stop
moves to breakeven (+1 tick) and then trails.

Includes:
- 50-point initial-stop cap (MAX_INITIAL_STOP_POINTS).
- Broker-verified protective-stop modifies: if a breakeven/trailing modify is
  rejected, the bot verifies the live stop at the broker. It exits at market
  only when the verified live stop is worse than breakeven or absent; when the
  live stop already protects the trade it retries the modify instead.
- MAE/MFE logging on every closed trade.
- -$1,000 broker-rebased daily kill switch and a $200 hourly guard.
- Adopt-and-resume: position state persists to disk (nq_sessions/); after a
  restart the bot adopts its own open trade and resumes managing it.
- Fail-closed account binding: the bot refuses to start on any account other
  than the one pinned in src/config.rs.

SHIPS SAFE: DRY_RUN = true and the account binding is blanked in
src/config.rs. Before any live use: set REQUIRED_ACCOUNT_ID /
REQUIRED_ACCOUNT_NAME to your own account, put your own ProjectX credentials
in .env (see .env.example), and test on a practice account first. Contract is
CON.F.US.ENQ.H27 (March 2027) in config — roll it when it expires.

Build: cargo build --release ; tests: cargo test --release (88 pass out of the box; 3 live-path mock-venue tests are marked #[ignore] while DRY_RUN is true — they run once you set DRY_RUN = false when binding your own account).
Run: ./target/release/es-bot --nq

NOTE: running the identical build in sync with another copy on another
account is coordinated trading under Topstep rules — penalties run to
permanent ban with balance forfeited. Sharing the code is not the violation;
running it in sync is.
