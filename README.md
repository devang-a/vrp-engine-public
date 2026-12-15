# `vrp-engine` — Rust Single-Engine + Python Orchestration NSE Algorithmic Platform

Isolated sibling repository to `ai-portfolio` for **NSE Equity Intraday (`MIS` — Margin Intraday Square-off)** and **Index F&O (`NIFTY`, `BANKNIFTY`, `SENSEX`)** strategy research, live market-data capture, and durable paper execution.

> **Public Read-Only Showcase:** This repository is a sanitized, read-only public snapshot of the `vrp-engine` engineering platform (Rust single-engine core, native Protobuf feed collector, SEBI April 2026 risk firewall, durable SQLite WAL, FastAPI Web Cockpit, and calibration/chaos-stress infrastructure). Proprietary production strategy presets, overnight multi-index research scripts, and live infrastructure identifiers are intentionally omitted.
>
> **Safety Mode (`config/policy.json`):** Strictly **`paper_only`** (`live_execution_enabled = false`). Zero live real-money orders.

---

## Architecture

- **Rust Single Engine ([`rust/crates/daytrader-core`](rust/crates/daytrader-core) + [`daytrader-cli`](rust/crates/daytrader-cli)):**
  - Sole canonical owner of fixed-point integer prices (`FixedPrice`, `i64` scaled `1e4`, zero IEEE-754 drift), compile-time algebraic `OrderState` OMS (Order Management System), adaptive emergency-flatten chase/re-pricing, and strict **BUY-before-SELL** entry / **SHORT-cover-before-BUY-wing-release** exit multi-leg basket coordination.
  - Exact 2026 Indian statutory & brokerage charge calculator (`kotak_api_zero` ₹0/order brokerage + statutory, and Zerodha ₹20/leg), SEBI hedged SPAN margin estimator, and Black-76 Greeks/IV (Implied Volatility) solver.
  - Synchronous **SEBI April 2026 Risk Firewall** (`≤ 8 OPS` orders/sec, `≤ 15 OPM` orders/min, ASM/ESM exclusion, 3% fat-finger price collar, naked option short block, atomic paired `CE+PE` delta-notional check, `15:10 IST` no-new-entries cutoff, `15:12 IST` hard auto-flatten, daily loss/trailing drawdown kill switches).
  - Executable NIFTY VRP (Volatility Risk Premium) baseline presets (`v2` intraday 0-DTE benchmark; legacy `v1`/`v3-smart`/`v4-kotak-smart` retained for comparison). Proprietary production presets are omitted from this public showcase.
  - Sub-5s parallel archive audit (`fast-fno-audit`, `fast-fno-chained-audit`, `scan-archive-day`), durable commit-before-ack SQLite WAL (Write-Ahead Log) sessions (`paper-session`, `live-paper-stream`, `paper-session-verify`), and versioned JSONL RPC boundary **`daytrader-cli engine-batch`** (`src/daytrader/engine_cli.py`).
- **Native Read-Only Feed Collector ([`rust/crates/daytrader-feed`](rust/crates/daytrader-feed)):**
  - Independently buildable Upstox API v3 WebSocket Protobuf collector (zero dependency on `daytrader-cli`). Captures NIFTY spot, live India VIX (`NSE:IDX:INDIAVIX`), top 10 liquid equities, and nearest-expiry NIFTY ATM±10 option chains with full 5-level L2 depth into date-partitioned `data/archive/date=YYYY-MM-DD/` shards.
- **Lean Python Orchestration Layer ([`src/daytrader/`](src/daytrader/)):**
  - Zero duplicate simulator (the legacy Python simulator/OMS/risk/strategy classes were deleted in the Nov 27 single-engine cutover).
  - Owns policy loading (`data/config.py`), strictly read-only bridge to `ai-portfolio/data/derived/eq_daily.sqlite` (`?mode=ro`), Upstox v3 read-only adapter & `record-daemon` supervisor, strictly read-only **`KotakNeoClient`** & **`kotak-shadow-check`** (order-write methods unconditionally reject before transport), real-time **`live-paper`** NRML tick-tailing daemon, offline **`pre-market-regime`** forward macro calendar gate (Union Budget / RBI MPC / US FOMC), **`post-session-audit`** atomic immutable publication, local-only **`127.0.0.1` FastAPI Web Cockpit**, and SSRF-hardened fail-open **Telegram / HTTPS Webhook alerts** (`ops/alerts.py`).

---

## Safety Guarantees

- **`live_execution_enabled = false`** in [`config/policy.json`](config/policy.json), enforced by Rust's shared execution-policy validator across every executable paper path, Python's config loader, and read-only broker adapters.
- **Zero secrets in repo, logs, or diagnostics:** Upstox Analytics Token, Kotak Neo read-only credentials, and alert tokens live strictly in macOS Keychain (`vrp-engine-upstox`, `vrp-engine-kotak`, `vrp-engine-alerts`) or `chmod 600` runtime env files outside the repo.
- **Strict isolation from `ai-portfolio`:** Daily NSE DB is opened exclusively in SQLite read-only URI mode (`?mode=ro`).
- **SEBI & Session Invariants:** Hard `≤ 8 OPS` cap, no unprotected `MARKET` or `SL-M` orders (all converted to marketable `LIMIT` orders with explicit collars), `15:10 IST` no-new-entries cutoff, `15:12 IST` hard auto-flatten (8 minutes ahead of broker `15:20 IST` MIS square-off). Overnight `NRML` (Normal/Carry-Forward) carry is permitted exclusively for verified hedged `> 0 DTE` (Days to Expiry) condors with `100%` 0-DTE margin verified; Equity MIS, 0-DTE options, and orphaned legs still unconditionally flatten at `15:12 IST`.
- **Honest P&L Attribution:** Every audit and replay reports **Gross P&L** (at simulated fill prices, already including slippage), **Slippage Drag**, **2026 Statutory/Brokerage Fees**, and **Net P&L** separately.

---

## Public Baseline Presets & Calibration

- **Included Public Presets:**
  - **`v2-0dte` (Intraday Benchmark):** 0-DTE expiry-day intraday Iron Condor (`0.8%` offset, `250-pt` wings, `+45%` profit target).
  - **Control / Legacy Presets (`v1`, `v3-smart`, `v4-kotak-smart`):** Available via `--include-legacy-presets` for historical comparison and execution-layer benchmarking.
  - *(Note: Proprietary production strategy presets and multi-index discovery research scripts are intentionally excluded from this public showcase.)*
- **Calibration & Realism Gates Passed (`2026-11-26` → `2026-12-02`):**
  - **Index F&O Calibration:** **`5 / 5`** sessions qualified (`7.49M` VM / `8.13M` total valid ticks; median live spreads `₹0.35` / `11.82 bps` ATM, `12.29 bps` Near-OTM, `13.67 bps` Wing).
  - **Equity MIS Friction:** **`5 / 5`** sessions qualified (`10 / 10` liquid equities, median half-spreads `0.37–1.09 bps`).
  - **Track A L2 Realism:** `0` WS clock inversions across `22,492` raw frames, `2.56–2.99s` opening quote sync, and **`₹0.00` extra 5-level L2 sweep slippage beyond L1** at median & p90 for 1 lot (`65` qty).

---

## Quickstart & Verification Commands

### 1. Build & Run Full Test Suites
```sh
# Rust workspace tests (124 tests) + release binaries (daytrader-cli & daytrader-feed)
cd rust && cargo test --workspace && cargo build --release --workspace

# Python suite with system Python (skips optional FastAPI/ML tests if uninstalled)
PYTHONPATH=src python3 -m unittest discover -s tests -v

# Full Python suite (182 tests, 0 skips) using local research/cockpit venv
PYTHONPATH=src data/research/ml-venv/bin/python -m unittest discover -s tests -v

# Synthetic deterministic demo & micro-benchmark
PYTHONPATH=src python3 -m daytrader.cli replay-demo
cd rust && cargo run --release --bin daytrader-cli -- bench 100
```

### 2. Read-Only Data Checks & Live Market Recorder
```sh
# Verify Upstox v3 read-only Analytics Token & live NIFTY option chain
PYTHONPATH=src python3 -m daytrader.cli upstox-check
PYTHONPATH=src python3 -m daytrader.cli nse-candidates --limit 10

# Build native collector independently (no daytrader-cli required) and run smoke test
(cd rust && cargo build --release -p daytrader-feed)
PYTHONPATH=src python3 -m daytrader.cli record-daemon --smoke-test --duration-sec 15

# Run foreground or PTY-safe detached read-only recorder (with optional caffeinate on macOS)
PYTHONPATH=src python3 -m daytrader.cli record-daemon --max-capture-mb 2048
PYTHONPATH=src python3 -m daytrader.cli record-daemon --detach --duration-sec 172800 --max-capture-mb 2048
```
`record-daemon` waits outside weekdays `09:15–15:30 IST`, checks NSE's REST market status (handling exchange holidays), captures NIFTY spot, India VIX, top 10 liquid equities, and ATM±10 option chains, and writes replay-compatible `date=YYYY-MM-DD/ws_ticks-*.jsonl.gz` + raw 5-level depth `raw/upstox_v3-*.jsonl.gz` shards (indexed in `catalog.sqlite`). It never starts a strategy or places orders.

### 3. Real-Time Live Paper Daemon, Pre-Market Gate & Read-Only Kotak Shadow Check
```sh
# Offline deterministic pre-market & forward overnight macro calendar gate
PYTHONPATH=src python3 -m daytrader.cli pre-market-regime --date 2026-12-07 --overnight-target-date 2026-12-08

# Strictly read-only Kotak Neo v2 check & baseline Iron Condor 4-leg / SPAN margin shadow verification
PYTHONPATH=src python3 -m daytrader.cli kotak-check
PYTHONPATH=src python3 -m daytrader.cli kotak-shadow-check --spot 25670 --expiry 2026-12-08

# Run real-time paper-only daemon tailing finalized shards with SQLite WAL recovery
PYTHONPATH=src python3 -m daytrader.cli live-paper --preset v2 --with-kotak-shadow

# Replay a captured date once through live-paper and verify WAL integrity
PYTHONPATH=src python3 -m daytrader.cli live-paper --date 2026-12-01 --drain-existing
```

### 4. Post-Session Audit, Local Web Cockpit & Alerts
```sh
# Sub-5s parallel Rust post-session audit (calibration + friction + baseline v2 replay)
PYTHONPATH=src python3 -m daytrader.cli post-session-audit --date 2026-12-02
# Include retired presets (v1, v3-smart, v4-kotak-smart) or full per-tick SQLite WAL verification:
PYTHONPATH=src python3 -m daytrader.cli post-session-audit --date 2026-12-01 --include-legacy-presets
PYTHONPATH=src python3 -m daytrader.cli post-session-audit --date 2026-12-01 --full-wal

# Launch local-only (127.0.0.1) FastAPI Web Cockpit (install optional deps via requirements-cockpit.txt)
PYTHONPATH=src data/research/ml-venv/bin/python -m daytrader.cli cockpit --host 127.0.0.1 --port 8765

# Verify configured Telegram / HTTPS Webhook push alerts (fail-open, SSRF-hardened)
PYTHONPATH=src python3 -m daytrader.cli alert-test
```

### 5. Cloud VM (GCP Mumbai) & Google Drive Archive Ops
The automated read-only cloud stack runs on GCP Mumbai (`daytrader-recorder`, static Indian IP `203.0.113.10`, schedule `daytrader-nse-hours` Mon–Fri `08:45–16:15 IST`) via three `systemd` units — `daytrader-recorder.service` (feed collection), `daytrader-live-paper.timer` (`09:05 IST` paper soak), and `daytrader-post-close.timer` (`15:35 IST` `scripts/vm-post-close.sh` packing, auditing, uploading to personal `drive.file`-scoped Google Drive via `rclone`, and verified pruning):

```sh
# Pull new captured dates from Mumbai VM to local data/archive/ (wakes VM if stopped, stops it after)
./scripts/sync-cloud-archive.sh --all --wake

# Manage local-to-Google Drive daily .tar + SHA-256 manifest backups
./scripts/archive-gdrive.sh status
./scripts/archive-gdrive.sh verify --all
```

---

## How Far We've Come (Evolution & Research Journey)

Every failed hypothesis, execution defect, and architectural milestone is preserved in full — including exact datasets, caveats, reproducible legacy commands, and verified P&L breakdowns — in **[`docs/RESEARCH_HISTORY.md`](docs/RESEARCH_HISTORY.md)**:

| Phase | Milestone | Scope & Key Outcome |
| :--- | :--- | :--- |
| **Phase 1** | `orb-v1` Walk-Forward Equity MIS | `2.32M` 1m bars (`10` stocks, `544` usable sessions). All `9` ORB variants lost; selector chose **cash** (`₹0` across `424` eval sessions). Surfaced 3 execution defects. |
| **Phase 2** | Execution Hardening & `development-v4` | Fixed duplicate exits, missing pending reservations, and throttled flatten retries (`23 → 0` non-flat sessions). `54` rules & `18` ridge models failed profitability gate (`−₹197` / `−₹855` net). |
| **Phase 3** | Nominal Prices & Nonlinear ML (`v5`–`v9`) | Built corporate-action-adjusted nominal archives (`+2.65M` pre-period bars, `2022–2024`). Boosted-tree/forest/transfer (`transfer-v9`) failed net profitability (`−₹274` net). |
| **Phase 4** | Context, Pairs, Filings & XBRL (`v10`–`v13`) | Added India VIX/sector context (`257k` bars), bank pairs (`pairs.rs`), `12,099` NSE announcements (`events-v12`), and `324` standalone XBRL filings (`financial-v13`). All rejected; root-caused to megacap 1m move-vs-friction mismatch (`18–36 bps` move vs `~20.1 bps` RT cost). |
| **Phase 5** | Durable WAL (`v14`) & 83-Stock R&D (`v15`–`v17`) | Shipped SQLite commit-before-ack WAL (`paper-session`). Audited `~16.5M` 1m bars across `83` equities (`broad-v15`, `exhaustion-v16`, `holdout-v17`); `catalyst-v15` failed decisively on untouched 30-stock holdout (`−₹3,038` std / `−₹4,090` 2× stress). |
| **Phase 6** | Index F&O VRP (`v1`–`v4`), Cloud VM & Rust Rewrite | Pivoted to NIFTY VRP (`₹1L` book, VIX > RV on `97.3%` of sessions). Deleted `15` legacy Python simulator files (`−4,322` lines) into the **Rust single-engine** (`engine-batch`), built local Web Cockpit, and launched automated GCP Mumbai VM capture + Drive backups. |
| **Phase 7** | `5 / 5` Calibration, Parallel Audits & Live Paper Infra | Cut audit runtime `>100×` (`fast-fno-audit`, `4.25s`), passed both `5 / 5` calibration gates & Track A L2 realism, built `live-paper` + `kotak-shadow-check` + `KotakNeoLiveVenue` (10k chaos-stressed, paper-gated) + Telegram alerts on Mumbai VM. *(Proprietary production strategy omitted from public showcase.)* |

---

## Repository Layout

- [`rust/crates/daytrader-core/`](rust/crates/daytrader-core/) — Canonical fixed-point money, OMS, SEBI Risk Firewall, 2026 costs & SEBI margins, Black-76 Greeks/IV, VRP strategies, fast parallel/chained audits, and SQLite WAL journal.
- [`rust/crates/daytrader-cli/`](rust/crates/daytrader-cli/) — Native CLI binary (`engine-batch`, `fast-fno-audit`, `fast-fno-chained-audit`, `live-paper-stream`, `paper-session`, `paper-session-verify`, `scan-archive-day`, `replay-demo`, `replay-archive`, `bench`, legacy research commands).
- [`rust/crates/daytrader-feed/`](rust/crates/daytrader-feed/) — Independent native Upstox v3 WebSocket Protobuf collector.
- [`src/daytrader/`](src/daytrader/) — Lean Python CLI, Rust RPC bridge (`engine_cli.py`), data/feed adapters (`data/`), real-time `live-paper` & read-only Kotak client (`execution/`), local FastAPI Web Cockpit (`cockpit/`), fail-open push alerts (`ops/alerts.py`), and calibration/audit/research orchestration (`research/`).
- [`config/`](config/) — `policy.json` (hard paper-only safety policy) and primary-source corporate-action schedules (`corporate_actions*.json`).
- [`scripts/`](scripts/) — Cloud VM post-close pipeline (`vm-post-close.sh`), VM archive pull (`sync-cloud-archive.sh`), and Google Drive archive sync/verify (`archive-gdrive.sh`).
- [`docs/`](docs/) — [`RESEARCH_HISTORY.md`](docs/RESEARCH_HISTORY.md) (preserved research chronicle), [`REWRITE_RUST_SINGLE_ENGINE_PLAN.md`](docs/REWRITE_RUST_SINGLE_ENGINE_PLAN.md), and [`LEARNING_ROADMAP.md`](docs/LEARNING_ROADMAP.md).
- [`tests/`](tests/) — Python unit, RPC, cockpit, alert, live-paper, and adversarial publication test suites.
