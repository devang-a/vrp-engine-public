# `vrp-engine` — Research History & Evolution Chronicle

This document preserves the complete, honest research and engineering history of `vrp-engine` — including every rejected hypothesis, execution bug uncovered and fixed, data-quality audit, and architectural milestone — so we never lose track of what was tested, why failed ideas were retired, and how far the platform has come.

> **Anti-illusion rule:** Every figure below reports **Gross P&L** (at simulated fill prices, already including slippage), **Slippage Drag**, **2026 Statutory/Brokerage Fees**, and **Net P&L** separately. Previously inspected validation dates (`2026-01-01..2026-08-24`) are reused development validation, and the consumed `2026-08-25..2026-11-20` holdout is never tuned on or relabeled as unseen.

---

## Phase 1 — Long-History Equity MIS & Opening Range Breakout (`orb-v1`)

The initial equity research workflow downloaded historical 1-minute candles using calendar-month chunks, bounded retry/backoff, a single writer lock, and SQLite checkpoints containing file checksums (`backfill-history`). Successful chunks are skipped on resume; missing/corrupt shards are downloaded again; empty or failed chunks are reported rather than substituted. `backfill-history` excludes the current unfinished session and is separate from the smaller `backfill` command.

```sh
# Original fixed cohort selected using the 20 daily sessions available by 9 Aug 2024.
# Historical context is read-only; downloaded candles stay in this repo.
PYTHONPATH=src python3 -m daytrader.cli backfill-history \
  --from-date 2024-08-12 --to-date 2026-11-20 --universe-asof 2024-08-09
(cd rust && cargo build --release -p daytrader-cli)
PYTHONPATH=src python3 -m daytrader.cli walk-forward
```

- **First Archive:** `2,323,756` regular-session minute bars, `308` completed chunks, `0` failed/empty chunks.
- **Original 10-Stock Cohort:** `HDFCBANK`, `ICICIBANK`, `RELIANCE`, `RVNL`, `IRFC`, `TATAMOTORS`, `SBIN`, `AXISBANK`, `INFY`, and `HAL`, plus `NIFTY` as context. Cohort selection reads historical `daily_bars` symbols and turnover strictly before the first replay date (never joining today's rankings or surveillance metadata). Historical eligibility/surveillance, tick-size changes, and full-exchange survivorship coverage remained known limitations.
- **Data Completeness (`walk-forward`):** Recomputed causal session VWAP (Volume-Weighted Average Price), required all `375` regular-session minutes for every cohort member and `NIFTY`, reset ATR (Average True Range) history on open/previous-close gaps outside `0.75–1.33` and excluded affected days without fabricating synthetic bars. First-run quality: `565` source dates, `7` excluded, `14` warmup, `544` usable sessions.
- **Experiment Setup:** Ten choices — cash, a fixed-stop ORB (Opening Range Breakout) control (`09:21` entry), and eight ATR ORB variants (prior 14-session ATR × `0.5`/`1.0`, target `1.5`/`2.0` risk units, NIFTY alignment on/off). Risked `0.5%` of the daily-reset `₹25,000` book per entry, `0.3–3%` bounded stops, `09:30–14:00` adaptive entries, bar-close stops/targets, conservative next-bar-close fills with zero-volume fills blocked. Each fold selected highest training net P&L over the prior `120` usable sessions (requiring `≥ 20` fills and clean/flat books) and tested on the next `20` sessions; the final candidate was then evaluated on the reserved final `60` sessions plus doubled spread/impact stress.
- **Verdict (`data/research/runs/orb-v1-verified/{sealed-plan.json,results.json,results.html}`): REJECTED.** All nine trading variants lost money on development data; all `19` walk-forward folds and the final selection chose **cash**. Across `424` evaluation sessions, Gross P&L, Slippage Drag, 2026 Fees, and Net P&L were each `₹0` (`0` fills, clean/flat). Several development candidates also ended sessions with open positions, triggering an execution audit.
- **Provenance Note:** An initial run (`orb-v1/`) raced with a parallel native rebuild and carries a provenance warning. The snapshot-based reproduction (`orb-v1-verified/reproduction-audit.json`) matched every numeric result exactly and is recorded as a repeat, not a second unseen evaluation. The reserved `2026-08-25..2026-11-20` period remains permanently consumed.

---

## Phase 2 — Execution Hardening & Rule/Ridge Tuning (`development-v4`)

Auditing the non-flat `orb-v1` development sessions uncovered three real execution defects:
1. Concurrent strategy and system-flatten exits could double-close and reverse a position.
2. Pending orders did not reserve position slots or margin, allowing pre-fill oversubscription.
3. Hard-flatten exits rejected by the `8 OPS` (orders per second) velocity cap were left without retry.

**Fixes:** Preserved and enforced `reduce_only` semantics across order transitions, rejected forged risk-reducing flags, blocked duplicate exits and fills exceeding remaining broker position, reserved pending risk, and added firewall-compliant retry for uncovered exits. Across the original nine variants' development runs, non-flat sessions dropped from **`23` to `0`**.

```sh
# Commands operate strictly on development dates through 2026-08-24:
rust/target/release/daytrader-cli development-audit data/research/archive 2026-08-24
rust/target/release/daytrader-cli tune-development data/research/archive
rust/target/release/daytrader-cli learn-development data/research/archive
```

- **Comparison (`data/research/development-v4/`):** `54` rule configurations (VWAP reversion, failed-breakout fades, morning momentum) and `18` deterministic ridge regression models predicting ATR-scaled future returns using features known by `09:45` (zero future labels, no LLM/API calls in execution). Trained on `325` sessions through `2025-12-31` (`≥ 50` closed training trades on `≥ 50` sessions); evaluated on `159` reused development sessions (`2026-01-01..2026-08-24`).
- **Verdict: REJECTED.**
  - Selected active ridge model: `53` closed trades (`107` fills) — Gross `+₹36.90` (Slippage `₹251.70` already in Gross), Fees `₹234.13`, **Net `−₹197.23`**; double spread/impact Net `−₹408.44` (clean/flat).
  - Selected rule (failed-breakout fade): `59` closed trades (`118` fills) — Gross `−₹280.95` (Slippage `₹570.86` in Gross), Fees `₹574.47`, **Net `−₹855.42`**; double spread/impact Net `−₹1,351.67` (clean/flat).
- **Milestone Test Count:** `21` Rust / `27` Python tests passing.

---

## Phase 3 — Nominal Historical Prices, Cost-Aware Nonlinear ML & Transfer (`v5`–`v9`)

Because Upstox historical candles are corporate-action-adjusted (distorting historical position sizes, tick rounding, and price-level features), we constructed separate historical **nominal-price** archives (`data/research/nominal-v3/` and `data/research/long-history/nominal-v3/`) backed by explicit primary-source schedules (`config/corporate_actions.json`), leaving raw archives untouched. Independent daily extreme-price audits covered `4,834` later symbol-sessions and `260` older symbol-sessions; special demerger and incomplete sessions were excluded rather than filled.

We also backfilled a `2022-01-03..2024-08-09` pre-period archive (`2,650,264` minute bars; 10 stocks selected from 20 official December 2021 NSE daily reports, preserving ISIN identity across renames and quarantining 2 malformed source bars in `quarantined-source-bars.json`):

```sh
PYTHONPATH=src python3 -m daytrader.cli backfill-history \
  --archive-root data/research/long-history/archive \
  --context-db data/research/long-history/preperiod-context.sqlite \
  --corporate-actions config/corporate_actions.json --quarantine-malformed-source \
  --from-date 2022-01-03 --to-date 2024-08-09 --universe-asof 2021-12-31
```

`research/nonlinear.py` fit offline ridge, boosted-tree, and random-forest models to counterfactual net outcomes after estimated costs using whole-session chronological folds, then replayed signals through the frozen Rust risk/OMS engine with continuous `₹25,000` equity (no deposits):

```sh
# Optional offline ML environment (only needed for offline research scripts):
python3 -m venv data/research/ml-venv
data/research/ml-venv/bin/pip install -r requirements-research.txt
PYTHONPATH=src data/research/ml-venv/bin/python -m daytrader.research.nonlinear \
  --archive data/research/nominal-v3 --output data/research/nonlinear-v7b \
  --families extended --prehistory data/research/long-history/nominal-v3 \
  --window 750 --opening --morning-only
```

- **Outcomes (`nonlinear-v5*`, `v6`, `v7b`, `v8`, `transfer-v9`): REJECTED.**
  - `nonlinear-v8` multi-year selection failed qualification (`1` trade on later validation).
  - `transfer-v9` froze the sparse positive training classifier on `9` out of `10` unseen companies (`VEDL` quarantined for an unresolved price-scale discrepancy before evaluation, `0` replacements; `4,536` stock-sessions audited including `ZOMATO`/`ETERNAL` rename continuity): `10` closed trades — Gross `−₹196.85` (Slippage `₹68.79` in Gross), Fees `₹76.87`, **Net `−₹273.71`**; double-friction Net `−₹335.05` (clean/flat, failed profitability/sample/confidence gates).

---

## Phase 4 — Context, Bank Pairs, NSE Announcements & XBRL Financials (`v10`–`v13`)

We systematically tested four richer information sources before concluding whether 1-minute megacap Equity MIS carried usable edge:

1. **Market Context (`context-v10`, `data/market_context.py`):** Downloaded `168` chunks / `257,769` five-minute `IndiaVIX`, `NiftyBank`, and `NiftyIT` bars (`9` independent NSE probe audits passed). Across `16` frozen trials, the selected positive-training model (`156` closes, train Net `+₹847.52`) lost on reused `2026` validation: `64` closes — Gross `−₹556.50` (Slippage `₹471.93` in Gross), 2026 Fees `₹484.01`, **Net `−₹1,040.51`**; double-friction Net `−₹1,421.43` (clean/flat, **rejected**).
2. **Intraday Bank Pairs (`pairs-v11` / `pairs-v11-audit`, `pairs.rs`):** Causal prior-session beta and minute-specific residual calibration with entry TTL, partial-leg unwind, and reduce-only repricing. All `8` candidates lost on `2023–2025` selection; the most active completed `73` pairs (`146` leg closes) — Gross `−₹958.25`, Slippage `₹749.80`, Fees `₹950.55`, **Net `−₹1,908.79`** (below `100`-pair gate; **rejected**).
3. **Public NSE Corporate Announcements (`events-v12`, `data/announcements.py`, `research/event_features.py`):** Downloaded `247` quarterly public NSE filing chunks (`12,099` records across `13` cohort companies; `Tata` omitted due to demerger/rename ambiguity). Joined `13` causal category/count/recency features strictly after `max(filing_time, dissemination_time) + 60s`. Across `12` preregistered trials, the best new event model trained at `173` closes / `347` fills (Gross `+₹2,038.50`, Slippage `₹1,311.98`, Fees `₹1,456.78`, Net `+₹581.72`) — below the `v10` control; no event model qualified for later testing (**rejected**).
4. **Standalone XBRL Quarterly Financials (`financial-v13`, `data/financials.py`, `research/financial_features.py`):** Collected `39` metadata responses and `342` attachments (`324` valid filing instances covering `287` distinct issuer-quarters across `13` companies, strict `16 MiB` cap, whole-quarter standalone INR only, publication available at `max_timestamp + 5 min`). Added `12` causal numerical features (recency, profit margin, bounded YoY/QoQ revenue & profit growth). Every new financial variant lost training; best sufficiently active regressor trained `147` closes / `295` fills — Gross `+₹857.25` (Slippage `₹1,092.27` in Gross), 2026 Fees `₹1,223.55`, **Net `−₹366.30`** (**rejected**).

```sh
# Saved-result inspection / exact frozen resume for events-v12 and financial-v13:
PYTHONPATH=data/research/events-v12/run/frozen-src data/research/ml-venv/bin/python \
  -m daytrader.research.nonlinear --archive data/research/nominal-v3 \
  --output data/research/events-v12/run --families events \
  --prehistory data/research/long-history/nominal-v3 --window 750 \
  --opening --morning-only --selection-start-year 2023 \
  --context data/research/context-v10/context \
  --events data/research/events-v12/announcements

PYTHONPATH=data/research/financial-v13/run/frozen-src data/research/ml-venv/bin/python \
  -m daytrader.research.nonlinear --archive data/research/nominal-v3 \
  --output data/research/financial-v13/run --families financial \
  --prehistory data/research/long-history/nominal-v3 --window 750 \
  --opening --morning-only --selection-start-year 2023 \
  --context data/research/context-v10/context \
  --events data/research/events-v12/announcements \
  --financials data/research/financial-v13/source-v2
```

- **Milestone Test Count:** `28` Rust / `50` Python tests (`48` passing + `2` optional-ML skips on system Python).

---

## Phase 5 — Durable Paper WAL (`forward-v14`) & Broad-Universe Equity R&D (`v15`–`v17`)

### Edge-vs-Friction Diagnosis
Auditing `financial-v13/run/` explained *why* megacap 1-minute Equity MIS kept losing: on the 10-megacap cohort, median absolute raw move was only `18.0 bps` (30m) / `25.0 bps` (60m) / `36.0 bps` (120m) versus `~20.1 bps` round-trip friction, and model Pearson IC (Information Coefficient) vs raw move was `−0.0051` (train) / `−0.0058` (validation).

### Durable Forward Paper Engine (`forward-v14`)
- Hardened `RiskEngine` to reject risk-increasing entries on stale/future quotes (`> 10s`) while still allowing risk-reducing exits, and hardened `PaperMatchingEngine` to reject zero-depth or locked/crossed quotes (`bid >= ask`) and cap fills at displayed depth.
- Built the durable commit-before-ack SQLite WAL (Write-Ahead Log) session journal (`journal.rs`: `PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL`, single-writer exclusive lock, SHA-256 hash chain, idempotent retries, deterministic crash-restart verification) exposed via `daytrader-cli paper-session` and `paper-session-verify`.

### 83-Stock Broad-Universe Catalyst & Exhaustion Studies (`v15`–`v17`)
To test whether mid/high-beta catalyst stocks could beat Equity MIS friction, we downloaded, nominalized, and audited **60 brand-new causal liquid NSE equities** (`2024-08-12..2026-08-24`, `~16.5M` total 1m bars across `83` stocks; `30,177` stock-sessions audited with `0` discrepancies `> 0.5%`):
- `broad-v15` (`30` stocks, ranks 24–53, `config/corporate_actions_broad_v15.json`)
- `holdout-v17` (`30` untouched stocks, ranks 54–83, `config/corporate_actions_holdout_v17.json`)

**Rejected broad-universe screens:** 14 same-sector high-beta pairs (`+1.2 bps` gross / `−18.8 bps` net), 14 cross-sectional L/S factors (all `−8.8` to `−27.7 bps` net), Zarattini-Aziz High-RVOL ORB (Long `−24.9 bps` gross; Short failed 2× stress), and afternoon MIS liquidation cascade (`−6.5` to `−22.8 bps` net).

**Sealed `catalyst-v15` (`catalyst.rs`, `union_surge8_rvol30_st10`) & `exhaustion-v16`:**
- Looked promising on `existing-23` train (`2022–2025`: `201` closes, Net `+₹3,280.02`, 2× stress `+₹2,004.02`) and `existing-23` `2026` OOS (`46` closes, Net `+₹3,124.00`, 2× stress `+₹2,797.56`).
- Weakened on `broad-30` (`270` closes, Std Net `+₹224.87`, 2× stress `−₹887.74`).
- **Decisively failed on untouched `holdout-v17` (`30` never-seen stocks, `2024-08..2026-08`):** `226` closes — Gross `−₹1,860.20` (Slippage `₹1,021.24`), Fees `₹1,178.08`, **Std Net `−₹3,038.29`**, **2× Stress `−₹4,090.18`**.
- `exhaustion-v16` trained `+₹1,771.66` std on 53 stocks (`2022–2025`), then failed `2026` (`61` closes, Net `−₹614.33`, 2× Stress `−₹898.78`).
- **Verdict: EQUITY MIS 1-MINUTE OHLCV REJECTED FOR PROMOTION.**

---

## Phase 6 — Pivot to Index F&O VRP (`fno-vrp-v1`–`v4`) & Rust Single-Engine Rewrite

### Why Index F&O Volatility Risk Premium (VRP)?
A 4-year NIFTY 1m + India VIX 5m audit (`986` train sessions, `2022–2025`) established that India VIX (`15.07%` mean) exceeded intraday realized volatility (`8.86%` mean) by **`+6.21` vol points on `97.3%` of sessions**, and defined-risk 1-lot (`65` qty) NIFTY Iron Condors fit cleanly inside the `₹1,00,000` `index_fno` book (`~₹78.1k` SEBI hedged SPAN margin).

### Core Engine, Smart Execution & Early VRP Presets (`24–27 Nov 2026`)
- Built deterministic `NiftyVrpIronCondorStrategy` (`vrp.rs`) with strict **BUY-before-SELL** entry and **SHORT-cover-before-BUY-wing-release** exit invariants enforced simultaneously in strategy, OMS, and Risk Firewall.
- Added Option Alpha-style smart execution (`v3-smart`: `BidAskGuard`, 3-tick `stop_loss_confirm_ticks`, `SmartStops`, 3-tier `SmartPricing` walking within SEBI `≤ 8 OPS` / `≤ 15 OPM` caps) and deterministic offline `pre-market-regime` macro calendar gate.
- Built local-only (`127.0.0.1`) FastAPI **Web Cockpit** (`cockpit/`) and deployed the automated read-only **GCP Mumbai VM** (`daytrader-recorder`, static Indian IP `203.0.113.10`, Mon–Fri `08:45–16:15 IST`) + Google Drive archive backup pipeline (`scripts/vm-post-close.sh`).
- **Rust Single-Engine Rewrite (27 Nov 2026, `4826b14`, `95` Rust / `138` Python tests):** Deleted `15` duplicate legacy Python simulator/OMS/risk/strategy files (`−4,322` net lines), routed all Python canonical math & VRP studies through the versioned JSONL RPC `daytrader-cli engine-batch`, stripped `KotakNeoClient` to strictly read-only with unconditional write tripwires, and introduced atomic immutable `generations/<gen_id>/` publication in `post-session-audit`.
- **Multi-Year NSE Bhavcopy Study (`fno-vrp-v2`, `1,145 / 1,145` official NSE Bhavcopy ZIPs, `2022–2026`):** Under Zerodha `₹20/leg` fees, all-DTE `v1` lost (`2×` Train `−₹73,080.24`, Val `−₹16,411.16`), while 0-DTE `v2` stayed positive (`2×` Train `+₹14,939.52`, Val `+₹2,709.58`). Switching to **Kotak Neo zero brokerage (`kotak_api_zero`, `₹0/order` + statutory only)** made all-DTE Bhavcopy appear strongly positive (`v4-kotak-smart`: `+₹1,13,358.59` at `2×` spread) — prompting deeper 1-minute verification.
- **Rejected Intraday Option Prototypes (1 Dec 2026):**
  - `nifty-v5` (09:45 opening-range continuation debit spread): `49.85%` accuracy, `−0.0127%` mean 60m move, both later windows negative — stopped before options replay.
  - `nifty-wing-repair` (long-option quote-repair scanner across `557,164` raw WS frames): `187` raw violations, `0` eligible setups / `0` fills after liquidity, spread, cost, and risk checks.

---

## Phase 7 — Sub-5s Parallel Rust Audits, `5 / 5` Live Calibration & Live Paper Infrastructure (Dec 2026)

### Infrastructure & Audit Hardening
- Built parallel Rust `fast-fno-audit` + `scan-archive-day` (cutting full Mac `post-session-audit` from `~7–8 min` to **`4.25s`**, `>100×` speedup with `100%` bit-exact parity) and completed a 5-agent full-codebase adversarial re-audit.
- Subscribed live `NSE_INDEX|India VIX` (`NSE:IDX:INDIAVIX`), fixed 0-DTE ATM IV vs India VIX gating, and implemented atomic paired opposite-right (`CE`+`PE`) delta-notional risk evaluation in `risk.rs` / `oms.rs`.
- **Both `5 / 5` Live Calibration Gates Cleared (`2026-11-26` → `2026-12-02`):**
  - **Index F&O (`index-fno-calibration-audit.json`):** `qualified_for_calibration: true` (`5/5` sessions, `7.49M` VM / `8.13M` total valid ticks; median live spreads: ATM `₹0.35` / `11.82 bps`, Near-OTM `₹0.35` / `12.29 bps`, Wing `₹0.35` / `13.67 bps`).
  - **Equity MIS (`friction-audit.json`):** `measurement_ready: true` (`10/10` equities × `5/5` sessions × `1,750/1,750` minutes; median half-spreads `0.37–1.09 bps`).
- **Track A L2 Execution Realism Audit (`track-a-execution-realism-v1`):** Verified `0` clock inversions across `22,492` raw WS frames, `2.56–2.99s` opening quote sync (`~57s` inside our `09:16` timeout), and **`₹0.00` extra 5-level L2 sweep slippage beyond L1** at median & p90 for 1 lot (`65` qty).
- Built the real-time **`live-paper`** daemon (SQLite WAL recovery across VM restarts), strictly read-only **`kotak-shadow-check`**, paper-gated **`KotakNeoLiveVenue`** + durable **`BrokerAckJournal`** (10,000-scenario chaos stress verified), and SSRF-hardened Telegram/Webhook **`ops/alerts.py`**.

*(Proprietary production strategy parameters, overnight research studies, and live soak results are intentionally omitted from this public showcase.)*
