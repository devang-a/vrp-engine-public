# `vrp-engine` — Zero-Prerequisite Learning Roadmap

A strict bottom-up, **100% free** study order so every concept is explained **before** you meet it. Every level unlocks the next one and maps directly to the files inside this repo.

> **How to use this guide:** Work top-to-bottom. Do not skip ahead to Level 5 (VRP) before finishing Levels 0–4 — every confusing word in options trading happens when people jump straight into strategies without understanding order books, margin, and Greeks first.

---

## Learning Dependency Map

```text
Level 0: Market Plumbing (Order Books, Spreads, Fees, CNC vs MIS)
   │
   ▼
Level 1: Derivatives & Margin (Indices, Lots, Expiry, SPAN Margin)
   │
   ▼
Level 2: Options 101 (Calls, Puts, Strikes, Intrinsic vs Time Value)
   │
   ▼
Level 3: The Greeks & Volatility (Delta, Gamma, Theta, Vega, IV vs RV)
   │
   ▼
Level 4: Defined-Risk Multi-Leg Options (Spreads, Iron Condors, 0-DTE)
   │
   ▼
Level 5: The Core Edge — Volatility Risk Premium ("Selling Insurance")
   │
   ▼
Level 6: Execution Reality & SEBI Rules (SmartPricing, Stops, Risk Firewall)
   │
   ▼
Level 7: Quant Research Discipline (Why Backtests Lie & Holdout Testing)
   │
   ▼
Level 8: Optional Deep Math (Stochastic Calculus, Black-Scholes PDE)
```

---

## Level 0 — Market Plumbing, Order Books & Costs

**Prerequisites:** None.

### Concepts Introduced Here
- **Order Book (Market Depth / L2):** Live table of waiting buyers (**Bids**) and waiting sellers (**Asks**) at each price level.
- **Bid-Ask Spread:** Gap between the highest price someone will buy at (`Bid`) and lowest price someone will sell at (`Ask`). Crossing it immediately costs you half the spread each way.
- **Market Order vs. Limit Order:** A *market* order fills immediately at whatever price is available (risky in thin books); a *limit* order sets the worst price you accept.
- **Slippage:** The extra cost you lose between the price you *expected* and the price you *actually* got filled at (from spread + moving the book + delay).
- **Basis Point (`bp`):** `1 bp = 0.01%` (`100 bps = 1%`). Used because intraday moves and fees are small fractions of 1%.
- **CNC vs. MIS:** `CNC` = cash delivery (buy with 100% cash, hold across days — used in `ai-portfolio`). `MIS` = intraday margin (broker lends leverage, auto-squares off before market close — used in `vrp-engine` equity book).
- **Statutory Charges (`STT`, GST, Exchange, SEBI, Stamp Duty):** Non-negotiable government/exchange taxes on every trade on top of broker fees.

### Free Material (Read in Order)
- [ ] [Zerodha Varsity — Introduction to Stock Markets](https://zerodha.com/varsity/module/introduction-to-stock-markets/) *(Skim earlier chapters if you already know basic investing; focus on market participants, corporate actions, and order types.)*
- [ ] [Zerodha Varsity — The Trading Terminal](https://zerodha.com/varsity/chapter/the-trading-terminal/) *(Core: Bid, Ask, Market Depth, Limit vs Market orders.)*
- [ ] [Zerodha Varsity — 20 Market Depth Explained](https://zerodha.com/varsity/chapter/20-market-depth-explained/) *(Why L2 order-book depth matters for slippage.)*
- [ ] [Zerodha Varsity — Markets and Taxation](https://zerodha.com/varsity/module/markets-and-taxation/) *(Skim chapters on STT, brokerage/charges, and intraday vs F&O tax classification.)*

### Check Your Understanding Before Moving On
- If a stock's Bid is `₹100.00` and Ask is `₹100.10`, how many `bps` do you immediately lose if you buy at market and sell at market 1 second later (before taxes)?
- Why did a `~20 bps` round-trip cost kill our intraday equity bots when stocks only move `18–36 bps` in 30–120 minutes?

### See It In Your Own Code
- Exact 2026 Zerodha MIS / Futures / Options fee formulas: [costs.rs](../rust/crates/daytrader-core/src/costs.rs)
- Paper matching engine (spread, depth limits, slippage): [venue.rs](../rust/crates/daytrader-core/src/venue.rs)
- Slippage & session policy settings: [config/policy.json](../config/policy.json)

---

## Level 1 — Derivatives, Indices, Lots & Margin

**Prerequisites:** Level 0.

### Concepts Introduced Here
- **Derivative:** A contract whose value is derived from an underlying asset (here, the **NIFTY 50** index).
- **Spot vs. Futures:** *Spot* is the current index level; *Futures* is a binding agreement to buy/sell at a future **Expiry** date.
- **Lot Size:** On NSE F&O, you cannot buy 1 unit of NIFTY — you trade fixed bundles called **lots** (e.g., `65` qty per NIFTY lot in our 2026 policy).
- **Margin (`SPAN` + `Exposure`):** Security deposit blocked by the exchange so you can cover worst-case 1-day moves. *Hedged* positions (capped loss) get large margin relief compared to *naked* (uncapped) short positions.
- **Mark-to-Market (`MTM`):** Real-time unrealized profit/loss recalculated as prices tick.
- **Freeze Quantity:** Maximum units NSE allows in a single F&O order (`1,755` for NIFTY); larger orders must be sliced.

### Free Material (Read in Order)
- [ ] [Zerodha Varsity — Futures Trading](https://zerodha.com/varsity/module/futures-trading/) *(Read Chapters 1–6: Futures basics, leverage, margins, MTM, and expiry. You can skim open-interest/hedging chapters for now.)*

### Check Your Understanding Before Moving On
- Why does trading **1 lot** of NIFTY options with capped risk still require `~₹78,000` margin blocked in our `₹1,00,000` paper book even if the option premium collected is only `~₹3,000`?
- What is the difference between **notional exposure** (`NIFTY spot × 65`) and **margin blocked**?

### See It In Your Own Code
- Instrument specs (`lot_size`, `freeze_qty`, tick sizes): [instruments.rs](../rust/crates/daytrader-core/src/instruments.rs)
- SEBI/NSE option margin & hedged spread offset math: [risk.rs](../rust/crates/daytrader-core/src/risk.rs)

---

## Level 2 — Options 101: Calls, Puts & Asymmetric Payoffs

**Prerequisites:** Level 1.

### Concepts Introduced Here
- **Call Option (`CE`):** Right (not obligation) to **buy** the underlying at a fixed **Strike Price** by expiry. Makes money if NIFTY rallies above the strike.
- **Put Option (`PE`):** Right (not obligation) to **sell** the underlying at a fixed **Strike Price** by expiry. Makes money if NIFTY crashes below the strike.
- **Option Buyer vs. Option Seller (Writer):**
  - **Buyer** pays an upfront **Premium** → capped max loss (the premium paid), huge upside if a big move happens. *(Like buying car insurance.)*
  - **Seller** collects the upfront **Premium** → capped max profit (the premium collected), huge downside if a crash/spike happens — **unless hedged**. *(Like an insurance company.)*
- **Moneyness (`ITM` / `ATM` / `OTM`):**
  - `ATM` (At-The-Money): Strike right near current NIFTY spot.
  - `ITM` (In-The-Money): Strike already has immediate exercise value (**Intrinsic Value**).
  - `OTM` (Out-Of-The-Money): Strike has zero intrinsic value right now — 100% of its price is **Time Value** (the probability of getting reached before expiry).

### Free Material (Read in Order)
- [ ] [Zerodha Varsity — Options Theory for Professional Trading](https://zerodha.com/varsity/module/options-theory/) — **Read Chapters 1 to 10 first** *(Call/Put buying & selling, payoff charts, intrinsic value, moneyness).* Stop right before the Greeks chapters and confirm the checks below.

### Check Your Understanding Before Moving On
- If NIFTY is at `25,600`, is a `25,800 CE` ITM or OTM? What about a `25,400 PE`?
- If NIFTY finishes expiry at `25,600`, what are both `25,800 CE` and `25,400 PE` worth at `15:30 IST`? (Answer: `₹0` — the seller keeps 100% of the premium.)

### See It In Your Own Code
- Option strike & contract metadata: [instruments.rs](../rust/crates/daytrader-core/src/instruments.rs)

---

## Level 3 — The Greeks & Volatility

**Prerequisites:** Level 2.

### Concepts Introduced Here
- **Delta ($\Delta$):** How much an option's price moves for a `1 pt` move in NIFTY. Also a rough proxy for the probability the option expires ITM.
- **Gamma ($\Gamma$):** How fast **Delta** changes as NIFTY moves (acceleration / curvature). Gamma explodes near expiry — this is the #1 danger on 0-DTE days.
- **Theta ($\Theta$):** **Time decay** — how much value an option loses every hour/day just from the clock ticking toward expiry. Works *against* buyers and *for* sellers.
- **Vega ($\nu$):** How much an option's price changes when expected volatility rises or falls by `1%`.
- **Realized Volatility (`RV`):** How violently NIFTY *actually* moved (measured from historical returns).
- **Implied Volatility (`IV`):** How violently the option market *expects* NIFTY to move (backed out from live option prices using **Black-Scholes / Black-76**).
- **`India VIX`:** NSE's headline index measuring 30-day market-implied NIFTY volatility.

### Free Material (Read in Order)
- [ ] [Zerodha Varsity — Options Theory for Professional Trading](https://zerodha.com/varsity/module/options-theory/) — **Read the remaining chapters (Chapters 11–25)** *(Delta, Gamma, Theta, Vega, Volatility calculation, Normal distribution, Black-Scholes, Option Greeks interaction).*

### Check Your Understanding Before Moving On
- Why can an OTM option *lose* money even if NIFTY moves slightly in its favor? *(Theta decay + IV crush.)*
- Why is **Gamma** dangerous for an option seller on expiry day even if Theta is highest on expiry day?

### See It In Your Own Code
- Pure-Rust Black-76 option pricing, Greeks, and bisection IV solver: [greeks.rs](../rust/crates/daytrader-core/src/greeks.rs)

---

## Level 4 — Multi-Leg Defined-Risk Structures (Spreads & Iron Condors)

**Prerequisites:** Level 3.

### Concepts Introduced Here
- **Credit Spread:** Selling a closer OTM option (higher premium) and simultaneously buying a further OTM option (cheaper premium) of the same type (`CE` or `PE`). The bought option is called a **protective wing** — it caps your maximum possible loss.
- **Iron Condor:** A **Bear Call Spread** above NIFTY + a **Bull Put Spread** below NIFTY at the same time (4 legs total):
  - **Sell** OTM Put + **Buy** further-OTM Put *(downside insurance + reinsurance cap)*
  - **Sell** OTM Call + **Buy** further-OTM Call *(upside insurance + reinsurance cap)*
  - **Max Profit:** Net credit collected (if NIFTY stays inside both short strikes).
  - **Max Loss:** `(Wing width − Net credit) × Lot size` — strictly bounded even in a `-10%` flash crash.
- **0-DTE (Zero Days To Expiry):** Opening and closing options on the exact day they expire. Fastest Theta decay, highest Gamma risk, and zero overnight gap risk.
- **Legging Risk (Why Order Sequence Matters):** If you sell the short leg *first* and the market crashes before your protective BUY wing fills, you are momentarily holding an uncapped naked short (and margin spikes). That is why our system strictly enforces:
  1. **Entry:** Fill BOTH **BUY wings first**, then release short SELL legs.
  2. **Exit:** Cover BOTH **SHORT legs first**, then sell/release the BUY wings.

### Free Material (Read in Order)
- [ ] [Zerodha Varsity — Option Strategies](https://zerodha.com/varsity/module/option-strategies/) *(Focus on Vertical Credit Spreads, Strangles, and **Iron Condor**.)*
- [ ] [Option Alpha — Iron Condor Strategy Guide](https://optionalpha.com/strategies/iron-condor) *(Clean visual walkthrough of payoff, strike selection, and risk/reward.)*
- [ ] [Option Alpha — The Option Alpha Handbook](https://optionalpha.com/handbook) *(Skim the sections on defined-risk spreads and position sizing.)*

### Check Your Understanding Before Moving On
- On a `250-pt` wide NIFTY Iron Condor (`65` qty) where you collect `₹40/qty` net credit, what is your exact **Max Profit** and **Max Loss** before fees?
  - *Check:* Max Profit = `40 × 65 = ₹2,600`; Max Loss = `(250 − 40) × 65 = ₹13,650`.
- Why does our engine refuse to sell your protective BUY wings during an emergency flatten until the short legs are confirmed covered?

### See It In Your Own Code
- Iron Condor strike selection, entry/exit rules, and leg sequencing: [vrp.rs](../rust/crates/daytrader-core/src/vrp.rs)
- Multi-leg basket OMS (`BUY-before-SELL` & `SHORT-cover-before-BUY-release`): [oms.rs](../rust/crates/daytrader-core/src/oms.rs)
- Risk firewall check `CANNOT_RELEASE_PROTECTIVE_HEDGE_BEFORE_SHORT_COVERED`: [risk.rs](../rust/crates/daytrader-core/src/risk.rs)

---

## Level 5 — The Core Edge: Volatility Risk Premium (`VRP`)

**Prerequisites:** Level 4.

### Concepts Introduced Here
- **Volatility Risk Premium (`VRP`):** The historical tendency for **Implied Volatility (`IV`)** to be higher than subsequent **Realized Volatility (`RV`)** — i.e., option buyers systematically overpay for crash/move protection.
- **Expectancy vs. Win Rate:** Winning `80%` of days means nothing if the other `20%` of days lose `5×` your average win. Expectancy = `(Win% × Avg Win) − (Loss% × Avg Loss) − Costs`.
- **Skew:** OTM Puts usually cost more than equidistant OTM Calls because markets crash faster than they melt up.
- **Regime Filtering:** Avoiding days when selling insurance is suicidal — e.g., high `India VIX` (`> 22`), large overnight opening gaps (`> 0.50%`), or major scheduled macro events (Union Budget, RBI MPC, US FOMC).

### Free Material (Read in Order)
- [ ] [Moontower Meta — The Option Market's Point Spread (Part 1)](https://moontowermeta.com/the-option-markets-point-spread/)
- [ ] [Moontower Meta — The Option Market's Point Spread (Part 2)](https://moontowermeta.com/the-option-markets-point-spread-part-2/)
- [ ] [Moontower Meta — Vol Premium [Partial] Justification](https://moontowermeta.com/vol-premium-partial-justification/)
- [ ] [Moontower Meta — A Devilish Question for Option Sellers](https://moontowermeta.com/a-devilish-question-for-option-sellers-which-vrp-is-higher/)
- [ ] [AQR Whitepaper — Understanding the Volatility Risk Premium (PDF)](https://images.aqr.com/-/media/AQR/Documents/White-papers/Understanding-the-Volatility-Risk-Premium.pdf)
- [ ] *(Optional extra empirical studies)* [Cboe Options Institute White Papers](https://www.cboe.com/options-institute/white-papers/)

### Check Your Understanding Before Moving On
- Across 986 NSE sessions (`2022–2025`), `India VIX` exceeded NIFTY intraday realized vol on **97.3% of days**. Why did **all-DTE** Iron Condors *still lose money* in our multi-year Bhavcopy test (`fno-vrp-v2`) once real spreads and 2026 fees were added?
- Why is a single unhedged crash day enough to erase months of calm VRP gains?

### See It In Your Own Code
- 4-year VRP & shock-filter study: [fno_vrp_study.py](../src/daytrader/research/fno_vrp_study.py)
- Multi-year 1,145-day NSE F&O Bhavcopy validation (`fno-vrp-v2`): [fno_bhavcopy_v2.py](../src/daytrader/research/fno_bhavcopy_v2.py)
- Pre-market macro & volatility gate: [pre_market_regime.py](../src/daytrader/research/pre_market_regime.py)

---

## Level 6 — Execution Reality, Smart Order Management & SEBI Rules

**Prerequisites:** Level 5.

### Concepts Introduced Here
- **Quote Flickers & `BidAskGuard`:** Live option feeds sometimes briefly flash a wide/stale spread for 1 tick. Acting on a single bad tick triggers false stop-losses; requiring spread sanity + 3-tick stop confirmation prevents getting shaken out by noise.
- **`SmartPricing` (Limit Walking):** Instead of crossing straight to the worst Bid/Ask on entry/exit, start near mid-price and step gradually toward natural price in bounded tiers — saving spread drag without violating order-rate limits.
- **`SmartStops` (Profit-Activated Trailing Stop):** Once a trade reaches e.g. `+35%` of max credit, arm a trailing stop (e.g. exit if profit gives back `-12%`) so a big winner doesn't reverse into a full stop-loss.
- **SEBI April 2026 Algo Rules & Broker RMS:**
  - Hard ceiling of **10 orders/sec** for retail APIs (our policy caps at **≤ 8 OPS** and **≤ 15 OPM**).
  - Static Indian IP whitelisting (why we deployed on GCP Mumbai `203.0.113.10`).
  - No unprotected `MARKET` or `SL-M` orders — always use marketable `LIMIT` orders with protection collars.
  - Hard auto-flatten at **`15:12 IST`** (8-minute buffer ahead of Zerodha's **`15:20 IST`** MIS RMS auto square-off).
- **WAL (Write-Ahead Log) & Reconciliation:** Writing every order/fill durably to disk (`SQLite WAL`) *before* acting so a crash or restart never creates duplicate orders or leaves orphaned short options.

### Free Material (Read in Order)
- [ ] [Option Alpha — SmartPricing](https://help.optionalpha.com/en/articles/5387401-smartpricing)
- [ ] [Option Alpha — How to Intelligently Use SmartStops](https://optionalpha.com/podcasts/how-to-intelligently-use-smartstops)
- [ ] [Zerodha Varsity — Risk Management & Trading Psychology](https://zerodha.com/varsity/module/trading-psychology-and-risk-management/)

### Check Your Understanding Before Moving On
- Why does a daily Bhavcopy backtest (`09:15 Open` → `15:30 Close`) **not** prove live profitability even if its net P&L is green?
- What happens if our bot crashes mid-trade at `11:30 IST` and restarts 10 seconds later? *(WAL replays prior state idempotently — zero duplicate orders.)*

### See It In Your Own Code
- `BidAskGuard`, `SmartStops`, `SmartPricing` (`fno-vrp-v3-smart`): [vrp.rs](../rust/crates/daytrader-core/src/vrp.rs)
- SEBI risk firewall (`≤ 8 OPS`, stale-feed gate, `15:10`/`15:12` cutoffs): [risk.rs](../rust/crates/daytrader-core/src/risk.rs)
- Durable SQLite WAL commit-before-ack session journal: [journal.rs](../rust/crates/daytrader-core/src/journal.rs)
- Live 5-session spread calibration gate & daily 3-way audit: [fno_calibration.py](../src/daytrader/research/fno_calibration.py), [post_session_audit.py](../src/daytrader/research/post_session_audit.py)

---

## Level 7 — Quant Research Discipline (Why Backtests Lie)

**Prerequisites:** Level 6 (and your existing Data Science intuition).

### Concepts Introduced Here
- **Information Coefficient (`IC`):** Correlation between a model's forecast and the actual realized return (`0.00` = random coin flip; our 1m equity models scored `−0.005`).
- **Backtest Overfitting & Multiple-Testing Bias:** If you test 100 strategy variations on historical data, several will look profitable purely by random luck.
- **Train / Validation / Untouched Holdout:**
  - *Train:* Where you pick rules/parameters.
  - *Validation:* Where you check if they generalize.
  - *Untouched Holdout / Forward Paper:* Data the rules **never saw** during design — once inspected, it is "consumed" and can never be called untouched again.
- **2× Friction Stress Test:** Doubling estimated slippage/spreads to verify an edge isn't razor-thin noise.
- **Bootstrap Confidence Interval:** Resampling trade blocks to check whether positive net P&L is statistically distinguishable from zero.

### Free Material (Read in Order)
- [ ] [Marcos López de Prado — The 7 Reasons Most Machine Learning Funds Fail (SSRN 3031282)](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=3031282)

### Check Your Understanding Before Moving On
- Why did we **reject** `catalyst-v15` even though it made `+₹3,124` (`+12.5%`) in 2026 on our first 23 stocks? *(It lost `−₹3,038` std / `−₹4,090` 2× stress on 30 untouched holdout stocks in `holdout-v17`.)*
- Why is `fno-vrp-v2` (0-DTE Iron Condor) currently labeled **"promising, NOT proven"** even though 2026 validation was `+₹2,710` at 2× spread stress? *(Daily Bhavcopy lacks intraday stop-loss paths, short strikes were breached intraday ~36% of the time, bootstrap 95% CI spans zero, and we are still at `0/5` live full-session captures.)*

### See It In Your Own Code
- Walk-forward & nonlinear ML validation harnesses: [walk_forward.py](../src/daytrader/research/walk_forward.py), [nonlinear.py](../src/daytrader/research/nonlinear.py), [catalyst_runner.py](../src/daytrader/research/catalyst_runner.py)
- Full honest ledger of every rejected & active experiment: [HANDOFF.md](../HANDOFF.md)

---

## Level 8 — Optional Deep Math Track (Physics & Data Science Bridge)

**Prerequisites:** Levels 0–7 + undergraduate calculus/probability/linear algebra (which you already have from NITC Engineering Physics + IITM BS).

### Why This Is Fun With a Physics Background
- The **Black-Scholes PDE** is literally the **1D Heat Diffusion Equation** in disguise — option time-value diffuses across strike prices as time runs backward from expiry.
- Volatility clustering and fat tails break Gaussian assumptions (the real-world reason OTM puts trade expensive and why simple models underestimate crashes).

### Free Material
- [ ] [MIT OpenCourseWare 18.S096 — Topics in Mathematics with Applications in Finance](https://ocw.mit.edu/courses/18-s096-topics-in-mathematics-with-applications-in-finance-fall-2013/) *(Full free MIT lectures & notes: stochastic calculus, Black-Scholes, volatility models, portfolio theory, market microstructure.)*

---

## Quick Repo Rosetta Stone

| When you hear this term in chat… | Meaning in 1 line | Where it lives in this repo |
|---|---|---|
| **Gross P&L vs. Net P&L** | Gross = P&L at simulated fill prices *(already includes slippage)*; Net = Gross − 2026 brokerage & taxes. | [costs.rs](../rust/crates/daytrader-core/src/costs.rs), [HANDOFF.md](../HANDOFF.md) |
| **Calibration Gate (`X / 5`)** | Need `≥ 5` full live NSE sessions (`≥ 300` chain snapshots/day) before trusting live spread/fill estimates. | [fno_calibration.py](../src/daytrader/research/fno_calibration.py) |
| **`v1` vs `v2` vs `v3-smart`** | 3 side-by-side paper VRP Iron Condor variants: `v1` baseline all-DTE, `v2` 0-DTE Bhavcopy winner, `v3-smart` with `BidAskGuard` + `SmartPricing` + `SmartStops`. | [vrp.rs](../rust/crates/daytrader-core/src/vrp.rs), [post_session_audit.py](../src/daytrader/research/post_session_audit.py) |
| **Clean & Flat** | Broker/internal positions match (`reconcile_clean: true`) and zero open positions remain after `15:12 IST` (`flat: true`). | [risk.rs](../rust/crates/daytrader-core/src/risk.rs), [journal.rs](../rust/crates/daytrader-core/src/journal.rs) |
| **`paper_only`** | Hard lock (`live_execution_enabled = false`); zero real-money orders can ever be sent. | [config/policy.json](../config/policy.json), [AGENTS.md](../AGENTS.md) |
