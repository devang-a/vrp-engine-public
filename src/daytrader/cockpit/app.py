"""Local-only FastAPI Web Cockpit app (`127.0.0.1`) for ai-daytrader."""
from __future__ import annotations

from pathlib import Path
import secrets
from typing import Any, Dict, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel

from daytrader.cockpit.service import (
    clear_emergency_halt,
    load_cockpit_snapshot,
    parse_host_header,
    trigger_emergency_stop,
    validate_loopback_host,
    verify_cockpit_request,
)


class EmergencyStopRequest(BaseModel):
    confirm: bool = False
    reason: str = "cockpit_1click_emergency_stop"


COCKPIT_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>ai-daytrader · Paper Trading Cockpit</title>
<style>
  :root {
    --bg: #080b11;
    --bg-elevated: #0f141e;
    --card: #131926;
    --card-hover: #171f2e;
    --inset: #0b0f18;
    --border: rgba(255, 255, 255, 0.075);
    --border-strong: rgba(255, 255, 255, 0.13);
    --text: #eef2f7;
    --text-soft: #b6c2d3;
    --muted: #7c8aa0;
    --green: #22c55e;
    --green-soft: rgba(34, 197, 94, 0.13);
    --green-border: rgba(34, 197, 94, 0.34);
    --red: #f43f5e;
    --red-soft: rgba(244, 63, 94, 0.14);
    --red-border: rgba(244, 63, 94, 0.36);
    --amber: #f59e0b;
    --amber-soft: rgba(245, 158, 11, 0.13);
    --amber-border: rgba(245, 158, 11, 0.34);
    --blue: #38bdf8;
    --blue-soft: rgba(56, 189, 248, 0.13);
    --blue-border: rgba(56, 189, 248, 0.34);
    --mono: "SF Mono", "JetBrains Mono", ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    --sans: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Inter", "Segoe UI", Roboto, sans-serif;
    --radius: 12px;
    --radius-sm: 8px;
  }
  * { box-sizing: border-box; }
  html, body { margin: 0; padding: 0; background: var(--bg); color: var(--text); font-family: var(--sans); -webkit-font-smoothing: antialiased; }
  body { min-height: 100vh; }

  /* Sticky Top Header */
  .topbar {
    position: sticky;
    top: 0;
    z-index: 40;
    background: rgba(8, 11, 17, 0.86);
    backdrop-filter: blur(14px);
    -webkit-backdrop-filter: blur(14px);
    border-bottom: 1px solid var(--border);
    transition: background 0.2s ease, border-color 0.2s ease;
  }
  .topbar.halted {
    background: rgba(69, 10, 16, 0.94);
    border-bottom-color: rgba(244, 63, 94, 0.55);
  }
  .topbar-inner {
    max-width: 1380px;
    margin: 0 auto;
    padding: 12px 24px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 16px;
    flex-wrap: wrap;
  }
  .brand-group { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
  .brand {
    display: flex;
    align-items: center;
    gap: 9px;
    font-weight: 700;
    font-size: 15px;
    letter-spacing: -0.015em;
    color: #fff;
  }
  .status-dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--green);
    box-shadow: 0 0 0 3px rgba(34, 197, 94, 0.18);
  }
  .status-dot.halted { background: var(--red); box-shadow: 0 0 0 3px rgba(244, 63, 94, 0.28); }
  .status-dot.warn { background: var(--amber); box-shadow: 0 0 0 3px rgba(245, 158, 11, 0.22); }

  /* Tabs */
  .tabs {
    display: inline-flex;
    background: var(--inset);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 3px;
    gap: 2px;
  }
  .tab-btn {
    appearance: none;
    border: none;
    background: transparent;
    color: var(--muted);
    font-family: var(--sans);
    font-size: 12.5px;
    font-weight: 600;
    padding: 6px 13px;
    border-radius: 7px;
    cursor: pointer;
    transition: all 0.15s ease;
    white-space: nowrap;
  }
  .tab-btn:hover { color: var(--text); }
  .tab-btn.active {
    background: #1d2638;
    color: #fff;
    box-shadow: 0 1px 2px rgba(0, 0, 0, 0.35);
  }

  .actions { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
  .clock-tag {
    font-family: var(--mono);
    font-size: 11.5px;
    color: var(--muted);
    padding: 4px 8px;
    border-radius: 6px;
    background: var(--inset);
    border: 1px solid var(--border);
    font-variant-numeric: tabular-nums;
  }
  .btn {
    cursor: pointer;
    border-radius: 8px;
    padding: 6px 12px;
    font-family: var(--sans);
    font-weight: 600;
    font-size: 12px;
    transition: all 0.15s ease;
    border: 1px solid var(--border-strong);
    background: var(--card);
    color: var(--text-soft);
  }
  .btn:hover { background: var(--card-hover); color: #fff; }
  .btn-stop {
    background: rgba(244, 63, 94, 0.14);
    border-color: rgba(244, 63, 94, 0.45);
    color: #fda4af;
  }
  .btn-stop:hover { background: #e11d48; border-color: #f43f5e; color: #fff; }
  .btn-clear { background: #1e293b; border-color: rgba(255,255,255,0.16); color: #e2e8f0; }
  .btn-clear:hover { background: #334155; color: #fff; }

  /* Pills */
  .pill {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    padding: 3px 9px;
    border-radius: 999px;
    font-size: 11px;
    font-weight: 600;
    letter-spacing: 0.02em;
    white-space: nowrap;
    border: 1px solid transparent;
  }
  .pill-ok { background: var(--green-soft); color: #4ade80; border-color: var(--green-border); }
  .pill-warn { background: var(--amber-soft); color: #fbbf24; border-color: var(--amber-border); }
  .pill-bad { background: var(--red-soft); color: #fb7185; border-color: var(--red-border); }
  .pill-info { background: var(--blue-soft); color: #7dd3fc; border-color: var(--blue-border); }
  .pill-muted { background: rgba(148, 163, 184, 0.1); color: var(--muted); border-color: rgba(148, 163, 184, 0.22); }
  .pill-row { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }

  /* Main Container */
  .wrap { max-width: 1380px; margin: 0 auto; padding: 22px 24px 48px; }

  /* Executive Capital & Profit Hero Strip */
  .hero-grid {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 14px;
    margin-bottom: 22px;
  }
  @media (max-width: 1120px) { .hero-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
  @media (max-width: 640px) { .hero-grid { grid-template-columns: 1fr; } }

  .hero-card {
    background: linear-gradient(180deg, rgba(255,255,255,0.024) 0%, rgba(255,255,255,0.0) 100%), var(--card);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 16px 18px;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    gap: 8px;
  }
  .hero-card.accent-profit { border-color: rgba(34, 197, 94, 0.24); }
  .hero-card.accent-loss { border-color: rgba(244, 63, 94, 0.28); }
  .hero-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .eyebrow {
    font-size: 11px;
    font-weight: 600;
    color: var(--muted);
    text-transform: uppercase;
    letter-spacing: 0.06em;
  }
  .hero-num-row { display: flex; align-items: baseline; gap: 10px; flex-wrap: wrap; }
  .hero-val {
    font-size: 27px;
    font-weight: 700;
    letter-spacing: -0.025em;
    font-variant-numeric: tabular-nums;
    line-height: 1.15;
    color: #fff;
  }
  .hero-sub { font-size: 12px; color: var(--text-soft); line-height: 1.45; }
  .hero-foot {
    font-size: 11.5px;
    color: var(--muted);
    padding-top: 8px;
    border-top: 1px solid var(--border);
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    flex-wrap: wrap;
    font-variant-numeric: tabular-nums;
  }

  /* Segmented Capital Bar */
  .cap-bar-track {
    position: relative;
    height: 7px;
    background: var(--inset);
    border: 1px solid var(--border);
    border-radius: 999px;
    overflow: hidden;
  }
  .cap-bar-fill {
    height: 100%;
    border-radius: 999px;
    background: linear-gradient(90deg, #0ea5e9, #38bdf8);
    transition: width 0.35s ease;
  }
  .cap-bar-fill.green { background: linear-gradient(90deg, #16a34a, #22c55e); }
  .cap-bar-marker {
    position: absolute;
    top: 0;
    bottom: 0;
    width: 2px;
    background: rgba(245, 158, 11, 0.85);
    pointer-events: none;
  }

  /* Panels & Layout */
  .tab-hidden { display: none !important; }
  .panel {
    background: var(--bg-elevated);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 18px 20px;
    margin-bottom: 18px;
  }
  .panel-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
    margin-bottom: 14px;
  }
  .panel-title {
    font-size: 14.5px;
    font-weight: 700;
    color: #fff;
    letter-spacing: -0.01em;
    margin: 0;
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }
  .panel-sub { font-size: 12px; color: var(--muted); }

  .two-col {
    display: grid;
    grid-template-columns: minmax(0, 1.05fr) minmax(0, 1.15fr);
    gap: 16px;
    margin-bottom: 16px;
  }
  .two-col-even {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 16px;
  }
  @media (max-width: 980px) { .two-col, .two-col-even { grid-template-columns: 1fr; } }

  .card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    padding: 15px 16px;
  }
  .k { font-size: 10.5px; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: 0.055em; }
  .v { font-size: 21px; font-weight: 700; font-variant-numeric: tabular-nums; margin: 4px 0; color: #fff; }
  .sub { font-size: 12px; color: var(--muted); line-height: 1.45; }

  .kpi-mini-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(126px, 1fr));
    gap: 8px;
    margin-top: 12px;
  }
  .kpi-mini {
    background: var(--inset);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 9px 11px;
  }
  .kpi-mini .v-sm {
    font-size: 14px;
    font-weight: 700;
    margin-top: 4px;
    font-variant-numeric: tabular-nums;
    color: var(--text);
  }

  .sebi-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(195px, 1fr));
    gap: 10px;
  }
  .sebi-item {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 11px 13px;
  }

  /* Leg Chips */
  .leg-chip {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    background: var(--inset);
    border: 1px solid var(--border-strong);
    border-radius: 6px;
    padding: 4px 9px;
    font-size: 11.5px;
    margin: 4px 6px 0 0;
    font-family: var(--mono);
    font-variant-numeric: tabular-nums;
  }
  .leg-chip.long { border-color: var(--green-border); color: #86efac; }
  .leg-chip.short { border-color: var(--red-border); color: #fda4af; }

  /* Tables */
  .table-wrap {
    width: 100%;
    overflow-x: auto;
    border: 1px solid var(--border);
    border-radius: var(--radius-sm);
    background: var(--inset);
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-size: 12.5px;
    font-variant-numeric: tabular-nums;
  }
  thead th {
    padding: 9px 12px;
    font-size: 10.5px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.045em;
    color: var(--muted);
    background: rgba(255, 255, 255, 0.025);
    border-bottom: 1px solid var(--border);
    text-align: right;
    white-space: nowrap;
  }
  thead th:first-child { text-align: left; }
  tbody td {
    padding: 9px 12px;
    border-bottom: 1px solid var(--border);
    text-align: right;
    color: var(--text-soft);
    white-space: nowrap;
  }
  tbody td:first-child { text-align: left; color: var(--text); font-weight: 500; }
  tbody tr:last-child td { border-bottom: none; }
  tbody tr:hover td { background: rgba(255, 255, 255, 0.024); }
  tr.row-primary td { background: rgba(34, 197, 94, 0.065); }
  tr.row-primary td:first-child { color: #fff; font-weight: 600; }
  tr.row-active td { background: rgba(56, 189, 248, 0.045); }
  tr.row-retired td { opacity: 0.52; }

  .pos { color: var(--green) !important; font-weight: 600; }
  .neg { color: var(--red) !important; font-weight: 600; }
  .neutral { color: var(--text-soft); }

  /* SVG Chart container */
  .chart-box {
    position: relative;
    background: var(--inset);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 12px 12px 8px;
  }
  .chart-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 6px;
    gap: 8px;
    flex-wrap: wrap;
  }
  .chart-tooltip {
    font-family: var(--mono);
    font-size: 11px;
    color: var(--text-soft);
    font-variant-numeric: tabular-nums;
  }

  /* Progress Bars (Calibration Gates) */
  .progress { width: 100%; height: 7px; background: var(--inset); border: 1px solid var(--border); border-radius: 999px; overflow: hidden; margin-top: 8px; }
  .progress > div { height: 100%; background: linear-gradient(90deg, #0ea5e9, #38bdf8); border-radius: 999px; transition: width 0.3s ease; }

  /* Archive Drawer */
  details.archive-drawer { padding: 0; overflow: hidden; }
  details.archive-drawer > summary {
    cursor: pointer;
    padding: 15px 20px;
    font-size: 13.5px;
    font-weight: 600;
    color: var(--text-soft);
    list-style: none;
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 12px;
    transition: background 0.15s ease;
  }
  details.archive-drawer > summary:hover { background: rgba(255, 255, 255, 0.02); color: #fff; }
  details.archive-drawer > summary::-webkit-details-marker { display: none; }
  details.archive-drawer[open] > summary { border-bottom: 1px solid var(--border); color: #fff; }
  .archive-body { padding: 16px 20px; }

  code {
    color: #93c5fd;
    font-family: var(--mono);
    font-size: 11.5px;
    background: rgba(56, 189, 248, 0.08);
    padding: 1px 5px;
    border-radius: 4px;
  }
  .divider-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    flex-wrap: wrap;
    padding: 10px 12px;
    margin-bottom: 12px;
    border-radius: 8px;
    background: var(--inset);
    border: 1px solid var(--border);
    font-size: 12px;
    color: var(--text-soft);
  }
</style>
</head>
<body>

<header id="safetyBar" class="topbar">
  <div class="topbar-inner">
    <div class="brand-group">
      <div class="brand">
        <span id="statusDot" class="status-dot"></span>
        <span>ai-daytrader</span>
      </div>
      <span class="pill pill-ok" id="modePill">PAPER ONLY · live_execution_enabled = false</span>
    </div>

    <nav class="tabs" role="tablist" aria-label="Cockpit views">
      <button class="tab-btn active" data-tab="overview" onclick="setTab('overview')">Overview</button>
      <button class="tab-btn" data-tab="performance" onclick="setTab('performance')">Strategy &amp; OOS</button>
      <button class="tab-btn" data-tab="audits" onclick="setTab('audits')">Audits &amp; Spreads</button>
      <button class="tab-btn" data-tab="risk" onclick="setTab('risk')">Risk &amp; Archive</button>
    </nav>

    <div class="actions">
      <span class="clock-tag" id="lastUpdated">IST —</span>
      <button class="btn" onclick="refreshNow()">Refresh</button>
      <button class="btn btn-clear" id="clearHaltBtn" style="display:none;" onclick="clearHalt()">Clear Local Halt</button>
      <button class="btn btn-stop" onclick="emergencyStop()">Emergency Stop</button>
    </div>
  </div>
</header>

<main class="wrap">
  <!-- Executive Capital & Profit Hero Strip (Always Visible) -->
  <section class="hero-grid" id="capitalHero" aria-label="Capital and Profit Summary">
    <div class="hero-card">
      <div class="hero-head">
        <span class="eyebrow">Paper Capital Handled</span>
        <span class="pill pill-muted" id="capBrokerPill">Live Broker: Unchecked</span>
      </div>
      <div class="hero-num-row">
        <div class="hero-val" id="capTotalVal">—</div>
      </div>
      <div class="hero-sub" id="capBreakdownSub">Active F&amp;O Book — · Equity MIS Reserve —</div>
      <div class="hero-foot">
        <span id="capStrategyTag">Baseline: v2-0dte</span>
        <span id="capFeeTag">Fee Profile: kotak_api_zero</span>
      </div>
    </div>

    <div class="hero-card" id="capProfitCard">
      <div class="hero-head">
        <span class="eyebrow">Live Paper Net Profit</span>
        <span class="pill pill-ok" id="capRoiPill">0.00% ROI</span>
      </div>
      <div class="hero-num-row">
        <div class="hero-val" id="capProfitVal">—</div>
      </div>
      <div class="hero-sub" id="capEquitySub">Current F&amp;O Equity — · 0 soak cycles</div>
      <div class="hero-foot">
        <span id="capGrossFeeLine">Gross — · Fees —</span>
        <span id="capLiveMtmLine">Live Session: Flat</span>
      </div>
    </div>

    <div class="hero-card">
      <div class="hero-head">
        <span class="eyebrow">Margin &amp; Capital Deployed</span>
        <span class="pill pill-muted" id="capUtilPill">0.0% used</span>
      </div>
      <div class="hero-num-row">
        <div class="hero-val" id="capMarginVal">—</div>
      </div>
      <div class="cap-bar-track" title="Blue: currently deployed margin; Amber marker: 1-lot condor SPAN footprint">
        <div class="cap-bar-fill" id="capUtilBar" style="width:0%"></div>
        <div class="cap-bar-marker" id="capFootprintMarker" style="left:78%"></div>
      </div>
      <div class="hero-foot">
        <span id="capFootprintSub">1-Lot Footprint: —</span>
        <span id="capBufferSub">Free Buffer: —</span>
      </div>
    </div>

    <div class="hero-card">
      <div class="hero-head">
        <span class="eyebrow">Next NSE Session Open</span>
        <span class="pill pill-info" id="heroCalPill">Calibrating</span>
      </div>
      <div class="hero-num-row">
        <div class="hero-val" id="countdown">—</div>
      </div>
      <div class="hero-sub" id="sessionPhase">—</div>
      <div class="hero-foot">
        <span id="heroRecorderPill">Cloud VM: —</span>
        <span id="heroMacroQuick">Regime: —</span>
      </div>
    </div>
  </section>

  <!-- Primary Strategy Panel (Live Paper + Soak Curve in Overview; Full 6Y OOS in Strategy & OOS) -->
  <section class="panel" id="v5PrimaryPanel" data-views="overview performance">
    <div class="panel-header">
      <h2 class="panel-title">
        <span>Baseline Strategy · <code>v2-0dte</code></span>
        <span class="pill pill-warn" id="v5Badge">PAPER SOAK — NOT LIVE PROMOTED</span>
      </h2>
      <span class="panel-sub" id="v5OosQuickStat">Baseline Strategy Telemetry · Defined-Risk Iron Condor</span>
    </div>

    <div class="two-col" id="v5LiveRow">
      <div class="card">
        <div class="hero-head" style="margin-bottom:8px;">
          <span class="k">Live Paper &amp; NRML Overnight Daemon</span>
          <span class="pill pill-info" id="livePaperStatePill">IDLE</span>
        </div>
        <div class="sub" id="livePaperMeta">No active live paper session</div>
        <div class="kpi-mini-grid" id="livePaperKpis"></div>
        <div style="margin-top:12px;">
          <div class="k">Open / Carried NRML Legs</div>
          <div id="livePaperLegs" class="sub" style="margin-top:4px;">None (flat)</div>
        </div>
        <div style="margin-top:10px;padding-top:10px;border-top:1px solid var(--border);">
          <div class="k">Read-Only Kotak Shadow Margin Check</div>
          <div id="livePaperKotakShadow" class="sub" style="margin-top:4px;">Not reported</div>
        </div>
      </div>

      <div class="card">
        <div class="hero-head" style="margin-bottom:8px;">
          <span class="k">Cumulative Live Weekly Paper Soak</span>
          <span class="sub" id="v5SoakMeta">Audited real-tape cycles</span>
        </div>
        <div id="v5SoakChart"></div>
        <div class="kpi-mini-grid" id="v5SoakKpis"></div>
      </div>
    </div>

    <div id="v5OosSection" data-views="performance">
      <div class="divider-row" id="v5MarginMeta">—</div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>6-Year OOS Split / Variant</th>
              <th>Trades</th>
              <th>Win %</th>
              <th>Gross (incl. Slip)</th>
              <th>Slippage Drag</th>
              <th>2026 Fees</th>
              <th>Net P&amp;L</th>
              <th>Max DD</th>
              <th>Profit Factor</th>
            </tr>
          </thead>
          <tbody id="v5OosTable"></tbody>
        </table>
      </div>
    </div>
  </section>

  <!-- Forward Macro Calendar & Overnight Carry Gate -->
  <section class="panel" id="macroRegimePanel" data-views="overview risk">
    <div class="panel-header">
      <h2 class="panel-title">
        <span>Forward Macro Calendar &amp; Overnight Carry Gate</span>
      </h2>
      <div class="pill-row">
        <span class="pill pill-ok" id="macroRegimePill">NORMAL</span>
        <span class="pill pill-ok" id="overnightCarryPill">OVERNIGHT CARRY: ALLOWED</span>
      </div>
    </div>
    <div class="two-col">
      <div class="card">
        <div class="k" style="margin-bottom:8px;">Active Regime &amp; Scan Window</div>
        <div class="sub" id="macroMeta" style="margin-bottom:10px;">—</div>
        <div class="k" style="margin-bottom:6px;">Active Event Blocks</div>
        <div id="macroReasons" class="pill-row"></div>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr><th>Date</th><th>Scheduled Macro Event</th><th>Impact</th><th>Window</th></tr>
          </thead>
          <tbody id="macroEventsTable"></tbody>
        </table>
      </div>
    </div>
  </section>

  <!-- Post-Session Audits -->
  <section class="panel" id="auditsPanel" data-views="overview audits">
    <div class="panel-header">
      <h2 class="panel-title">
        <span>Post-Session Tape Audits</span>
        <span class="pill pill-info" id="auditCountPill">0 runs</span>
      </h2>
      <span class="panel-sub">Real captured Upstox tape replays · <code>v2-0dte</code> baseline active</span>
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Date</th>
            <th>Strategy / Session</th>
            <th>Fee Profile</th>
            <th>Events</th>
            <th>Fills</th>
            <th>Gross (incl. Slip)</th>
            <th>Slippage</th>
            <th>2026 Fees</th>
            <th>Net P&amp;L</th>
            <th>Health</th>
          </tr>
        </thead>
        <tbody id="auditTable"></tbody>
      </table>
    </div>
  </section>

  <!-- Calibrated Live Spreads & Track A L2 Telemetry -->
  <section class="panel" id="calibratedSpreadsPanel" data-views="audits">
    <div class="panel-header">
      <h2 class="panel-title">
        <span>Calibrated Live Spreads &amp; L2 Execution Realism</span>
      </h2>
      <span class="pill pill-info" id="calSpreadBadge">CALIBRATING</span>
    </div>
    <div class="divider-row" id="refCondorMeta">—</div>
    <div class="sebi-grid" id="execRealismGrid" style="margin-bottom:14px;"></div>
    <div class="two-col-even">
      <div>
        <div class="k" style="margin:0 0 8px 2px;">NIFTY Option Spreads by Moneyness</div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr><th>Bucket</th><th>Spread (₹)</th><th>Half-Spread</th><th>P90 (₹)</th><th>Bid / Ask Qty</th><th>Quotes</th></tr>
            </thead>
            <tbody id="fnoSpreadTable"></tbody>
          </table>
        </div>
      </div>
      <div>
        <div class="k" id="eqSpreadMeta" style="margin:0 0 8px 2px;">Equity Quoted Spreads (Top Ready Stocks)</div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr><th>Symbol</th><th>Sessions</th><th>Median Half-Spread</th><th>P90 Half-Spread</th></tr>
            </thead>
            <tbody id="eqSpreadTable"></tbody>
          </table>
        </div>
      </div>
    </div>
  </section>

  <!-- Cloud Credits, Research VM & Trial/Autopay Guardrail -->
  <section class="panel" id="cloudBudgetPanel" data-views="overview risk">
    <div class="panel-header">
      <h2 class="panel-title">
        <span>Cloud Credits, Research VM &amp; Autopay Guard</span>
        <span class="pill pill-ok" id="cloudGuardPill">OK</span>
      </h2>
      <span class="panel-sub" id="cloudBudgetSub">GCP Mumbai (<code>asia-south1</code>) · Free trial &amp; post-trial cost safety</span>
    </div>
    <div class="sebi-grid" id="cloudBudgetGrid" style="margin-bottom:12px;"></div>
    <div class="card">
      <div class="k" style="margin-bottom:6px;">Autopay Status &amp; Post-Trial Action Plan</div>
      <div class="sub" id="cloudBudgetAction">—</div>
      <div class="sub" id="cloudBudgetAutopayNote" style="margin-top:6px;">—</div>
    </div>
  </section>

  <!-- Recorder & Calibration Gates Detail (Risk & Archive Tab) -->
  <section class="panel" id="opsHealthPanel" data-views="risk">
    <div class="panel-header">
      <h2 class="panel-title"><span>Cloud Recorder &amp; Calibration Gates</span></h2>
      <span class="panel-sub">GCP Mumbai VM (<code>203.0.113.10</code>) · Read-only capture</span>
    </div>
    <div class="sebi-grid">
      <div class="card">
        <div class="k">Live Read-Only Recorder</div>
        <div class="v" id="recState">—</div>
        <div class="sub" id="recMeta">—</div>
      </div>
      <div class="card">
        <div class="k">Index F&amp;O Calibration Gate</div>
        <div class="v" id="fnoGate">—</div>
        <div class="progress"><div id="fnoGateBar" style="width:0%"></div></div>
        <div class="sub" id="fnoGateSub" style="margin-top:6px;">—</div>
      </div>
      <div class="card">
        <div class="k">Equity Spread Calibration Gate</div>
        <div class="v" id="eqGate">—</div>
        <div class="progress"><div id="eqGateBar" style="width:0%"></div></div>
        <div class="sub" id="eqGateSub" style="margin-top:6px;">—</div>
      </div>
    </div>
  </section>

  <!-- SEBI April 2026 Safety Firewall -->
  <section class="panel" id="sebiPanel" data-views="risk">
    <div class="panel-header">
      <h2 class="panel-title"><span>SEBI April 2026 Safety Firewall &amp; Book Limits</span></h2>
      <span class="panel-sub">Enforced synchronously in Rust RiskEngine + Venue Interlock</span>
    </div>
    <div class="sebi-grid" id="sebiGrid"></div>
  </section>

  <!-- Legacy Archive Drawer (All Legacy IDs Preserved) -->
  <div data-views="risk">
  <details class="panel archive-drawer" id="legacyArchive">
    <summary>
      <span>Archived / Legacy &amp; Retired Research (<code>fno-vrp-v2</code> Bhavcopy, <code>fno-vrp-v1</code> Stress, <code>catalyst-v15</code> Rejected)</span>
      <span class="pill pill-muted">Click to expand archive</span>
    </summary>
    <div class="archive-body">
      <div class="panel">
        <div class="panel-header">
          <h2 class="panel-title"><span>Legacy A · Multi-Year NSE F&amp;O Bhavcopy Study (<code>fno-vrp-v2</code>)</span></h2>
          <span class="pill pill-warn" id="v2Badge">Daily Bhavcopy Only — Not Live Qualified</span>
        </div>
        <div class="sub" id="v2Meta" style="margin-bottom:10px;">—</div>
        <div id="v2Charts" class="two-col-even" style="margin-bottom:12px;"></div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Split / Spread</th><th>Trades</th><th>Win%</th><th>Pre-Spread Gross</th><th>Gross (incl. Slip)</th><th>Slippage</th><th>2026 Fees</th><th>Net P&amp;L</th><th>Max DD</th><th>Worst Intraday MTM</th><th>Clean / Flat</th></tr></thead>
            <tbody id="v2Table"></tbody>
          </table>
        </div>
      </div>

      <div class="panel">
        <div class="panel-header">
          <h2 class="panel-title"><span>Legacy B · Stress Rehearsals &amp; Baseline (<code>fno-vrp-v1</code>)</span></h2>
          <span class="panel-sub">Synthetic Risk/OMS Verification</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Scenario</th><th>Fills</th><th>Gross (incl. Slip)</th><th>Slippage</th><th>2026 Fees</th><th>Net P&amp;L</th><th>Hedge Order</th><th>Clean / Flat</th></tr></thead>
            <tbody id="v1Table"></tbody>
          </table>
        </div>
      </div>

      <div class="panel" style="margin-bottom:0;">
        <div class="panel-header">
          <h2 class="panel-title"><span>Legacy C · Equity MIS Research (<code>catalyst-v15</code> / Untouched <code>holdout-v17</code>)</span></h2>
          <span class="pill pill-bad">REJECTED FOR PROMOTION</span>
        </div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Benchmark</th><th>Scope</th><th>Trades</th><th>Gross (incl. Slip)</th><th>Slippage</th><th>2026 Fees</th><th>Std Net P&amp;L</th><th>2× Stress Net</th><th>Max DD</th><th>Clean / Flat</th></tr></thead>
            <tbody id="c15Table"></tbody>
          </table>
        </div>
      </div>
    </div>
  </details>
  </div>
</main>

<script>
let activeTab = "overview";
const COCKPIT_CSRF_TOKEN = "__COCKPIT_CSRF_TOKEN__";

function setTab(tabName) {
  activeTab = tabName;
  document.querySelectorAll(".tab-btn").forEach(btn => {
    btn.classList.toggle("active", btn.dataset.tab === tabName);
  });
  document.querySelectorAll("[data-views]").forEach(el => {
    const views = (el.dataset.views || "").split(/\s+/);
    el.classList.toggle("tab-hidden", !views.includes(tabName));
  });
}

document.addEventListener("keydown", (e) => {
  if (e.metaKey || e.ctrlKey || e.altKey) return;
  if (e.target && (e.target.tagName === "INPUT" || e.target.tagName === "TEXTAREA")) return;
  if (e.key === "1") setTab("overview");
  else if (e.key === "2") setTab("performance");
  else if (e.key === "3") setTab("audits");
  else if (e.key === "4") setTab("risk");
});

const isFiniteNum = (n) => n !== null && n !== undefined && n !== "" && Number.isFinite(Number(n));
const inr = (n) => {
  if (!isFiniteNum(n)) return "—";
  const v = Number(n);
  return (v >= 0 ? "+₹" : "-₹") + Math.abs(v).toLocaleString("en-IN", {minimumFractionDigits: 2, maximumFractionDigits: 2});
};
const inrAbs = (n, dp = 2) => {
  if (!isFiniteNum(n)) return "—";
  const v = Number(n);
  return (v < 0 ? "-₹" : "₹") + Math.abs(v).toLocaleString("en-IN", {minimumFractionDigits: dp, maximumFractionDigits: dp});
};
const inrCompact = (n) => {
  if (!isFiniteNum(n)) return "—";
  const v = Number(n);
  const sign = v < 0 ? "-" : "";
  const absV = Math.abs(v);
  if (absV >= 100000) return `${sign}₹${(absV / 100000).toFixed(2)}L`;
  if (absV >= 1000) return `${sign}₹${(absV / 1000).toFixed(1)}k`;
  return inrAbs(v, 0);
};
const numFmt = (n, dp = 2) => {
  if (!isFiniteNum(n)) return "—";
  return Number(n).toFixed(dp);
};
const countCompact = (n) => {
  if (n === null || n === undefined || Number.isNaN(Number(n))) return "—";
  const v = Number(n);
  if (v >= 1_000_000) return (v / 1_000_000).toFixed(2) + "M";
  if (v >= 1_000) return (v / 1_000).toFixed(1) + "k";
  return String(v);
};
const ageHuman = (sec) => {
  if (sec === null || sec === undefined || Number.isNaN(Number(sec))) return "—";
  const s = Math.max(0, Math.round(Number(sec)));
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.floor(s / 60)}m ${s % 60}s ago`;
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  return `${h}h ${m}m ago`;
};
const cls = (n) => Number(n) > 0 ? "pos" : (Number(n) < 0 ? "neg" : "neutral");

function formatLegLabel(rawId) {
  const s = String(rawId || "");
  const parts = s.split(":");
  if (parts.length === 6 && parts[1] === "OPT") {
    return `${parts[2]} ${parts[3].slice(5)} ${parts[4]} ${parts[5]}`;
  }
  return s;
}

function escHtml(val) {
  return String(val ?? "").replace(/[&<>"']/g, ch => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[ch]));
}

function makeEl(tag, text, className) {
  const el = document.createElement(tag);
  if (className) el.className = className;
  if (text !== undefined && text !== null) el.textContent = String(text);
  return el;
}

function makeTd(text, className, leftAlign) {
  const td = makeEl("td", text, className);
  if (leftAlign) td.style.textAlign = "left";
  return td;
}

function makeCodeTd(text, leftAlign) {
  const td = document.createElement("td");
  if (leftAlign) td.style.textAlign = "left";
  td.appendChild(makeEl("code", text));
  return td;
}

function makeEmptyRow(colspan, msg) {
  const tr = document.createElement("tr");
  const td = makeEl("td", msg);
  td.colSpan = colspan;
  td.style.textAlign = "center";
  td.style.color = "#7c8aa0";
  td.style.padding = "18px 12px";
  tr.appendChild(td);
  return tr;
}

function renderMiniKpis(containerId, items) {
  const host = document.getElementById(containerId);
  const nodes = items.map(([k, v, extraClass]) => {
    const box = makeEl("div", null, "kpi-mini");
    box.appendChild(makeEl("div", k, "k"));
    box.appendChild(makeEl("div", v, "v-sm" + (extraClass ? " " + extraClass : "")));
    return box;
  });
  host.replaceChildren(...nodes);
}

let svgGradCounter = 0;
function buildSvgCurveElement(points, label, baseEquity = 100000) {
  const safeBase = Number.isFinite(Number(baseEquity)) ? Number(baseEquity) : 100000;
  const cleanPoints = Array.isArray(points)
    ? points.filter(p => p && isFiniteNum(p.equity))
    : [];
  const box = makeEl("div", null, "chart-box");
  const head = makeEl("div", null, "chart-header");
  head.appendChild(makeEl("span", label, "k"));
  const tip = makeEl("span", cleanPoints.length ? `Base ${inrAbs(safeBase, 0)}` : "No cycles yet", "chart-tooltip");
  head.appendChild(tip);
  box.appendChild(head);

  if (!cleanPoints.length) {
    const empty = makeEl("div", "No closed cycles recorded yet — curve will populate automatically after Live Soak Cycle 1.", "sub");
    empty.style.padding = "22px 8px";
    empty.style.textAlign = "center";
    box.appendChild(empty);
    return box;
  }

  const ns = "http://www.w3.org/2000/svg";
  const w = 560, h = 158, pl = 66, pr = 16, pt = 14, pb = 24;
  const plotPoints = cleanPoints.length === 1
    ? [{date: "Base", equity: safeBase, net_pnl_inr: 0}, cleanPoints[0]]
    : cleanPoints;
  const vals = plotPoints.map(p => Number(p.equity));
  const rawLo = Math.min(...vals, safeBase);
  const rawHi = Math.max(...vals, safeBase);
  const pad = Math.max((rawHi - rawLo) * 0.12, 250);
  const lo = rawLo - pad * 0.5;
  const hi = rawHi + pad * 0.5;
  const span = Math.max(1, hi - lo);
  const n = Math.max(1, plotPoints.length - 1);

  const coords = plotPoints.map((p, i) => ({
    x: pl + (w - pl - pr) * (i / n),
    y: pt + (h - pt - pb) * (1 - (Number(p.equity) - lo) / span),
    raw: p,
  }));
  const y0 = pt + (h - pt - pb) * (1 - (safeBase - lo) / span);
  const lastVal = vals[vals.length - 1];
  const isPos = lastVal >= safeBase;
  const strokeColor = isPos ? "#22c55e" : "#f43f5e";
  const gradId = `eqGrad${++svgGradCounter}`;

  const svg = document.createElementNS(ns, "svg");
  svg.setAttribute("viewBox", `0 0 ${w} ${h}`);
  svg.style.width = "100%";
  svg.style.height = "auto";
  svg.style.display = "block";

  const defs = document.createElementNS(ns, "defs");
  const grad = document.createElementNS(ns, "linearGradient");
  grad.setAttribute("id", gradId);
  grad.setAttribute("x1", "0");
  grad.setAttribute("y1", "0");
  grad.setAttribute("x2", "0");
  grad.setAttribute("y2", "1");
  const s1 = document.createElementNS(ns, "stop");
  s1.setAttribute("offset", "0%");
  s1.setAttribute("stop-color", strokeColor);
  s1.setAttribute("stop-opacity", "0.26");
  const s2 = document.createElementNS(ns, "stop");
  s2.setAttribute("offset", "100%");
  s2.setAttribute("stop-color", strokeColor);
  s2.setAttribute("stop-opacity", "0.0");
  grad.appendChild(s1);
  grad.appendChild(s2);
  defs.appendChild(grad);
  svg.appendChild(defs);

  const addText = (x, y, fill, size, text, anchor) => {
    const el = document.createElementNS(ns, "text");
    el.setAttribute("x", String(x));
    el.setAttribute("y", String(y));
    el.setAttribute("fill", fill);
    el.setAttribute("font-size", String(size));
    el.setAttribute("font-family", "ui-monospace, SFMono-Regular, Menlo, monospace");
    if (anchor) el.setAttribute("text-anchor", anchor);
    el.textContent = String(text ?? "");
    svg.appendChild(el);
  };

  // Subtle horizontal gridlines
  for (const frac of [0, 0.5, 1]) {
    const gy = pt + (h - pt - pb) * frac;
    const gl = document.createElementNS(ns, "line");
    gl.setAttribute("x1", String(pl));
    gl.setAttribute("y1", gy.toFixed(1));
    gl.setAttribute("x2", String(w - pr));
    gl.setAttribute("y2", gy.toFixed(1));
    gl.setAttribute("stroke", "rgba(255,255,255,0.05)");
    svg.appendChild(gl);
  }

  // Base capital reference line
  const baseLine = document.createElementNS(ns, "line");
  baseLine.setAttribute("x1", String(pl));
  baseLine.setAttribute("y1", y0.toFixed(1));
  baseLine.setAttribute("x2", String(w - pr));
  baseLine.setAttribute("y2", y0.toFixed(1));
  baseLine.setAttribute("stroke", "rgba(148,163,184,0.38)");
  baseLine.setAttribute("stroke-dasharray", "3 3");
  svg.appendChild(baseLine);

  // Gradient area fill
  const linePts = coords.map(c => `${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(" ");
  const areaPts = `${coords[0].x.toFixed(1)},${(h - pb).toFixed(1)} ${linePts} ${coords[coords.length - 1].x.toFixed(1)},${(h - pb).toFixed(1)}`;
  const area = document.createElementNS(ns, "polygon");
  area.setAttribute("fill", `url(#${gradId})`);
  area.setAttribute("points", areaPts);
  svg.appendChild(area);

  // Equity polyline
  const poly = document.createElementNS(ns, "polyline");
  poly.setAttribute("fill", "none");
  poly.setAttribute("stroke", strokeColor);
  poly.setAttribute("stroke-width", "2.2");
  poly.setAttribute("stroke-linejoin", "round");
  poly.setAttribute("stroke-linecap", "round");
  poly.setAttribute("points", linePts);
  svg.appendChild(poly);

  // Interactive hover markers
  const defaultTip = `Latest ${plotPoints[plotPoints.length - 1].date}: ${inrAbs(lastVal)} (${inr(lastVal - safeBase)})`;
  tip.textContent = defaultTip;
  if (plotPoints.length <= 28) {
    for (const c of coords) {
      const dot = document.createElementNS(ns, "circle");
      dot.setAttribute("cx", c.x.toFixed(1));
      dot.setAttribute("cy", c.y.toFixed(1));
      dot.setAttribute("r", "3.5");
      dot.setAttribute("fill", strokeColor);
      dot.setAttribute("stroke", "#0b0f18");
      dot.setAttribute("stroke-width", "1.5");
      dot.style.cursor = "pointer";
      dot.addEventListener("mouseenter", () => {
        const dpnl = c.raw.net_pnl_inr !== undefined ? ` · Cycle ${inr(c.raw.net_pnl_inr)}` : "";
        tip.textContent = `${c.raw.date}: ${inrAbs(c.raw.equity)}${dpnl}`;
      });
      dot.addEventListener("mouseleave", () => { tip.textContent = defaultTip; });
      svg.appendChild(dot);
    }
  }

  addText(pl - 6, pt + 6, "#7c8aa0", 9.5, inrAbs(hi, 0), "end");
  addText(pl - 6, h - pb + 3, "#7c8aa0", 9.5, inrAbs(lo, 0), "end");
  addText(pl, h - 5, "#7c8aa0", 9.5, plotPoints[0].date, "start");
  addText(w - pr, h - 5, "#7c8aa0", 9.5, plotPoints[plotPoints.length - 1].date, "end");

  box.appendChild(svg);
  return box;
}

let refreshInFlight = false;
async function refreshNow() {
  if (refreshInFlight) return;
  refreshInFlight = true;
  try {
  const resp = await fetch("/api/overview");
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
  const d = await resp.json();
  if (!d || typeof d !== "object" || !d.safety) throw new Error("Malformed cockpit snapshot");
  document.getElementById("lastUpdated").textContent = "IST " + String(d.generated_at_ist || "").slice(11, 19);

  // Header & Safety status
  const bar = document.getElementById("safetyBar");
  const dot = document.getElementById("statusDot");
  const pill = document.getElementById("modePill");
  const clearBtn = document.getElementById("clearHaltBtn");
  if (d.safety.emergency_halt_active) {
    bar.classList.add("halted");
    dot.className = "status-dot halted";
    pill.className = "pill pill-bad";
    pill.textContent = "EMERGENCY HALT ACTIVE · PAPER ONLY";
    clearBtn.style.display = "inline-block";
  } else {
    bar.classList.remove("halted");
    dot.className = d.source_health && d.source_health.degraded ? "status-dot warn" : "status-dot";
    pill.className = "pill pill-ok";
    pill.textContent = `PAPER ONLY · live_execution_enabled = ${d.safety.live_execution_enabled}`;
    clearBtn.style.display = "none";
  }

  // Executive Capital & Profit Hero Strip
  const cap = d.capital_summary || {};
  const fnoCap = Number(cap.active_book_capital_inr ?? d.safety.books?.index_fno?.initial_capital_inr ?? 100000);
  const eqCap = Number(cap.equity_reserve_capital_inr ?? d.safety.books?.equity_mis?.initial_capital_inr ?? 25000);
  const totCap = Number(cap.total_paper_capital_inr ?? (fnoCap + eqCap));
  const soakNet = Number(cap.soak_net_pnl_inr ?? 0);
  const soakRoi = Number(cap.soak_roi_pct ?? 0);
  const curFnoEq = Number(cap.current_fno_equity_inr ?? (fnoCap + soakNet));
  const soakCycles = Number(cap.soak_cycles_total ?? 0);

  document.getElementById("capTotalVal").textContent = inrAbs(totCap, 0);
  document.getElementById("capBreakdownSub").textContent =
    `${inrAbs(fnoCap, 0)} Active F&O Book · ${inrAbs(eqCap, 0)} Equity MIS Reserve`;
  const brokerPill = document.getElementById("capBrokerPill");
  if (cap.live_broker_balance_reported && isFiniteNum(cap.live_broker_funded_inr)) {
    const bVal = Number(cap.live_broker_funded_inr);
    brokerPill.textContent = `Live Broker: ${inrAbs(bVal, 0)}`;
    brokerPill.className = "pill " + (bVal < 0 ? "pill-bad" : (cap.live_broker_check_failed ? "pill-warn" : "pill-info"));
  } else if (cap.live_broker_check_failed) {
    brokerPill.textContent = "Live Broker: Check Failed";
    brokerPill.className = "pill pill-bad";
  } else {
    brokerPill.textContent = "Live Broker: Unchecked (Paper)";
    brokerPill.className = "pill pill-muted";
  }
  document.getElementById("capStrategyTag").textContent = `Active: ${cap.active_strategy_id || "v2-0dte"}`;
  document.getElementById("capFeeTag").textContent = `Fees: ${cap.planned_fee_profile || "kotak_api_zero"}`;

  const profitCard = document.getElementById("capProfitCard");
  profitCard.classList.remove("accent-profit", "accent-loss");
  if (soakNet > 0) profitCard.classList.add("accent-profit");
  else if (soakNet < 0) profitCard.classList.add("accent-loss");

  const profitValEl = document.getElementById("capProfitVal");
  profitValEl.textContent = inr(soakNet);
  profitValEl.className = "hero-val " + cls(soakNet);

  const roiPill = document.getElementById("capRoiPill");
  roiPill.textContent = `${soakRoi >= 0 ? "+" : ""}${numFmt(soakRoi, 2)}% ROI`;
  roiPill.className = "pill " + (soakNet > 0 ? "pill-ok" : (soakNet < 0 ? "pill-bad" : "pill-muted"));

  document.getElementById("capEquitySub").textContent =
    `Paper F&O Equity ${inrAbs(curFnoEq)} · ${soakCycles} audited ${soakCycles === 1 ? "cycle" : "cycles"}`;
  document.getElementById("capGrossFeeLine").textContent =
    `Gross ${inr(cap.soak_gross_pnl_inr ?? 0)} · Fees ${inrAbs(cap.soak_fees_2026_inr ?? 0)}`;
  document.getElementById("capLiveMtmLine").textContent = cap.live_session_active
    ? `Live MTM: ${inr(cap.live_session_net_pnl_inr ?? 0)}`
    : "Current Session: Flat";

  const deployedM = Number(cap.deployed_margin_inr ?? 0);
  const deployedPct = Number(cap.deployed_margin_utilization_pct ?? 0);
  const activeLegsCnt = Number(cap.active_legs_count ?? 0);
  const est1Lot = cap.est_1lot_margin_inr;
  const est1LotPct = cap.est_1lot_margin_utilization_pct;
  const utilPill = document.getElementById("capUtilPill");
  if (activeLegsCnt > 0 && deployedM <= 0) {
    document.getElementById("capMarginVal").textContent = "Est. N/A";
    utilPill.textContent = `${activeLegsCnt} open legs`;
    utilPill.className = "pill pill-warn";
  } else {
    document.getElementById("capMarginVal").textContent = inrAbs(deployedM, 0);
    utilPill.textContent = deployedM > 0 ? `${numFmt(deployedPct, 1)}% deployed` : "0.0% · Flat";
    utilPill.className = "pill " + (deployedM > 0 ? "pill-info" : "pill-muted");
  }
  document.getElementById("capUtilBar").style.width = `${Math.min(100, Math.max(0, deployedPct))}%`;
  const marker = document.getElementById("capFootprintMarker");
  if (est1LotPct !== null && est1LotPct !== undefined) {
    marker.style.display = "block";
    marker.style.left = `${Math.min(99, Math.max(1, Number(est1LotPct)))}%`;
  } else {
    marker.style.display = "none";
  }
  document.getElementById("capFootprintSub").textContent = est1Lot !== null && est1Lot !== undefined
    ? `1-Lot Footprint: ${inrCompact(est1Lot)} (${numFmt(est1LotPct, 1)}%)`
    : "1-Lot Footprint: —";
  document.getElementById("capBufferSub").textContent = (activeLegsCnt > 0 && deployedM <= 0)
    ? "Free Buffer: —"
    : `Free Buffer: ${inrCompact(cap.free_fno_buffer_inr ?? curFnoEq)}`;

  // Session & Hero Operational Readiness
  document.getElementById("countdown").textContent = d.session.countdown_human;
  document.getElementById("sessionPhase").textContent = `${d.session.phase_note} · ${d.session.next_open_label}`;

  const fg = d.calibration_gates.index_fno;
  const eg = d.calibration_gates.equity_mis;
  const heroCal = document.getElementById("heroCalPill");
  heroCal.textContent = fg.qualified ? `Calibrated ${fg.observed_sessions}/${fg.required_sessions}` : `Calibrating ${fg.observed_sessions}/${fg.required_sessions}`;
  heroCal.className = "pill " + (fg.qualified ? "pill-ok" : "pill-warn");

  const rec = d.recorder;
  const cloud = rec.cloud || {};
  const cloudLabel = cloud.available ? `VM: ${cloud.state}` : (rec.running ? `Local: ${rec.state}` : "VM: idle");
  document.getElementById("heroRecorderPill").textContent = cloudLabel;

  const macro = d.macro_regime || {};
  const regName = String(macro.regime || "EVENT_RISK_BLOCKED");
  document.getElementById("heroMacroQuick").textContent = `Macro: ${regName === "NORMAL" ? "Clear" : regName}`;

  // Recorder & Calibration Gates (Risk tab)
  const recStateEl = document.getElementById("recState");
  if (rec.running) {
    recStateEl.replaceChildren(makeEl("span", rec.state, "pos"));
  } else if (cloud.available && !cloud.degraded) {
    recStateEl.replaceChildren(makeEl("span", `Cloud · ${cloud.state}`, cloud.state === "collecting" ? "pos" : "neutral"));
  } else {
    recStateEl.replaceChildren(makeEl("span", rec.state, "neg"));
  }
  const cloudSummary = cloud.available
    ? `Cloud ${cloud.state} (${cloud.snapshots ?? 0} snaps, ${ageHuman(cloud.heartbeat_age_sec)})`
    : "Cloud status not synced";
  document.getElementById("recMeta").textContent =
    `${cloudSummary} · Local Archive ${rec.archive_disk_mb} MB · Disk Free ${rec.free_disk_gb} GB`;

  document.getElementById("fnoGate").textContent = `${fg.observed_sessions} / ${fg.required_sessions} sessions`;
  document.getElementById("fnoGateBar").style.width = `${Math.min(100, 100 * fg.observed_sessions / Math.max(1, fg.required_sessions))}%`;
  document.getElementById("fnoGateSub").textContent = `${countCompact(fg.total_chain_snapshots)} snapshots · ${countCompact(fg.valid_option_ticks)} valid option ticks`;

  document.getElementById("eqGate").textContent = `${eg.ready_instruments} / ${eg.required_instruments} stocks`;
  document.getElementById("eqGateBar").style.width = `${Math.min(100, 100 * eg.ready_instruments / Math.max(1, eg.required_instruments))}%`;
  document.getElementById("eqGateSub").textContent = `≥${eg.required_sessions_per_instrument} sessions each · As of ${eg.asof || "—"}`;

  // SEBI Firewall Grid
  const s = d.safety.sebi_april_2026;
  const sebiItems = [
    ["Velocity Cap", `≤ ${s.max_orders_per_second} OPS / ${s.max_orders_per_minute} OPM`],
    ["No New Entries", `${s.no_new_entries_ist} IST`],
    ["Hard Auto-Flatten", `${s.hard_flatten_ist} IST (8m before ${s.broker_rms_cutoff_ist})`],
    ["Hedged-Short Rule", s.require_defined_risk_hedges_for_shorts ? "ENFORCED (BUY before SELL)" : "OFF"],
    ["Stale Feed Gate", `> ${s.stale_feed_timeout_sec}s blocks entries`],
    ["Option Collar / Fat-Finger", `${s.market_protection_bps?.INDEX_OPTION || 150} bps / ${s.fat_finger_price_collar_pct}%`],
    ["Index F&O Paper Book", inrAbs(fnoCap, 0)],
    ["Equity MIS Paper Book", inrAbs(eqCap, 0)],
  ];
  document.getElementById("sebiGrid").replaceChildren(...sebiItems.map(([k, v]) => {
    const item = makeEl("div", null, "sebi-item");
    item.appendChild(makeEl("div", k, "k"));
    const val = makeEl("div", v);
    val.style.fontWeight = "600";
    val.style.marginTop = "5px";
    val.style.fontSize = "13px";
    val.style.color = "#eef2f7";
    item.appendChild(val);
    return item;
  }));

  // Panel 1: Live Paper Daemon & Baseline Strategy
  const lp = d.live_paper || {available: false, state: "idle"};
  const lpPill = document.getElementById("livePaperStatePill");
  const lpStateStr = String(lp.state || "idle").toUpperCase();
  lpPill.textContent = lp.available ? `${lpStateStr} · ${String(lp.source || "local").toUpperCase()}` : lpStateStr;
  lpPill.className = "pill " + (
    (lp.degraded || lpStateStr === "HALTED") ? "pill-bad" : (lp.available && lp.heartbeat_fresh ? "pill-ok" : (lp.available ? "pill-warn" : "pill-muted"))
  );
  if (lp.available) {
    document.getElementById("livePaperMeta").textContent =
      `${lp.session_id || "—"} · ${lp.entry_date || "—"} → ${lp.expiry_date || "—"} · Last heartbeat ${ageHuman(lp.heartbeat_age_sec)}`;
    renderMiniKpis("livePaperKpis", [
      ["Open / Carried", `${lp.open_positions ?? 0} / ${lp.carried_overnight_positions ?? 0}`],
      ["Orders / Fills", `${lp.orders_total ?? 0} / ${lp.fills_total ?? 0}`],
      ["Session Net P&L", inr(lp.net_pnl_inr), cls(lp.net_pnl_inr)],
      ["Gross (incl. Slip)", inr(lp.gross_pnl_inr), cls(lp.gross_pnl_inr)],
      ["2026 Fees", inrAbs(lp.fees_2026_inr)],
      ["NRML Carry", lp.nrml_carry_verified ? "Verified" : "Flat", lp.nrml_carry_verified ? "pos" : ""],
    ]);
  } else {
    document.getElementById("livePaperMeta").textContent = lp.degraded
      ? `Status degraded (${(lp.degraded_reasons || []).join(", ")})`
      : "Idle outside market hours — next scheduled run Mon–Fri 09:05 IST.";
    renderMiniKpis("livePaperKpis", [
      ["Mode", lp.mode || "paper_only"],
      ["Live Execution", String(Boolean(lp.live_execution_enabled))],
      ["Carried NRML", String(lp.carried_overnight_positions ?? 0)],
    ]);
  }
  const legsEl = document.getElementById("livePaperLegs");
  const carriedLegs = Array.isArray(lp.carried_legs) ? lp.carried_legs : [];
  if (carriedLegs.length) {
    legsEl.replaceChildren(...carriedLegs.map(leg => {
      const qty = Number(leg.net_qty);
      const sign = qty > 0 ? "+" : "";
      return makeEl("span", `${formatLegLabel(leg.instrument_id)} · ${sign}${qty}`, "leg-chip " + (qty > 0 ? "long" : "short"));
    }));
  } else {
    legsEl.textContent = "Flat — zero open or overnight NRML legs";
  }

  const kotakEl = document.getElementById("livePaperKotakShadow");
  if (lp.kotak_shadow_check && typeof lp.kotak_shadow_check === "object") {
    const ks = lp.kotak_shadow_check;
    const parts = [];
    if (ks.ok !== undefined) parts.push(`Check: ${ks.ok ? "PASS" : "FAIL"}`);
    if (ks.mapped_legs !== undefined) parts.push(`Legs: ${ks.mapped_legs}/4`);
    const estMargin = ks.estimated_rust_margin_inr !== undefined ? ks.estimated_rust_margin_inr : ks.required_margin_inr;
    if (estMargin !== undefined && estMargin !== null) parts.push(`Est. Margin: ${inrAbs(estMargin)}`);
    if (ks.available_margin_inr !== undefined && ks.available_margin_inr !== null) parts.push(`Broker Avail: ${inrAbs(ks.available_margin_inr)}`);
    if (ks.broker_open_positions !== undefined && ks.broker_open_positions !== null) parts.push(`Broker Pos: ${ks.broker_open_positions}`);
    if (ks.error) parts.push(`Error: ${ks.error}`);
    const isFail = ks.ok === false || Boolean(ks.error);
    kotakEl.className = isFail ? "sub neg" : "sub";
    kotakEl.textContent = parts.length ? parts.join(" · ") : "Verified read-only";
  } else {
    kotakEl.className = "sub";
    kotakEl.textContent = "Not run on latest session (runs pre-entry on 1-DTE cycles)";
  }

  // v5 Soak Curve + KPIs + 6-Year OOS
  const v5 = d.strategies.v5_1dte_overnight || {};
  document.getElementById("v5Badge").textContent = v5.status_badge || "PAPER SOAK — NOT LIVE PROMOTED";
  const soak = v5.paper_soak || {};
  const oos2xNet = cap.oos_2022_2026_2x_net_pnl_inr;
  const oos2xRoi = cap.oos_2022_2026_2x_roi_pct;
  const oosRoiStr = isFiniteNum(oos2xRoi)
    ? `${Number(oos2xRoi) >= 0 ? "+" : ""}${numFmt(oos2xRoi, 1)}%`
    : "—";
  document.getElementById("v5OosQuickStat").textContent = isFiniteNum(oos2xNet)
    ? `6Y Historical OOS (2× Spread): ${inr(oos2xNet)} (${oosRoiStr} on ${inrCompact(fnoCap)}) · Max DD ${inrAbs(cap.oos_2022_2026_2x_max_dd_inr, 0)}`
    : "Defined-Risk Iron Condor";
  document.getElementById("v5SoakMeta").textContent =
    `${soak.cycles_total ?? 0} cycles · ${soak.total_fills ?? 0} fills · ${soak.clean_count ?? 0}/${soak.cycles_total ?? 0} clean`;

  document.getElementById("v5SoakChart").replaceChildren(
    buildSvgCurveElement(soak.equity_curve || [], `Live Paper Soak Equity (${inrAbs(fnoCap, 0)} F&O Book)`, soak.initial_capital_inr || fnoCap)
  );
  renderMiniKpis("v5SoakKpis", [
    ["Cumulative Net", inr(soak.cumulative_net_pnl_inr ?? 0), cls(soak.cumulative_net_pnl_inr)],
    ["Win Rate", `${numFmt(soak.win_rate_pct ?? 0, 1)}%`],
    ["Max Drawdown", inrAbs(soak.max_drawdown_inr ?? 0)],
    ["Slippage (in Gross)", inrAbs(soak.cumulative_slippage_drag_inr ?? 0)],
    ["2026 Fees", inrAbs(soak.cumulative_fees_2026_inr ?? 0)],
    ["Clean / Flat", `${soak.clean_count ?? 0} / ${soak.flat_count ?? 0}`],
  ]);

  const mc = v5.margin_check || {};
  document.getElementById("v5MarginMeta").textContent = v5.oos_available
    ? `Champion Variant: ${v5.wing_variant_id || "champ_1p0_250w_sl2"} · Rust Hedged IC Margin: ${inrAbs(mc.rust_hedged_ic_margin_inr)} (Fits ₹1L Book: ${mc.fits_book ? "YES" : "NO"}) · Max Wing Loss (250w / 300w): ${inrAbs(mc.wing_250_max_loss_gross_inr, 0)} / ${inrAbs(mc.wing_300_max_loss_gross_inr, 0)}`
    : "6-year OOS study (fno-oos-finalists-v1/results.json) not present.";

  const v5Rows = [];
  for (const row of (v5.oos_rows || [])) v5Rows.push(row);
  const champ = v5.champion_full_2022_2026 || {};
  for (const ck of ["kotak_1x", "kotak_2x", "kotak_3x"]) {
    if (champ[ck]) v5Rows.push(champ[ck]);
  }
  const v5Tbody = document.getElementById("v5OosTable");
  if (v5Rows.length) {
    v5Tbody.replaceChildren(...v5Rows.map(m => {
      const tr = document.createElement("tr");
      if (String(m.key || "").includes("2026_2x") || String(m.key || "") === "kotak_2x") tr.className = "row-primary";
      tr.appendChild(makeTd(m.label || m.key, null, true));
      tr.appendChild(makeTd(m.trades));
      tr.appendChild(makeTd(`${numFmt(m.win_rate_pct, 1)}%`));
      tr.appendChild(makeTd(inr(m.gross_pnl_inr)));
      tr.appendChild(makeTd(inrAbs(m.slippage_in_gross_inr)));
      tr.appendChild(makeTd(inrAbs(m.fees_2026_inr)));
      tr.appendChild(makeTd(inr(m.net_pnl_inr), cls(m.net_pnl_inr)));
      tr.appendChild(makeTd(inrAbs(m.max_dd_inr)));
      tr.appendChild(makeTd(numFmt(m.profit_factor, 2)));
      return tr;
    }));
  } else {
    v5Tbody.replaceChildren(makeEmptyRow(9, "No 6-year OOS rows available."));
  }

  // Forward Macro Calendar & Overnight Carry Gate
  const regPill = document.getElementById("macroRegimePill");
  regPill.textContent = `REGIME: ${regName}`;
  regPill.className = "pill " + (regName === "NORMAL" ? "pill-ok" : (regName === "CAUTION_HALF_RISK" ? "pill-warn" : "pill-bad"));

  const ovAllowed = Boolean(macro.overnight_carry_allowed);
  const ovPill = document.getElementById("overnightCarryPill");
  ovPill.textContent = ovAllowed ? "OVERNIGHT CARRY: ALLOWED" : "OVERNIGHT CARRY: BLOCKED";
  ovPill.className = "pill " + (ovAllowed ? "pill-ok" : "pill-bad");

  const scanDates = Array.isArray(macro.overnight_scan_dates) ? macro.overnight_scan_dates.join(", ") : "—";
  const vixStr = macro.latest_causal_vix !== null && macro.latest_causal_vix !== undefined
    ? `${numFmt(macro.latest_causal_vix, 2)}% (${macro.latest_causal_vix_date || "—"})`
    : "unavailable";
  document.getElementById("macroMeta").textContent =
    `Trade Date ${macro.trade_date || "—"} · Intraday Mult ${numFmt(macro.risk_multiplier ?? 0, 2)}× · ` +
    `Overnight Mult ${numFmt(macro.overnight_carry_risk_multiplier ?? 0, 2)}× · Scan [${scanDates}] · ` +
    `Prior India VIX ${vixStr}` + (macro.calendar_corrupt ? " · CALENDAR CORRUPT (FAIL-CLOSED)" : "");

  const reasonsHost = document.getElementById("macroReasons");
  const seenReasonKeys = new Set();
  const allReasons = [];
  for (const r of [...(macro.reasons || []), ...(macro.overnight_carry_reasons || [])]) {
    if (!r || !r.tag) continue;
    const rk = `${r.tag}|${r.impact || "high"}`;
    if (seenReasonKeys.has(rk)) continue;
    seenReasonKeys.add(rk);
    allReasons.push(r);
  }
  if (allReasons.length) {
    reasonsHost.replaceChildren(...allReasons.map(r => {
      const imp = String(r.impact || "high").toLowerCase();
      return makeEl("span", `${r.tag} (${imp})`, "pill " + (imp === "high" ? "pill-bad" : "pill-warn"));
    }));
  } else {
    reasonsHost.replaceChildren(makeEl("span", "Clear — no macro event blocks active for today or overnight carry.", "pill pill-ok"));
  }

  const evRows = Array.isArray(macro.upcoming_events) ? macro.upcoming_events : [];
  const evTbody = document.getElementById("macroEventsTable");
  if (evRows.length) {
    evTbody.replaceChildren(...evRows.slice(0, 6).map(ev => {
      const tr = document.createElement("tr");
      tr.appendChild(makeTd(ev.date, null, true));
      tr.appendChild(makeCodeTd(ev.tag, true));
      const impTd = document.createElement("td");
      const imp = String(ev.impact || "high").toLowerCase();
      impTd.appendChild(makeEl("span", imp.toUpperCase(), "pill " + (imp === "high" ? "pill-bad" : "pill-warn")));
      tr.appendChild(impTd);
      tr.appendChild(makeTd(ev.days_away === 0 ? "TODAY" : `in ${ev.days_away}d`));
      return tr;
    }));
  } else {
    evTbody.replaceChildren(makeEmptyRow(4, "No upcoming scheduled macro events."));
  }

  // Cloud Credits, Research VM & Autopay Guardrail
  const cb = d.cloud_budget || {};
  const cbPill = document.getElementById("cloudGuardPill");
  const cbGrid = document.getElementById("cloudBudgetGrid");
  if (cb.available && cb.billing_guard) {
    const bg = cb.billing_guard;
    const rvm = cb.research_vm || {};
    const pvm = cb.primary_vm || {};
    const lvl = String(bg.alert_level || "OK").toUpperCase();
    const dLeft = Number(bg.days_until_trial_expiry);
    if (dLeft > 0) {
      cbPill.textContent = lvl === "OK" ? `TRIAL: ${dLeft}D LEFT` : `${lvl}: ${dLeft}D TO EXPIRY`;
    } else if (dLeft === 0) {
      cbPill.textContent = "CRITICAL: EXPIRED TODAY";
    } else {
      cbPill.textContent = `CRITICAL: EXPIRED ${Math.abs(dLeft)}D AGO`;
    }
    cbPill.className = "pill " + (lvl === "OK" ? "pill-ok" : (lvl === "WARNING" ? "pill-warn" : "pill-bad"));

    const smoke = rvm.latest_smoke || null;
    const smokeText = smoke
      ? `${smoke.cpus} vCPU · cargo test ${smoke.rust_cargo_test_sec}s · ${smoke.nifty_option_files} opt files`
      : `${rvm.default_machine_type || "c2d-highcpu-16"} (quota ${rvm.global_vcpu_quota || 16} vCPU)`;
    const methods = Array.isArray(bg.payment_methods_observed) && bg.payment_methods_observed.length
      ? bg.payment_methods_observed.join(", ")
      : "None observed";
    const postType = pvm.post_trial_machine_type || "e2-micro";
    document.getElementById("cloudBudgetSub").textContent =
      `Verified ${cb.observed_date_ist || "—"} · ${cb.region || "asia-south1"} · Bucket: ${rvm.gcs_bucket || "—"}`;

    const cbItems = [
      ["Welcome Trial Remaining", `${inrAbs(bg.welcome_trial_remaining_inr, 0)} (exp ${bg.welcome_trial_expiry_date})`],
      ["Dev Program Credits", `${inrAbs(bg.developer_program_total_inr, 0)} (${bg.developer_program_grants_count}× · ${bg.post_trial_dev_months_covered} mo on ${postType})`],
      ["Daily Trial Capacity", `${inrAbs(bg.daily_welcome_budget_inr, 0)}/day (~${numFmt(bg.est_16vcpu_hours_per_day, 1)}h/d on 16-vCPU)`],
      ["Billing / Auto-Charge", bg.auto_charge_on_trial_end ? "PAID ACCOUNT (AUTO-CHARGE)" : `Free Trial · No Auto-Charge (${methods})`],
      ["Ephemeral Research VM", `${smokeText} · ${pvm.current_machine_type || "e2-medium"} → ${postType}`],
    ];
    cbGrid.replaceChildren(...cbItems.map(([k, v]) => {
      const box = makeEl("div", null, "sebi-item");
      box.appendChild(makeEl("div", k, "k"));
      const val = makeEl("div", v);
      val.style.fontWeight = "600";
      val.style.marginTop = "5px";
      val.style.fontSize = "12.5px";
      val.style.color = "#eef2f7";
      box.appendChild(val);
      return box;
    }));
    document.getElementById("cloudBudgetAction").textContent = bg.action_summary || "—";
    document.getElementById("cloudBudgetAutopayNote").textContent =
      `Autopay note: ${bg.manual_autopay_revoke_note || "—"} · Guard script: ./scripts/gcp-trial-guard.sh enforce-post-trial`;
  } else {
    const cbDegraded = Boolean(d.source_health && d.source_health.degraded_sources && d.source_health.degraded_sources.cloud_budget);
    cbPill.textContent = cbDegraded ? "DEGRADED" : "UNAVAILABLE";
    cbPill.className = "pill " + (cbDegraded ? "pill-warn" : "pill-info");
    cbGrid.replaceChildren(makeEl("div", cbDegraded ? "config/cloud_budget.json is invalid or unreadable." : "config/cloud_budget.json not present.", "sub"));
    document.getElementById("cloudBudgetAction").textContent = "—";
    document.getElementById("cloudBudgetAutopayNote").textContent = "—";
  }

  // Calibrated Spreads & L2 Realism
  const calBadge = document.getElementById("calSpreadBadge");
  calBadge.textContent = fg.qualified
    ? `CALIBRATED ${fg.observed_sessions} / ${fg.required_sessions}`
    : `PENDING ${fg.observed_sessions} / ${fg.required_sessions}`;
  calBadge.className = "pill " + (fg.qualified ? "pill-ok" : "pill-warn");

  const refC = fg.reference_1lot_defined_risk_condor || fg.reference_condor || {};
  document.getElementById("refCondorMeta").textContent = Object.keys(refC).length
    ? `Reference 1-Lot Defined-Risk Condor · Lot ${refC.lot_size ?? "—"} · Hedged Margin ${inrAbs(refC.estimated_expiry_hedged_margin_inr)} · 2026 RT Fees ${inrAbs(refC.estimated_2026_rt_fees_inr)} (${refC.fee_profile || "—"}) · Fits ₹1L Book: ${refC.fits_index_fno_book ? "YES" : "NO"}`
    : (fg.qualification || "Awaiting calibration audit");

  const er = d.calibration_gates.execution_realism || {};
  const erHost = document.getElementById("execRealismGrid");
  if (er.available) {
    const syncRange = Array.isArray(er.open_sync_sec_range)
      ? `${numFmt(er.open_sync_sec_range[0], 2)}s – ${numFmt(er.open_sync_sec_range[1], 2)}s`
      : "—";
    const erItems = [
      ["WS Clock Skew (p50)", `${numFmt(er.ws_clock_skew_p50_ms, 2)} ms`],
      ["09:15 Open Quote Sync", syncRange],
      ["L5 1-Lot Sweep Slip", `${inrAbs(er.l5_1lot_extra_inr)} (5-lot p90: ${inrAbs(er.l5_5lot_extra_p90_inr)})`],
      ["1-DTE Smart Step-0", `${numFmt(er.smart_pricing_1dte_step0_pct, 1)}%`],
      ["Ordering Audit", er.verdict || "—"],
    ];
    erHost.replaceChildren(...erItems.map(([k, v]) => {
      const box = makeEl("div", null, "sebi-item");
      box.appendChild(makeEl("div", k, "k"));
      const val = makeEl("div", v);
      val.style.fontWeight = "600";
      val.style.marginTop = "5px";
      val.style.fontSize = "12.5px";
      val.style.color = "#eef2f7";
      box.appendChild(val);
      return box;
    }));
  } else {
    erHost.replaceChildren(makeEl("div", "Track A L2 execution realism report not present.", "sub"));
  }

  const spBuckets = Array.isArray(fg.spread_by_moneyness) ? fg.spread_by_moneyness : [];
  const spTbody = document.getElementById("fnoSpreadTable");
  if (spBuckets.length) {
    spTbody.replaceChildren(...spBuckets.map(b => {
      const tr = document.createElement("tr");
      tr.appendChild(makeCodeTd(b.bucket, true));
      tr.appendChild(makeTd(inrAbs(b.median_spread_inr)));
      tr.appendChild(makeTd(`${numFmt(b.median_half_spread_bps, 2)} bps`));
      tr.appendChild(makeTd(inrAbs(b.p90_spread_inr)));
      tr.appendChild(makeTd(`${b.median_bid_qty ?? "—"} / ${b.median_ask_qty ?? "—"}`));
      tr.appendChild(makeTd(countCompact(b.quotes)));
      return tr;
    }));
  } else {
    spTbody.replaceChildren(makeEmptyRow(6, "No calibrated F&O spread buckets recorded yet."));
  }

  const eqSummary = Array.isArray(eg.instruments_summary) ? eg.instruments_summary : [];
  const eqTbody = document.getElementById("eqSpreadTable");
  if (eqSummary.length) {
    eqTbody.replaceChildren(...eqSummary.slice(0, 10).map(inst => {
      const tr = document.createElement("tr");
      tr.appendChild(makeCodeTd(inst.symbol || inst.instrument_id, true));
      tr.appendChild(makeTd(inst.qualifying_sessions ?? 0));
      tr.appendChild(makeTd(`${numFmt(inst.median_half_spread_bps, 2)} bps`));
      tr.appendChild(makeTd(`${numFmt(inst.p90_half_spread_bps, 2)} bps`));
      return tr;
    }));
  } else {
    eqTbody.replaceChildren(makeEmptyRow(4, "No calibrated equity spread summary recorded yet."));
  }

  // Post-Session Audits Table
  const audits = d.strategies.post_session_audits || [];
  const auditNodes = [];
  const retiredKeys = new Set(["durable_paper_replay", "durable_paper_replay_v3_smart", "durable_paper_replay_v4_kotak_smart"]);
  for (const a of audits) {
    const feeProf = a.fee_profile || "zerodha_20";
    for (const key of ["durable_paper_replay_v5_1dte_overnight", "durable_paper_replay_v2_0dte", "durable_paper_replay_v4_kotak_smart", "durable_paper_replay_v3_smart", "durable_paper_replay"]) {
      const r = a[key];
      if (!r) continue;
      const dateLabel = (r.entry_date && r.exit_date) ? `${r.entry_date} → ${r.exit_date}` : a.trade_date;
      const prodBadge = r.product_type ? ` (${r.product_type})` : "";
      const retBadge = retiredKeys.has(key) ? " [retired]" : "";
      const tr = document.createElement("tr");
      if (key === "durable_paper_replay_v5_1dte_overnight") tr.className = "row-primary";
      else if (key === "durable_paper_replay_v2_0dte") tr.className = "row-active";
      else tr.className = "row-retired";
      tr.appendChild(makeTd(dateLabel, null, true));
      tr.appendChild(makeCodeTd(`${r.session_id || "—"}${prodBadge}${retBadge}`, true));
      tr.appendChild(makeCodeTd(feeProf));
      tr.appendChild(makeTd(countCompact(r.events_submitted || 0)));
      tr.appendChild(makeTd(r.fills_total || 0));
      tr.appendChild(makeTd(inr(r.gross_pnl_inr)));
      tr.appendChild(makeTd(inrAbs(r.slippage_drag_already_in_gross_inr)));
      tr.appendChild(makeTd(inrAbs(r.fees_2026_inr)));
      tr.appendChild(makeTd(inr(r.net_pnl_inr), cls(r.net_pnl_inr)));
      const healthTd = document.createElement("td");
      const allGood = Boolean(r.reconcile_clean && r.flat && r.journal_closed);
      healthTd.appendChild(makeEl("span", allGood ? "Clean · Flat" : "Check", "pill " + (allGood ? "pill-ok" : "pill-bad")));
      tr.appendChild(healthTd);
      auditNodes.push(tr);
    }
  }
  document.getElementById("auditCountPill").textContent = `${auditNodes.length} replays`;
  const auditTbody = document.getElementById("auditTable");
  auditTbody.replaceChildren(...(auditNodes.length ? auditNodes : [makeEmptyRow(10, "No post-session audits recorded yet.")]));

  // Legacy Archive Drawer
  const v2 = d.strategies.fno_vrp_v2;
  const v2Tbody = document.getElementById("v2Table");
  if (v2 && v2.available) {
    const sync = v2.bhavcopy_sync || {};
    document.getElementById("v2Meta").textContent =
      `Selected (Train-only): ${v2.selected_config_id} · Bhavcopy verified: ${(sync.status_counts||{}).ok || 0}/${sync.requested_dates || 0}`;
    document.getElementById("v2Charts").replaceChildren(
      buildSvgCurveElement(v2.train_2x_curve, "Train (2022–2025) 2× Spread Equity"),
      buildSvgCurveElement(v2.val_2x_curve, "Validation (2026-01..08) 2× Spread Equity")
    );
    const rows = [];
    for (const [splitName, obj] of [["Train 2022–2025", v2.train_by_spread], ["Val 2026-01..08", v2.validation_by_spread]]) {
      for (const mult of ["0x", "1x", "2x", "3x"]) {
        const m = obj && obj[mult];
        if (!m) continue;
        const tr = document.createElement("tr");
        tr.appendChild(makeTd(`${splitName} (${mult})`, null, true));
        tr.appendChild(makeTd(m.traded_sessions));
        tr.appendChild(makeTd(`${m.win_rate_pct}%`));
        tr.appendChild(makeTd(inr(m.raw_gross_pre_spread_inr)));
        tr.appendChild(makeTd(inr(m.gross_pnl_inr)));
        tr.appendChild(makeTd(inrAbs(m.slippage_drag_in_gross_inr)));
        tr.appendChild(makeTd(inrAbs(m.fees_2026_inr)));
        tr.appendChild(makeTd(inr(m.net_pnl_inr), cls(m.net_pnl_inr)));
        tr.appendChild(makeTd(inrAbs(m.max_drawdown_inr)));
        tr.appendChild(makeTd(inr(m.worst_intraday_peak_mtm_inr), "neg"));
        tr.appendChild(makeTd(m.reconcile_clean && m.books_flat ? "Clean · Flat" : "Check"));
        rows.push(tr);
      }
    }
    v2Tbody.replaceChildren(...rows);
  } else {
    document.getElementById("v2Meta").textContent = "fno-vrp-v2 study unavailable.";
    v2Tbody.replaceChildren();
  }

  const v1 = d.strategies.fno_vrp_v1;
  const v1Tbody = document.getElementById("v1Table");
  if (v1 && v1.stress_rehearsals) {
    const arr = Array.isArray(v1.stress_rehearsals) ? v1.stress_rehearsals : Object.values(v1.stress_rehearsals);
    v1Tbody.replaceChildren(...arr.filter(x => x && typeof x === "object" && "scenario" in x).map(sc => {
      const tr = document.createElement("tr");
      tr.appendChild(makeCodeTd(sc.scenario, true));
      tr.appendChild(makeTd(sc.fills_total));
      tr.appendChild(makeTd(inr(sc.gross_pnl_inr)));
      tr.appendChild(makeTd(inrAbs(sc.slippage_drag_inr)));
      tr.appendChild(makeTd(inrAbs(sc.fees_2026_inr)));
      tr.appendChild(makeTd(inr(sc.net_pnl_inr), cls(sc.net_pnl_inr)));
      tr.appendChild(makeTd(sc.buy_before_sell_entry_verified && sc.short_cover_before_wing_release_verified ? "Verified" : "Check"));
      tr.appendChild(makeTd(sc.reconcile_clean && sc.flat ? "Clean · Flat" : "Check"));
      return tr;
    }));
  }

  const c15 = d.strategies.catalyst_v15;
  const c15Tbody = document.getElementById("c15Table");
  if (c15 && c15.benchmarks) {
    c15Tbody.replaceChildren(...c15.benchmarks.map(b => {
      const tr = document.createElement("tr");
      tr.appendChild(makeTd(b.label, null, true));
      tr.appendChild(makeTd(b.scope, "neutral", true));
      tr.appendChild(makeTd(b.closed_trades));
      tr.appendChild(makeTd(inr(b.gross_pnl_inr)));
      tr.appendChild(makeTd(inrAbs(b.slippage_in_gross_inr)));
      tr.appendChild(makeTd(inrAbs(b.fees_2026_inr)));
      tr.appendChild(makeTd(inr(b.net_pnl_inr), cls(b.net_pnl_inr)));
      tr.appendChild(makeTd(inr(b.stress_2x_net_pnl_inr), cls(b.stress_2x_net_pnl_inr)));
      tr.appendChild(makeTd(inrAbs(b.max_drawdown_inr)));
      tr.appendChild(makeTd(b.reconcile_clean && b.books_flat ? "Clean · Flat" : "Check"));
      return tr;
    }));
  }
  } catch (err) {
    const dot = document.getElementById("statusDot");
    if (dot) dot.className = "status-dot warn";
    const lu = document.getElementById("lastUpdated");
    if (lu) lu.textContent = "STALE · Fetch Error";
  } finally {
    refreshInFlight = false;
  }
}

async function emergencyStop() {
  if (!confirm("Trigger LOCAL-ONLY Emergency Stop? This writes and verifies data/runtime/emergency-halt.json so any local daytrader process halts cleanly. No broker account is touched.")) return;
  try {
    const resp = await fetch("/api/emergency-stop", {
      method: "POST",
      headers: {"Content-Type": "application/json", "X-Cockpit-Token": COCKPIT_CSRF_TOKEN},
      body: JSON.stringify({confirm: true, reason: "cockpit_1click_emergency_stop"})
    });
    const res = await resp.json().catch(() => ({}));
    if (!resp.ok || res.halted !== true) {
      alert(`Emergency Halt FAILED (HTTP ${resp.status}): ${res.detail || "Reload page if cockpit restarted, or manually touch data/runtime/emergency-halt.json."}`);
      return;
    }
    alert(`Emergency Halt written. Control mode: ${res.control_mode || "durable_halt_file"}. Broker touched: false.`);
    refreshNow();
  } catch (err) {
    alert(`Emergency Halt FAILED (network error): ${err}`);
  }
}

async function clearHalt() {
  if (!confirm("Clear local Emergency Halt file (data/runtime/emergency-halt.json)?")) return;
  try {
    const resp = await fetch("/api/emergency-halt/clear", {method: "POST", headers: {"X-Cockpit-Token": COCKPIT_CSRF_TOKEN}});
    const res = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      alert(`Clear Halt FAILED (HTTP ${resp.status}): ${res.detail || "Reload page if cockpit restarted."}`);
      return;
    }
    refreshNow();
  } catch (err) {
    alert(`Clear Halt FAILED (network error): ${err}`);
  }
}

setTab("overview");
refreshNow();
setInterval(refreshNow, 5000);
</script>
</body>
</html>
"""


def create_app(repo_root: Optional[Path] = None) -> FastAPI:
    root = (repo_root or Path(__file__).resolve().parents[3]).resolve()
    csrf_token = secrets.token_urlsafe(24)
    app = FastAPI(
        title="ai-daytrader Local Web Cockpit",
        description="Strictly local-only (127.0.0.1), paper-only operational dashboard.",
        version="1.0.0",
    )
    app.state.csrf_token = csrf_token

    def _check_request_security(request: Request, *, require_token: bool) -> Optional[str]:
        raw_host = request.headers.get("host")
        req_scheme = str(request.scope.get("scheme") or "http").lower()
        is_testclient = bool(request.client is not None and request.client.host == "testclient")
        if raw_host is not None:
            req_host, req_port = parse_host_header(raw_host, req_scheme=req_scheme)
            if req_host is None:
                return "Malformed cockpit Host header"
        else:
            try:
                req_host = (request.url.hostname or "").lower()
                req_port = request.url.port
            except ValueError:
                return "Malformed cockpit Host header"

        return verify_cockpit_request(
            req_host=req_host,
            req_port=req_port,
            origin=request.headers.get("origin"),
            req_scheme=req_scheme,
            require_token=require_token,
            supplied_token=request.headers.get("x-cockpit-token", ""),
            expected_token=csrf_token,
            allow_testserver=is_testclient,
        )

    @app.middleware("http")
    async def enforce_loopback_origin_and_csrf(request: Request, call_next):
        is_mutation = request.method.upper() not in ("GET", "HEAD", "OPTIONS")
        err = _check_request_security(request, require_token=is_mutation)
        if err is not None:
            return JSONResponse(status_code=403, content={"detail": err})
        return await call_next(request)

    def _verify_mutation_origin_and_token(request: Request) -> None:
        err = _check_request_security(request, require_token=True)
        if err is not None:
            raise HTTPException(status_code=403, detail=err)

    @app.get("/", response_class=HTMLResponse)
    def index() -> HTMLResponse:
        return HTMLResponse(
            content=COCKPIT_HTML.replace("__COCKPIT_CSRF_TOKEN__", csrf_token),
            headers={
                "Cache-Control": "no-store",
                "Pragma": "no-cache",
                "X-Content-Type-Options": "nosniff",
                "X-Frame-Options": "DENY",
                "Content-Security-Policy": "frame-ancestors 'none'",
            },
        )

    @app.get("/api/health")
    def health() -> Dict[str, Any]:
        snap = load_cockpit_snapshot(root)
        return {
            "status": "ok",
            "mode": snap["safety"]["mode"],
            "live_execution_enabled": snap["safety"]["live_execution_enabled"],
            "emergency_halt_active": snap["safety"]["emergency_halt_active"],
        }

    @app.get("/api/overview")
    def overview() -> Dict[str, Any]:
        return load_cockpit_snapshot(root)

    @app.get("/api/recorder")
    def recorder() -> Dict[str, Any]:
        return load_cockpit_snapshot(root)["recorder"]

    @app.get("/api/strategies")
    def strategies() -> Dict[str, Any]:
        snap = load_cockpit_snapshot(root)
        return {**snap["strategies"], "live_paper": snap["live_paper"]}

    @app.get("/api/safety")
    def safety() -> Dict[str, Any]:
        return load_cockpit_snapshot(root)["safety"]

    @app.post("/api/emergency-stop")
    def emergency_stop(req: EmergencyStopRequest, request: Request) -> Dict[str, Any]:
        _verify_mutation_origin_and_token(request)
        if not req.confirm:
            raise HTTPException(status_code=400, detail="confirm=true required to trigger local emergency stop")
        return trigger_emergency_stop(root, reason=req.reason)

    @app.post("/api/emergency-halt/clear")
    def clear_halt(request: Request) -> Dict[str, Any]:
        _verify_mutation_origin_and_token(request)
        return clear_emergency_halt(root)

    return app


def serve_cockpit(repo_root: Path, host: str = "127.0.0.1", port: int = 8765) -> int:
    safe_host = validate_loopback_host(host)
    import uvicorn

    app = create_app(repo_root=repo_root)
    uvicorn.run(app, host=safe_host, port=int(port), log_level="info")
    return 0
