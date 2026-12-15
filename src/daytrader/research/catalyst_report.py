"""Generate a self-contained HTML report for the catalyst-v15 / holdout-v17 paper research."""
from __future__ import annotations

import argparse
import html
import json
from pathlib import Path
from typing import Any, Dict, List


def _fmt_inr(val: float) -> str:
    sign = "+" if val > 0 else ("−" if val < 0 else "")
    return f"{sign}₹{abs(val):,.2f}"


def build_html(title: str, benchmarks: List[tuple[str, str, Dict[str, Any]]], notes: List[str]) -> str:
    rows_html = []
    for label, scope, s in benchmarks:
        ci = s.get("bootstrap_95ci_std") or {}
        ci_s = s.get("bootstrap_95ci_stress_2x") or {}
        net_cls = "pos" if s["net_pnl_inr"] > 0 else "neg"
        st_cls = "pos" if s["stress_2x_net_pnl_inr"] > 0 else "neg"
        rows_html.append(
            f"<tr>"
            f"<td><strong>{html.escape(label)}</strong><div class='sub'>{html.escape(scope)}</div></td>"
            f"<td>{s['closed_trades']} ({s['traded_days']}d)</td>"
            f"<td>{s['win_rate_pct']:.1f}%</td>"
            f"<td>{_fmt_inr(s['gross_pnl_inr'])}</td>"
            f"<td>₹{s['slippage_drag_inr_already_in_gross']:,.2f}</td>"
            f"<td>₹{s['fees_2026_inr']:,.2f}</td>"
            f"<td class='{net_cls}'><strong>{_fmt_inr(s['net_pnl_inr'])}</strong></td>"
            f"<td class='{st_cls}'><strong>{_fmt_inr(s['stress_2x_net_pnl_inr'])}</strong></td>"
            f"<td>₹{s['max_drawdown_inr']:,.2f}</td>"
            f"<td>[{_fmt_inr(ci.get('p025', 0))}, {_fmt_inr(ci.get('p975', 0))}]<div class='sub'>P&gt;0={ci.get('prob_positive', 0)*100:.1f}% (2×: {ci_s.get('prob_positive', 0)*100:.1f}%)</div></td>"
            f"<td>{'✓' if s['reconcile_clean'] else '✗'} / {'✓' if s['books_flat'] else '✗'}</td>"
            f"</tr>"
        )
    notes_html = "".join(f"<li>{html.escape(n)}</li>" for n in notes)
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>{html.escape(title)}</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background:#0d1117; color:#e6edf3; margin:0; padding:24px; line-height:1.45; }}
  h1 {{ margin:0 0 6px 0; font-size:22px; }}
  .subtitle {{ color:#8b949e; margin-bottom:20px; font-size:13px; }}
  table {{ width:100%; border-collapse:collapse; background:#161b22; border:1px solid #30363d; border-radius:8px; overflow:hidden; font-size:13px; }}
  th, td {{ padding:10px 12px; border-bottom:1px solid #21262d; text-align:right; }}
  th:first-child, td:first-child {{ text-align:left; }}
  th {{ background:#1f242c; color:#8b949e; font-weight:600; font-size:12px; text-transform:uppercase; }}
  .sub {{ color:#8b949e; font-size:11px; margin-top:2px; }}
  .pos {{ color:#3fb950; }}
  .neg {{ color:#f85149; }}
  .notes {{ margin-top:20px; padding:14px 18px; background:#161b22; border:1px solid #30363d; border-radius:8px; font-size:12px; color:#c9d1d9; }}
  .notes ul {{ margin:6px 0 0 18px; padding:0; }}
</style>
</head>
<body>
<h1>{html.escape(title)}</h1>
<div class="subtitle">Strictly paper-only (live_execution_enabled=false) • Real Rust TradingKernel • Conservative next-bar-close fills • Exact 2026 Zerodha MIS fees • Slippage is already included in Gross P&amp;L</div>
<table>
  <thead>
    <tr>
      <th>Benchmark</th>
      <th>Closes (Days)</th>
      <th>Win%</th>
      <th>Gross P&amp;L</th>
      <th>Slippage (in Gross)</th>
      <th>2026 Fees</th>
      <th>Net P&amp;L (Std)</th>
      <th>Net P&amp;L (2× Stress)</th>
      <th>Max DD</th>
      <th>5d Bootstrap 95% CI</th>
      <th>Clean / Flat</th>
    </tr>
  </thead>
  <tbody>
    {''.join(rows_html)}
  </tbody>
</table>
<div class="notes">
  <strong>Attribution &amp; Qualification Notes</strong>
  <ul>{notes_html}</ul>
</div>
</body>
</html>
"""


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--summary-json", type=Path, required=True)
    p.add_argument("--output-html", type=Path, required=True)
    args = p.parse_args()
    data = json.loads(args.summary_json.read_text(encoding="utf-8"))
    benches = [(b["label"], b["scope"], b["metrics"]) for b in data["benchmarks"]]
    out = build_html(data["title"], benches, data.get("notes", []))
    args.output_html.parent.mkdir(parents=True, exist_ok=True)
    args.output_html.write_text(out, encoding="utf-8")
    print(f"Wrote {args.output_html} ({len(out)} bytes)")


if __name__ == "__main__":
    main()
