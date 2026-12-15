"""Cost-aware, chronological learning; portfolio P&L comes only from Rust replay.

Run with the optional requirements-research.txt environment. Training selection
uses 2025 quarterly walk-forward forecasts; 2026 is reused development validation,
not an untouched holdout. No network/model service or broker API is called.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import fcntl
import os
import platform
import subprocess
import warnings
import shutil
from contextlib import ExitStack
from datetime import date, timedelta
from pathlib import Path

from daytrader.data.backfill import atomic_json
from daytrader.research.walk_forward import fingerprint, freeze_plan, snapshot_engine
from daytrader.research import walk_forward as provenance


CONFIGS = [
    dict(name="small", max_leaf_nodes=7, min_samples_leaf=150,
         max_iter=100, l2_regularization=10.0),
    dict(name="smooth", max_leaf_nodes=15, min_samples_leaf=300,
         max_iter=120, l2_regularization=25.0),
]
HORIZONS = [30, 60, 120]
THRESHOLDS = [0.0, 5.0, 15.0]
SOURCE_BYTES = Path(__file__).read_bytes()


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def native(engine, archive, command, *args, policy_path=None):
    env = os.environ.copy()
    expected_policy_sha = None
    if policy_path is not None:
        env["DAYTRADER_POLICY_PATH"] = str(Path(policy_path).resolve())
        expected_policy_sha = sha(policy_path)
    else:
        env.pop("DAYTRADER_POLICY_PATH", None)
    result = subprocess.run([str(engine), command, str(archive), *map(str, args)],
                            text=True, capture_output=True, check=False, env=env)
    if result.returncode:
        raise RuntimeError(f"Native research failed: {result.stderr[-1000:]}")
    parsed = json.loads(result.stdout)
    if expected_policy_sha is not None and parsed.get("policy_sha256") != expected_policy_sha:
        raise RuntimeError(
            f"Native binary policy_sha256 mismatch: expected {expected_policy_sha}, got {parsed.get('policy_sha256')}"
        )
    return parsed


def chronological_folds(dates, first_year, last_date, window=180, training_mask=None):
    """Whole-session quarter blocks. Every training label matures before test."""
    if training_mask is None:
        training_mask = [True] * len(dates)
    unique = sorted({d for d, allowed in zip(dates, training_mask) if allowed})
    for year in range(first_year, int(last_date[:4]) + 1):
        for month in [1, 4, 7, 10]:
            begin = f"{year:04d}-{month:02d}-01"
            finish = f"{year + (month == 10):04d}-{(month + 3 - 1) % 12 + 1:02d}-01"
            if begin > last_date:
                continue
            previous = [d for d in unique if d < begin][-window:]
            if len(previous) < 70:
                continue
            previous_set = set(previous)
            train = [i for i, d in enumerate(dates) if d in previous_set and training_mask[i]]
            test = [i for i, d in enumerate(dates) if begin <= d < finish and d <= last_date]
            if len(test):
                yield train, test, dict(train_first=previous[0], train_last=previous[-1],
                                        test_first=min(str(dates[i]) for i in test),
                                        test_last=max(str(dates[i]) for i in test),
                                        training_sessions=len(previous))


def fit_forecasts(rows, config, first_year, last_date, window=180):
    import numpy as np
    from sklearn.ensemble import HistGradientBoostingRegressor
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.ensemble import ExtraTreesRegressor
    from sklearn.linear_model import Ridge
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    from threadpoolctl import threadpool_limits

    dates = np.array([r["date"] for r in rows])
    x = np.array([r["x"] for r in rows], dtype=np.float64)
    training_mask = [not r.get("prediction_only", False) for r in rows]
    y = np.array([[r.get("long_net_bps", 0), r.get("short_net_bps", 0)] for r in rows], dtype=np.float64)
    factors = np.array([max(.003,min(.02,r["atr"]*.5))*10000 for r in rows]) if config.get("target_scale") == "risk" else np.ones(len(rows))
    y = y/factors[:, None]
    if not np.isfinite(x).all() or not np.isfinite(y).all():
        raise RuntimeError("Non-finite training features or labels")
    scores = np.full_like(y, np.nan)
    fits = []
    params = {k: v for k, v in config.items() if k not in ["name", "family", "target_scale", "context_features", "event_features", "financial_features"]}
    with threadpool_limits(limits=2):
        for train, test, audit in chronological_folds(dates, first_year, last_date, window, training_mask):
            assert max(dates[train]) < min(dates[test])
            for side in range(2):
                if config.get("family") == "classifier":
                    target = y[train, side] > 0
                    if len(np.unique(target)) < 2:
                        scores[test, side] = y[train, side].mean()*factors[test]
                        continue
                    model = HistGradientBoostingClassifier(**params, learning_rate=0.05,
                        early_stopping=False, random_state=42, loss="log_loss")
                elif config.get("family") == "ridge":
                    model = make_pipeline(StandardScaler(), Ridge(**params))
                elif config.get("family") == "extra_trees":
                    model = ExtraTreesRegressor(**params, random_state=42, n_jobs=2)
                else:
                    model = HistGradientBoostingRegressor(
                        **params, learning_rate=0.05, early_stopping=False,
                        random_state=42, loss="squared_error")
                with warnings.catch_warnings(record=True) as numerical_warnings:
                    warnings.simplefilter("always", RuntimeWarning)
                    if config.get("family") == "classifier":
                        model.fit(x[train], target)
                        probability = model.predict_proba(x[test])[:, 1]
                        win = y[train, side][target].mean()
                        loss = y[train, side][~target].mean()
                        predicted = probability * win + (1-probability) * loss
                        audit[f"side_{side}_prior_mean_win_target_units"] = float(win)
                        audit[f"side_{side}_prior_mean_loss_target_units"] = float(loss)
                    else:
                        model.fit(x[train], y[train, side])
                        predicted = model.predict(x[test])
                if not np.isfinite(predicted).all():
                    raise RuntimeError("Model produced non-finite predictions; no silent abstention")
                if config.get("family") == "ridge":
                    scaled = model[0].transform(x[test])
                    reference = np.einsum("ij,j->i", scaled, model[1].coef_) + model[1].intercept_
                    if np.max(np.abs(predicted-reference)) > 1e-8:
                        raise RuntimeError("Ridge BLAS/scalar prediction disagreement")
                audit[f"side_{side}_numerical_warnings"] = len(numerical_warnings)
                scores[test, side] = predicted*factors[test]
            audit.update(training_rows=len(train), test_rows=len(test))
            audit["training_instrument_ids"] = sorted({rows[i]["instrument_id"] for i in train})
            audit["target_units"] = "net_per_stop_risk" if config.get("target_scale") == "risk" else "net_bps"
            fits.append(audit)
    forecasts = []
    for i in np.flatnonzero(np.isfinite(scores).all(axis=1)):
        if rows[i].get("skip_forecast"):
            continue
        side = int(scores[i, 1] > scores[i, 0])
        row = rows[i]
        forecasts.append({k: row[k] for k in ["instrument_id", "ts_ns", "horizon", "atr"]}
                         | dict(side="SELL" if side else "BUY", score=float(scores[i, side])))
    return forecasts, fits


def forecast_file(path, forecasts, threshold, start, end):
    from daytrader.core.clock import ns_to_ist_dt
    selected = [f for f in forecasts if f["score"] > threshold
                and start <= ns_to_ist_dt(f["ts_ns"]).date().isoformat() <= end]
    atomic_json(path, dict(from_date=start, to_date=end,
                          max_entries_per_day=6, forecasts=selected))
    return len(selected)


def merge_reports(reports):
    """Join actual sequential replays; reject accidental balance resets/deposits."""
    total = dict(reports[0])
    total["daily"], total["trades"] = [], []
    total["unsettled_positions"] = []
    incomplete = False
    metrics = {key: 0 for key in ["gross_pnl", "slippage_drag", "fees", "net_pnl", "fills", "closed_trades", "days", "traded_days"]}
    metrics.update(clean=True, flat=True)
    equity = peak = reports[0]["initial_capital"]
    drawdown = 0
    previous_date = ""
    for report in reports:
        if abs(report["initial_capital"] - equity) > 1e-7:
            raise RuntimeError("Portfolio segment balance reset detected")
        for row in report["daily"]:
            if row["date"] <= previous_date:
                raise RuntimeError("Overlapping or unordered portfolio segments")
            previous_date = row["date"]
            peak = max(peak, row["equity"])
            drawdown = max(drawdown, peak-row["equity"])
            total["daily"].append(row)
        for key in metrics:
            if key in ["clean", "flat"]:
                metrics[key] = metrics[key] and report["metrics"][key]
            else:
                metrics[key] += report["metrics"][key]
        total["trades"].extend(report["trades"])
        total["unsettled_positions"].extend(report.get("unsettled_positions", []))
        incomplete = incomplete or bool(report.get("incomplete")) or not report["metrics"]["flat"]
        equity = report["ending_equity"]
    metrics["max_drawdown"] = round(drawdown, 2)
    for key in ["gross_pnl", "slippage_drag", "fees", "net_pnl"]:
        metrics[key] = round(metrics[key], 2)
    total.update(metrics=metrics, ending_equity=equity, incomplete=incomplete,
                 winning_trades=sum(t["net_pnl"] > 0 for t in total["trades"]),
                 quality=[r["quality"] for r in reports], segment_initial_equities=[r["initial_capital"] for r in reports])
    return total


def replay_portfolio(engine, archive, forecast_path, prehistory=None, stress=False, policy_path=None):
    from daytrader.core.clock import ns_to_ist_dt
    plan = json.loads(forecast_path.read_text())
    extra = ["stress"] if stress else []
    if not prehistory:
        return native(engine, archive, "replay-forecasts", forecast_path, *extra, policy_path=policy_path)
    boundary = max(p.name[5:] for p in prehistory.glob("date=*") if p.is_dir())
    if plan["from_date"] > boundary:
        return native(engine, archive, "replay-forecasts", forecast_path, *extra, policy_path=policy_path)
    specifications = [(prehistory, plan["from_date"], min(boundary, plan["to_date"]))]
    if plan["to_date"] > boundary:
        specifications.append((archive, str(date.fromisoformat(boundary)+timedelta(days=1)), plan["to_date"]))
    equity = None
    reports = []
    for number, (dataset, start, end) in enumerate(specifications):
        part = dict(plan, from_date=start, to_date=end)
        part["forecasts"] = [f for f in plan["forecasts"] if start <= ns_to_ist_dt(f["ts_ns"]).date().isoformat() <= end]
        if equity is not None:
            part["initial_capital_inr"] = equity
        part_path = forecast_path.with_name(forecast_path.stem+f"-segment{number}"+forecast_path.suffix)
        atomic_json(part_path, part)
        report = native(engine, dataset, "replay-forecasts", part_path, *extra, policy_path=policy_path)
        reports.append(report)
        equity = report["ending_equity"]
        if not report["metrics"]["flat"] or report.get("incomplete"):
            # Do not launch subsequent segments after a non-flat segment with unsettled inventory.
            break
    return merge_reports(reports)


def run(repo, archive, output, prehistory=None, opening=False, window=180, morning_only=False, selection_start_year=2025, context_root=None, events_root=None, financial_root=None):
    import numpy as np
    import sklearn
    from daytrader.research import context_features as context_module
    from daytrader.research import event_features as event_module
    from daytrader.research import financial_features as financial_module

    output.mkdir(parents=True, exist_ok=True)
    for dataset in [archive] + ([prehistory] if prehistory else []):
        if not (dataset / "nominal-manifest.json").exists():
            raise RuntimeError("Normalize adjusted broker candles to historical nominal units first")
        audit_path = dataset / "nominal-validation.json"
        if not audit_path.exists():
            raise RuntimeError("Independent daily price-scale audit required")
        audit = json.loads(audit_path.read_text())
        if audit["compared_symbol_sessions"] == 0 or audit["scale_mismatches"] or audit["discrepancies_over_half_percent"]:
            raise RuntimeError("Nominal price-scale audit failed")
    engine = output / "frozen-engine"
    if not engine.exists():
        snapshot_engine(repo / "rust/target/release/daytrader-cli", engine)
    policy = repo / "config/policy.json"
    p = json.loads(policy.read_text())
    if p["mode"] != "paper_only" or p["live_execution_enabled"]:
        raise RuntimeError("Paper-only policy required")
    context = context_module.ContextFeatures(context_root) if context_root else None
    events = event_module.EventFeatures(events_root) if events_root else None
    financials = financial_module.FinancialFeatures(financial_root) if financial_root else None
    if financials and (financials.audit["unique_issuer_quarters"]<200 or financials.audit["issuers_with_quarters"]<10):
        raise RuntimeError("Financial source needs >=200 distinct issuer-quarters across >=10 issuers before model fitting")
    if financials and events and financials.manifest["plan"]["issuer_identity_sha256"]!=events.issuer_sha256:
        raise RuntimeError("Financial/news issuer identity evidence differs")
    if context:
        context_audit = context_root.parent/"context-price-audit.json"
        if json.loads(context_audit.read_text())["discrepancies_over_half_percent"]:
            raise RuntimeError("Independent context scale audit failed")
    plan = dict(schema_version=1, engine_sha256=sha(engine),
                dataset_sha256=fingerprint(archive), policy_sha256=sha(policy),
                learner_sha256=hashlib.sha256(SOURCE_BYTES).hexdigest(), configs=CONFIGS, horizons=HORIZONS,
                provenance_helper_sha256=sha(provenance.__file__),
                prehistory_sha256=fingerprint(prehistory) if prehistory else None,
                opening_points_added=opening, training_window_sessions=window, morning_only=morning_only,
                selection_start_year=selection_start_year,
                context_manifest_sha256=context.manifest_sha256 if context else None,
                context_transform_sha256=sha(context_module.__file__) if context else None,
                context_audit_sha256=sha(context_audit) if context else None,
                context_feature_names=context_module.FEATURES if context else [],
                event_manifest_sha256=events.manifest_sha256 if events else None,
                event_transform_sha256=sha(event_module.__file__) if events else None,
                event_issuer_identity_sha256=events.issuer_sha256 if events else None,
                event_feature_names=event_module.FEATURES if events else [],
                event_availability="max(filed,exchange dissemination)+60 seconds; historical metadata revisions/completeness not certified" if events else None,
                financial_manifest_sha256=financials.manifest_sha256 if financials else None,
                financial_transform_sha256=sha(financial_module.__file__) if financials else None,
                financial_feature_names=financial_module.FEATURES if financials else [],
                financial_availability="Own publication max+five minutes; standalone INR quarter only; no revision backfill into earlier decisions" if financials else None,
                hypothesis_sha256=sha(output.parent/"hypothesis.json") if (output.parent/"hypothesis.json").exists() else None,
                thresholds_net_bps=THRESHOLDS, seed=42, early_stopping=False,
                numpy=np.__version__, sklearn=sklearn.__version__, python=platform.python_version(),
                training=f"{selection_start_year}-01-01..2025-12-31, quarter-block causal predictions; last {window} sessions",
                selection="best Rust net among clean/flat candidates with >=100 closed trades on >=50 days",
                validation="2026-01-01..2026-08-24, reused development dates; selected config only",
                capital="25000 initial; continuous equity, no deposits; max 6 daily entry attempts",
                reserved_period_evaluated=False,
                limitations=["Repeated research on the same cohort/market dates",
                             "Counterfactual labels estimate fills; portfolio replay is authoritative",
                             "No claim that a selected positive backtest guarantees future profits"])
    freeze_plan(output / "plan.json", plan)
    (output / "frozen-learner.py").write_bytes(SOURCE_BYTES)
    frozen_policy = output / "frozen-policy.json"
    frozen_policy.write_bytes(policy.read_bytes())
    source_copy = output / "frozen-src" / "daytrader"
    if not source_copy.exists():
        shutil.copytree(Path(provenance.__file__).parents[1], source_copy,
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    if (output / "results.json").exists():
        return json.loads((output / "results.json").read_text())
    feature_path = output / "features.jsonl"
    if not feature_path.exists():
        tmp = feature_path.with_suffix(".tmp")
        meta = native(engine, archive, "export-ml", tmp, *(["opening"] if opening else []), policy_path=frozen_policy)
        tmp.replace(feature_path)
        meta["sha256"] = sha(feature_path)
        atomic_json(output / "features-meta.json", meta)
    if sha(feature_path) != json.loads((output / "features-meta.json").read_text())["sha256"]:
        raise RuntimeError("Feature export fingerprint changed")
    rows = [json.loads(line) for line in feature_path.open()]
    if prehistory:
        old_path = output / "prehistory-features.jsonl"
        if not old_path.exists():
            tmp = old_path.with_suffix(".tmp")
            meta = native(engine, prehistory, "export-ml", tmp, *(["opening"] if opening else []), policy_path=frozen_policy)
            tmp.replace(old_path)
            meta["sha256"] = sha(old_path)
            atomic_json(output / "prehistory-features-meta.json", meta)
        if sha(old_path) != json.loads((output / "prehistory-features-meta.json").read_text())["sha256"]:
            raise RuntimeError("Prehistory export fingerprint changed")
        old_rows = [json.loads(line) for line in old_path.open()]
        if max(r["date"] for r in old_rows) >= min(r["date"] for r in rows):
            raise RuntimeError("Prehistory overlaps the development archive")
        rows = old_rows + rows
    if morning_only:
        rows = [r for r in rows if r["x"][0] <= 75.0/375.0]
    enriched_rows = context_module.enrich(rows,context) if context else None
    event_rows = event_module.enrich(enriched_rows if context else rows,events) if events else None
    if events:
        atomic_json(output/"event-source-audit.json",dict(events.audit))
    financial_rows = financial_module.enrich(event_rows if events else enriched_rows if context else rows,financials) if financials else None
    if financials:
        atomic_json(output/"financial-source-audit.json",dict(counts=dict(financials.audit),exclusions=financials.exclusions))
    candidates = []
    for horizon in HORIZONS:
        for config in CONFIGS:
            if config.get("context_features") and enriched_rows is None:
                raise RuntimeError("Context configuration requires context archive")
            selected_rows = enriched_rows if config.get("context_features") else rows
            if config.get("event_features"):
                if event_rows is None:
                    raise RuntimeError("Event configuration requires announcement archive")
                selected_rows = event_rows
            if config.get("financial_features"):
                if financial_rows is None:
                    raise RuntimeError("Financial configuration requires financial archive")
                selected_rows = financial_rows
            subset = [r for r in selected_rows if r["horizon"] == horizon]
            key = f'{config["name"]}-h{horizon}'
            scores_path = output / f"{key}-training-scores.json"
            if scores_path.exists():
                saved = json.loads(scores_path.read_text())
                forecasts, fits = saved["forecasts"], saved["fits"]
            else:
                forecasts, fits = fit_forecasts(subset, config, selection_start_year, "2025-12-31", window)
                atomic_json(scores_path, dict(forecasts=forecasts, fits=fits))
            for threshold in THRESHOLDS:
                candidate = f"{key}-edge{threshold:g}"
                result_path = output / f"{candidate}-training-result.json"
                forecast_path = output / f"{candidate}-training-forecasts.json"
                forecast_file(forecast_path, forecasts, threshold, f"{selection_start_year}-01-01", "2025-12-31")
                if not result_path.exists():
                    atomic_json(result_path, replay_portfolio(engine, archive, forecast_path, prehistory, policy_path=frozen_policy))
                metrics = json.loads(result_path.read_text())["metrics"]
                candidates.append(dict(id=candidate, config=config, horizon=horizon,
                                       threshold=threshold, training=metrics, fits=fits))
                atomic_json(output / "training-trials.json", candidates)
                print(json.dumps(dict(candidate=candidate, metrics=metrics)), flush=True)
    eligible = [c for c in candidates if c["training"]["clean"] and c["training"]["flat"]
                and c["training"]["closed_trades"] >= 100
                and c["training"]["traded_days"] >= 50]
    if not eligible:
        result = dict(plan=plan, candidates=candidates, status="insufficient_active_sample", selected=None)
    else:
        chosen = max(eligible, key=lambda c: c["training"]["net_pnl"])
        # Freeze the active selection before any later-period model/replay output.
        freeze_plan(output / "selected.json", chosen)
        selected_rows = enriched_rows if chosen["config"].get("context_features") else rows
        if chosen["config"].get("event_features"):
            selected_rows = event_rows
        if chosen["config"].get("financial_features"):
            selected_rows = financial_rows
        subset = [r for r in selected_rows if r["horizon"] == chosen["horizon"]]
        forecasts, fits = fit_forecasts(subset, chosen["config"], 2026, "2026-08-24", window)
        atomic_json(output / "validation-scores.json", dict(forecasts=forecasts, fits=fits))
        forecast_path = output / "validation-forecasts.json"
        forecast_file(forecast_path, forecasts, chosen["threshold"], "2026-01-01", "2026-08-24")
        validation = native(engine, archive, "replay-forecasts", forecast_path, policy_path=frozen_policy)
        atomic_json(output / "validation-result.json", validation)
        stress = native(engine, archive, "replay-forecasts", forecast_path, "stress", policy_path=frozen_policy)
        atomic_json(output / "validation-stress.json", stress)
        m, s = validation["metrics"], stress["metrics"]
        positive = chosen["training"]["net_pnl"] > 0 and m["net_pnl"] > 0 and s["net_pnl"] > 0
        positive = positive and m["closed_trades"] >= 100 and all(x["clean"] and x["flat"] for x in [m, s])
        result = dict(plan=plan, candidates=candidates, selected=chosen,
                      validation=m, stress=s, validation_fits=fits,
                      status="positive_development_candidate_needs_new_evidence" if positive else "profitability_gate_failed",
                      live_approval=False)
    if sha(engine) != plan["engine_sha256"] or sha(policy) != plan["policy_sha256"] or fingerprint(archive) != plan["dataset_sha256"]:
        raise RuntimeError("Research inputs changed during run")
    if prehistory and fingerprint(prehistory) != plan["prehistory_sha256"]:
        raise RuntimeError("Prehistory inputs changed during run")
    if context:
        context.verify()
    if events:
        events.verify()
    if financials:
        financials.verify()
    atomic_json(output / "results.json", result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, default=Path("data/research/nominal-v3"))
    parser.add_argument("--output", type=Path, default=Path("data/research/nonlinear-v7b"))
    parser.add_argument("--families", choices=["boosting", "simpler", "extended", "classifier", "context", "events", "financial"], default="simpler")
    parser.add_argument("--prehistory", type=Path)
    parser.add_argument("--window", type=int, default=180)
    parser.add_argument("--opening", action="store_true")
    parser.add_argument("--morning-only", action="store_true")
    parser.add_argument("--selection-start-year", type=int, default=2025)
    parser.add_argument("--context", type=Path)
    parser.add_argument("--events", type=Path)
    parser.add_argument("--financials", type=Path)
    args = parser.parse_args()
    if args.window < 70:
        parser.error("Training window must cover at least 70 sessions")
    if not 2023 <= args.selection_start_year <= 2025:
        parser.error("Selection must start in 2023..2025")
    global CONFIGS, HORIZONS, THRESHOLDS
    if args.families == "simpler":
        CONFIGS = [dict(name="ridge", family="ridge", alpha=10000.0),
                   dict(name="forest", family="extra_trees", n_estimators=160,
                        max_depth=5, min_samples_leaf=300, max_features=0.7)]
    elif args.families == "extended":
        CONFIGS = [dict(name="ridge", family="ridge", alpha=10000.0),
                   dict(name="boost", max_leaf_nodes=7, min_samples_leaf=300,
                        max_iter=100, l2_regularization=25.0),
                   dict(name="forest", family="extra_trees", n_estimators=160,
                        max_depth=8, min_samples_leaf=100, max_features=0.7)]
        HORIZONS = [60, 120]
        THRESHOLDS = [0.0, 5.0]
    elif args.families == "classifier":
        CONFIGS = [dict(name="regression", max_leaf_nodes=15, min_samples_leaf=100,
                        max_iter=150, l2_regularization=10.0),
                   dict(name="probability-small", family="classifier", max_leaf_nodes=7,
                        min_samples_leaf=200, max_iter=120, l2_regularization=20.0),
                   dict(name="probability-smooth", family="classifier", max_leaf_nodes=15,
                        min_samples_leaf=200, max_iter=120, l2_regularization=25.0)]
        HORIZONS = [60, 120]
        THRESHOLDS = [0.0, 5.0]
    elif args.families == "context":
        if not args.context:
            parser.error("Context family requires --context")
        CONFIGS = [dict(name=f'{"context" if context else "baseline"}-{scale}-{family}',
                       family=family, target_scale=scale, context_features=context,
                       max_leaf_nodes=7,min_samples_leaf=200,max_iter=120,l2_regularization=20.0)
                   for context in [False,True] for scale in ["bps","risk"] for family in ["regression","classifier"]]
        HORIZONS = [120]
        THRESHOLDS = [0.0,5.0]
    elif args.families == "events":
        if not args.context or not args.events:
            parser.error("Event experiment requires --context and --events")
        CONFIGS = [dict(name=name,family=family,target_scale="risk",context_features=True,event_features=event,
                        max_leaf_nodes=7,min_samples_leaf=200,max_iter=120,l2_regularization=20.0)
                   for name,family,event in [("context-control","regression",False),
                                              ("events-regression","regression",True),
                                              ("events-classifier","classifier",True)]]
        HORIZONS = [60,120]
        THRESHOLDS = [0.0,5.0]
    elif args.families == "financial":
        if not args.context or not args.events or not args.financials:
            parser.error("Financial experiment requires --context, --events and --financials")
        CONFIGS = [dict(name=name,family=family,target_scale="risk",context_features=True,event_features=event,financial_features=financial,
                        max_leaf_nodes=7,min_samples_leaf=200,max_iter=120,l2_regularization=20.0)
                   for name,family,event,financial in [("context-control","regression",False,False),
                                                       ("events-control","regression",True,False),
                                                       ("financial-regression","regression",True,True),
                                                       ("financial-classifier","classifier",True,True)]]
        HORIZONS = [120]
        THRESHOLDS = [0.0,5.0]
    args.output.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        data_lock = stack.enter_context((args.archive / ".backfill.lock").open("a"))
        run_lock = stack.enter_context((args.output / ".research.lock").open("a"))
        fcntl.flock(data_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        fcntl.flock(run_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.prehistory:
            old_lock = stack.enter_context((args.prehistory / ".backfill.lock").open("a"))
            fcntl.flock(old_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        if args.context:
            context_lock=stack.enter_context((args.context/".context.lock").open("a"))
            fcntl.flock(context_lock,fcntl.LOCK_SH | fcntl.LOCK_NB)
        if args.events:
            events_lock=stack.enter_context((args.events/".announcements.lock").open("a"))
            fcntl.flock(events_lock,fcntl.LOCK_SH | fcntl.LOCK_NB)
        if args.financials:
            financial_lock=stack.enter_context((args.financials/".financials.lock").open("a"))
            fcntl.flock(financial_lock,fcntl.LOCK_SH | fcntl.LOCK_NB)
        result = run(Path.cwd(), args.archive.resolve(), args.output.resolve(),
                     args.prehistory.resolve() if args.prehistory else None,
                     args.opening, args.window, args.morning_only, args.selection_start_year,
                     args.context.resolve() if args.context else None,
                     args.events.resolve() if args.events else None,
                     args.financials.resolve() if args.financials else None)
    print(json.dumps({k: v for k, v in result.items() if k not in ["candidates", "plan", "validation_fits"]}, indent=2))


if __name__ == "__main__":
    main()
