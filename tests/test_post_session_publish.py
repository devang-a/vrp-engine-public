"""Adversarial publication, provenance, concurrency, rollback, and VM post-close tests."""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from unittest import mock

from daytrader.core.clock import IST, NS_PER_SEC, ist_datetime_to_ns
from daytrader.domain.instruments import OptionRight
from daytrader.engine_cli import calc_black76_batch
from daytrader.research import post_session_audit as psa
from daytrader.research.post_session_audit import run_post_session_audit as _run_post_session_audit


def run_post_session_audit(*args, **kwargs):
    """Default legacy 4-way WAL matrix on in publication/provenance regression tests."""
    kwargs.setdefault("include_legacy_presets", True)
    return _run_post_session_audit(*args, **kwargs)

REPO_ROOT = Path(__file__).resolve().parents[1]
ENGINE = REPO_ROOT / "rust" / "target" / "release" / "daytrader-cli"
POLICY = REPO_ROOT / "config" / "policy.json"
VM_POST_CLOSE_SCRIPT = REPO_ROOT / "scripts" / "vm-post-close.sh"

WAL_VARIANTS = (
    ("durable_paper_replay", "wal-{date}"),
    ("durable_paper_replay_v2_0dte", "wal-v2-{date}"),
    ("durable_paper_replay_v3_smart", "wal-v3-smart-{date}"),
    ("durable_paper_replay_v4_kotak_smart", "wal-v4-kotak-smart-{date}"),
)


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_synthetic_option_day(
    day_dir: Path,
    trade_date: str,
    expiry: str,
    *,
    spot_open: float = 25500.0,
    spot_close: float = 25500.0,
    engine_path: Path = ENGINE,
) -> None:
    """Create a realistic calm-decay NIFTY option tick + chain + spot archive day."""
    day_dir.mkdir(parents=True, exist_ok=True)
    y, m, d = (int(x) for x in trade_date.split("-"))
    t0 = ist_datetime_to_ns(datetime(y, m, d, 9, 30, 0, tzinfo=IST))
    t_exit = ist_datetime_to_ns(datetime(y, m, d, 13, 0, 0, tzinfo=IST))

    waves = [
        (t0, spot_open, 0.25, 0.16),
        (t0 + NS_PER_SEC, spot_open, 0.25, 0.16),
        (t0 + 2 * NS_PER_SEC, spot_open, 0.25, 0.16),
        (t_exit, spot_close, 0.08, 0.095),
        (t_exit + NS_PER_SEC, spot_close, 0.08, 0.095),
        (t_exit + 2 * NS_PER_SEC, spot_close, 0.08, 0.095),
    ]

    # Compute all Black-76 quotes in one fast Rust engine-batch call.
    batch_reqs = []
    req_meta = []
    for w_idx, (_ts, spot, tte_days, iv_dec) in enumerate(waves):
        tte = max(tte_days / 365.0, 0.0005)
        for i in range(-8, 9):
            k = 25500.0 + i * 50.0
            skew = iv_dec + 0.35 * (abs(k - spot) / spot)
            for right in (OptionRight.CE, OptionRight.PE):
                batch_reqs.append(
                    {
                        "forward": spot,
                        "strike": k,
                        "tte_years": tte,
                        "iv": skew,
                        "right": right,
                        "rate": 0.065,
                    }
                )
                req_meta.append((w_idx, k, skew, right))

    greeks_results = calc_black76_batch(batch_reqs, engine_path=engine_path)
    greeks_by_key = {
        (w_idx, k, right): (skew, res)
        for (w_idx, k, skew, right), res in zip(req_meta, greeks_results)
    }

    ticks_out = []
    chains_out = []
    for w_idx, (ts, spot, _tte_days, _iv_dec) in enumerate(waves):
        ticks_out.append(
            {
                "event_type": "TickEvent",
                "payload": {
                    "ts_event_ns": ts,
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ltp": spot,
                    "bid": 0.0,
                    "ask": 0.0,
                    "bid_qty": 0,
                    "ask_qty": 0,
                    "volume": 0,
                    "oi": 0,
                },
            }
        )
        strikes_rows = []
        for i in range(-8, 9):
            k = 25500.0 + i * 50.0
            skew_c, cg = greeks_by_key[(w_idx, k, OptionRight.CE)]
            skew_p, pg = greeks_by_key[(w_idx, k, OptionRight.PE)]
            cid = f"NFO:OPT:NIFTY:{expiry}:{int(k)}:CE"
            pid = f"NFO:OPT:NIFTY:{expiry}:{int(k)}:PE"
            for iid, skew, g in ((cid, skew_c, cg), (pid, skew_p, pg)):
                ltp = round(max(2.0, float(g["price"])) * 20) / 20
                half = max(0.15, round(ltp * 0.004 * 20) / 20)
                ticks_out.append(
                    {
                        "event_type": "TickEvent",
                        "payload": {
                            "ts_event_ns": ts,
                            "instrument_id": iid,
                            "ltp": ltp,
                            "bid": round(max(0.05, ltp - half), 2),
                            "ask": round(ltp + half, 2),
                            "bid_qty": 650,
                            "ask_qty": 650,
                            "volume": 100000,
                            "oi": 1500000,
                            "iv": round(skew * 100.0, 2),
                            "delta": round(float(g["delta"]), 4),
                        },
                    }
                )
            strikes_rows.append(
                {
                    "strike": k,
                    "call_id": cid,
                    "put_id": pid,
                    "call_ltp": round(max(2.0, float(cg["price"])) * 20) / 20,
                    "put_ltp": round(max(2.0, float(pg["price"])) * 20) / 20,
                    "call_iv": round(skew_c * 100.0, 2),
                    "put_iv": round(skew_p * 100.0, 2),
                    "call_delta": round(float(cg["delta"]), 4),
                    "put_delta": round(float(pg["delta"]), 4),
                }
            )
        chains_out.append(
            {
                "event_type": "OptionChainSnapshotEvent",
                "payload": {
                    "ts_event_ns": ts,
                    "underlying": "NIFTY",
                    "expiry": expiry,
                    "spot_price": spot,
                    "strikes": strikes_rows,
                },
            }
        )

    with gzip.open(day_dir / "nifty_option_ticks.jsonl.gz", "wt", encoding="utf-8") as fh:
        for row in ticks_out:
            fh.write(json.dumps(row) + "\n")
    with gzip.open(day_dir / "nifty_option_chain.jsonl.gz", "wt", encoding="utf-8") as fh:
        for row in chains_out:
            fh.write(json.dumps(row) + "\n")


def _make_fake_rclone(bin_dir: Path, remote_root: Path) -> Path:
    """Create a deterministic mock `rclone` script backed by a local directory."""
    rclone_path = bin_dir / "rclone"
    rclone_path.write_text(
        f"""#!/usr/bin/env bash
set -euo pipefail
REMOTE_ROOT="{remote_root}"
cmd="${{1:-}}"
shift || true
case "$cmd" in
  listremotes)
    echo "gdrive:"
    ;;
  copyto)
    src="$1"
    dst="$2"
    rel="${{dst#gdrive:ai-daytrader-archive/}}"
    mkdir -p "$(dirname "$REMOTE_ROOT/$rel")"
    cp "$src" "$REMOTE_ROOT/$rel"
    ;;
  moveto)
    src="$1"
    dst="$2"
    src_rel="${{src#gdrive:ai-daytrader-archive/}}"
    dst_rel="${{dst#gdrive:ai-daytrader-archive/}}"
    mkdir -p "$(dirname "$REMOTE_ROOT/$dst_rel")"
    mv "$REMOTE_ROOT/$src_rel" "$REMOTE_ROOT/$dst_rel"
    ;;
  check)
    exit 0
    ;;
  lsf)
    shift || true
    files_only=false
    includes=()
    while [ "$#" -gt 0 ]; do
      if [ "$1" = "--files-only" ]; then
        files_only=true
        shift
      elif [ "$1" = "--include" ] && [ "$#" -ge 2 ]; then
        includes+=("$2")
        shift 2
      else
        shift
      fi
    done
    for f in "$REMOTE_ROOT"/*; do
      [ -e "$f" ] || continue
      bn="$(basename "$f")"
      if [ -d "$f" ]; then
        if [ "$files_only" = false ]; then
          echo "$bn/"
        fi
        continue
      fi
      if [ "${{#includes[@]}}" -eq 0 ]; then
        echo "$bn"
      else
        for pat in "${{includes[@]}}"; do
          if [ "$bn" = "$pat" ]; then
            echo "$bn"
            break
          fi
        done
      fi
    done
    ;;
  cat)
    target="$1"
    rel="${{target#gdrive:ai-daytrader-archive/}}"
    if [ ! -f "$REMOTE_ROOT/$rel" ]; then
      exit 3
    fi
    cat "$REMOTE_ROOT/$rel"
    ;;
  *)
    echo "unsupported mock rclone subcommand: $cmd" >&2
    exit 2
    ;;
esac
""",
        encoding="utf-8",
    )
    rclone_path.chmod(rclone_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return rclone_path


def _verify_all_retained_wals(
    tc: unittest.TestCase,
    engine_bin: Path,
    trade_date: str,
    audit_payload: dict,
) -> None:
    """Verify all 4 retained WAL journals (v1, v2, v3-smart, v4-kotak-smart) via real `paper-session-verify`."""
    gen_dir = Path(audit_payload["generation_dir"])
    tc.assertTrue(gen_dir.is_dir(), f"Missing generation dir {gen_dir}")
    gen_policy = gen_dir / "policy.json"
    tc.assertTrue(gen_policy.is_file(), f"Missing pinned policy in {gen_dir}")
    tc.assertEqual(_sha256_file(gen_policy), audit_payload["policy_sha256"])

    gen_audit_copy = gen_dir / f"audit-{trade_date}.json"
    tc.assertTrue(gen_audit_copy.is_file(), f"Missing generation audit copy in {gen_dir}")
    gen_audit = json.loads(gen_audit_copy.read_text(encoding="utf-8"))
    tc.assertEqual(gen_audit["generation_id"], audit_payload["generation_id"])
    tc.assertEqual(gen_audit["engine_sha256"], audit_payload["engine_sha256"])
    tc.assertEqual(gen_audit["policy_sha256"], audit_payload["policy_sha256"])

    for audit_key, wal_tpl in WAL_VARIANTS:
        wdir = Path(audit_payload[audit_key]["journal_dir"])
        tc.assertEqual(wdir, gen_dir / wal_tpl.format(date=trade_date))
        spec_path = wdir / f"spec-fno-{trade_date}.json"
        db_path = wdir / f"journal-fno-{trade_date}.sqlite"
        tc.assertTrue(spec_path.is_file(), f"Missing spec in {wdir}")
        tc.assertTrue(db_path.is_file(), f"Missing retained SQLite WAL in {wdir}")

        spec = json.loads(spec_path.read_text(encoding="utf-8"))
        tc.assertEqual(spec["engine_sha256"], audit_payload["engine_sha256"])
        tc.assertEqual(spec["policy"], json.loads(gen_policy.read_text(encoding="utf-8")))

        ver = subprocess.run(
            [str(engine_bin), "paper-session-verify", str(db_path), str(spec_path)],
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        receipt = json.loads(ver.stdout)
        summary = audit_payload[audit_key]
        tc.assertTrue(receipt["closed"], f"Journal not closed for {audit_key}")
        tc.assertTrue(receipt["report"]["reconcile_clean"], f"Reconcile dirty for {audit_key}")
        tc.assertEqual(receipt["seq"], summary["verified_seq"])
        tc.assertEqual(
            receipt["report"]["books"]["index_fno"]["net_pnl"],
            summary["net_pnl_inr"],
        )


class TestPostSessionPublishAdversarial(unittest.TestCase):
    def setUp(self) -> None:
        if not ENGINE.exists():
            self.skipTest("Release daytrader-cli binary not built")

    def test_keep_wal_provenance_survives_source_cli_rebuild_and_deletion(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config" / "policy.json").write_bytes(POLICY.read_bytes())

            archive = root / "archive"
            trade_date = "2026-11-25"
            _write_synthetic_option_day(archive / f"date={trade_date}", trade_date, "2026-11-26")

            # Copy engine into a disposable source location that we will overwrite and delete.
            source_engine = root / "ephemeral-bin" / "daytrader-cli"
            source_engine.parent.mkdir(parents=True)
            shutil.copy2(ENGINE, source_engine)
            source_engine.chmod(source_engine.stat().st_mode | 0o111)
            orig_engine_sha = _sha256_file(source_engine)

            out_root = root / "audits"
            audit = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=trade_date,
                output_dir=out_root,
                engine_path=source_engine,
                policy_path=fake_repo / "config" / "policy.json",
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                keep_wal=True,
                offline_batch_size=50,
                max_workers=2,
            )

            # Simulate cargo rebuild overwriting source binary, followed by full deletion.
            source_engine.write_bytes(b"#!/bin/sh\necho rebuilt-and-incompatible >&2\nexit 99\n")
            source_engine.unlink()
            self.assertFalse(source_engine.exists())

            snap_path = Path(audit["engine_snapshot_path"])
            self.assertTrue(snap_path.is_file())
            self.assertTrue(os.access(snap_path, os.X_OK))
            self.assertEqual(audit["engine_sha256"], orig_engine_sha)
            self.assertEqual(_sha256_file(snap_path), audit["engine_sha256"])

            published = json.loads((out_root / f"audit-{trade_date}.json").read_text(encoding="utf-8"))
            self.assertEqual(published["engine_snapshot_path"], str(snap_path))
            self.assertEqual(published["engine_sha256"], orig_engine_sha)

            # Real `paper-session-verify` using the snapshotted binary must pass on ALL 4 retained WALs.
            _verify_all_retained_wals(self, snap_path, trade_date, published)

    def test_mid_audit_source_policy_and_cli_mutation_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            mutable_policy = fake_repo / "config" / "policy.json"
            orig_policy_bytes = POLICY.read_bytes()
            mutable_policy.write_bytes(orig_policy_bytes)
            orig_policy_sha = hashlib.sha256(orig_policy_bytes).hexdigest()
            orig_policy_dict = json.loads(orig_policy_bytes.decode("utf-8"))

            mutable_engine = root / "mutable-bin" / "daytrader-cli"
            mutable_engine.parent.mkdir(parents=True)
            shutil.copy2(ENGINE, mutable_engine)
            mutable_engine.chmod(mutable_engine.stat().st_mode | 0o111)
            orig_engine_sha = _sha256_file(mutable_engine)

            archive = root / "archive"
            trade_date = "2026-11-25"
            _write_synthetic_option_day(archive / f"date={trade_date}", trade_date, "2026-11-26")

            out_root = root / "audits"
            real_load_priors = psa.load_causal_nifty_priors
            mutated = {"done": False}

            def _mutate_sources_after_snapshot(*args, **kwargs):
                # Runs immediately after run_post_session_audit snapshots binary + policy into run_scratch,
                # and before presets, calibration, streaming parse, and all 3 strategy replays.
                if not mutated["done"]:
                    mutated["done"] = True
                    bad_policy = json.loads(orig_policy_bytes.decode("utf-8"))
                    bad_policy["live_execution_enabled"] = True
                    bad_policy["mode"] = "mutated_mid_run"
                    mutable_policy.write_text(json.dumps(bad_policy), encoding="utf-8")
                    mutable_engine.write_bytes(b"corrupted-mid-run-binary")
                return real_load_priors(*args, **kwargs)

            with mock.patch.object(psa, "load_causal_nifty_priors", side_effect=_mutate_sources_after_snapshot):
                audit = run_post_session_audit(
                    repo_root=fake_repo,
                    archive_root=archive,
                    trade_date=trade_date,
                    output_dir=out_root,
                    engine_path=mutable_engine,
                    policy_path=mutable_policy,
                    prior_close_spot=25500.0,
                    trailing_rv_pct=9.5,
                    keep_wal=True,
                    offline_batch_size=50,
                    max_workers=2,
                )

            self.assertTrue(mutated["done"])
            self.assertEqual(audit["policy_sha256"], orig_policy_sha)
            self.assertEqual(audit["engine_sha256"], orig_engine_sha)
            self.assertFalse(audit["live_execution_enabled"])

            snap_path = Path(audit["engine_snapshot_path"])
            self.assertEqual(_sha256_file(snap_path), orig_engine_sha)

            # Verify zero mixed provenance across all 3 specs and journals.
            for audit_key, _wal_tpl in WAL_VARIANTS:
                spec_path = Path(audit[audit_key]["journal_dir"]) / f"spec-fno-{trade_date}.json"
                spec = json.loads(spec_path.read_text(encoding="utf-8"))
                self.assertEqual(spec["policy"], orig_policy_dict)
                self.assertEqual(spec["engine_sha256"], orig_engine_sha)

            published = json.loads((out_root / f"audit-{trade_date}.json").read_text(encoding="utf-8"))
            _verify_all_retained_wals(self, snap_path, trade_date, published)

    def test_concurrent_publishers_keep_wal_and_default_remain_consistent(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config" / "policy.json").write_bytes(POLICY.read_bytes())

            archive = root / "archive"
            trade_date = "2026-11-25"
            _write_synthetic_option_day(archive / f"date={trade_date}", trade_date, "2026-11-26")

            out_root = root / "audits"

            def _publish(keep_wal: bool, batch_size: int) -> dict:
                return run_post_session_audit(
                    repo_root=fake_repo,
                    archive_root=archive,
                    trade_date=trade_date,
                    output_dir=out_root,
                    engine_path=ENGINE,
                    policy_path=fake_repo / "config" / "policy.json",
                    prior_close_spot=25500.0,
                    trailing_rv_pct=9.5,
                    keep_wal=keep_wal,
                    offline_batch_size=batch_size,
                    max_workers=2,
                )

            with ThreadPoolExecutor(max_workers=2) as pool:
                fut_keep = pool.submit(_publish, True, 10)
                fut_default = pool.submit(_publish, False, 25)
                res_keep = fut_keep.result()
                res_default = fut_default.result()

            self.assertNotEqual(res_keep["generation_id"], res_default["generation_id"])
            self.assertNotEqual(res_keep["generation_dir"], res_default["generation_dir"])
            self.assertEqual(res_keep["engine_sha256"], res_default["engine_sha256"])
            self.assertEqual(res_keep["policy_sha256"], res_default["policy_sha256"])
            for audit_key, _wal_tpl in WAL_VARIANTS:
                self.assertEqual(res_keep[audit_key]["net_pnl_inr"], res_default[audit_key]["net_pnl_inr"])
                self.assertEqual(res_keep[audit_key]["fills_total"], res_default[audit_key]["fills_total"])
                self.assertEqual(res_keep[audit_key]["verified_seq"], res_default[audit_key]["verified_seq"])

            audit_path = out_root / f"audit-{trade_date}.json"
            published = json.loads(audit_path.read_text(encoding="utf-8"))
            self.assertIn(published["generation_id"], {res_keep["generation_id"], res_default["generation_id"]})
            self.assertEqual(published["trade_date"], trade_date)
            self.assertEqual(published["engine_sha256"], res_keep["engine_sha256"])
            self.assertEqual(published["policy_sha256"], res_keep["policy_sha256"])
            for audit_key, _wal_tpl in WAL_VARIANTS:
                self.assertEqual(published[audit_key]["net_pnl_inr"], res_keep[audit_key]["net_pnl_inr"])
                self.assertEqual(published[audit_key]["verified_seq"], res_keep[audit_key]["verified_seq"])

            # The keep-wal generation's retained WALs and engine snapshot must survive untouched
            # regardless of which concurrent publisher finished second.
            snap_path = Path(res_keep["engine_snapshot_path"])
            self.assertTrue(snap_path.is_file())
            self.assertEqual(_sha256_file(snap_path), res_keep["engine_sha256"])
            _verify_all_retained_wals(self, snap_path, trade_date, res_keep)

            # The default (non-keep-wal) generation must have its own specs and zero SQLite WALs.
            default_gen = Path(res_default["generation_dir"])
            self.assertTrue(default_gen.is_dir())
            for audit_key, _wal_tpl in WAL_VARIANTS:
                wdir = Path(res_default[audit_key]["journal_dir"])
                self.assertTrue((wdir / f"spec-fno-{trade_date}.json").is_file())
                self.assertFalse((wdir / f"journal-fno-{trade_date}.sqlite").exists())

            # No leaked temporary scratch dirs or partial atomic files.
            self.assertEqual(list(out_root.glob(".audit-run-*")), [])
            self.assertEqual(list(out_root.glob("*.tmp")), [])

    def test_default_rerun_with_different_policy_and_engine_has_zero_provenance_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            policy_a_path = fake_repo / "config" / "policy-a.json"
            policy_b_path = fake_repo / "config" / "policy-b.json"

            policy_a = json.loads(POLICY.read_text(encoding="utf-8"))
            policy_b = json.loads(POLICY.read_text(encoding="utf-8"))
            policy_b["max_daily_loss_pct"] = 2.5
            policy_b["equity_slippage_bps"] = 6.5
            policy_a_path.write_text(json.dumps(policy_a, indent=2), encoding="utf-8")
            policy_b_path.write_text(json.dumps(policy_b, indent=2), encoding="utf-8")
            sha_policy_a = _sha256_file(policy_a_path)
            sha_policy_b = _sha256_file(policy_b_path)
            self.assertNotEqual(sha_policy_a, sha_policy_b)

            # Distinct real native executables with different SHA-256 digests so Rust's
            # `current_exe()` SHA-256 provenance guard verifies each build end-to-end.
            bin_dir = root / "engines"
            bin_dir.mkdir(parents=True)
            engine_a = bin_dir / "engine-a"
            engine_b = bin_dir / "engine-b"
            shutil.copy2(ENGINE, engine_a)
            shutil.copy2(ENGINE, engine_b)
            engine_a.chmod(0o755)
            engine_b.chmod(0o755)
            if sys.platform == "darwin":
                subprocess.run(
                    ["codesign", "--force", "--sign", "-", "--identifier", "ai.daytrader.test.engine-b", str(engine_b)],
                    check=True,
                    capture_output=True,
                )
            else:
                with engine_b.open("ab") as fh:
                    fh.write(b"\n# distinct-engine-build-b\n")
            sha_engine_a = _sha256_file(engine_a)
            sha_engine_b = _sha256_file(engine_b)
            self.assertNotEqual(sha_engine_a, sha_engine_b)

            archive = root / "archive"
            trade_date = "2026-11-25"
            _write_synthetic_option_day(archive / f"date={trade_date}", trade_date, "2026-11-26")
            out_root = root / "audits"

            # 1. Initial `--keep-wal` publication with policy A + engine A.
            audit_keep = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=trade_date,
                output_dir=out_root,
                engine_path=engine_a,
                policy_path=policy_a_path,
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                keep_wal=True,
                offline_batch_size=50,
                max_workers=2,
            )

            # 2. Same-date default (`keep_wal=False`) rerun with DIFFERENT policy B + engine B.
            audit_default = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=trade_date,
                output_dir=out_root,
                engine_path=engine_b,
                policy_path=policy_b_path,
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                keep_wal=False,
                offline_batch_size=50,
                max_workers=2,
            )

            published = json.loads((out_root / f"audit-{trade_date}.json").read_text(encoding="utf-8"))
            self.assertEqual(published["generation_id"], audit_default["generation_id"])
            self.assertNotEqual(published["generation_id"], audit_keep["generation_id"])
            self.assertFalse(published["keep_wal"])
            self.assertNotIn("engine_snapshot_path", published)
            self.assertEqual(published["engine_sha256"], sha_engine_b)
            self.assertEqual(published["policy_sha256"], sha_policy_b)

            # Every spec and pinned policy referenced by the top-level published audit must match
            # policy B + engine B (zero provenance mismatch against older keep-wal files) and hold
            # zero stale SQLite WAL files.
            gen_b_dir = Path(published["generation_dir"])
            self.assertEqual(_sha256_file(gen_b_dir / "policy.json"), sha_policy_b)
            for audit_key, _wal_tpl in WAL_VARIANTS:
                wdir = Path(published[audit_key]["journal_dir"])
                self.assertEqual(wdir.parent, gen_b_dir)
                spec = json.loads((wdir / f"spec-fno-{trade_date}.json").read_text(encoding="utf-8"))
                self.assertEqual(spec["engine_sha256"], sha_engine_b)
                self.assertEqual(spec["policy"], policy_b)
                self.assertFalse((wdir / f"journal-fno-{trade_date}.sqlite").exists())

            # Meanwhile, the earlier `--keep-wal` generation and its snapshotted binary must remain
            # 100% intact and verifiable via `paper-session-verify`.
            snap_a = Path(audit_keep["engine_snapshot_path"])
            self.assertTrue(snap_a.is_file())
            self.assertEqual(_sha256_file(snap_a), sha_engine_a)
            gen_a_audit = json.loads(
                (Path(audit_keep["generation_dir"]) / f"audit-{trade_date}.json").read_text(encoding="utf-8")
            )
            self.assertEqual(gen_a_audit["engine_snapshot_path"], str(snap_a))
            _verify_all_retained_wals(self, snap_a, trade_date, gen_a_audit)

    def test_interrupted_publication_before_pointer_flip_leaves_prior_generation_intact(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            policy_v1_path = fake_repo / "config" / "policy-v1.json"
            policy_v2_path = fake_repo / "config" / "policy-v2.json"

            policy_v1 = json.loads(POLICY.read_text(encoding="utf-8"))
            policy_v2 = json.loads(POLICY.read_text(encoding="utf-8"))
            policy_v2["max_daily_loss_pct"] = 2.75
            policy_v1_path.write_text(json.dumps(policy_v1, indent=2), encoding="utf-8")
            policy_v2_path.write_text(json.dumps(policy_v2, indent=2), encoding="utf-8")

            archive = root / "archive"
            trade_date = "2026-11-25"
            _write_synthetic_option_day(archive / f"date={trade_date}", trade_date, "2026-11-26")
            out_root = root / "audits"

            gen1 = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=trade_date,
                output_dir=out_root,
                engine_path=ENGINE,
                policy_path=policy_v1_path,
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                keep_wal=True,
                offline_batch_size=50,
                max_workers=2,
            )

            audit_path = out_root / f"audit-{trade_date}.json"
            gen1_audit_bytes = audit_path.read_bytes()
            gen1_tracked = [Path(gen1["generation_dir"]) / "policy.json"]
            for audit_key, _wal_tpl in WAL_VARIANTS:
                wdir = Path(gen1[audit_key]["journal_dir"])
                gen1_tracked.append(wdir / f"spec-fno-{trade_date}.json")
                gen1_tracked.append(wdir / f"journal-fno-{trade_date}.sqlite")
            gen1_before = {p: p.read_bytes() for p in gen1_tracked}

            # Simulate an abrupt SIGKILL-equivalent termination right AFTER the new generation dir
            # has been moved under `generations/`, immediately BEFORE the single atomic flip of
            # `audit-{date}.json`.
            real_atomic_json = psa.atomic_json
            crash_triggered = {"hit": False}

            def _crash_on_top_level_audit(path: Path, payload: dict):
                if Path(path).resolve() == audit_path.resolve():
                    crash_triggered["hit"] = True
                    raise SystemExit(137)
                return real_atomic_json(path, payload)

            with mock.patch.object(psa, "atomic_json", side_effect=_crash_on_top_level_audit):
                with self.assertRaises(SystemExit) as ctx:
                    run_post_session_audit(
                        repo_root=fake_repo,
                        archive_root=archive,
                        trade_date=trade_date,
                        output_dir=out_root,
                        engine_path=ENGINE,
                        policy_path=policy_v2_path,
                        prior_close_spot=25500.0,
                        trailing_rv_pct=9.5,
                        keep_wal=True,
                        offline_batch_size=50,
                        max_workers=2,
                    )
            self.assertEqual(ctx.exception.code, 137)
            self.assertTrue(crash_triggered["hit"])

            # Top-level pointer and every single variant of generation 1 must be byte-identical,
            # complete, unmixed, and fully verifiable.
            self.assertEqual(audit_path.read_bytes(), gen1_audit_bytes)
            for p, expected in gen1_before.items():
                self.assertEqual(p.read_bytes(), expected, f"Gen1 file mutated on interrupted publish: {p}")

            published = json.loads(audit_path.read_text(encoding="utf-8"))
            self.assertEqual(published["generation_id"], gen1["generation_id"])
            _verify_all_retained_wals(self, Path(published["engine_snapshot_path"]), trade_date, published)
            self.assertEqual(list(out_root.glob(".audit-run-*")), [])

    def test_prior_seed_preservation_and_failed_child_cli_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config" / "policy.json").write_bytes(POLICY.read_bytes())

            research_dir = fake_repo / "data" / "research"
            research_dir.mkdir(parents=True)
            seed_path = research_dir / "nifty-daily-closes.json"
            seed_path.write_text(
                json.dumps(
                    {
                        "kind": "causal_nifty_daily_closes",
                        "closes": {
                            "2026-11-24": 25400.0,
                            "2026-11-26": 25620.0,
                            "2026-11-27": 25780.0,
                        },
                    }
                ),
                encoding="utf-8",
            )

            archive = root / "archive"
            trade_date = "2026-11-25"
            _write_synthetic_option_day(
                archive / f"date={trade_date}",
                trade_date,
                "2026-11-26",
                spot_open=25500.0,
                spot_close=25515.0,
            )

            out_root = root / "audits"
            good_audit = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=trade_date,
                output_dir=out_root,
                engine_path=ENGINE,
                policy_path=fake_repo / "config" / "policy.json",
                trailing_rv_pct=9.5,
                keep_wal=True,
                offline_batch_size=50,
                max_workers=2,
            )

            # Strictly causal prior read (< 2026-11-25) while preserving newer dates in the rolling seed file.
            self.assertEqual(good_audit["causal_priors"]["prior_close_spot"], 25400.0)
            self.assertEqual(good_audit["causal_priors"]["last_prior_date"], "2026-11-24")
            updated_seed = json.loads(seed_path.read_text(encoding="utf-8"))
            self.assertEqual(updated_seed["closes"]["2026-11-24"], 25400.0)
            self.assertEqual(updated_seed["closes"]["2026-11-25"], 25515.0)
            self.assertEqual(updated_seed["closes"]["2026-11-26"], 25620.0)
            self.assertEqual(updated_seed["closes"]["2026-11-27"], 25780.0)

            # Snapshot every published artifact before triggering a mid-replay child CLI failure.
            audit_file = out_root / f"audit-{trade_date}.json"
            fno_cal_file = research_dir / "index-fno-calibration-audit.json"
            friction_file = research_dir / "friction-audit.json"
            tracked_files = [audit_file, fno_cal_file, friction_file, seed_path]
            for audit_key, _wal_tpl in WAL_VARIANTS:
                wdir = Path(good_audit[audit_key]["journal_dir"])
                tracked_files.append(wdir / f"spec-fno-{trade_date}.json")
                tracked_files.append(wdir / f"journal-fno-{trade_date}.sqlite")
            before_bytes = {p: p.read_bytes() for p in tracked_files}

            # Fake CLI wrapper: succeeds on `engine-batch` (so calibration & presets succeed),
            # then fails cleanly on `paper-session` to test full rollback before publication.
            failing_cli = root / "bin" / "failing-daytrader-cli"
            failing_cli.parent.mkdir(parents=True)
            failing_cli.write_text(
                f"""#!/usr/bin/env bash
set -euo pipefail
if [ "${{1:-}}" = "engine-batch" ]; then
  exec "{ENGINE}" "$@"
fi
echo "simulated child paper-session crash" >&2
exit 42
""",
                encoding="utf-8",
            )
            failing_cli.chmod(failing_cli.stat().st_mode | 0o111)

            with self.assertRaises(subprocess.CalledProcessError) as ctx:
                run_post_session_audit(
                    repo_root=fake_repo,
                    archive_root=archive,
                    trade_date=trade_date,
                    output_dir=out_root,
                    engine_path=failing_cli,
                    policy_path=fake_repo / "config" / "policy.json",
                    trailing_rv_pct=9.5,
                    keep_wal=True,
                    offline_batch_size=50,
                    max_workers=2,
                )
            self.assertEqual(ctx.exception.returncode, 42)

            # Previously published audit, specs, WALs, calibration/friction JSONs, and seed must be untouched.
            for p, expected in before_bytes.items():
                self.assertEqual(p.read_bytes(), expected, f"Artifact mutated on failed child CLI: {p}")
            self.assertEqual(list(out_root.glob(".audit-run-*")), [])

    def test_vm_post_close_end_to_end_with_audit_enabled_and_verified_retention(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Isolated scratch repo copy so vm-post-close.sh never touches the real repo's data/research/.
            fake_repo = root / "repo"
            shutil.copytree(
                REPO_ROOT / "src",
                fake_repo / "src",
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
            )
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config" / "policy.json").write_bytes(POLICY.read_bytes())
            (fake_repo / "data" / "runtime").mkdir(parents=True)
            status_payload = {
                "pid": 12345,
                "state": "stopped",
                "snapshots": 6,
                "live_execution_enabled": False,
            }
            (fake_repo / "data" / "runtime" / "feed-daemon-status.json").write_text(
                json.dumps(status_payload), encoding="utf-8"
            )

            archive_root = root / "archive"
            remote_root = root / "remote_gdrive"
            bin_dir = root / "bin"
            bin_dir.mkdir(parents=True)
            remote_root.mkdir(parents=True)
            fake_rclone = _make_fake_rclone(bin_dir, remote_root)

            # Create two option archive days: 2026-11-24 (older, pre-backed up) and 2026-11-25 (target).
            _write_synthetic_option_day(
                archive_root / "date=2026-11-24", "2026-11-24", "2026-11-26", spot_open=25400.0, spot_close=25450.0
            )
            _write_synthetic_option_day(
                archive_root / "date=2026-11-25", "2026-11-25", "2026-11-26", spot_open=25500.0, spot_close=25500.0
            )

            base_env = dict(os.environ)
            base_env["DAYTRADER_REPO_ROOT"] = str(fake_repo)
            base_env["DAYTRADER_ARCHIVE_ROOT"] = str(archive_root)
            base_env["DAYTRADER_RCLONE_REMOTE"] = "gdrive:ai-daytrader-archive"
            base_env["DAYTRADER_RCLONE_BIN"] = str(fake_rclone)
            base_env["DAYTRADER_PYTHON_BIN"] = sys.executable
            base_env["DAYTRADER_ENGINE_CLI"] = str(ENGINE)
            base_env["DAYTRADER_SKIP_FEED_WAIT"] = "1"
            base_env["DAYTRADER_AUDIT_MAX_WORKERS"] = "2"
            base_env["DAYTRADER_OFFLINE_BATCH_SIZE"] = "50"

            # Pre-archive older day 2026-11-24 cleanly so retention can verify and prune it on 2026-11-25.
            pre_res = subprocess.run(
                [str(VM_POST_CLOSE_SCRIPT), "2026-11-24", "--skip-audit"],
                capture_output=True,
                text=True,
                env=dict(base_env, DAYTRADER_KEEP_VM_DAYS="10"),
                check=True,
                timeout=60,
            )
            self.assertIn("VM_POST_CLOSE_OK date=2026-11-24", pre_res.stdout)

            # Run full post-close pipeline WITH audit enabled and KEEP_VM_DAYS=1.
            res = subprocess.run(
                [str(VM_POST_CLOSE_SCRIPT), "2026-11-25"],
                capture_output=True,
                text=True,
                env=dict(base_env, DAYTRADER_KEEP_VM_DAYS="1"),
                check=True,
                timeout=120,
            )
            self.assertIn("VM_POST_CLOSE_OK date=2026-11-25", res.stdout)
            self.assertIn("PRUNED_VM_ARCHIVE date=2026-11-24", res.stdout)
            self.assertIn("pruned_vm_days=1", res.stdout)

            # 1. Verify raw archive tar + sha256 + manifest uploaded to remote.
            tar_25 = remote_root / "date=2026-11-25.tar"
            sha_25 = remote_root / "date=2026-11-25.tar.sha256"
            man_25 = remote_root / "date=2026-11-25.manifest.sha256"
            self.assertTrue(tar_25.is_file())
            self.assertTrue(sha_25.is_file())
            self.assertTrue(man_25.is_file())
            expected_sha = sha_25.read_text(encoding="utf-8").split()[0]
            self.assertEqual(_sha256_file(tar_25), expected_sha)
            self.assertIn("date=2026-11-25/nifty_option_chain.jsonl.gz", man_25.read_text(encoding="utf-8"))

            # 2. Verify real post-session-audit executed and uploaded audits/*.json cleanly.
            local_audit_path = fake_repo / "data" / "research" / "post-session-audits" / "audit-2026-11-25.json"
            remote_audit_path = remote_root / "audits" / "audit-2026-11-25.json"
            remote_cal_path = remote_root / "audits" / "index-fno-calibration-audit.json"
            remote_fric_path = remote_root / "audits" / "friction-audit.json"
            remote_status_path = remote_root / "audits" / "cloud-feed-daemon-status.json"
            for p in (local_audit_path, remote_audit_path, remote_cal_path, remote_fric_path, remote_status_path):
                self.assertTrue(p.is_file(), f"Missing expected published output: {p}")

            self.assertEqual(remote_audit_path.read_bytes(), local_audit_path.read_bytes())
            remote_audit = json.loads(remote_audit_path.read_text(encoding="utf-8"))
            self.assertEqual(remote_audit["trade_date"], "2026-11-25")
            self.assertEqual(remote_audit["mode"], "paper_only")
            self.assertFalse(remote_audit["live_execution_enabled"])
            self.assertFalse(remote_audit["policy_changed"])
            self.assertEqual(remote_audit["engine_sha256"], _sha256_file(ENGINE))
            self.assertFalse(remote_audit["include_legacy_presets"])
            self.assertEqual(remote_audit["active_presets"], ["v5-1dte-overnight", "v2-0dte"])
            self.assertEqual(remote_audit["retired_presets"], ["v1", "v3-smart", "v4-kotak-smart"])
            self.assertTrue(remote_audit["durable_paper_replay_v2_0dte"]["flat"])
            self.assertTrue(remote_audit["durable_paper_replay_v2_0dte"]["reconcile_clean"])
            self.assertTrue(remote_audit["durable_paper_replay_v2_0dte"]["journal_closed"])
            for retired_key in (
                "durable_paper_replay",
                "durable_paper_replay_v3_smart",
                "durable_paper_replay_v4_kotak_smart",
            ):
                self.assertNotIn(retired_key, remote_audit)

            timings = remote_audit.get("stage_timings_sec")
            self.assertIsInstance(timings, dict)
            for key in ("prep_streaming_sec", "calibration_and_replay_wall_sec", "fno_calibration_sec", "equity_friction_sec", "total_pre_publish_sec"):
                self.assertGreaterEqual(float(timings[key]), 0.0)
            self.assertGreaterEqual(float(timings["replay_v2_0dte"]["total_sec"]), 0.0)

            self.assertEqual(json.loads(remote_status_path.read_text(encoding="utf-8")), status_payload)

            # 3. Verify retention pruned only the verified older archive day.
            self.assertFalse((archive_root / "date=2026-11-24").exists())
            self.assertTrue((archive_root / "date=2026-11-25").is_dir())

    def test_vm_post_close_skip_audit_does_not_upload_stale_audit_or_calibration_jsons(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config" / "policy.json").write_bytes(POLICY.read_bytes())
            (fake_repo / "data" / "runtime").mkdir(parents=True)
            (fake_repo / "data" / "research" / "post-session-audits").mkdir(parents=True)

            # Plant stale local VM audit/calibration files that must NOT overwrite Drive under --skip-audit.
            (fake_repo / "data" / "research" / "post-session-audits" / "audit-2026-12-01.json").write_text(
                '{"stale": true}', encoding="utf-8"
            )
            (fake_repo / "data" / "research" / "index-fno-calibration-audit.json").write_text(
                '{"stale_fno": true}', encoding="utf-8"
            )
            (fake_repo / "data" / "research" / "friction-audit.json").write_text(
                '{"stale_eq": true}', encoding="utf-8"
            )
            status_payload = {"pid": 999, "state": "stopped", "snapshots": 375, "live_execution_enabled": False}
            (fake_repo / "data" / "runtime" / "feed-daemon-status.json").write_text(
                json.dumps(status_payload), encoding="utf-8"
            )

            archive_root = root / "archive"
            remote_root = root / "remote_gdrive"
            bin_dir = root / "bin"
            bin_dir.mkdir(parents=True)
            (remote_root / "audits").mkdir(parents=True)
            # Pre-seed fresh Mac-uploaded calibration files on Drive; --skip-audit must leave them intact.
            fresh_cal = b'{"source": "mac_fresh", "sessions": 3}'
            fresh_fric = b'{"source": "mac_fresh", "ready": 10}'
            (remote_root / "audits" / "index-fno-calibration-audit.json").write_bytes(fresh_cal)
            (remote_root / "audits" / "friction-audit.json").write_bytes(fresh_fric)

            fake_rclone = _make_fake_rclone(bin_dir, remote_root)
            _write_synthetic_option_day(
                archive_root / "date=2026-12-01", "2026-12-01", "2026-12-01", spot_open=25600.0, spot_close=25610.0
            )

            env = dict(os.environ)
            env["DAYTRADER_REPO_ROOT"] = str(fake_repo)
            env["DAYTRADER_ARCHIVE_ROOT"] = str(archive_root)
            env["DAYTRADER_RCLONE_REMOTE"] = "gdrive:ai-daytrader-archive"
            env["DAYTRADER_RCLONE_BIN"] = str(fake_rclone)
            env["DAYTRADER_PYTHON_BIN"] = sys.executable
            env["DAYTRADER_SKIP_FEED_WAIT"] = "1"
            env["DAYTRADER_KEEP_VM_DAYS"] = "5"

            res = subprocess.run(
                [str(VM_POST_CLOSE_SCRIPT), "2026-12-01", "--skip-audit"],
                capture_output=True,
                text=True,
                env=env,
                check=True,
                timeout=60,
            )
            self.assertIn("VM_POST_CLOSE_OK date=2026-12-01", res.stdout)
            self.assertTrue((remote_root / "date=2026-12-01.tar").is_file())
            self.assertTrue((remote_root / "date=2026-12-01.tar.sha256").is_file())
            self.assertTrue((remote_root / "date=2026-12-01.manifest.sha256").is_file())
            # Fresh status JSON IS uploaded; stale audit/calibration JSONs are NOT uploaded/overwritten.
            self.assertEqual(
                json.loads((remote_root / "audits" / "cloud-feed-daemon-status.json").read_text(encoding="utf-8")),
                status_payload,
            )
            self.assertFalse((remote_root / "audits" / "audit-2026-12-01.json").exists())
            self.assertEqual((remote_root / "audits" / "index-fno-calibration-audit.json").read_bytes(), fresh_cal)
            self.assertEqual((remote_root / "audits" / "friction-audit.json").read_bytes(), fresh_fric)

    def test_retained_generation_calibration_snapshot_is_immutable_across_fee_profiles(self) -> None:
        trade_date = "2026-11-25"
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            archive_root = root / "data" / "archive"
            _write_synthetic_option_day(archive_root / f"date={trade_date}", trade_date, expiry=trade_date)
            out_root = root / "data" / "research" / "post-session-audits"
            base_policy = json.loads(POLICY.read_text(encoding="utf-8"))

            pol_kotak = root / "policy-kotak.json"
            base_policy["planned_fee_profile"] = "kotak_api_zero"
            pol_kotak.write_text(json.dumps(base_policy, indent=2), encoding="utf-8")

            pol_shoonya = root / "policy-shoonya.json"
            base_policy["planned_fee_profile"] = "shoonya_5"
            pol_shoonya.write_text(json.dumps(base_policy, indent=2), encoding="utf-8")

            audit_k = run_post_session_audit(
                repo_root=root,
                archive_root=archive_root,
                trade_date=trade_date,
                output_dir=out_root,
                engine_path=ENGINE,
                policy_path=pol_kotak,
                prior_close_spot=25500.0,
                trailing_rv_pct=11.0,
                india_vix_pct=15.0,
                keep_wal=True,
                max_workers=2,
            )
            audit_s = run_post_session_audit(
                repo_root=root,
                archive_root=archive_root,
                trade_date=trade_date,
                output_dir=out_root,
                engine_path=ENGINE,
                policy_path=pol_shoonya,
                prior_close_spot=25500.0,
                trailing_rv_pct=11.0,
                india_vix_pct=15.0,
                keep_wal=True,
                max_workers=2,
            )

            cal_k_path = Path(audit_k["fno_calibration_gate"]["audit_path"])
            cal_s_path = Path(audit_s["fno_calibration_gate"]["audit_path"])
            self.assertNotEqual(cal_k_path, cal_s_path)
            self.assertTrue(cal_k_path.is_file())
            self.assertTrue(cal_s_path.is_file())
            cal_k = json.loads(cal_k_path.read_text(encoding="utf-8"))
            cal_s = json.loads(cal_s_path.read_text(encoding="utf-8"))
            self.assertEqual(cal_k["reference_1lot_defined_risk_condor"]["fee_profile"], "kotak_api_zero")
            self.assertEqual(cal_s["reference_1lot_defined_risk_condor"]["fee_profile"], "shoonya_5")

            # Invalid explicit planned_fee_profile values fail closed before publishing
            for bad_val in ("", None, False, 0, "bogus_broker"):
                bad_pol = root / "policy-bad.json"
                bad_doc = dict(base_policy)
                bad_doc["planned_fee_profile"] = bad_val
                bad_pol.write_text(json.dumps(bad_doc, indent=2), encoding="utf-8")
                with self.assertRaises(ValueError):
                    run_post_session_audit(
                        repo_root=root,
                        archive_root=archive_root,
                        trade_date=trade_date,
                        output_dir=out_root,
                        engine_path=ENGINE,
                        policy_path=bad_pol,
                        prior_close_spot=25500.0,
                        trailing_rv_pct=11.0,
                        india_vix_pct=15.0,
                        keep_wal=False,
                        max_workers=1,
                    )

    def test_fast_in_memory_matches_full_wal_bit_exact_including_multimember_gzip_and_cache_invalidation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config" / "policy.json").write_bytes(POLICY.read_bytes())

            archive = root / "archive"
            day_prev = "2026-11-24"
            day_curr = "2026-11-25"
            _write_synthetic_option_day(archive / f"date={day_prev}", day_prev, "2026-11-26")
            _write_synthetic_option_day(archive / f"date={day_curr}", day_curr, "2026-11-26")

            # Append a 2nd gzip member (simulating append-mode recorder) + equity ticks to verify MultiGzDecoder parity.
            t_eq = ist_datetime_to_ns(datetime(2026, 11, 24, 10, 15, 55, tzinfo=IST))
            eq_row = json.dumps(
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_eq,
                        "instrument_id": "NSE:EQ:ICICIBANK",
                        "ltp": 1600.0,
                        "bid": 1599.5,
                        "ask": 1600.5,
                        "bid_qty": 500,
                        "ask_qty": 500,
                        "volume": 10000,
                        "oi": 0,
                    },
                }
            ) + "\n"
            with gzip.open(archive / f"date={day_prev}" / "nifty_option_ticks.jsonl.gz", "ab") as fh:
                fh.write(eq_row.encode("utf-8"))

            out_fast = root / "out_fast"
            out_wal = root / "out_wal"
            audit_fast = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=day_curr,
                output_dir=out_fast,
                engine_path=ENGINE,
                policy_path=fake_repo / "config" / "policy.json",
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                keep_wal=False,
                full_wal=False,
                max_workers=4,
            )
            cal_fast = json.loads((fake_repo / "data" / "research" / "index-fno-calibration-audit.json").read_text())
            fric_fast = json.loads((fake_repo / "data" / "research" / "friction-audit.json").read_text())

            audit_wal = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=day_curr,
                output_dir=out_wal,
                engine_path=ENGINE,
                policy_path=fake_repo / "config" / "policy.json",
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                keep_wal=False,
                full_wal=True,
                offline_batch_size=50,
                max_workers=2,
            )
            cal_wal = json.loads((fake_repo / "data" / "research" / "index-fno-calibration-audit.json").read_text())
            fric_wal = json.loads((fake_repo / "data" / "research" / "friction-audit.json").read_text())

            self.assertEqual(audit_fast["audit_mode"], "fast_in_memory")
            self.assertEqual(audit_wal["audit_mode"], "durable_wal")
            self.assertEqual(cal_fast, cal_wal)
            self.assertEqual(fric_fast, fric_wal)
            for vkey, _tpl in WAL_VARIANTS:
                for field in (
                    "instruments_registered",
                    "events_submitted",
                    "verified_seq",
                    "quote_coverage",
                    "orders_total",
                    "fills_total",
                    "gross_pnl_inr",
                    "slippage_drag_already_in_gross_inr",
                    "fees_2026_inr",
                    "net_pnl_inr",
                    "open_positions",
                    "remaining_exposure",
                    "flat",
                    "reconcile_clean",
                    "journal_closed",
                    "last_skip_reason",
                    "last_exit_reason",
                    "skip_reason_counts",
                    "risk_rejections",
                    "last_risk_rejection",
                ):
                    self.assertEqual(
                        audit_fast[vkey][field],
                        audit_wal[vkey][field],
                        f"Parity mismatch on {vkey}.{field}",
                    )

            # Mutate prior day archive by appending another equity minute and confirm scan cache invalidates.
            t_eq2 = ist_datetime_to_ns(datetime(2026, 11, 24, 10, 16, 55, tzinfo=IST))
            eq_row2 = json.dumps(
                {
                    "event_type": "TickEvent",
                    "payload": {
                        "ts_event_ns": t_eq2,
                        "instrument_id": "NSE:EQ:ICICIBANK",
                        "ltp": 1601.0,
                        "bid": 1600.5,
                        "ask": 1601.5,
                        "bid_qty": 500,
                        "ask_qty": 500,
                        "volume": 10000,
                        "oi": 0,
                    },
                }
            ) + "\n"
            with gzip.open(archive / f"date={day_prev}" / "nifty_option_ticks.jsonl.gz", "ab") as fh:
                fh.write(eq_row2.encode("utf-8"))

            run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=day_curr,
                output_dir=out_fast,
                engine_path=ENGINE,
                policy_path=fake_repo / "config" / "policy.json",
                prior_close_spot=25500.0,
                trailing_rv_pct=9.5,
                keep_wal=False,
                full_wal=False,
                max_workers=4,
            )
            fric_after = json.loads((fake_repo / "data" / "research" / "friction-audit.json").read_text())
            sess_icici = [s for s in fric_after["sessions"] if s["instrument_id"] == "NSE:EQ:ICICIBANK" and s["date"] == day_prev]
            self.assertEqual(len(sess_icici), 1)
            self.assertEqual(sess_icici[0]["covered_minutes"], 2)

    def test_fast_audit_adversarial_regressions_corrupt_shard_stale_seed_asof_cache_and_spec_parity(self) -> None:
        from daytrader.research.archive_scan_cache import load_or_scan_archive_day

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            (fake_repo / "config").mkdir(parents=True)
            (fake_repo / "config" / "policy.json").write_bytes(POLICY.read_bytes())
            research_dir = fake_repo / "data" / "research"
            research_dir.mkdir(parents=True)

            archive = root / "archive"
            day_prev = "2026-11-24"
            day_curr = "2026-11-25"
            _write_synthetic_option_day(archive / f"date={day_prev}", day_prev, "2026-11-26", spot_open=25500.0, spot_close=25950.0)
            _write_synthetic_option_day(archive / f"date={day_curr}", day_curr, "2026-11-26", spot_open=25950.0, spot_close=25960.0)

            # Stray non-ISO date=* directory must be ignored cleanly rather than crashing fast mode.
            (archive / "date=2026-11-24-bak").mkdir()

            # Write realistic instruments.json with upstox_key/zerodha_symbol to verify spec-fno JSON parity.
            inst_meta = [
                {
                    "canonical_id": "NFO:OPT:NIFTY:2026-11-26:25500:CE",
                    "exchange": "NFO",
                    "segment": "INDEX_OPTION",
                    "symbol": "NIFTY_2026-11-26_25500_CE",
                    "tick_size": 0.05,
                    "lot_size": 65,
                    "freeze_quantity": 1755,
                    "underlying": "NIFTY",
                    "expiry": "2026-11-26",
                    "strike": 25500.0,
                    "right": "CE",
                    "is_weekly": True,
                    "upstox_key": "NSE_FO|47357",
                    "zerodha_symbol": "NIFTY 25500 CE 26 NOV 26",
                }
            ]
            (archive / f"date={day_curr}" / "instruments.json").write_text(json.dumps(inst_meta), encoding="utf-8")

            # 1. Stale seed close for day_prev (25800.0) must NOT mask real archived close (25950.0).
            seed_path = research_dir / "nifty-daily-closes.json"
            seed_path.write_text(
                json.dumps({"kind": "causal_nifty_daily_closes", "closes": {day_prev: 25800.0}}),
                encoding="utf-8",
            )

            # 2. Unkeyed asof < day must NEVER poison the scan cache.
            cache_dir = research_dir / ".day-scan-cache"
            scan_early = load_or_scan_archive_day(
                archive / f"date={day_prev}",
                "2026-11-23",
                ENGINE,
                cache_dir=cache_dir,
            )
            self.assertEqual(scan_early["fno"]["chain_snapshots"], 0)
            scan_on_day = load_or_scan_archive_day(
                archive / f"date={day_prev}",
                day_prev,
                ENGINE,
                cache_dir=cache_dir,
            )
            self.assertGreater(scan_on_day["fno"]["chain_snapshots"], 0)

            out_fast = root / "out_fast"
            out_wal = root / "out_wal"
            audit_fast = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=day_curr,
                output_dir=out_fast,
                engine_path=ENGINE,
                policy_path=fake_repo / "config" / "policy.json",
                trailing_rv_pct=9.5,
                keep_wal=False,
                full_wal=False,
                max_workers=1,
            )
            # Prior close must reflect the fresh archived close (25950.0), not stale seed (25800.0).
            self.assertEqual(audit_fast["causal_priors"]["prior_close_spot"], 25950.0)

            audit_wal = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=day_curr,
                output_dir=out_wal,
                engine_path=ENGINE,
                policy_path=fake_repo / "config" / "policy.json",
                trailing_rv_pct=9.5,
                keep_wal=False,
                full_wal=True,
                offline_batch_size=50,
                max_workers=1,
            )
            for vkey, _tpl in WAL_VARIANTS:
                spec_fast = json.loads(
                    (Path(audit_fast[vkey]["journal_dir"]) / f"spec-fno-{day_curr}.json").read_text(encoding="utf-8")
                )
                spec_wal = json.loads(
                    (Path(audit_wal[vkey]["journal_dir"]) / f"spec-fno-{day_curr}.json").read_text(encoding="utf-8")
                )
                self.assertEqual(spec_fast, spec_wal, f"spec-fno mismatch on {vkey}")

            # 3. Corrupt/truncated gzip shard in today's archive must abort fast mode loudly (never silently skip).
            bad_day = "2026-11-26"
            _write_synthetic_option_day(archive / f"date={bad_day}", bad_day, "2026-11-26")
            (archive / f"date={bad_day}" / "ws_ticks-corrupt.jsonl.gz").write_bytes(b"\x1f\x8b\x08\x00truncated")
            with self.assertRaises(subprocess.CalledProcessError):
                run_post_session_audit(
                    repo_root=fake_repo,
                    archive_root=archive,
                    trade_date=bad_day,
                    output_dir=out_fast,
                    engine_path=ENGINE,
                    policy_path=fake_repo / "config" / "policy.json",
                    prior_close_spot=25950.0,
                    trailing_rv_pct=9.5,
                    keep_wal=False,
                    full_wal=False,
                    max_workers=2,
                )
            self.assertFalse((out_fast / f"audit-{bad_day}.json").exists())

            # 4. Unclosed replay (open position after Stop) must fail closed in fast mode without publishing.
            unclosed_day = "2026-11-27"
            unclosed_dir = archive / f"date={unclosed_day}"
            unclosed_dir.mkdir(parents=True, exist_ok=True)
            t_u0 = ist_datetime_to_ns(datetime(2026, 11, 27, 9, 30, 0, tzinfo=IST))
            # High-IV 09:30 entry wave only (no afternoon ticks to fill 15:12 emergency flatten) -> stays unclosed.
            u_waves = [t_u0, t_u0 + NS_PER_SEC, t_u0 + 2 * NS_PER_SEC]
            u_reqs = []
            u_meta = []
            for wi, _ts in enumerate(u_waves):
                for idx_k in range(-10, 11):
                    k = 25500.0 + idx_k * 50.0
                    for rt in (OptionRight.CE, OptionRight.PE):
                        u_reqs.append(
                            {
                                "forward": 25500.0,
                                "strike": k,
                                "tte_years": 0.5 / 365.0,
                                "iv": 0.20,
                                "right": rt,
                                "rate": 0.065,
                            }
                        )
                        u_meta.append((wi, k, rt))
            u_greeks = {m: r for m, r in zip(u_meta, calc_black76_batch(u_reqs, engine_path=ENGINE))}
            u_ticks = []
            u_chains = []
            for wi, ts in enumerate(u_waves):
                u_ticks.append(
                    {
                        "event_type": "TickEvent",
                        "payload": {
                            "ts_event_ns": ts,
                            "instrument_id": "NSE:IDX:NIFTY50",
                            "ltp": 25500.0,
                            "bid": 0.0,
                            "ask": 0.0,
                            "bid_qty": 0,
                            "ask_qty": 0,
                            "volume": 0,
                            "oi": 0,
                        },
                    }
                )
                srows = []
                for idx_k in range(-10, 11):
                    k = 25500.0 + idx_k * 50.0
                    cg = u_greeks[(wi, k, OptionRight.CE)]
                    pg = u_greeks[(wi, k, OptionRight.PE)]
                    cid = f"NFO:OPT:NIFTY:{unclosed_day}:{int(k)}:CE"
                    pid = f"NFO:OPT:NIFTY:{unclosed_day}:{int(k)}:PE"
                    for iid, g in ((cid, cg), (pid, pg)):
                        ltp = round(max(2.0, float(g["price"])) * 20) / 20
                        half = max(0.15, round(ltp * 0.004 * 20) / 20)
                        u_ticks.append(
                            {
                                "event_type": "TickEvent",
                                "payload": {
                                    "ts_event_ns": ts,
                                    "instrument_id": iid,
                                    "ltp": ltp,
                                    "bid": round(max(0.05, ltp - half), 2),
                                    "ask": round(ltp + half, 2),
                                    "bid_qty": 650,
                                    "ask_qty": 650,
                                    "volume": 100000,
                                    "oi": 1500000,
                                    "iv": 20.0,
                                    "delta": round(float(g["delta"]), 4),
                                },
                            }
                        )
                    srows.append(
                        {
                            "strike": k,
                            "call_id": cid,
                            "put_id": pid,
                            "call_ltp": round(max(2.0, float(cg["price"])) * 20) / 20,
                            "put_ltp": round(max(2.0, float(pg["price"])) * 20) / 20,
                            "call_iv": 20.0,
                            "put_iv": 20.0,
                            "call_delta": round(float(cg["delta"]), 4),
                            "put_delta": round(float(pg["delta"]), 4),
                        }
                    )
                u_chains.append(
                    {
                        "event_type": "OptionChainSnapshotEvent",
                        "payload": {
                            "ts_event_ns": ts,
                            "underlying": "NIFTY",
                            "expiry": unclosed_day,
                            "spot_price": 25500.0,
                            "strikes": srows,
                        },
                    }
                )
            with gzip.open(unclosed_dir / "nifty_option_ticks.jsonl.gz", "wt", encoding="utf-8") as fh:
                for row in u_ticks:
                    fh.write(json.dumps(row) + "\n")
            with gzip.open(unclosed_dir / "nifty_option_chain.jsonl.gz", "wt", encoding="utf-8") as fh:
                for row in u_chains:
                    fh.write(json.dumps(row) + "\n")
            with self.assertRaises(RuntimeError) as ctx:
                run_post_session_audit(
                    repo_root=fake_repo,
                    archive_root=archive,
                    trade_date=unclosed_day,
                    output_dir=out_fast,
                    engine_path=ENGINE,
                    policy_path=fake_repo / "config" / "policy.json",
                    prior_close_spot=25500.0,
                    trailing_rv_pct=9.5,
                    india_vix_pct=20.0,
                    keep_wal=False,
                    full_wal=False,
                    max_workers=2,
                )
            self.assertIn("not closed", str(ctx.exception))
            self.assertFalse((out_fast / f"audit-{unclosed_day}.json").exists())

    def test_india_vix_ticks_parity_causal_seed_and_spot_tick_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_repo = root / "repo"
            archive = fake_repo / "data" / "archive"
            (fake_repo / "config").mkdir(parents=True, exist_ok=True)
            shutil.copy2(REPO_ROOT / "config" / "policy.json", fake_repo / "config" / "policy.json")

            # Day 1 (2026-11-24): write NIFTY spot + India VIX ticks in ws_ticks-*.jsonl.gz
            d1_dir = archive / "date=2026-11-24"
            d1_dir.mkdir(parents=True, exist_ok=True)
            t_d1_open = ist_datetime_to_ns(datetime(2026, 11, 24, 9, 20, 0, tzinfo=IST))
            t_d1_close = ist_datetime_to_ns(datetime(2026, 11, 24, 15, 29, 0, tzinfo=IST))
            d1_rows = [
                {
                    "event_type": "TickEvent",
                    "payload": {"ts_event_ns": t_d1_open, "instrument_id": "NSE:IDX:NIFTY50", "ltp": 25450.0, "bid": 0.0, "ask": 0.0},
                },
                {
                    "event_type": "TickEvent",
                    "payload": {"ts_event_ns": t_d1_close, "instrument_id": "NSE:IDX:NIFTY50", "ltp": 25500.0, "bid": 0.0, "ask": 0.0},
                },
                {
                    "event_type": "TickEvent",
                    "payload": {"ts_event_ns": t_d1_open, "instrument_id": "NSE:IDX:INDIAVIX", "ltp": 16.4, "bid": 0.0, "ask": 0.0},
                },
                {
                    "event_type": "TickEvent",
                    "payload": {"ts_event_ns": t_d1_close, "instrument_id": "NSE:IDX:INDIAVIX", "ltp": 15.85, "bid": 0.0, "ask": 0.0},
                },
            ]
            with gzip.open(d1_dir / "ws_ticks-d1.jsonl.gz", "wt", encoding="utf-8") as fh:
                for row in d1_rows:
                    fh.write(json.dumps(row) + "\n")

            # Day 2 (2026-11-25): 0-DTE session + live India VIX ticks at 15.6
            day2 = "2026-11-25"
            d2_dir = archive / f"date={day2}"
            _write_synthetic_option_day(d2_dir, day2, day2)
            t_d2_vix = ist_datetime_to_ns(datetime(2026, 11, 25, 9, 25, 0, tzinfo=IST))
            t_d2_vix_close = ist_datetime_to_ns(datetime(2026, 11, 25, 15, 29, 0, tzinfo=IST))
            vix_d2_rows = [
                {
                    "event_type": "TickEvent",
                    "payload": {"ts_event_ns": t_d2_vix, "instrument_id": "NSE:IDX:INDIAVIX", "ltp": 15.6, "bid": 0.0, "ask": 0.0},
                },
                {
                    "event_type": "TickEvent",
                    "payload": {"ts_event_ns": t_d2_vix_close, "instrument_id": "NSE:IDX:INDIAVIX", "ltp": 15.4, "bid": 0.0, "ask": 0.0},
                },
            ]
            with gzip.open(d2_dir / "ws_ticks-vix.jsonl.gz", "wt", encoding="utf-8") as fh:
                for row in vix_d2_rows:
                    fh.write(json.dumps(row) + "\n")

            out_fast = fake_repo / "out_fast"
            out_wal = fake_repo / "out_wal"
            audit_fast = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=day2,
                output_dir=out_fast,
                engine_path=ENGINE,
                policy_path=fake_repo / "config" / "policy.json",
                trailing_rv_pct=9.5,
                keep_wal=False,
                full_wal=False,
                max_workers=2,
            )
            audit_wal = run_post_session_audit(
                repo_root=fake_repo,
                archive_root=archive,
                trade_date=day2,
                output_dir=out_wal,
                engine_path=ENGINE,
                policy_path=fake_repo / "config" / "policy.json",
                trailing_rv_pct=9.5,
                keep_wal=False,
                full_wal=True,
                offline_batch_size=50,
                max_workers=2,
            )

            # Causal prior must strictly use Day 1 (15.85), never Day 2 (15.4/15.6)
            self.assertAlmostEqual(audit_fast["causal_priors"]["india_vix_pct"], 15.85, places=4)
            self.assertAlmostEqual(audit_wal["causal_priors"]["india_vix_pct"], 15.85, places=4)
            # india-vix-daily.json must be populated with both Day 1 and Day 2 closes
            vix_seed = json.loads((fake_repo / "data" / "research" / "india-vix-daily.json").read_text())
            self.assertAlmostEqual(vix_seed["closes"]["2026-11-24"], 15.85, places=4)
            self.assertAlmostEqual(vix_seed["closes"]["2026-11-25"], 15.4, places=4)
            # Fast vs WAL bit-exact parity including quote_coverage (VIX ticks must not inflate spot_ticks_loaded)
            for vkey, _tpl in WAL_VARIANTS:
                for field in (
                    "events_submitted",
                    "quote_coverage",
                    "orders_total",
                    "fills_total",
                    "net_pnl_inr",
                    "last_skip_reason",
                    "last_exit_reason",
                    "skip_reason_counts",
                    "risk_rejections",
                    "last_risk_rejection",
                ):
                    self.assertEqual(
                        audit_fast[vkey][field],
                        audit_wal[vkey][field],
                        f"India VIX parity mismatch on {vkey}.{field}",
                    )


if __name__ == "__main__":
    unittest.main()
