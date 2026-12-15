"""Regression tests for the 5-agent adversarial re-audit fixes."""
from __future__ import annotations

import gzip
import http.client
import json
import os
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest import mock

try:
    from fastapi.testclient import TestClient
    from daytrader.cockpit.app import create_app

    HAS_FASTAPI = True
except ImportError:  # pragma: no cover - optional headless VM environment
    TestClient = None  # type: ignore[assignment]
    create_app = None  # type: ignore[assignment]
    HAS_FASTAPI = False

from daytrader.core.clock import parse_ist_iso_to_ns
from daytrader.data.adapters.upstox_v3 import UpstoxV3Client
from daytrader.data.config import load_policy
from daytrader.domain.costs import default_policy_fee_profile
from daytrader.engine_cli import inr_to_scaled
from daytrader.execution.kotak_neo import (
    KotakAuthError,
    KotakCredentials,
    KotakNeoClient,
    compute_kotak_position_net_qty,
)
from daytrader.research.archive_scan_cache import load_or_scan_archive_day
from daytrader.research.fno_calibration import calibrate_option_archive
from daytrader.research.forward_paper import load_causal_nifty_priors
from daytrader.research.friction import audit_archive
from daytrader.research.post_session_audit import _resolve_latest_option_day
from daytrader.research.pre_market_regime import (
    evaluate_pre_market_regime,
    load_pre_market_regime,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


class TestReauditHardening(unittest.TestCase):
    def test_inr_to_scaled_matches_rust_half_away_from_zero_and_missing_policy_raises(self) -> None:
        # 1.03125 * 10000 = 10312.5 -> Rust FixedPrice::from_inr rounds to 10313 (not banker's 10312)
        self.assertEqual(inr_to_scaled(1.03125), 10313)
        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(FileNotFoundError):
                default_policy_fee_profile(Path(td) / "nonexistent-policy.json")

    def test_load_policy_fails_closed_on_missing_flag_or_non_paper_mode(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p1 = Path(td) / "missing_flag.json"
            p1.write_text(json.dumps({"mode": "paper_only"}), encoding="utf-8")
            with self.assertRaises(RuntimeError):
                load_policy(p1)

            p2 = Path(td) / "bad_mode.json"
            p2.write_text(
                json.dumps({"mode": "live", "live_execution_enabled": False}),
                encoding="utf-8",
            )
            with self.assertRaises(RuntimeError):
                load_policy(p2)

    def test_kotak_rejects_control_chars_without_echoing_secret_and_zero_net_qty(self) -> None:
        secret = "SUPER_SECRET_TOKEN_XYZ\r\nInjected: 1"
        with self.assertRaises(KotakAuthError) as ctx:
            KotakCredentials.load(
                env={
                    "KOTAK_API_TOKEN": secret,
                    "KOTAK_TOTP_SECRET": "JBSWY3DPEHPK3PXP",
                    "KOTAK_UCC": "UCC123",
                    "KOTAK_MOBILE": "+919999999999",
                    "KOTAK_MPIN": "123456",
                },
                keychain_lookup=lambda _s, _a: None,
            )
        self.assertNotIn("SUPER_SECRET_TOKEN_XYZ", str(ctx.exception))

        # Server-returned view_token containing CR/LF must also fail cleanly without echoing token
        creds = KotakCredentials(
            api_token="clean-api-token",
            totp_secret="JBSWY3DPEHPK3PXP",
            ucc="UCC123",
            mobile="+919999999999",
            mpin="123456",
        )

        def fake_transport(method, url, headers, body, timeout):
            return 200, json.dumps(
                {"data": {"token": "LEAK_VIEW_TOKEN\r\nX: 1", "sid": "clean-sid"}}
            )

        client = KotakNeoClient(credentials=creds, transport=fake_transport)
        with self.assertRaises(KotakAuthError) as ctx2:
            client.login(totp_code="123456")
        self.assertNotIn("LEAK_VIEW_TOKEN", str(ctx2.exception))

        # netQty == 0 must NOT fall through to qty
        self.assertEqual(compute_kotak_position_net_qty({"netQty": 0, "qty": 65}), 0)
        self.assertEqual(compute_kotak_position_net_qty({"netQty": "0", "qty": "65"}), 0)

    def test_upstox_get_json_wraps_body_and_json_errors(self) -> None:
        client = UpstoxV3Client(access_token="clean-upstox-token")
        with mock.patch(
            "daytrader.data.adapters.upstox_v3._NO_REDIRECT_OPENER.open",
            side_effect=http.client.IncompleteRead(b"partial-secret-body"),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                client._get_json("/v2/market/status/NSE")
            self.assertNotIn("partial-secret-body", str(ctx.exception))

        class _BadJsonResp:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self):
                return b"not-json-signed-url-secret"

        with mock.patch(
            "daytrader.data.adapters.upstox_v3._NO_REDIRECT_OPENER.open",
            return_value=_BadJsonResp(),
        ):
            with self.assertRaises(RuntimeError) as ctx2:
                client._get_json("/v2/market/status/NSE")
            self.assertNotIn("signed-url-secret", str(ctx2.exception))

    def test_multi_root_prior_close_preserves_timestamp_precedence(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root1 = Path(td) / "archive1"
            root2 = Path(td) / "archive2"
            d2 = root2 / "date=2026-11-30"
            d2.mkdir(parents=True)
            ts_1400 = parse_ist_iso_to_ns("2026-11-30T14:00:00+05:30")
            ts_1529 = parse_ist_iso_to_ns("2026-11-30T15:29:59+05:30")
            bar_row = {
                "event_type": "BarEvent",
                "payload": {
                    "instrument_id": "NSE:IDX:NIFTY50",
                    "ts_close_ns": ts_1400,
                    "close": 25400.0,
                },
            }
            with gzip.open(d2 / "bars_1m.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write(json.dumps(bar_row) + "\n")

            # Fast mode forwards exact (ts_ns, close) from root1's later 15:29:59 tick
            priors = load_causal_nifty_priors(
                [root1, root2],
                "2026-12-01",
                known_closes={"2026-11-30": (ts_1529, 25600.0)},
            )
            self.assertEqual(priors["prior_close_spot"], 25600.0)

    def test_pre_market_regime_fail_closed_on_corrupt_calendar_bad_date_and_contradictory_file(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "config").mkdir(parents=True)
            (root / "config" / "macro_events_calendar.json").write_text(
                '{"2026-12-02": [', encoding="utf-8"
            )
            res = evaluate_pre_market_regime("2026-12-02", root, write_output=False)
            self.assertEqual(res["regime"], "EVENT_RISK_BLOCKED")
            self.assertEqual(res["risk_multiplier"], 0.0)
            self.assertFalse(res["vrp_short_vol_allowed"])

            # Non-ISO / path-traversal dates must be rejected
            with self.assertRaises(ValueError):
                evaluate_pre_market_regime("2026-12-4", root, write_output=False)
            with self.assertRaises(ValueError):
                evaluate_pre_market_regime("../2026-12-04", root, write_output=False)

            # Remove corrupt calendar; write contradictory saved NORMAL file with VIX=28 & high reason
            (root / "config" / "macro_events_calendar.json").unlink()
            rt = root / "data" / "runtime"
            rt.mkdir(parents=True)
            (rt / "pre_market_regime_2026-12-02.json").write_text(
                json.dumps(
                    {
                        "kind": "pre_market_regime",
                        "trade_date": "2026-12-02",
                        "regime": "NORMAL",
                        "risk_multiplier": 1.0,
                        "vrp_short_vol_allowed": True,
                        "inputs": {"india_vix_pct": 28.0},
                        "reasons": [{"tag": "HIGH_INDIA_VIX", "impact": "high"}],
                    }
                ),
                encoding="utf-8",
            )
            loaded = load_pre_market_regime(root, "2026-12-02")
            self.assertEqual(loaded["regime"], "EVENT_RISK_BLOCKED")
            self.assertEqual(loaded["risk_multiplier"], 0.0)
            self.assertFalse(loaded["vrp_short_vol_allowed"])

    def test_non_iso_date_dirs_ignored_and_failed_shards_not_cached(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            arch = Path(td) / "archive"
            bad = arch / "date=scratch"
            bad.mkdir(parents=True)
            with gzip.open(bad / "option_chain.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write("{}\n")
            with gzip.open(bad / "ws_ticks-01.jsonl.gz", "wt", encoding="utf-8") as fh:
                fh.write("corrupt\n")

            self.assertIsNone(_resolve_latest_option_day(arch))
            cal = calibrate_option_archive(arch, asof="2026-12-01")
            self.assertEqual(cal["coverage"]["valid_option_ticks"], 0)
            fric = audit_archive(arch, "2026-12-01")
            self.assertEqual(fric["unreadable_or_mispartitioned_shards"], [])

            # Failed shard scan must never be written to cache
            good_day = arch / "date=2026-11-30"
            good_day.mkdir(parents=True)
            (good_day / "ws_ticks-01.jsonl.gz").write_bytes(b"placeholder")
            cache_dir = Path(td) / "cache"
            fake_failed_scan = {"day": "2026-11-30", "failed_shards": ["date=2026-11-30/ws_ticks-01.jsonl.gz"]}
            with mock.patch(
                "daytrader.research.archive_scan_cache.run_rust_scan_archive_day",
                return_value=fake_failed_scan,
            ):
                out = load_or_scan_archive_day(
                    good_day,
                    "2026-11-30",
                    Path("/bin/true"),
                    cache_dir=cache_dir,
                    engine_sha256="abc123",
                )
            self.assertEqual(out["failed_shards"], fake_failed_scan["failed_shards"])
            self.assertFalse(any(cache_dir.glob("*.json")) if cache_dir.exists() else False)

    @unittest.skipUnless(HAS_FASTAPI, "fastapi optional dependency not installed")
    def test_cockpit_headers_and_emergency_stop_error_handling(self) -> None:
        app = create_app(REPO_ROOT)
        client = TestClient(app)
        resp = client.get("/")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.headers.get("x-frame-options"), "DENY")
        self.assertIn("frame-ancestors 'none'", resp.headers.get("content-security-policy", ""))
        self.assertIn("!resp.ok || res.halted !== true", resp.text)
        self.assertIn("Clear local Emergency Halt", resp.text)

    def test_ops_scripts_syntax_and_archive_gdrive_symlink_rejection_and_replaced_evacuation(
        self,
    ) -> None:
        for script_name in ("archive-gdrive.sh", "vm-post-close.sh", "sync-cloud-archive.sh"):
            proc = subprocess.run(
                ["bash", "-n", str(REPO_ROOT / "scripts" / script_name)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"{script_name} failed bash -n: {proc.stderr}")

        # Verify archive-gdrive.sh push --force evacuates prior generation into .replaced/
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            local_arch = base / "local_archive"
            gdrive = base / "gdrive"
            day_dir = local_arch / "date=2026-11-30"
            day_dir.mkdir(parents=True)
            gdrive.mkdir(parents=True)
            (day_dir / "ws_ticks-01.jsonl.gz").write_bytes(gzip.compress(b'{"k":1}\n'))

            env = os.environ.copy()
            env["LOCAL_ARCHIVE_DIR"] = str(local_arch)
            env["GDRIVE_ARCHIVE_DIR"] = str(gdrive)
            env["ARCHIVE_GDRIVE_SKIP_RECORDER_CHECK"] = "1"
            p1 = subprocess.run(
                [str(REPO_ROOT / "scripts" / "archive-gdrive.sh"), "push", "2026-11-30"],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(p1.returncode, 0, p1.stderr + p1.stdout)

            # Mutate local shard and force-push -> prior generation must be evacuated into .replaced/
            (day_dir / "ws_ticks-02.jsonl.gz").write_bytes(gzip.compress(b'{"k":2}\n'))
            p2 = subprocess.run(
                [
                    str(REPO_ROOT / "scripts" / "archive-gdrive.sh"),
                    "push",
                    "2026-11-30",
                    "--force",
                ],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(p2.returncode, 0, p2.stderr + p2.stdout)
            replaced_dirs = list((gdrive / ".replaced").glob("push-2026-11-30-*"))
            self.assertEqual(len(replaced_dirs), 1)
            self.assertTrue((replaced_dirs[0] / "date=2026-11-30.tar").is_file())
            self.assertTrue((replaced_dirs[0] / "date=2026-11-30.tar.sha256").is_file())
            self.assertTrue((replaced_dirs[0] / "date=2026-11-30.manifest.sha256").is_file())

            # Verify archive-gdrive.sh pull rejects tar containing symlink member
            bad_tar = gdrive / "date=2026-11-29.tar"
            with tarfile.open(bad_tar, "w") as tf:
                ti = tarfile.TarInfo("date=2026-11-29/evil")
                ti.type = tarfile.SYMTYPE
                ti.linkname = "/etc/passwd"
                tf.addfile(ti)
            import hashlib

            sha = hashlib.sha256(bad_tar.read_bytes()).hexdigest()
            (gdrive / "date=2026-11-29.tar.sha256").write_text(
                f"{sha}  date=2026-11-29.tar\n", encoding="utf-8"
            )
            p3 = subprocess.run(
                [str(REPO_ROOT / "scripts" / "archive-gdrive.sh"), "pull", "2026-11-29"],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertNotEqual(p3.returncode, 0)
            self.assertIn("unsafe_tar_member_type", p3.stderr)


if __name__ == "__main__":
    unittest.main()
