"""Unit & adversarial tests for fail-open, secret-safe proactive push alerts (`daytrader.ops.alerts`)."""
from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Any, Dict, List, Tuple
from unittest import mock

from daytrader.ops.alerts import (
    AlertConfig,
    _format_alert_text,
    emit_alert,
    emit_alert_async,
    load_alert_config,
    summarize_audit_for_alert,
    validate_telegram_credentials,
    validate_webhook_url,
)


class TestProactiveAlerts(unittest.TestCase):
    def test_unconfigured_returns_cleanly_without_network(self) -> None:
        called = False

        def fail_transport(*_args: Any) -> Tuple[int, str]:
            nonlocal called
            called = True
            return 200, "ok"

        cfg = load_alert_config(env={}, use_keychain=False)
        self.assertFalse(cfg.configured)
        self.assertEqual(cfg.config_errors, ())
        res = emit_alert(
            event="unit_test",
            title="Test",
            config=cfg,
            transport=fail_transport,
        )
        self.assertFalse(called)
        self.assertFalse(res["configured"])
        self.assertFalse(res["sent"])
        self.assertEqual(res["skipped_reason"], "unconfigured")

    def test_credential_and_webhook_ssrf_validation(self) -> None:
        # Telegram rejects control chars (including trailing CRLF), URL-encoding %, path traversal, etc.
        for bad_tok in ("123:abc/evil", "123:abc\r\n", "123:abc%2fevil", "123:../evil", "not-a-token"):
            self.assertEqual(validate_telegram_credentials(bad_tok, "999"), (None, None), msg=bad_tok)
        self.assertEqual(
            validate_telegram_credentials("12345:valid_token-XYZ", "-100123456"),
            ("12345:valid_token-XYZ", "-100123456"),
        )

        # Webhook strictly requires HTTPS and globally routable host (blocks CGNAT, 6to4, mapped, *.localhost, *.internal)
        for bad_url in (
            "http://hooks.example.com/abc",
            "file:///etc/passwd",
            "https://127.0.0.1/hook",
            "https://localhost/hook",
            "https://foo.localhost/hook",
            "https://svc.internal/hook",
            "https://169.254.169.254/latest/meta-data",
            "https://10.0.0.1/hook",
            "https://100.64.0.1/hook",
            "https://224.0.0.1/hook",
            "https://[ff02::1]/hook",
            "https://[64:ff9b::169.254.169.254]/hook",
            "https://[::ffff:169.254.169.254]/hook",
            "https://[2002:7f00:0001::]/hook",
            "https://metadata.google.internal/computeMetadata/v1/",
            "https://user:pass@hooks.example.com/abc",
            "https://hooks.example.com/abc\r\n",
            "https://hooks.example.com/abc\nX-Injected: 1",
        ):
            cleaned, err = validate_webhook_url(bad_url)
            self.assertIsNone(cleaned, msg=f"Should reject {bad_url}")
            self.assertIsNotNone(err)

        ok_url, ok_err = validate_webhook_url("https://hooks.example.com/services/T00/B00/XXX")
        self.assertEqual(ok_url, "https://hooks.example.com/services/T00/B00/XXX")
        self.assertIsNone(ok_err)

        # Invalid env vars record config_errors rather than silently reporting clean unconfigured
        bad_cfg = load_alert_config(env={"DAYTRADER_ALERT_WEBHOOK_URL": "http://insecure.example.com/h"}, use_keychain=False)
        self.assertFalse(bad_cfg.configured)
        self.assertIn("webhook_must_be_https", bad_cfg.config_errors)

    def test_telegram_and_webhook_delivery_secret_scrubbing_and_cooldown(self) -> None:
        sent_calls: List[Tuple[str, Dict[str, str], Dict[str, Any], float]] = []

        def mock_transport(url: str, headers: Dict[str, str], body: bytes, timeout: float) -> Tuple[int, str]:
            sent_calls.append((url, headers, json.loads(body.decode("utf-8")), timeout))
            return 200, '{"ok":true}'

        cfg = AlertConfig(
            telegram_bot_token="999999:SUPER_SECRET_BOT_TOK",
            telegram_chat_id="-100987654",
            webhook_url="https://hooks.example.com/secret_hook_path_xyz",
            timeout_sec=4.0,
        )
        with tempfile.TemporaryDirectory() as td:
            state_path = Path(td) / "alerts-state.json"
            res1 = emit_alert(
                event="live_paper_nrml_carry",
                title="Carried 4 NRML legs",
                body="v5-1dte-overnight verified",
                severity="INFO",
                details={
                    "net_pnl_inr": 2622.29,
                    "access_token": "MUST_BE_STRIPPED",
                    "api_key": "ALSO_STRIPPED",
                    "webhook_url": "STRIP_ME",
                    "nan_val": float("nan"),
                },
                dedupe_key="carry:2026-12-07",
                cooldown_sec=300.0,
                state_path=state_path,
                config=cfg,
                transport=mock_transport,
                now_epoch=1_796_200_000.0,
            )
            self.assertTrue(res1["sent"])
            self.assertTrue(res1["all_ok"])
            self.assertFalse(res1["suppressed"])
            self.assertEqual(len(sent_calls), 2)

            # Verify no parse_mode HTML/Markdown injection on Telegram and secrets stripped from payloads
            tg_url, _, tg_body, tg_timeout = sent_calls[0]
            self.assertIn("api.telegram.org/bot", tg_url)
            self.assertNotIn("parse_mode", tg_body)
            self.assertEqual(tg_timeout, 4.0)
            for _, _, body_obj, _ in sent_calls:
                raw_json = json.dumps(body_obj, allow_nan=False)
                self.assertNotIn("MUST_BE_STRIPPED", raw_json)
                self.assertNotIn("ALSO_STRIPPED", raw_json)
                self.assertNotIn("STRIP_ME", raw_json)
                self.assertIn("paper_only", raw_json)

            # Same dedupe_key within cooldown window is suppressed cleanly
            res2 = emit_alert(
                event="live_paper_nrml_carry",
                title="Duplicate",
                dedupe_key="carry:2026-12-07",
                cooldown_sec=300.0,
                state_path=state_path,
                config=cfg,
                transport=mock_transport,
                now_epoch=1_796_200_120.0,
            )
            self.assertTrue(res2["suppressed"])
            self.assertFalse(res2["sent"])
            self.assertEqual(len(sent_calls), 2)

            # Future timestamp corruption in alerts-state.json MUST NOT cause permanent lockout
            state_path.write_text(json.dumps({"carry:2026-12-07": 9_999_999_999.0}), encoding="utf-8")
            res3 = emit_alert(
                event="live_paper_nrml_carry",
                title="Clock skew recovery",
                dedupe_key="carry:2026-12-07",
                cooldown_sec=300.0,
                state_path=state_path,
                config=cfg,
                transport=mock_transport,
                now_epoch=1_796_200_200.0,
            )
            self.assertTrue(res3["sent"])
            self.assertEqual(len(sent_calls), 4)

    def test_fail_open_on_transport_error_never_leaks_secrets_and_does_not_burn_cooldown(self) -> None:
        fail_first = True

        def flaky_transport(url: str, _headers: Dict[str, str], _body: bytes, _timeout: float) -> Tuple[int, str]:
            nonlocal fail_first
            if fail_first:
                raise RuntimeError(f"Connection failed to {url}?secret_q=XYZ")
            return 200, "ok"

        cfg = AlertConfig(
            telegram_bot_token="888888:TOP_SECRET_TG_TOKEN",
            telegram_chat_id="1234567",
            webhook_url="https://hooks.example.com/services/T00/B00/TOP_SECRET_HOOK",
        )
        with tempfile.TemporaryDirectory() as td:
            state_path = Path(td) / "alerts-state.json"
            res_fail = emit_alert(
                event="recorder_halted",
                title="Halt test",
                body=12345,  # Non-string body must not raise
                severity="CRITICAL",
                dedupe_key="halt:1",
                cooldown_sec=300.0,
                state_path=state_path,
                config=cfg,
                transport=flaky_transport,
                now_epoch=float("nan"),  # Non-finite now_epoch must not raise
            )
            self.assertTrue(res_fail["configured"])
            self.assertFalse(res_fail["sent"])
            raw = json.dumps(res_fail, allow_nan=False)
            self.assertNotIn("TOP_SECRET_TG_TOKEN", raw)
            self.assertNotIn("TOP_SECRET_HOOK", raw)
            self.assertNotIn("secret_q=XYZ", raw)

            # Because the failed send did not burn cooldown, immediate retry succeeds!
            fail_first = False
            res_retry = emit_alert(
                event="recorder_halted",
                title="Halt retry",
                severity="CRITICAL",
                dedupe_key="halt:1",
                cooldown_sec=300.0,
                state_path=state_path,
                config=cfg,
                transport=flaky_transport,
                now_epoch=1_796_200_000.0,
            )
            self.assertTrue(res_retry["sent"])
            self.assertFalse(res_retry["suppressed"])

    def test_default_transport_blocks_http_empty_dns_rebind_and_3xx_redirects(self) -> None:
        # 1. Direct AlertConfig with plaintext HTTP is blocked inside _default_transport
        res_http = emit_alert(
            event="http_test",
            title="HTTP test",
            config=AlertConfig(webhook_url="http://hooks.example.com/hook"),
        )
        self.assertFalse(res_http["sent"])
        self.assertEqual(res_http["channels"]["webhook"]["error"], "https_required")

        # 2. Empty DNS resolution is blocked
        with mock.patch("daytrader.ops.alerts.socket.getaddrinfo", return_value=[]):
            res_empty = emit_alert(
                event="dns_empty",
                title="Empty DNS",
                config=AlertConfig(webhook_url="https://hooks.example.com/hook"),
            )
        self.assertFalse(res_empty["sent"])
        self.assertEqual(res_empty["channels"]["webhook"]["error"], "dns_empty_result")

        # 3. DNS rebind to cloud metadata IP is blocked before any socket connect
        fake_meta = [(2, 1, 6, "", ("169.254.169.254", 443))]
        with mock.patch("daytrader.ops.alerts.socket.getaddrinfo", return_value=fake_meta), \
             mock.patch("daytrader.ops.alerts._PinnedHTTPSConnection") as mock_conn:
            res_meta = emit_alert(
                event="ssrf_test",
                title="SSRF test",
                config=AlertConfig(webhook_url="https://rebind.example.com/hook"),
            )
            mock_conn.assert_not_called()
        self.assertFalse(res_meta["sent"])
        self.assertEqual(res_meta["channels"]["webhook"]["error"], "webhook_resolved_forbidden_ip")

        # 4. HTTP 302/307 redirect is blocked (never followed)
        fake_pub = [(2, 1, 6, "", ("93.184.216.34", 443))]
        fake_resp = mock.MagicMock()
        fake_resp.status = 302
        fake_resp.read.return_value = b""
        fake_conn_inst = mock.MagicMock()
        fake_conn_inst.getresponse.return_value = fake_resp
        with mock.patch("daytrader.ops.alerts.socket.getaddrinfo", return_value=fake_pub), \
             mock.patch("daytrader.ops.alerts._PinnedHTTPSConnection", return_value=fake_conn_inst):
            res_redir = emit_alert(
                event="redir_test",
                title="Redirect test",
                config=AlertConfig(webhook_url="https://hooks.example.com/hook"),
            )
        self.assertFalse(res_redir["sent"])
        self.assertEqual(res_redir["channels"]["webhook"]["error"], "redirect_blocked_302")
        fake_conn_inst.close.assert_called_once()

    def test_pinned_https_connection_fails_over_from_unreachable_ipv6_to_ipv4(self) -> None:
        from daytrader.ops.alerts import _PinnedHTTPSConnection
        import errno

        attempted: List[Tuple[str, int]] = []
        fake_raw_sock = mock.MagicMock()
        fake_tls_sock = mock.MagicMock()
        fake_ctx = mock.MagicMock()
        fake_ctx.wrap_socket.return_value = fake_tls_sock

        def fake_create_conn(addr: Tuple[str, int], timeout: float = 5.0):
            del timeout
            attempted.append(addr)
            if ":" in addr[0]:
                raise OSError(errno.ENETUNREACH, "Network is unreachable")
            return fake_raw_sock

        conn = _PinnedHTTPSConnection(
            server_hostname="api.telegram.org",
            resolved_ips=("2001:67c:4e8:f004::9", "149.154.167.220"),
            port=443,
            timeout=5.0,
            context=fake_ctx,
        )
        with mock.patch("daytrader.ops.alerts.socket.create_connection", side_effect=fake_create_conn):
            conn.connect()
        self.assertEqual(
            attempted,
            [("2001:67c:4e8:f004::9", 443), ("149.154.167.220", 443)],
        )
        self.assertIs(conn.sock, fake_tls_sock)
        fake_ctx.wrap_socket.assert_called_once_with(fake_raw_sock, server_hostname="api.telegram.org")

    def test_emit_alert_async_delivers_in_background_without_blocking(self) -> None:
        done = threading.Event()
        seen: List[str] = []

        def bg_transport(url: str, _headers: Dict[str, str], _body: bytes, _timeout: float) -> Tuple[int, str]:
            seen.append(url)
            done.set()
            return 200, "ok"

        cfg = AlertConfig(webhook_url="https://hooks.example.com/async_test")
        ok = emit_alert_async(
            event="async_test",
            title="Async test",
            config=cfg,
            transport=bg_transport,
        )
        self.assertTrue(ok)
        self.assertTrue(done.wait(timeout=3.0))
        self.assertEqual(seen, ["https://hooks.example.com/async_test"])

    def test_summarize_audit_for_alert_extracts_v5_and_v2_safely(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "audit-2026-12-01.json"
            p.write_text(
                json.dumps(
                    {
                        "durable_paper_replay_v5_1dte_overnight": {
                            "fills_total": 8,
                            "gross_pnl_inr": 2800.0,
                            "slippage_drag_already_in_gross_inr": 45.0,
                            "fees_2026_inr": 177.71,
                            "net_pnl_inr": 2622.29,
                            "flat": True,
                            "reconcile_clean": True,
                        },
                        "durable_paper_replay_v5_sensex_1dte_overnight": {
                            "fills_total": 4,
                            "net_pnl_inr": -510.5,
                            "flat": False,
                            "reconcile_clean": True,
                        },
                        "durable_paper_replay_v2_0dte": {
                            "fills_total": 8,
                            "net_pnl_inr": 852.89,
                            "flat": True,
                            "reconcile_clean": True,
                        },
                        "audit_warnings": [
                            "UNFLAT_REPLAY:fno-vrp-v5-sensex-1dte-overnight-2026-12-01:open_positions=1:flat=false:journal_closed=false\nEXTRA"
                        ],
                    }
                ),
                encoding="utf-8",
            )
            summary = summarize_audit_for_alert(p)
            self.assertEqual(summary["v5_fills"], 8)
            self.assertAlmostEqual(summary["v5_net_inr"], 2622.29)
            self.assertAlmostEqual(summary["v5_gross_inr"], 2800.0)
            self.assertAlmostEqual(summary["v5_slippage_inr"], 45.0)
            self.assertAlmostEqual(summary["v5_fees_inr"], 177.71)
            self.assertEqual(summary["v5_clean_flat"], "True/True")
            self.assertEqual(summary["v5_sensex_fills"], 4)
            self.assertAlmostEqual(summary["v5_sensex_net_inr"], -510.5)
            self.assertEqual(summary["v5_sensex_clean_flat"], "True/False")
            self.assertEqual(summary["v2_fills"], 8)
            self.assertAlmostEqual(summary["v2_net_inr"], 852.89)
            self.assertEqual(len(summary["audit_warnings"]), 1)
            self.assertNotIn("\n", summary["audit_warnings"][0])

    def test_readable_post_close_warning_and_pnl_formatting(self) -> None:
        text = _format_alert_text(
            severity="CRITICAL",
            event="post_close_warnings",
            title="Post-close warnings (2026-12-08)",
            body="Backup verified on Google Drive (1 old day cleaned up).",
            ts_ist="2026-12-08 22:24:33 IST",
            host="daytrader-recorder",
            details={
                "audit_warnings": [
                    "UNFLAT_REPLAY:fno-vrp-v5-1dte-overnight-2026-12-07-to-2026-12-08:open_positions=1:flat=false:journal_closed=false"
                ],
                "disk_used_pct": 36,
                "v5_fills": 7,
                "v5_gross_inr": -2050.0,
                "v5_slippage_inr": 45.0,
                "v5_fees_inr": 190.51,
                "v5_net_inr": -2240.51,
                "v5_clean_flat": "True/False",
                "v2_fills": 8,
                "v2_net_inr": -1261.41,
                "v2_clean_flat": "True/True",
                "gcp_trial_status": "expires in 78d",
                "gcp_trial_days_left": 78,
                "gcp_trial_expiry": "2026-04-01",
                "gcp_credits_inr": "Rs 24,000 trial + Rs 8,000 dev",
                "gcp_guard_level": "OK",
            },
        )
        # Clean human hierarchy & zero raw key=value walls
        self.assertIn("🔴 Daytrader · Post-close warnings (08 Dec 2026)", text)
        self.assertIn("Overnight VRP (NIFTY) replay did not close flat (1 open leg, journal still open)", text)
        self.assertIn("Overnight VRP (NIFTY): -₹2,240.51 · 7 fills · Not flat ⚠️", text)
        self.assertIn("Gross -₹2,050.00 (slip ₹45.00) · Fees ₹190.51", text)
        self.assertIn("Intraday VRP (NIFTY): -₹1,261.41 · 8 fills · Clean & flat", text)
        self.assertIn("VM Disk: 36% used", text)
        self.assertIn("GCP Credits: ₹24,000 trial (expires in 78d, 01 Apr 2026) + ₹8,000 dev", text)
        self.assertNotIn("Details:", text)
        self.assertNotIn("UNFLAT_REPLAY:", text)
        self.assertIn("Paper only (paper_only) · Mumbai VM · 08 Dec, 10:24 PM IST", text)

        # When GCP trial is approaching expiry, warning details render cleanly
        text_warn = _format_alert_text(
            severity="WARNING",
            event="cloud_trial_expiry",
            title="GCP Welcome Trial expires in 5d",
            body="Plan post-trial VM downsize soon.",
            ts_ist="2026-03-27 15:40:00 IST",
            host="daytrader-recorder",
            details={
                "gcp_trial_status": "expires in 5d",
                "gcp_trial_expiry": "2026-04-01",
                "gcp_credits_inr": "Rs 12,000 trial + Rs 8,000 dev",
                "gcp_guard_level": "WARNING",
            },
        )
        self.assertIn("GCP Credits: ₹12,000 trial (expires in 5d, 01 Apr 2026) + ₹8,000 dev", text_warn)

    def test_readable_live_paper_pnl_and_keychain_disable_env(self) -> None:
        text = _format_alert_text(
            severity="INFO",
            event="live_paper_closed_flat",
            title="Position closed — Overnight VRP (NIFTY)",
            body="Closed flat on 2026-12-09.",
            ts_ist="2026-12-09 15:12:05 IST",
            host="dev-macbook.local",
            details={
                "session_id": "fno-vrp-v5-1dte-overnight-2026-12-08-to-2026-12-09",
                "last_exit_reason": "TIME_EXIT",
                "gross_pnl_inr": 2800.0,
                "slippage_drag_already_in_gross_inr": 45.0,
                "fees_2026_inr": 177.71,
                "net_pnl_inr": 2622.29,
                "fills_total": 8,
                "flat": True,
                "reconcile_clean": True,
                "ignored_none": None,
                "bad_date": "2026-02-30",
            },
        )
        self.assertIn("🟢 Daytrader · Position closed — Overnight VRP (NIFTY)", text)
        self.assertIn("Closed flat on 09 Dec 2026.", text)
        self.assertIn("• Net P&L: +₹2,622.29", text)
        self.assertIn("• Gross P&L: +₹2,800.00 (incl. ₹45.00 slippage)", text)
        self.assertIn("• Fees (2026): ₹177.71", text)
        self.assertIn("• Book: 8 fills · Clean & flat", text)
        self.assertIn("• Exit reason: Scheduled time exit", text)
        self.assertNotIn("session_id", text)
        self.assertNotIn("ignored_none", text)
        self.assertIn("2026-02-30", text)  # Invalid calendar date passes safely without crashing
        self.assertIn("dev macbook · 09 Dec, 3:12 PM IST", text)

        # DAYTRADER_ALERTS_NO_KEYCHAIN=1 skips macOS Keychain lookup even when use_keychain=True
        with mock.patch("daytrader.ops.alerts._read_keychain_secret") as mock_kc:
            cfg = load_alert_config(
                env={"DAYTRADER_ALERTS_NO_KEYCHAIN": "1"},
                use_keychain=True,
            )
            mock_kc.assert_not_called()
            self.assertFalse(cfg.configured)

    def test_formatter_adversarial_edge_cases_truncation_overflow_and_warnings(self) -> None:
        from daytrader.ops.alerts import MAX_MESSAGE_CHARS, friendly_strategy_name

        # 1. Truncation ALWAYS preserves the Paper only (paper_only) footer
        huge_body = "X" * (MAX_MESSAGE_CHARS + 500)
        trunc_text = _format_alert_text(
            severity="WARNING",
            event="huge_body",
            title="Long message",
            body=huge_body,
            ts_ist="2026-12-09 10:00:00 IST",
            host="daytrader-recorder",
            details={},
        )
        self.assertLessEqual(len(trunc_text), MAX_MESSAGE_CHARS)
        self.assertIn("...[truncated]", trunc_text)
        self.assertIn("Paper only (paper_only) · Mumbai VM · 09 Dec, 10:00 AM IST", trunc_text)

        # 2. Huge ints (10**400), bool-as-int, None/non-string args, and non-dict details never crash
        self.assertEqual(friendly_strategy_name(None), "")
        safe_text = _format_alert_text(
            severity=None,
            event=None,
            title=None,
            body=None,
            ts_ist=None,
            host="---.local",
            details={
                "net_pnl_inr": 10**400,
                "disk_used_pct": 10**400,
                "v5_fills": True,
                "v5_net_inr": 10**400,
                "v5_slippage_inr": 25.0,
                "v2_fills": 0.0,
                "v2_net_inr": 0.0,
                "v2_fees_inr": 12.5,
                "v2_clean_flat": "True/True",
                "audit_warnings": [None, "", "  "],
                "gcp_trial_days_left": 10,
                "gcp_guard_level": "OK",
                123: "non-string-key",
            },
        )
        self.assertIn("Paper only (paper_only) · ---.local", safe_text)
        self.assertIn("Slip ₹25.00", safe_text)  # Slippage without gross is NOT dropped
        self.assertIn("Fees ₹12.50", safe_text)  # Non-zero fees with 0 fills is NOT dropped
        self.assertIn("GCP Trial: expires in 10d", safe_text)  # Days-left fallback works
        self.assertNotIn("warning found", safe_text)  # Empty/None warnings do not render header

        # 3. Multiple UNFLAT_REPLAY tokens + surrounding text + hyphenated filenames preserved intact
        multi_warn = _format_alert_text(
            severity="CRITICAL",
            event="post_close_warnings",
            title="Check audit-2026-12-08.json (2026-12-08)",
            body="File audit-2026-12-08.json flagged on 2026-12-08.",
            ts_ist="2026-12-08 16:00:00 IST",
            host="daytrader-recorder",
            details={
                "audit_warnings": [
                    "UNFLAT_REPLAY:fno-vrp-v5-1dte-overnight-2026-12-08:open_positions=-1:flat=false:journal_closed=false; "
                    "UNFLAT_REPLAY:fno-vrp-v5-sensex-1dte-overnight-2026-12-08:open_positions=2:flat=false:journal_closed=true EXTRA"
                ],
            },
        )
        self.assertIn("audit-2026-12-08.json (08 Dec 2026)", multi_warn)
        self.assertIn("File audit-2026-12-08.json flagged on 08 Dec 2026.", multi_warn)
        self.assertIn("Overnight VRP (NIFTY) replay did not close flat (-1 open leg, journal still open)", multi_warn)
        self.assertIn("Overnight VRP (SENSEX) replay did not close flat (2 open legs)", multi_warn)
        self.assertIn("EXTRA", multi_warn)

        # 4. summarize_audit_for_alert filters None/blank before slicing and reports overflow count
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "audit-many.json"
            p.write_text(
                json.dumps(
                    {
                        "audit_warnings": [None, "", "  ", "W1", "W2", "W3", "W4", "W5", "W6", "W7"],
                    }
                ),
                encoding="utf-8",
            )
            summary = summarize_audit_for_alert(p)
            self.assertEqual(summary["audit_warnings"], ["W1", "W2", "W3", "W4", "W5", "+2 more warnings"])
            many_text = _format_alert_text(
                severity="CRITICAL",
                event="post_close_warnings",
                title="Many warnings",
                body="",
                ts_ist="2026-12-09 16:00:00 IST",
                host="daytrader-recorder",
                details=summary,
            )
            self.assertIn("⚠️ 7 warnings found:", many_text)


if __name__ == "__main__":
    unittest.main()
