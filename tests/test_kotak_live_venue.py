"""Offline unit, regression, & Rust-parity tests for paper-gated KotakNeoLiveVenue and BrokerAckJournal."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
import urllib.parse
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.data.config import load_policy
from daytrader.domain.instruments import (
    Exchange,
    InstrumentRegistry,
    OptionRight,
    ProductType,
    make_equity_mis,
    make_index_option,
)
from daytrader.engine_cli import resolve_engine_cli
from daytrader.execution.broker_wal import (
    BROKER_WAL_APPLICATION_ID,
    BrokerAckJournal,
    BrokerWalError,
    BrokerWalSpec,
)
from daytrader.execution.kotak_live_venue import (
    LIVE_ARM_ENV_VAR,
    KotakLiveOrderRequest,
    KotakNeoLiveVenue,
    LiveArmingConfig,
    LiveExecutionBlockedError,
    _map_kotak_order_status,
)
from daytrader.execution.kotak_neo import (
    KotakAuthError,
    KotakCredentials,
    KotakNeoClient,
    KotakSafetyError,
    KotakTransportError,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
POLICY_PATH = REPO_ROOT / "config" / "policy.json"


def _ist_ns(y: int, m: int, d: int, hh: int, mm: int, ss: int) -> int:
    return ist_datetime_to_ns(datetime(y, m, d, hh, mm, ss, tzinfo=IST))


def _dummy_creds() -> KotakCredentials:
    return KotakCredentials(
        api_token="TEST_API_TOKEN_DO_NOT_USE",
        totp_secret="GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ",
        ucc="TESTUCC1",
        mobile="+919999999999",
        mpin="123456",
    )


def _policy_sha() -> str:
    return hashlib.sha256(POLICY_PATH.read_bytes()).hexdigest()


def _live_policy() -> Dict[str, Any]:
    with POLICY_PATH.open("r", encoding="utf-8") as fh:
        p = json.load(fh)
    p["mode"] = "live"
    p["live_execution_enabled"] = True
    return p


def _valid_arming() -> Tuple[LiveArmingConfig, Dict[str, str]]:
    tok = "LIVE_ARM_TOKEN_TEST_0123456789"
    return (
        LiveArmingConfig(
            live_armed=True,
            owner_explicit_approval=True,
            sebi_static_ip_verified=True,
            completed_soak_cycles=4,
            arm_token=tok,
        ),
        {LIVE_ARM_ENV_VAR: tok},
    )


def _condor_registry() -> InstrumentRegistry:
    reg = InstrumentRegistry()
    specs = [
        ("2026-12-08", 25150.0, OptionRight.PE, "NIFTY26D0825150PE", "42701"),
        ("2026-12-08", 25400.0, OptionRight.PE, "NIFTY26D0825400PE", "42702"),
        ("2026-12-08", 25900.0, OptionRight.CE, "NIFTY26D0825900CE", "42703"),
        ("2026-12-08", 26150.0, OptionRight.CE, "NIFTY26D0826150CE", "42704"),
    ]
    for exp, strike, right, ksym, ktok in specs:
        reg.register(
            make_index_option(
                underlying="NIFTY",
                expiry=exp,
                strike=strike,
                right=right,
                lot_size=65,
                freeze_quantity=1755,
                tick_size=0.05,
                is_weekly=True,
                exchange=Exchange.NFO,
                kotak_symbol=ksym,
                kotak_segment="nse_fo",
                kotak_token=ktok,
            )
        )
    eq = make_equity_mis("ICICIBANK", isin="INE090A01021", is_asm_esm=False)
    from dataclasses import replace as dc_replace
    reg.register(
        dc_replace(
            eq,
            kotak_symbol="ICICIBANK-EQ",
            kotak_segment="nse_cm",
            kotak_token="4963",
        )
    )
    return reg


class _MockTransport:
    def __init__(self, handler) -> None:
        self.handler = handler
        self.calls: List[Tuple[str, str, Dict[str, str], Optional[bytes]]] = []

    def __call__(
        self,
        method: str,
        url: str,
        headers: Dict[str, str],
        body: Optional[bytes],
        timeout: int,
    ) -> Tuple[int, str]:
        del timeout
        self.calls.append((method, url, dict(headers), body))
        return self.handler(method, url, headers, body)


def _decode_jdata(body: Optional[bytes]) -> Dict[str, Any]:
    assert body is not None
    parsed = urllib.parse.parse_qs(body.decode("utf-8"))
    assert "jData" in parsed
    return json.loads(parsed["jData"][0])


class _FakeClock:
    def __init__(self, start_ns: int, mono: float = 1000.0) -> None:
        self.ns = start_ns
        self.mono = mono

    def now_ns(self) -> int:
        self.ns += 1_000_000
        return self.ns

    def mono_sec(self) -> float:
        return self.mono


class TestFourKeyInterlockAndDryRun(unittest.TestCase):
    def test_paper_policy_missing_runtime_root_and_truthy_nonbool_arming_block_live_mode(self) -> None:
        paper_pol = load_policy(POLICY_PATH)
        self.assertEqual(paper_pol["mode"], "paper_only")
        self.assertFalse(paper_pol["live_execution_enabled"])

        arm, env = _valid_arming()
        self.assertNotIn(arm.arm_token, repr(arm))

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "broker-live.sqlite"
            rt = Path(tmp) / "runtime"
            rt.mkdir()
            spec = BrokerWalSpec(
                session_id="kotak-live-test",
                venue="kotak_neo_api_v2",
                execution_mode="live",
                policy_sha256=_policy_sha(),
                trade_date="2026-12-07",
            )
            tr = _MockTransport(lambda *a: (500, "MUST_NEVER_CALL"))
            client = KotakNeoClient(credentials=_dummy_creds(), policy=paper_pol, transport=tr)
            with BrokerAckJournal(db, spec) as wal:
                # 1. Real paper_only policy blocks live mode even with full arming + runtime_root.
                with self.assertRaises(LiveExecutionBlockedError):
                    KotakNeoLiveVenue(
                        client=client,
                        registry=_condor_registry(),
                        wal=wal,
                        policy=paper_pol,
                        execution_mode="live",
                        arming=arm,
                        runtime_root=rt,
                        transport=tr,
                        env=env,
                    )

                # 2. Missing runtime_root fails closed in live mode (Audit Critical #4).
                live_pol = _live_policy()
                with self.assertRaises(LiveExecutionBlockedError):
                    KotakNeoLiveVenue(
                        client=client,
                        registry=_condor_registry(),
                        wal=wal,
                        policy=live_pol,
                        execution_mode="live",
                        arming=arm,
                        runtime_root=None,
                        transport=tr,
                        env=env,
                    )

                # 3. Missing/non-bool arming keys and missing index_fno hedge policy block live mode.
                bad_cases = [
                    (LiveArmingConfig(live_armed=False, owner_explicit_approval=True, sebi_static_ip_verified=True, completed_soak_cycles=4, arm_token=arm.arm_token), env),
                    (LiveArmingConfig(live_armed="false", owner_explicit_approval=True, sebi_static_ip_verified=True, completed_soak_cycles=4, arm_token=arm.arm_token), env),  # type: ignore[arg-type]
                    (LiveArmingConfig(live_armed=True, owner_explicit_approval=False, sebi_static_ip_verified=True, completed_soak_cycles=4, arm_token=arm.arm_token), env),
                    (LiveArmingConfig(live_armed=True, owner_explicit_approval=True, sebi_static_ip_verified=False, completed_soak_cycles=4, arm_token=arm.arm_token), env),
                    (LiveArmingConfig(live_armed=True, owner_explicit_approval=True, sebi_static_ip_verified=True, completed_soak_cycles=3, arm_token=arm.arm_token), env),
                    (LiveArmingConfig(live_armed=True, owner_explicit_approval=True, sebi_static_ip_verified=True, completed_soak_cycles=True, arm_token=arm.arm_token), env),  # type: ignore[arg-type]
                    (LiveArmingConfig(live_armed=True, owner_explicit_approval=True, sebi_static_ip_verified=True, completed_soak_cycles=4, arm_token="short"), {LIVE_ARM_ENV_VAR: "short"}),
                    (arm, {}),
                    (arm, {LIVE_ARM_ENV_VAR: "WRONG_TOKEN_0123456789"}),
                ]
                for bad_arm, bad_env in bad_cases:
                    with self.assertRaises(LiveExecutionBlockedError):
                        KotakNeoLiveVenue(
                            client=client,
                            registry=_condor_registry(),
                            wal=wal,
                            policy=live_pol,
                            execution_mode="live",
                            arming=bad_arm,
                            runtime_root=rt,
                            transport=tr,
                            env=bad_env,
                        )

                # Policy omitting books.index_fno must fail closed.
                no_books_pol = dict(live_pol)
                no_books_pol["books"] = {}
                with self.assertRaises(LiveExecutionBlockedError):
                    KotakNeoLiveVenue(
                        client=client,
                        registry=_condor_registry(),
                        wal=wal,
                        policy=no_books_pol,
                        execution_mode="live",
                        arming=arm,
                        runtime_root=rt,
                        transport=tr,
                        env=env,
                    )
            self.assertEqual(len(tr.calls), 0)

    def test_dry_run_journals_verifies_bit_exact_with_rust_cli_and_corrupt_cli_exits_cleanly(self) -> None:
        paper_pol = load_policy(POLICY_PATH)
        clk = _FakeClock(_ist_ns(2026, 12, 7, 15, 0, 5))
        tr = _MockTransport(lambda *a: (_ for _ in ()).throw(AssertionError("Zero network writes in dry_run")))
        client = KotakNeoClient(credentials=_dummy_creds(), policy=paper_pol, transport=tr)

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "broker-dry.sqlite"
            spec = BrokerWalSpec(
                session_id="kotak-dry-2026-12-07",
                venue="kotak_neo_api_v2",
                execution_mode="dry_run",
                policy_sha256=_policy_sha(),
                trade_date="2026-12-07",
            )
            with BrokerAckJournal(db, spec) as wal:
                # Concurrent writer must fail closed.
                with self.assertRaises(BrokerWalError):
                    BrokerAckJournal(db, spec)

                venue = KotakNeoLiveVenue(
                    client=client,
                    registry=_condor_registry(),
                    wal=wal,
                    policy=paper_pol,
                    execution_mode="dry_run",
                    transport=tr,
                    clock_ns_fn=clk.now_ns,
                    mono_sec_fn=clk.mono_sec,
                )
                self.assertFalse(venue.is_live_armed)

                # Equity MIS + SL_LIMIT order validates cleanly in dry_run.
                res_eq = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-EQ-SL-1",
                        instrument_id="NSE:EQ:ICICIBANK",
                        side="BUY",
                        qty=10,
                        order_type="SL_LIMIT",
                        limit_price_inr=1250.50,
                        trigger_price_inr=1250.00,
                        product=ProductType.MIS,
                    )
                )
                self.assertEqual(res_eq["status"], "DRY_RUN_BLOCKED")
                self.assertEqual(res_eq["wire_jdata"]["pc"], "MIS")
                self.assertEqual(res_eq["wire_jdata"]["pt"], "SL")
                self.assertEqual(res_eq["wire_jdata"]["tp"], "1250.00")

                # NIFTY NRML option order
                res = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-000001",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                        side="BUY",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=18.55,
                        product=ProductType.NRML,
                        basket_id="V5-2026-12-07",
                    )
                )
                self.assertEqual(res["status"], "DRY_RUN_BLOCKED")
                self.assertEqual(res["wire_jdata"]["ts"], "NIFTY26D0825150PE")
                self.assertEqual(res["wire_jdata"]["pc"], "NRML")
                self.assertEqual(res["wire_jdata"]["pt"], "L")
                self.assertEqual(len(tr.calls), 0)

                # Idempotent retry returns same state without adding rows; altered product rejects.
                dup = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-000001",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                        side="BUY",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=18.55,
                        product=ProductType.NRML,
                    )
                )
                self.assertTrue(dup["idempotent_duplicate"])
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.place_order(
                        KotakLiveOrderRequest(
                            client_order_id="ORD-000001",
                            instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                            side="BUY",
                            qty=65,
                            order_type="LIMIT",
                            limit_price_inr=18.55,
                            product=ProductType.MIS,
                        )
                    )
                wal.checkpoint_wal()

            py_summary = BrokerAckJournal.verify_existing(db)
            self.assertEqual(py_summary["last_seq"], 4)

            cli = resolve_engine_cli()
            proc = subprocess.run([str(cli), "broker-wal-verify", str(db)], capture_output=True, text=True, check=False)
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            rust_summary = json.loads(proc.stdout)
            self.assertEqual(rust_summary["spec_hash"], py_summary["spec_hash"])
            self.assertEqual(rust_summary["head_hash"], py_summary["head_hash"])
            self.assertEqual(rust_summary["last_seq"], 4)

            # Corrupt SQLite file must exit code 1 cleanly via Python CLI without traceback.
            corrupt = Path(tmp) / "not-a-db.sqlite"
            corrupt.write_bytes(b"corrupted garbage bytes")
            py_cli = subprocess.run(
                [sys.executable, "-m", "daytrader.cli", "broker-wal-verify", str(corrupt)],
                cwd=str(REPO_ROOT),
                env={"PYTHONPATH": str(REPO_ROOT / "src")},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(py_cli.returncode, 1)
            self.assertIn("ERROR:", py_cli.stderr)
            self.assertNotIn("Traceback", py_cli.stderr)

            # Tamper a committed row -> both Python and Rust must fail closed.
            conn = sqlite3.connect(str(db))
            self.assertEqual(conn.execute("PRAGMA application_id;").fetchone()[0], BROKER_WAL_APPLICATION_ID)
            conn.execute("UPDATE broker_events SET kind='PLACE_ACK' WHERE seq=4")
            conn.commit()
            conn.close()
            with self.assertRaises(BrokerWalError):
                BrokerAckJournal.verify_existing(db)
            proc_bad = subprocess.run([str(cli), "broker-wal-verify", str(db)], capture_output=True, text=True, check=False)
            self.assertNotEqual(proc_bad.returncode, 0)

    def test_kotak_status_mapper_keeps_pending_and_rejected_modify_cancel_non_terminal(self) -> None:
        for live_status in (
            "open",
            "cancel pending",
            "modify pending",
            "cancel rejected",
            "modify rejected",
            "not_executed",
            "trigger pending",
            "validation pending",
        ):
            self.assertEqual(_map_kotak_order_status(live_status, 0, 65), "OPEN", msg=live_status)
            self.assertEqual(_map_kotak_order_status(live_status, 30, 65), "PARTIALLY_FILLED", msg=live_status)
        self.assertEqual(_map_kotak_order_status("complete", 65, 65), "FILLED")
        self.assertEqual(_map_kotak_order_status("rejected", 0, 65), "REJECTED")
        self.assertEqual(_map_kotak_order_status("cancelled", 0, 65), "CANCELLED")


class TestSebiGuardsAndLiveWireRecovery(unittest.TestCase):
    def _build_armed_live_stack(
        self,
        tmp: str,
        handler,
        clk: _FakeClock,
        *,
        do_login: bool = True,
    ) -> Tuple[KotakNeoClient, BrokerAckJournal, KotakNeoLiveVenue, _MockTransport, Path]:
        live_pol = _live_policy()
        arm, env = _valid_arming()
        tr = _MockTransport(handler)
        client = KotakNeoClient(credentials=_dummy_creds(), policy=live_pol, transport=tr, time_fn=lambda: 59.0)
        if do_login:
            client.login()
        db = Path(tmp) / "broker-live.sqlite"
        runtime_root = Path(tmp) / "runtime"
        runtime_root.mkdir(parents=True, exist_ok=True)
        spec = BrokerWalSpec(
            session_id="kotak-live-2026-12-07",
            venue="kotak_neo_api_v2",
            execution_mode="live",
            policy_sha256=_policy_sha(),
            trade_date="2026-12-07",
        )
        wal = BrokerAckJournal(db, spec)
        venue = KotakNeoLiveVenue(
            client=client,
            registry=_condor_registry(),
            wal=wal,
            policy=live_pol,
            execution_mode="live",
            arming=arm,
            runtime_root=runtime_root,
            transport=tr,
            clock_ns_fn=clk.now_ns,
            mono_sec_fn=clk.mono_sec,
            env=env,
        )
        return client, wal, venue, tr, runtime_root

    def test_reduce_only_forged_short_modify_qty_pending_wing_exit_cutoff_and_halt(self) -> None:
        clk = _FakeClock(_ist_ns(2026, 12, 7, 15, 0, 5), mono=100.0)
        order_seq = {"n": 0}
        broker_orders: List[Dict[str, Any]] = []
        broker_trades: List[Dict[str, Any]] = []
        broker_positions: List[Dict[str, Any]] = []

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]):
            del method, headers
            if url.endswith("/login/1.0/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                return 200, json.dumps({"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}})
            if "/quick/order/rule/ms/place" in url:
                jd = _decode_jdata(body)
                order_seq["n"] += 1
                oid = f"261207000{order_seq['n']}"
                broker_orders.append({"nOrdNo": oid, "tag": jd["tag"], "ordSt": "open", "fldQty": "0", "qty": jd["qt"], "prc": jd["pr"]})
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "nOrdNo": oid})
            if "/quick/order/rule/ms/cancel" in url:
                jd = _decode_jdata(body)
                for row in broker_orders:
                    if row["nOrdNo"] == jd["on"]:
                        row["ordSt"] = "cancelled"
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "nOrdNo": jd["on"]})
            if "/quick/user/orders" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": broker_orders})
            if "/quick/user/trades" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": broker_trades})
            if "/quick/user/positions" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": broker_positions})
            raise AssertionError(f"Unexpected URL: {url}")

        with tempfile.TemporaryDirectory() as tmp:
            # Unauthenticated live place must fail BEFORE writing phantom PLACE_DISPATCHED to WAL!
            _c0, wal0, venue0, _t0, _r0 = self._build_armed_live_stack(tmp, handler, clk, do_login=False)
            try:
                with self.assertRaises(KotakAuthError):
                    venue0.place_order(
                        KotakLiveOrderRequest(
                            client_order_id="ORD-UNAUTH",
                            instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                            side="BUY",
                            qty=65,
                            order_type="LIMIT",
                            limit_price_inr=18.50,
                            product=ProductType.NRML,
                        )
                    )
                self.assertEqual(wal0.last_seq, 0)
            finally:
                wal0.close()

        with tempfile.TemporaryDirectory() as tmp:
            client, wal, venue, _tr, runtime_root = self._build_armed_live_stack(tmp, handler, clk)
            try:
                with self.assertRaises(KotakSafetyError):
                    client.place_order()

                # Pre-open (< 09:15) and stale trade_date must block new entries.
                clk.ns = _ist_ns(2026, 12, 7, 9, 14, 55)
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.place_order(
                        KotakLiveOrderRequest(
                            client_order_id="ORD-PREOPEN",
                            instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                            side="BUY",
                            qty=65,
                            order_type="LIMIT",
                            limit_price_inr=18.50,
                            product=ProductType.NRML,
                        )
                    )
                clk.ns = _ist_ns(2026, 12, 8, 9, 30, 0)
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.place_order(
                        KotakLiveOrderRequest(
                            client_order_id="ORD-WRONG-DATE",
                            instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                            side="BUY",
                            qty=65,
                            order_type="LIMIT",
                            limit_price_inr=18.50,
                            product=ProductType.NRML,
                        )
                    )
                clk.ns = _ist_ns(2026, 12, 7, 15, 0, 5)

                # Audit Critical #1: Forged reduce_only=True SELL on flat option MUST be blocked!
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.place_order(
                        KotakLiveOrderRequest(
                            client_order_id="ORD-FORGED-REDUCE",
                            instrument_id="NFO:OPT:NIFTY:2026-12-08:25400:PE",
                            side="SELL",
                            qty=65,
                            order_type="LIMIT",
                            limit_price_inr=72.00,
                            product=ProductType.NRML,
                            reduce_only=True,
                        )
                    )

                # Over-freeze qty blocked
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.place_order(
                        KotakLiveOrderRequest(
                            client_order_id="ORD-OVERFREEZE",
                            instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                            side="BUY",
                            qty=1820,
                            order_type="LIMIT",
                            limit_price_inr=18.50,
                            product=ProductType.NRML,
                        )
                    )

                # Buy & fill 65 PE wing.
                r_buy = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-BUY-PE",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                        side="BUY",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=18.50,
                        product=ProductType.NRML,
                    )
                )
                broker_orders[-1]["ordSt"] = "complete"
                broker_orders[-1]["fldQty"] = "65"
                broker_trades.append({"nOrdNo": r_buy["broker_order_id"], "flId": "FL-BUY-1", "fldQty": "65", "flPrc": "18.50"})
                broker_positions.append({"trdSym": "NIFTY26D0825150PE", "exSeg": "nse_fo", "prod": "NRML", "flBuyQty": "65", "flSellQty": "0"})
                self.assertTrue(venue.reconcile_with_broker()["clean"])

                # Audit High #6: Place resting reduce_only SELL of 65 PE wing -> must block concurrent short PE!
                r_wing_exit = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-WING-EXIT-PENDING",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                        side="SELL",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=25.00,
                        product=ProductType.NRML,
                        reduce_only=True,
                    )
                )
                # Second concurrent reduce_only exit on same 65 wing must also be blocked (prevents reversal)!
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.place_order(
                        KotakLiveOrderRequest(
                            client_order_id="ORD-DOUBLE-EXIT",
                            instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                            side="SELL",
                            qty=65,
                            order_type="LIMIT",
                            limit_price_inr=25.00,
                            product=ProductType.NRML,
                            reduce_only=True,
                        )
                    )
                # Opening short PE while wing exit is resting must be blocked!
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.place_order(
                        KotakLiveOrderRequest(
                            client_order_id="ORD-SHORT-RACE",
                            instrument_id="NFO:OPT:NIFTY:2026-12-08:25400:PE",
                            side="SELL",
                            qty=65,
                            order_type="LIMIT",
                            limit_price_inr=72.00,
                            product=ProductType.NRML,
                            has_protective_hedge=True,
                        )
                    )
                # Cancel the resting wing exit -> now short PE is properly hedged and allowed!
                self.assertEqual(venue.cancel_order(r_wing_exit["client_order_id"])["status"], "CANCELLED")
                r_short = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-SHORT-PE",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:25400:PE",
                        side="SELL",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=72.00,
                        product=ProductType.NRML,
                        has_protective_hedge=True,
                    )
                )
                self.assertEqual(r_short["status"], "OPEN")

                # Audit Critical #3: modify_order qty increase beyond 65 long wing coverage MUST be blocked!
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.modify_order(
                        client_order_id="ORD-SHORT-PE",
                        new_limit_price_inr=72.00,
                        new_qty=130,
                    )
                # Also reject bool new_qty
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.modify_order(
                        client_order_id="ORD-SHORT-PE",
                        new_limit_price_inr=72.00,
                        new_qty=True,  # type: ignore[arg-type]
                    )

                # Emergency halt blocks place_order/modify_order, but cancel_order stays permitted to drop resting risk!
                (runtime_root / "emergency-halt.json").write_text(
                    json.dumps({"halted": True, "reason": "manual_stop"}),
                    encoding="utf-8",
                )
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.modify_order(client_order_id="ORD-SHORT-PE", new_limit_price_inr=71.50)
                self.assertEqual(venue.cancel_order("ORD-SHORT-PE", reason="HALT_CANCEL")["status"], "CANCELLED")
            finally:
                wal.close()

    def test_reconcile_lagging_trades_uncertain_modify_qty_http_408_missing_nordno_and_partial_fills(self) -> None:
        clk = _FakeClock(_ist_ns(2026, 12, 7, 15, 0, 5), mono=200.0)
        state: Dict[str, Any] = {
            "place_mode": "ok",
            "modify_mode": "ok",
            "orders": [],
            "trades": [],
            "positions": [],
        }

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]):
            del method, headers
            if url.endswith("/login/1.0/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                return 200, json.dumps({"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}})
            if "/quick/order/rule/ms/place" in url:
                jd = _decode_jdata(body)
                if state["place_mode"] == "http_408":
                    return 408, json.dumps({"stat": "Not_Ok", "emsg": "Request Timeout"})
                if state["place_mode"] == "ok_missing_oid":
                    return 200, json.dumps({"stat": "Ok", "stCode": 200})
                oid = f"26120788{len(state['orders']) + 1}"
                state["orders"].append(
                    {"nOrdNo": oid, "tag": jd["tag"], "ordSt": "open", "fldQty": "0", "qty": jd["qt"], "prc": jd["pr"]}
                )
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "nOrdNo": oid})
            if "/quick/order/rule/ms/modify" in url:
                jd = _decode_jdata(body)
                for row in state["orders"]:
                    if row["nOrdNo"] == jd["no"]:
                        row["prc"] = jd["pr"]
                        row["qty"] = jd["qt"]
                if state["modify_mode"] == "timeout":
                    state["modify_mode"] = "ok"
                    raise KotakTransportError("Timeout after broker applied modify")
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "nOrdNo": jd["no"]})
            if "/quick/user/orders" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": state["orders"]})
            if "/quick/user/trades" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": state["trades"]})
            if "/quick/user/positions" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": state["positions"]})
            raise AssertionError(f"Unexpected URL: {url}")

        with tempfile.TemporaryDirectory() as tmp:
            client, wal, venue, _tr, rt = self._build_armed_live_stack(tmp, handler, clk)
            db = wal.path
            try:
                # Audit High #7: HTTP 408 -> DISPATCHED_UNCERTAIN (never REJECTED).
                state["place_mode"] = "http_408"
                r408 = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-408",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                        side="BUY",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=18.50,
                        product=ProductType.NRML,
                    )
                )
                self.assertEqual(r408["status"], "DISPATCHED_UNCERTAIN")
                # Advance past grace period and reconcile -> cleared as REJECTED (not found on broker).
                clk.ns += 10 * 1_000_000_000
                self.assertTrue(venue.reconcile_with_broker(not_found_grace_sec=5.0)["clean"])
                self.assertEqual(wal.orders["ORD-408"].status, "REJECTED")

                # Audit High #7: HTTP 200 stat="Ok" missing nOrdNo -> DISPATCHED_UNCERTAIN.
                state["place_mode"] = "ok_missing_oid"
                rmiss = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-MISS-OID",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                        side="BUY",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=18.50,
                        product=ProductType.NRML,
                    )
                )
                self.assertEqual(rmiss["status"], "DISPATCHED_UNCERTAIN")
                clk.ns += 10 * 1_000_000_000
                self.assertTrue(venue.reconcile_with_broker(not_found_grace_sec=5.0)["clean"])

                # Audit Critical #2 (A & B) + High #8 + High #9 + Medium #12:
                # Place 65 BUY -> uncertain modify to 130 -> modify/cancel blocked while uncertain ->
                # reconcile sees qty=130 & fldQty=65 BEFORE /trades catches up ->
                # next reconcile /trades catches up with special-char flId + 2nd partial fill sharing exchOrdId + fldQty=0 row!
                state["place_mode"] = "ok"
                r_ok = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-PARTIAL-130",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                        side="BUY",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=18.50,
                        product=ProductType.NRML,
                    )
                )
                oid = r_ok["broker_order_id"]
                state["modify_mode"] = "timeout"
                rmod = venue.modify_order(
                    client_order_id="ORD-PARTIAL-130",
                    new_limit_price_inr=18.75,
                    new_qty=130,
                )
                self.assertEqual(rmod["status"], "DISPATCHED_UNCERTAIN")

                # Audit High #8: Cannot modify or cancel while uncertain_op="MODIFY" is active!
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.cancel_order("ORD-PARTIAL-130")
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.modify_order(client_order_id="ORD-PARTIAL-130", new_limit_price_inr=18.80)

                # Cycle 1: /orders shows qty=130, fldQty=65; /trades still lagging ([])
                state["orders"][-1]["fldQty"] = "65"
                state["orders"][-1]["ordSt"] = "open"
                state["positions"].append(
                    {"trdSym": "NIFTY26D0825150PE", "exSeg": "nse_fo", "prod": "NRML", "flBuyQty": "65", "flSellQty": "0"}
                )
                rec1 = venue.reconcile_with_broker()
                self.assertTrue(rec1["clean"])
                self.assertEqual(wal.orders["ORD-PARTIAL-130"].qty, 130)
                self.assertEqual(wal.orders["ORD-PARTIAL-130"].filled_qty, 65)
                self.assertEqual(wal.net_positions["NFO:OPT:NIFTY:2026-12-08:25150:PE"], 65)

                # Cycle 2: /trades catches up with special-char flId for first 65 AND a fldQty=0 row (must NOT fabricate)!
                state["trades"].append(
                    {"nOrdNo": oid, "flId": "FL #1 + special/id", "fldQty": "65", "flPrc": "18.70"}
                )
                state["trades"].append(
                    {"nOrdNo": oid, "flId": "FL-ZERO", "fldQty": 0, "qty": 130, "flPrc": "18.70"}
                )
                rec2 = venue.reconcile_with_broker()
                self.assertTrue(rec2["clean"])
                self.assertEqual(rec2["fills_recorded"], 1)
                # ZERO double counting! Still exactly 65!
                self.assertEqual(wal.orders["ORD-PARTIAL-130"].filled_qty, 65)
                self.assertEqual(wal.net_positions["NFO:OPT:NIFTY:2026-12-08:25150:PE"], 65)

                # Cycle 3: Second 65 partial fill arrives with sentinel flId="--" AND prepended at index 0
                # (newest-first Kotak trade book shifting list indices!) -> must not double-count or collide!
                state["orders"][-1]["fldQty"] = "130"
                state["orders"][-1]["ordSt"] = "complete"
                state["trades"].insert(
                    0,
                    {"nOrdNo": oid, "flId": "--", "exchOrdId": "EXCH-SAME-1", "fldQty": "65", "flPrc": "18.75", "flTm": "15:01:02"},
                )
                state["positions"][-1]["flBuyQty"] = "130"
                rec3 = venue.reconcile_with_broker()
                self.assertTrue(rec3["clean"])
                self.assertEqual(rec3["fills_recorded"], 1)
                self.assertEqual(wal.orders["ORD-PARTIAL-130"].filled_qty, 130)
                self.assertEqual(wal.orders["ORD-PARTIAL-130"].status, "FILLED")
                self.assertEqual(wal.net_positions["NFO:OPT:NIFTY:2026-12-08:25150:PE"], 130)

                # Cycle 4: Another order's trade prepended to index 0 shifting ORD-PARTIAL-130's
                # fallback-hashed trade from idx=0 to idx=1 must NOT re-count or trip overfill!
                state["trades"].insert(
                    0,
                    {"nOrdNo": "UNRELATED-999", "flId": "--", "fldQty": "65", "flPrc": "10.00", "flTm": "15:01:05"},
                )
                rec4 = venue.reconcile_with_broker()
                self.assertTrue(rec4["clean"])
                self.assertEqual(rec4["fills_recorded"], 0)
                self.assertFalse(rec4["overfill_detected"])
                self.assertFalse(wal.halted)

                # Round 2 Medium #2: Risk-increasing modify_order on an OPEN order blocked when
                # ANOTHER order has DISPATCHED_UNCERTAIN!
                r_open_ce = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-OPEN-CE",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:26150:CE",
                        side="BUY",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=19.00,
                        product=ProductType.NRML,
                    )
                )
                self.assertEqual(r_open_ce["status"], "OPEN")
                state["place_mode"] = "http_408"
                r_unc = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-OTHER-UNCERTAIN",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:26150:CE",
                        side="BUY",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=19.00,
                        product=ProductType.NRML,
                    )
                )
                self.assertEqual(r_unc["status"], "DISPATCHED_UNCERTAIN")
                with self.assertRaises(LiveExecutionBlockedError):
                    venue.modify_order(
                        client_order_id="ORD-OPEN-CE",
                        new_limit_price_inr=19.00,
                        new_qty=130,
                    )
                clk.ns += 10 * 1_000_000_000
                self.assertTrue(venue.reconcile_with_broker(not_found_grace_sec=5.0)["clean"])
                state["place_mode"] = "ok"

                # Round 2 Medium #3: Lagging /orders (fldQty=0, ordSt="open") on a PARTIALLY_FILLED
                # order must NOT regress status back to OPEN or append redundant WAL rows!
                state["trades"].insert(
                    0,
                    {"nOrdNo": r_open_ce["broker_order_id"], "flId": "FL-CE-1", "fldQty": "65", "flPrc": "19.00"},
                )
                # Bump broker qty to 130 so 65 is PARTIALLY_FILLED
                for row in state["orders"]:
                    if row["nOrdNo"] == r_open_ce["broker_order_id"]:
                        row["qty"] = "130"
                        row["fldQty"] = "0"
                        row["ordSt"] = "open"
                state["positions"].append(
                    {"trdSym": "NIFTY26D0826150CE", "exSeg": "nse_fo", "prod": "NRML", "flBuyQty": "65", "flSellQty": "0"}
                )
                self.assertTrue(venue.reconcile_with_broker()["clean"])
                self.assertEqual(wal.orders["ORD-OPEN-CE"].status, "PARTIALLY_FILLED")
                seq_before = wal.last_seq
                rec_lag = venue.reconcile_with_broker()
                self.assertTrue(rec_lag["clean"])
                self.assertEqual(wal.orders["ORD-OPEN-CE"].status, "PARTIALLY_FILLED")
                # Only 1 RECONCILE_SNAPSHOT appended (zero redundant BROKER_ORDER_RECONCILED!)
                self.assertEqual(wal.last_seq, seq_before + 1)

                # Idempotent retry of original 65 request AFTER modify_order succeeded remains idempotent (Medium #16)!
                retry_orig = venue.place_order(
                    KotakLiveOrderRequest(
                        client_order_id="ORD-PARTIAL-130",
                        instrument_id="NFO:OPT:NIFTY:2026-12-08:25150:PE",
                        side="BUY",
                        qty=65,
                        order_type="LIMIT",
                        limit_price_inr=18.50,
                        product=ProductType.NRML,
                    )
                )
                self.assertTrue(retry_orig["idempotent_duplicate"])
                self.assertEqual(retry_orig["status"], "FILLED")
            finally:
                wal.close()

            # Verify entire live recovery WAL bit-exact in Rust CLI!
            cli = resolve_engine_cli()
            proc = subprocess.run([str(cli), "broker-wal-verify", str(db)], capture_output=True, text=True, check=False)
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            rust_out = json.loads(proc.stdout)
            py_out = BrokerAckJournal.verify_existing(db)
            self.assertEqual(rust_out["head_hash"], py_out["head_hash"])
            self.assertEqual(rust_out["net_positions"]["NFO:OPT:NIFTY:2026-12-08:25150:PE"], 130)
            self.assertEqual(rust_out["orders"]["ORD-PARTIAL-130"]["status"], "FILLED")

            # Verify cross-restart SEBI OPS/OPM velocity cap preservation (Low #17).
            arm, env = _valid_arming()
            with BrokerAckJournal(db, BrokerWalSpec(
                session_id="kotak-live-2026-12-07",
                venue="kotak_neo_api_v2",
                execution_mode="live",
                policy_sha256=_policy_sha(),
                trade_date="2026-12-07",
            )) as wal2:
                pol_tight = _live_policy()
                pol_tight["sebi_and_session"]["max_orders_per_minute"] = 8
                venue2 = KotakNeoLiveVenue(
                    client=client,
                    registry=_condor_registry(),
                    wal=wal2,
                    policy=pol_tight,
                    execution_mode="live",
                    arming=arm,
                    runtime_root=rt,
                    transport=client._transport,  # noqa: SLF001
                    clock_ns_fn=clk.now_ns,
                    mono_sec_fn=clk.mono_sec,
                    env=env,
                )
                # 4 dispatches already committed in last 60s -> 2 more allowed, 3rd hits OPM=6!
                clk.mono += 2.0
                for i in range(2):
                    self.assertEqual(
                        venue2.place_order(
                            KotakLiveOrderRequest(
                                client_order_id=f"ORD-OPM-{i}",
                                instrument_id="NFO:OPT:NIFTY:2026-12-08:26150:CE",
                                side="BUY",
                                qty=65,
                                order_type="LIMIT",
                                limit_price_inr=19.00,
                                product=ProductType.NRML,
                            )
                        )["status"],
                        "OPEN",
                    )
                with self.assertRaises(LiveExecutionBlockedError):
                    venue2.place_order(
                        KotakLiveOrderRequest(
                            client_order_id="ORD-OPM-OVER",
                            instrument_id="NFO:OPT:NIFTY:2026-12-08:26150:CE",
                            side="BUY",
                            qty=65,
                            order_type="LIMIT",
                            limit_price_inr=19.00,
                            product=ProductType.NRML,
                        )
                    )


if __name__ == "__main__":
    unittest.main()
