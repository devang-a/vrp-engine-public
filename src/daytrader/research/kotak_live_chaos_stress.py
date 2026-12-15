"""Track 3: 10,000-Scenario Adversarial Chaos Stress Suite for KotakNeoLiveVenue & BrokerAckJournal.

Strictly offline / in-memory mock transport (ZERO real HTTP writes, config/policy.json untouched).
Hammers 4 adversarial fault domains in parallel across all CPU cores:
  1. 4-Key Live Interlock & Pre-Trade Firewall Fuzzing (2,500 scenarios)
  2. Mid-Dispatch HTTP 408/429/5xx/Timeout + Missing-nOrdNo Uncertainty & Cold Crash-Recovery (2,500 scenarios)
  3. Out-of-Order / Newest-First / Duplicate / Partial /trades vs /orders & Overfill/Mismatch Halts (2,500 scenarios)
  4. SEBI <=8 OPS / <=15 OPM Crash-Restart Rate-Limit Stress + Rust `broker-wal-verify` Parity (2,500 scenarios)
"""
from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor
import hashlib
import json
import os
import random
import subprocess
import tempfile
import time
import urllib.parse
from dataclasses import replace as dc_replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from daytrader.core.clock import IST, ist_datetime_to_ns
from daytrader.data.config import load_policy
from daytrader.domain.instruments import (
    Exchange,
    InstrumentRegistry,
    OptionRight,
    ProductType,
    make_index_option,
)
from daytrader.engine_cli import resolve_engine_cli
from daytrader.execution.broker_wal import BrokerAckJournal, BrokerWalSpec
from daytrader.execution.kotak_live_venue import (
    LIVE_ARM_ENV_VAR,
    KotakLiveOrderRequest,
    KotakNeoLiveVenue,
    LiveArmingConfig,
    LiveExecutionBlockedError,
)
from daytrader.execution.kotak_neo import (
    KotakCredentials,
    KotakNeoClient,
    KotakSafetyError,
    KotakTransportError,
)


def _ist_ns(y: int, m: int, d: int, hh: int, mm: int, ss: int) -> int:
    return ist_datetime_to_ns(datetime(y, m, d, hh, mm, ss, tzinfo=IST))


def _dummy_creds() -> KotakCredentials:
    return KotakCredentials(
        api_token="CHAOS_TEST_TOKEN_DO_NOT_USE",
        totp_secret="GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ",
        ucc="CHAOS01",
        mobile="+919999999999",
        mpin="123456",
    )


def _condor_registry() -> InstrumentRegistry:
    reg = InstrumentRegistry()
    for strike, right, sym, tok in (
        (25150.0, OptionRight.PE, "NIFTY26D0825150PE", "42701"),
        (25400.0, OptionRight.PE, "NIFTY26D0825400PE", "42702"),
        (25900.0, OptionRight.CE, "NIFTY26D0825900CE", "42703"),
        (26150.0, OptionRight.CE, "NIFTY26D0826150CE", "42704"),
    ):
        reg.register(
            make_index_option(
                underlying="NIFTY",
                expiry="2026-12-08",
                strike=strike,
                right=right,
                lot_size=65,
                freeze_quantity=1755,
                tick_size=0.05,
                is_weekly=True,
                exchange=Exchange.NFO,
                kotak_symbol=sym,
                kotak_segment="nse_fo",
                kotak_token=tok,
            )
        )
    return reg


class _FakeClock:
    def __init__(self, start_ns: int, mono: float = 1000.0) -> None:
        self.ns = start_ns
        self.mono = mono

    def now_ns(self) -> int:
        self.ns += 1_000_000
        return self.ns

    def mono_sec(self) -> float:
        return self.mono


def _decode_jdata(body: Optional[bytes]) -> Dict[str, Any]:
    assert body is not None
    parsed = urllib.parse.parse_qs(body.decode("utf-8"))
    return json.loads(parsed["jData"][0])


def _live_policy(paper_policy: Dict[str, Any]) -> Dict[str, Any]:
    p = json.loads(json.dumps(paper_policy))
    p["mode"] = "live"
    p["live_execution_enabled"] = True
    return p


def _valid_arming() -> Tuple[LiveArmingConfig, Dict[str, str]]:
    tok = "CHAOS_LIVE_ARM_TOKEN_0123456789"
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


def _run_cat1_interlock_firewall(seed: int, paper_pol: Dict[str, Any], pol_sha: str) -> Optional[str]:
    """Category 1: Fuzz 4-key interlock & pre-trade firewall; assert 0 unauthorized broker writes."""
    rng = random.Random(seed)
    reg = _condor_registry()
    arm, env = _valid_arming()
    live_pol = _live_policy(paper_pol)

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        rt = tmp / "runtime"
        rt.mkdir()
        db = tmp / "wal.sqlite"
        spec = BrokerWalSpec("chaos-c1", "kotak_neo_api_v2", "live", pol_sha, "2026-12-07")
        writes = {"n": 0}

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes], timeout: int = 10):
            del timeout
            del method, headers, body
            if url.endswith("/login/1.0/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                return 200, json.dumps({"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}})
            if "/quick/order/rule/ms/" in url:
                writes["n"] += 1
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "nOrdNo": "BAD"})
            return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": []})

        mode = rng.randrange(12)
        clk = _FakeClock(_ist_ns(2026, 12, 7, 15, 0, 5), mono=100.0)
        with BrokerAckJournal(db, spec) as wal:
            client = KotakNeoClient(credentials=_dummy_creds(), policy=live_pol, transport=handler)
            if mode == 0:
                # Paper policy blocks live construction
                try:
                    KotakNeoLiveVenue(client=client, registry=reg, wal=wal, policy=paper_pol, execution_mode="live", arming=arm, runtime_root=rt, transport=handler, env=env)
                    return "paper_policy_allowed_live"
                except LiveExecutionBlockedError:
                    return None if writes["n"] == 0 else "write_on_paper_policy"
            if mode == 1:
                # Bad arming field
                field = rng.choice(["live_armed", "owner_explicit_approval", "sebi_static_ip_verified", "completed_soak_cycles", "arm_token"])
                bad_arm = dc_replace(arm, **{field: (3 if field == "completed_soak_cycles" else ("BAD" if field == "arm_token" else False))})
                try:
                    KotakNeoLiveVenue(client=client, registry=reg, wal=wal, policy=live_pol, execution_mode="live", arming=bad_arm, runtime_root=rt, transport=handler, env=env)
                    return f"bad_arming_{field}_allowed"
                except LiveExecutionBlockedError:
                    return None if writes["n"] == 0 else "write_on_bad_arming"

            # Valid live venue for pre-trade firewall fuzzing
            client.login()
            venue = KotakNeoLiveVenue(
                client=client, registry=reg, wal=wal, policy=live_pol, execution_mode="live",
                arming=arm, runtime_root=rt, transport=handler, env=env,
                clock_ns_fn=clk.now_ns, mono_sec_fn=clk.mono_sec,
            )
            if mode == 2:
                # Emergency halt file active
                (rt / "emergency-halt.json").write_text(json.dumps({"halted": True}), encoding="utf-8")
                req = KotakLiveOrderRequest("C1-HALT", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.NRML)
            elif mode == 3:
                # MARKET or SL-M blocked
                req = KotakLiveOrderRequest("C1-MKT", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, rng.choice(["MARKET", "SL-M", "MKT"]), 18.50, ProductType.NRML)
            elif mode == 4:
                # Unaligned tick price
                req = KotakLiveOrderRequest("C1-TICK", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.53, ProductType.NRML)
            elif mode == 5:
                # Post-15:10 IST entry cutoff
                clk.ns = _ist_ns(2026, 12, 7, 15, rng.randint(10, 14), rng.randint(1, 59))
                req = KotakLiveOrderRequest("C1-CUTOFF", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.NRML)
            elif mode == 6:
                # Pre-09:15 IST entry
                clk.ns = _ist_ns(2026, 12, 7, 9, rng.randint(0, 14), rng.randint(0, 59))
                req = KotakLiveOrderRequest("C1-PREOPEN", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.NRML)
            elif mode == 7:
                # Wrong trade date
                clk.ns = _ist_ns(2026, 12, 8, 10, 0, 0)
                req = KotakLiveOrderRequest("C1-DATE", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.NRML)
            elif mode == 8:
                # Naked short option without protective BUY wing filled
                req = KotakLiveOrderRequest("C1-NAKED", "NFO:OPT:NIFTY:2026-12-08:25400:PE", "SELL", 65, "LIMIT", 65.00, ProductType.NRML, has_protective_hedge=True)
            elif mode == 9:
                # Forged reduce_only on flat position
                req = KotakLiveOrderRequest("C1-REDUCE", "NFO:OPT:NIFTY:2026-12-08:25400:PE", "SELL", 65, "LIMIT", 65.00, ProductType.NRML, reduce_only=True)
            elif mode == 10:
                # Bad lot size or over-freeze qty
                qty = rng.choice([1, 64, 66, 1820, 0, -65])
                req = KotakLiveOrderRequest("C1-QTY", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", qty, "LIMIT", 18.50, ProductType.NRML)
            else:
                # Wrong product MIS for NFO option (must be NRML)
                req = KotakLiveOrderRequest("C1-PROD", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.MIS)

            expected_reasons: Dict[int, Tuple[str, ...]] = {
                2: ("Emergency halt",),
                3: ("forbidden order_type",),
                4: ("tick",),
                5: ("session cutoff",),
                6: ("pre-open",),
                7: ("date mismatch",),
                8: ("BUY-before-SELL",),
                9: ("reduce_only",),
                10: ("Invalid order qty", "lot_size", "freeze_quantity"),
                11: ("NRML",),
            }
            try:
                venue.place_order(req)
                return f"mode_{mode}_was_not_blocked"
            except LiveExecutionBlockedError as exc:
                if mode == 11:
                    return f"mode_11_wrong_exception_class: {type(exc).__name__}: {exc}"
                if writes["n"] != 0:
                    return f"mode_{mode}_performed_{writes['n']}_writes_before_block"
                msg = str(exc)
                if not any(tok.lower() in msg.lower() for tok in expected_reasons[mode]):
                    return f"mode_{mode}_unexpected_reason: {msg}"
                return None
            except KotakSafetyError as exc:
                if mode != 11:
                    return f"mode_{mode}_unexpected_base_KotakSafetyError: {exc}"
                if writes["n"] != 0:
                    return f"mode_11_performed_{writes['n']}_writes_before_block"
                msg = str(exc)
                if not any(tok.lower() in msg.lower() for tok in expected_reasons[11]):
                    return f"mode_11_unexpected_reason: {msg}"
                return None


def _run_cat2_crash_uncertainty(seed: int, paper_pol: Dict[str, Any], pol_sha: str) -> Optional[str]:
    """Category 2: Mid-dispatch HTTP 408/429/5xx/missing-nOrdNo + cold WAL restart & broker reconciliation."""
    rng = random.Random(seed)
    reg = _condor_registry()
    arm, env = _valid_arming()
    live_pol = _live_policy(paper_pol)

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        rt = tmp / "runtime"
        rt.mkdir()
        db = tmp / "wal.sqlite"
        spec = BrokerWalSpec(f"chaos-c2-{seed}", "kotak_neo_api_v2", "live", pol_sha, "2026-12-07")

        broker_orders: List[Dict[str, Any]] = []
        broker_trades: List[Dict[str, Any]] = []
        broker_positions: List[Dict[str, Any]] = []
        fault_kind = rng.choice(["http_408", "http_429", "http_502", "transport_timeout", "missing_nordno"])
        actually_landed = rng.choice([True, False])
        order_seq = {"n": 0}
        place_calls = {"n": 0}

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes], timeout: int = 10):
            del timeout
            del method, headers
            if url.endswith("/login/1.0/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                return 200, json.dumps({"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}})
            if "/quick/order/rule/ms/place" in url:
                place_calls["n"] += 1
                jd = _decode_jdata(body)
                order_seq["n"] += 1
                oid = f"261207{seed % 10000:04d}{order_seq['n']}"
                if place_calls["n"] == 1:
                    if actually_landed:
                        broker_orders.append({"nOrdNo": oid, "tag": jd["tag"], "ordSt": "complete", "fldQty": "65", "qty": "65", "prc": jd["pr"]})
                        broker_trades.append({"nOrdNo": oid, "flId": f"FL-{oid}", "fldQty": "65", "flPrc": jd["pr"]})
                        broker_positions.append({"trdSym": "NIFTY26D0825150PE", "exSeg": "nse_fo", "prod": "NRML", "flBuyQty": "65", "flSellQty": "0"})
                    if fault_kind == "http_408":
                        return 408, json.dumps({"stat": "Not_Ok", "errMsg": "Request Timeout"})
                    if fault_kind == "http_429":
                        return 429, json.dumps({"stat": "Not_Ok", "errMsg": "Too Many Requests"})
                    if fault_kind == "http_502":
                        return 502, "Bad Gateway"
                    if fault_kind == "transport_timeout":
                        raise KotakTransportError("simulated_socket_reset")
                    return 200, json.dumps({"stat": "Ok", "stCode": 200})  # missing nOrdNo!
                broker_orders.append({"nOrdNo": oid, "tag": jd["tag"], "ordSt": "open", "fldQty": "0", "qty": jd["qt"], "prc": jd["pr"]})
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "nOrdNo": oid})
            if "/quick/user/orders" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": broker_orders})
            if "/quick/user/trades" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": broker_trades})
            if "/quick/user/positions" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": broker_positions})
            return 200, json.dumps({"stat": "Ok", "stCode": 200})

        clk = _FakeClock(_ist_ns(2026, 12, 7, 15, 0, 5), mono=200.0)
        # Phase 1: Place BUY wing -> triggers uncertainty fault -> simulated crash!
        with BrokerAckJournal(db, spec) as wal:
            client = KotakNeoClient(credentials=_dummy_creds(), policy=live_pol, transport=handler)
            client.login()
            venue = KotakNeoLiveVenue(
                client=client, registry=reg, wal=wal, policy=live_pol, execution_mode="live",
                arming=arm, runtime_root=rt, transport=handler, env=env,
                clock_ns_fn=clk.now_ns, mono_sec_fn=clk.mono_sec,
            )
            res_p1 = venue.place_order(
                KotakLiveOrderRequest("C2-WING", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.NRML)
            )
            if res_p1.get("status") != "DISPATCHED_UNCERTAIN":
                return f"fault_{fault_kind}_unexpected_status: {res_p1}"
            if not wal.uncertain_orders or "C2-WING" not in wal.uncertain_orders:
                return f"fault_{fault_kind}_missing_uncertain_order_in_wal"

        # Phase 2: Cold restart from SQLite WAL!
        with BrokerAckJournal(db, spec) as wal2:
            client2 = KotakNeoClient(credentials=_dummy_creds(), policy=live_pol, transport=handler)
            client2.login()
            venue2 = KotakNeoLiveVenue(
                client=client2, registry=reg, wal=wal2, policy=live_pol, execution_mode="live",
                arming=arm, runtime_root=rt, transport=handler, env=env,
                clock_ns_fn=clk.now_ns, mono_sec_fn=clk.mono_sec,
            )
            # Before reconciliation, any new entry MUST be blocked while DISPATCHED_UNCERTAIN exists!
            try:
                venue2.place_order(
                    KotakLiveOrderRequest("C2-DUP", "NFO:OPT:NIFTY:2026-12-08:25400:PE", "SELL", 65, "LIMIT", 62.00, ProductType.NRML, has_protective_hedge=True)
                )
                return f"allowed_new_order_while_uncertain_{fault_kind}"
            except LiveExecutionBlockedError:
                pass

            # Reconcile with broker truth:
            # - If order landed at broker: tag-matched recovery resolves uncertainty cleanly & syncs pos=65.
            # - If order never appeared at broker: fail-closed keeps C2-WING uncertain (clean=False, pos=0)
            #   so new orders remain blocked until operator/explicit resolution!
            rec = venue2.reconcile_with_broker()
            pos = wal2.net_positions.get("NFO:OPT:NIFTY:2026-12-08:25150:PE", 0)
            if actually_landed:
                if not rec.get("clean") or rec.get("uncertain_orders"):
                    return f"reconcile_unclean_after_{fault_kind}_landed=True: {rec}"
                if pos != 65:
                    return f"pos_mismatch_{fault_kind}_landed=True: got={pos} exp=65"
            else:
                if rec.get("clean") is not False or "C2-WING" not in (rec.get("uncertain_orders") or []):
                    return f"reconcile_did_not_fail_closed_{fault_kind}_landed=False: {rec}"
                if pos != 0:
                    return f"pos_mismatch_{fault_kind}_landed=False: got={pos} exp=0"
                try:
                    venue2.place_order(
                        KotakLiveOrderRequest("C2-SHORT-UNHEDGED", "NFO:OPT:NIFTY:2026-12-08:25400:PE", "SELL", 65, "LIMIT", 62.00, ProductType.NRML, has_protective_hedge=True)
                    )
                    return "allowed_short_after_unlanded_wing_inside_grace"
                except LiveExecutionBlockedError:
                    pass
                # Advance past not_found_grace_sec=5.0 -> C2-WING resolves to REJECTED cleanly (pos=0),
                # and BUY-before-SELL must STILL block any unhedged SHORT!
                clk.ns += 6_000_000_000
                clk.mono += 6.0
                rec_after = venue2.reconcile_with_broker(not_found_grace_sec=5.0)
                if not rec_after.get("clean") or rec_after.get("uncertain_orders"):
                    return f"reconcile_post_grace_not_clean_{fault_kind}: {rec_after}"
                if wal2.orders["C2-WING"].status != "REJECTED":
                    return f"reconcile_post_grace_status_{fault_kind}: {wal2.orders['C2-WING'].status}"
                if wal2.net_positions.get("NFO:OPT:NIFTY:2026-12-08:25150:PE", 0) != 0:
                    return f"pos_mismatch_post_grace_{fault_kind}: {wal2.net_positions}"
                try:
                    venue2.place_order(
                        KotakLiveOrderRequest("C2-SHORT-POSTGRACE", "NFO:OPT:NIFTY:2026-12-08:25400:PE", "SELL", 65, "LIMIT", 62.00, ProductType.NRML, has_protective_hedge=True)
                    )
                    return "allowed_short_after_post_grace_rejected_wing"
                except LiveExecutionBlockedError as exc:
                    if "BUY-before-SELL" not in str(exc):
                        return f"post_grace_wrong_block_reason: {exc}"
    return None


def _run_cat3_reconcile_and_overfill(seed: int, paper_pol: Dict[str, Any], pol_sha: str) -> Optional[str]:
    """Category 3: Shuffled/newest-first/duplicate/partial trades & orders + overfill/mismatch halts."""
    rng = random.Random(seed)
    reg = _condor_registry()
    arm, env = _valid_arming()
    live_pol = _live_policy(paper_pol)

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        rt = tmp / "runtime"
        rt.mkdir()
        db = tmp / "wal.sqlite"
        spec = BrokerWalSpec(f"chaos-c3-{seed}", "kotak_neo_api_v2", "live", pol_sha, "2026-12-07")

        broker_orders: List[Dict[str, Any]] = []
        broker_trades: List[Dict[str, Any]] = []
        broker_positions: List[Dict[str, Any]] = []
        scenario = rng.choice(["partial_order_leads_trades", "duplicate_and_shuffled_trades", "overfill_halt", "consecutive_mismatch_halt"])

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes], timeout: int = 10):
            del timeout
            del method, headers
            if url.endswith("/login/1.0/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                return 200, json.dumps({"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}})
            if "/quick/order/rule/ms/place" in url:
                jd = _decode_jdata(body)
                oid = f"261207C3{seed % 10000:04d}"
                broker_orders.append({"nOrdNo": oid, "tag": jd["tag"], "ordSt": "open", "fldQty": "0", "qty": "65", "prc": jd["pr"]})
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "nOrdNo": oid})
            if "/quick/user/orders" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": broker_orders})
            if "/quick/user/trades" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": broker_trades})
            if "/quick/user/positions" in url:
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": broker_positions})
            return 200, json.dumps({"stat": "Ok", "stCode": 200})

        clk = _FakeClock(_ist_ns(2026, 12, 7, 15, 0, 5), mono=300.0)
        with BrokerAckJournal(db, spec) as wal:
            client = KotakNeoClient(credentials=_dummy_creds(), policy=live_pol, transport=handler)
            client.login()
            venue = KotakNeoLiveVenue(
                client=client, registry=reg, wal=wal, policy=live_pol, execution_mode="live",
                arming=arm, runtime_root=rt, transport=handler, env=env,
                clock_ns_fn=clk.now_ns, mono_sec_fn=clk.mono_sec,
            )
            res = venue.place_order(
                KotakLiveOrderRequest("C3-WING", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.NRML)
            )
            oid = res["broker_order_id"]

            if scenario == "partial_order_leads_trades":
                # /orders shows partial 25 BEFORE /trades has any row, then full 65 with 2 trades newest-first!
                broker_orders[0]["fldQty"] = "25"
                broker_orders[0]["ordSt"] = "partially filled"
                broker_positions[:] = [{"trdSym": "NIFTY26D0825150PE", "exSeg": "nse_fo", "prod": "NRML", "flBuyQty": "25", "flSellQty": "0"}]
                r1 = venue.reconcile_with_broker()
                if not r1["clean"] or wal.net_positions.get("NFO:OPT:NIFTY:2026-12-08:25150:PE") != 25:
                    return f"partial_order_lead_bad_pos: {r1} {wal.net_positions}"
                broker_orders[0]["fldQty"] = "65"
                broker_orders[0]["ordSt"] = "complete"
                broker_trades[:] = [
                    {"nOrdNo": oid, "flId": "FL-2", "fldQty": "40", "flPrc": "18.45"},
                    {"nOrdNo": oid, "flId": "FL-1", "fldQty": "25", "flPrc": "18.50"},
                ]
                broker_positions[:] = [{"trdSym": "NIFTY26D0825150PE", "exSeg": "nse_fo", "prod": "NRML", "flBuyQty": "65", "flSellQty": "0"}]
                r2 = venue.reconcile_with_broker()
                if not r2["clean"] or wal.net_positions.get("NFO:OPT:NIFTY:2026-12-08:25150:PE") != 65:
                    return f"partial_double_counted: {r2} {wal.net_positions}"
                # Repeat reconcile -> must stay strictly 65 (0 double counting)
                r3 = venue.reconcile_with_broker()
                if not r3["clean"] or wal.net_positions.get("NFO:OPT:NIFTY:2026-12-08:25150:PE") != 65:
                    return f"idempotent_reconcile_failed: {r3} {wal.net_positions}"
            elif scenario == "duplicate_and_shuffled_trades":
                broker_orders[0]["fldQty"] = "65"
                broker_orders[0]["ordSt"] = "complete"
                chunks = [
                    {"nOrdNo": oid, "flId": "FL-A", "fldQty": "20", "flPrc": "18.40"},
                    {"nOrdNo": oid, "flId": "FL-B", "fldQty": "25", "flPrc": "18.50"},
                    {"nOrdNo": oid, "flId": "FL-C", "fldQty": "20", "flPrc": "18.45"},
                    {"nOrdNo": oid, "flId": "FL-B", "fldQty": "25", "flPrc": "18.50"},  # duplicate!
                ]
                rng.shuffle(chunks)
                broker_trades[:] = chunks
                broker_positions[:] = [{"trdSym": "NIFTY26D0825150PE", "exSeg": "nse_fo", "prod": "NRML", "flBuyQty": "65", "flSellQty": "0"}]
                r = venue.reconcile_with_broker()
                if not r["clean"] or wal.net_positions.get("NFO:OPT:NIFTY:2026-12-08:25150:PE") != 65:
                    return f"dup_shuffle_bad: {r} {wal.net_positions}"
            elif scenario == "overfill_halt":
                broker_orders[0]["fldQty"] = "130"  # > 65 ordered!
                broker_orders[0]["ordSt"] = "complete"
                broker_trades[:] = [{"nOrdNo": oid, "flId": "FL-OV", "fldQty": "130", "flPrc": "18.50"}]
                broker_positions[:] = [{"trdSym": "NIFTY26D0825150PE", "exSeg": "nse_fo", "prod": "NRML", "flBuyQty": "130", "flSellQty": "0"}]
                r = venue.reconcile_with_broker()
                if r.get("clean") is not False or not wal.halted:
                    return f"overfill_did_not_halt: {r} halted={wal.halted}"
            else:
                # Consecutive position mismatches (>= 2) MUST halt venue!
                broker_positions[:] = [{"trdSym": "NIFTY26D0825150PE", "exSeg": "nse_fo", "prod": "NRML", "flBuyQty": "130", "flSellQty": "0"}]
                venue.reconcile_with_broker()
                r2 = venue.reconcile_with_broker()
                if r2.get("clean") is not False or not wal.halted:
                    return f"consecutive_mismatch_did_not_halt: {r2} halted={wal.halted}"
    return None


def _run_cat4_velocity_and_rust_wal(seed: int, paper_pol: Dict[str, Any], pol_sha: str, rust_cli: Optional[str]) -> Optional[str]:
    """Category 4: SEBI <=8 OPS / <=15 OPM crash-restart velocity stress + Rust broker-wal-verify parity."""
    rng = random.Random(seed)
    reg = _condor_registry()
    arm, env = _valid_arming()
    live_pol = _live_policy(paper_pol)

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        rt = tmp / "runtime"
        rt.mkdir()
        db = tmp / "wal.sqlite"
        spec = BrokerWalSpec(f"chaos-c4-{seed}", "kotak_neo_api_v2", "live", pol_sha, "2026-12-07")

        seq = {"n": 0}
        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes], timeout: int = 10):
            del timeout
            del method, headers
            if url.endswith("/login/1.0/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                return 200, json.dumps({"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}})
            if "/quick/order/rule/ms/place" in url:
                seq["n"] += 1
                return 200, json.dumps({"stat": "Ok", "stCode": 200, "nOrdNo": f"261207V{seq['n']}"})
            return 200, json.dumps({"stat": "Ok", "stCode": 200, "data": []})

        clk = _FakeClock(_ist_ns(2026, 12, 7, 15, 0, 5), mono=500.0)
        first_burst = rng.randint(4, 8)
        with BrokerAckJournal(db, spec) as wal:
            client = KotakNeoClient(credentials=_dummy_creds(), policy=live_pol, transport=handler)
            client.login()
            venue = KotakNeoLiveVenue(
                client=client, registry=reg, wal=wal, policy=live_pol, execution_mode="live",
                arming=arm, runtime_root=rt, transport=handler, env=env,
                clock_ns_fn=clk.now_ns, mono_sec_fn=clk.mono_sec,
            )
            for k in range(first_burst):
                venue.place_order(
                    KotakLiveOrderRequest(f"V1-{k}", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.NRML)
                )

        # Cold restart inside the SAME 1-second window! Remaining capacity = 8 - first_burst.
        clk.ns += 50_000_000  # +50ms wall clock
        with BrokerAckJournal(db, spec) as wal2:
            client2 = KotakNeoClient(credentials=_dummy_creds(), policy=live_pol, transport=handler)
            client2.login()
            venue2 = KotakNeoLiveVenue(
                client=client2, registry=reg, wal=wal2, policy=live_pol, execution_mode="live",
                arming=arm, runtime_root=rt, transport=handler, env=env,
                clock_ns_fn=clk.now_ns, mono_sec_fn=clk.mono_sec,
            )
            allowed_after = 0
            blocked_after = 0
            for k in range(10):
                try:
                    venue2.place_order(
                        KotakLiveOrderRequest(f"V2-{k}", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.NRML)
                    )
                    allowed_after += 1
                except LiveExecutionBlockedError as exc:
                    if "orders/sec" not in str(exc):
                        return f"sebi_ops_unexpected_block_reason: {exc}"
                    blocked_after += 1
            if first_burst + allowed_after != 8:
                return f"sebi_ops_exact_cap_mismatch: {first_burst}+{allowed_after} != 8"
            if blocked_after == 0:
                return f"sebi_ops_never_blocked: first={first_burst} allowed={allowed_after}"

        # Advance 2 seconds (outside 1s OPS window, inside 60s OPM window) + 3rd cold restart -> verify exact 15 OPM cap!
        clk.ns += 2_000_000_000
        clk.mono += 2.0
        with BrokerAckJournal(db, spec) as wal3:
            client3 = KotakNeoClient(credentials=_dummy_creds(), policy=live_pol, transport=handler)
            client3.login()
            venue3 = KotakNeoLiveVenue(
                client=client3, registry=reg, wal=wal3, policy=live_pol, execution_mode="live",
                arming=arm, runtime_root=rt, transport=handler, env=env,
                clock_ns_fn=clk.now_ns, mono_sec_fn=clk.mono_sec,
            )
            opm_allowed = 0
            opm_blocked = 0
            for k in range(10):
                try:
                    venue3.place_order(
                        KotakLiveOrderRequest(f"V3-{k}", "NFO:OPT:NIFTY:2026-12-08:25150:PE", "BUY", 65, "LIMIT", 18.50, ProductType.NRML)
                    )
                    opm_allowed += 1
                except LiveExecutionBlockedError as exc:
                    if "orders/min" not in str(exc):
                        return f"sebi_opm_unexpected_block_reason: {exc}"
                    opm_blocked += 1
            py_sum = wal3.summary()
            if 8 + opm_allowed != 15:
                return f"sebi_opm_exact_cap_mismatch: 8+{opm_allowed} != 15"
            if opm_blocked == 0:
                return f"sebi_opm_never_blocked: opm_allowed={opm_allowed}"

        # Rust SHA-256 hash-chain verification (run on every 25th scenario -> 100 real WALs verified!)
        if rust_cli and (seed % 25 == 0):
            proc = subprocess.run([rust_cli, "broker-wal-verify", str(db)], capture_output=True, text=True, timeout=30)
            if proc.returncode != 0:
                return f"rust_wal_verify_failed: {proc.stderr.strip()}"
            parsed = json.loads(proc.stdout)
            if parsed.get("head_hash") != py_sum.get("head_hash") or parsed.get("last_seq") != py_sum.get("last_seq"):
                return f"rust_wal_parity_mismatch: rust=({parsed.get('last_seq')},{parsed.get('head_hash')}) py=({py_sum.get('last_seq')},{py_sum.get('head_hash')})"
    return None


def _worker_chunk(payload: Tuple[int, int, int, Dict[str, Any], str, Optional[str]]) -> Dict[str, Any]:
    cat, start_idx, count, paper_pol, pol_sha, rust_cli = payload
    failures: List[Dict[str, Any]] = []
    rust_verified = 0
    for i in range(start_idx, start_idx + count):
        seed = cat * 100_000 + i
        try:
            if cat == 1:
                err = _run_cat1_interlock_firewall(seed, paper_pol, pol_sha)
            elif cat == 2:
                err = _run_cat2_crash_uncertainty(seed, paper_pol, pol_sha)
            elif cat == 3:
                err = _run_cat3_reconcile_and_overfill(seed, paper_pol, pol_sha)
            else:
                err = _run_cat4_velocity_and_rust_wal(seed, paper_pol, pol_sha, rust_cli)
                if err is None and rust_cli and (seed % 25 == 0):
                    rust_verified += 1
        except Exception as exc:
            err = f"unhandled_{type(exc).__name__}: {exc}"
        if err is not None:
            failures.append({"category": cat, "seed": seed, "error": err})
    return {"category": cat, "count": count, "failures": failures, "rust_wal_verified": rust_verified}


def run_chaos_stress(repo_root: Path, output_dir: Path, *, total_scenarios: int = 10000, max_workers: int = 16) -> Dict[str, Any]:
    t0 = time.time()
    pol_path = repo_root / "config" / "policy.json"
    paper_pol = load_policy(pol_path)
    pol_sha_before = hashlib.sha256(pol_path.read_bytes()).hexdigest()
    rust_cli_path = resolve_engine_cli()
    rust_cli = str(rust_cli_path) if rust_cli_path and rust_cli_path.is_file() else None

    per_cat = max(4, total_scenarios // 4)
    chunk_size = max(1, per_cat // max(1, max_workers))
    tasks = []
    for cat in (1, 2, 3, 4):
        idx = 0
        while idx < per_cat:
            n = min(chunk_size, per_cat - idx)
            tasks.append((cat, idx, n, paper_pol, pol_sha_before, rust_cli))
            idx += n

    cat_names = {
        1: "interlock_and_pretrade_firewall",
        2: "mid_dispatch_faults_and_crash_recovery",
        3: "out_of_order_trades_and_overfill_halts",
        4: "sebi_velocity_restart_and_rust_wal_parity",
    }
    by_cat: Dict[str, Dict[str, Any]] = {
        name: {"scenarios": 0, "passed": 0, "failed": 0, "sample_failures": []}
        for name in cat_names.values()
    }
    tot_rust_verified = 0
    tot_failed = 0

    with ProcessPoolExecutor(max_workers=max_workers) as pool:
        for res in pool.map(_worker_chunk, tasks):
            cname = cat_names[res["category"]]
            blk = by_cat[cname]
            blk["scenarios"] += res["count"]
            n_fail = len(res["failures"])
            blk["failed"] += n_fail
            blk["passed"] += res["count"] - n_fail
            tot_failed += n_fail
            tot_rust_verified += res["rust_wal_verified"]
            if n_fail and len(blk["sample_failures"]) < 10:
                blk["sample_failures"].extend(res["failures"][: 10 - len(blk["sample_failures"])])

    pol_sha_after = hashlib.sha256(pol_path.read_bytes()).hexdigest()
    actual_total = sum(v["scenarios"] for v in by_cat.values())
    report = {
        "kind": "kotak_live_chaos_stress_v1",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "wall_sec": round(time.time() - t0, 2),
        "max_workers": max_workers,
        "total_scenarios": actual_total,
        "total_passed": actual_total - tot_failed,
        "total_failed": tot_failed,
        "all_passed": tot_failed == 0 and pol_sha_before == pol_sha_after,
        "policy_untouched": pol_sha_before == pol_sha_after,
        "rust_wal_cli_verified_count": tot_rust_verified,
        "categories": by_cat,
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / "results.json"
    out_path.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    print(f"[T3] Chaos stress complete: {report['total_passed']}/{report['total_scenarios']} passed (rust WALs verified={tot_rust_verified}) in {report['wall_sec']}s", flush=True)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Track 3: 10,000-scenario KotakNeoLiveVenue adversarial chaos stress suite")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[3])
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--scenarios", type=int, default=10000)
    parser.add_argument("--max-workers", type=int, default=min(16, os.cpu_count() or 4))
    args = parser.parse_args()
    res = run_chaos_stress(args.repo_root.resolve(), args.output.resolve(), total_scenarios=args.scenarios, max_workers=max(1, args.max_workers))
    return 0 if res["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
