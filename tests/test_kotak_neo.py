"""Offline unit tests for read-only Kotak Neo Trade API v2 adapter and InstrumentRegistry."""
from __future__ import annotations

import json
import unittest
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from daytrader.core.clock import IST
from daytrader.data.config import load_policy
from daytrader.domain.instruments import (
    Exchange,
    Instrument,
    InstrumentRegistry,
    OptionRight,
    ProductType,
    make_index_option,
)
from daytrader.execution.kotak_neo import (
    KotakAuthError,
    KotakCredentials,
    KotakNeoClient,
    KotakSafetyError,
    _NoRedirectHandler,
    _normalize_kotak_segment,
    _parse_kotak_expiry_date,
    _validate_product_for_segment,
    compute_kotak_position_net_qty,
    generate_totp,
    normalize_kotak_positions,
    parse_nse_fo_csv,
)

POLICY_PATH = Path(__file__).resolve().parents[1] / "config" / "policy.json"

# Real live Kotak Neo `nse_fo.csv` column layout (including trailing spaces and `dStrikePrice;`)
SAMPLE_NSE_FO_CSV = (
    "pSymbol,pGroup,pExchSeg,pInstType,pSymbolName,pTrdSymbol,pOptionType,pScripRefKey,"
    "pISIN,pAssetCode,pSubGroup,pCombinedSymbol,pDesc,pAmcCode,pContractId,"
    "dTickSize ,lLotSize,lExpiryDate ,lMultiplier ,lPrecision,dStrikePrice;,"
    "pExchange,pInstName,pExpiryDate,lFreezeQty\n"
    "42729,XX,nse_fo,OPTIDX,NIFTY,NIFTY26D0825350PE,PE,NIFTY08DEC2625350.00PE,"
    ",,,,,,,5,65,1481207400,-1,2,2.535e+06,NSE,OPTIDX,1481207400,1801\n"
    "42730,XX,nse_fo,OPTIDX,NIFTY,NIFTY26D0825350CE,CE,NIFTY08DEC2625350.00CE,"
    ",,,,,,,5,65,1481207400,-1,2,2.535e+06,NSE,OPTIDX,1481207400,1801\n"
    "42900,XX,nse_fo,FUTIDX,NIFTY,NIFTY26DECFUT,XX,NIFTY31DEC26FUT,"
    ",,,,,,,5,65,1483194600,-1,2,-100,NSE,FUTIDX,1483194600,1801\n"
    "99999,XX,nse_fo,OPTSTK,RELIANCE,RELIANCE26DEC3000CE,CE,RELIANCE31DEC263000.00CE,"
    ",,,,,,,5,250,1483194600,-1,2,300000,NSE,OPTSTK,1483194600,10000\n"
)


def _dummy_creds() -> KotakCredentials:
    return KotakCredentials(
        api_token="TEST_API_TOKEN_DO_NOT_USE",
        totp_secret="GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ",
        ucc="TESTUCC1",
        mobile="+919999999999",
        mpin="123456",
    )


def _forged_live_policy() -> Dict[str, Any]:
    """Forged live policy dict used ONLY to verify unconditional read-only tripwires."""
    with POLICY_PATH.open("r", encoding="utf-8") as fh:
        policy = json.load(fh)
    policy["mode"] = "live"
    policy["live_execution_enabled"] = True
    return policy


class _MockTransport:
    """Deterministic in-memory HTTP transport recorder for KotakNeoClient unit tests."""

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


class TestPolicyAndReadOnlyTripwires(unittest.TestCase):
    def test_policy_remains_strictly_paper_only_with_kotak_planned_metadata(self) -> None:
        policy = load_policy(POLICY_PATH)
        self.assertEqual(policy["mode"], "paper_only")
        self.assertFalse(policy["live_execution_enabled"])
        self.assertEqual(policy["planned_live_execution_venue"], "kotak_neo_api_v2")
        self.assertEqual(policy["planned_fee_profile"], "kotak_api_zero")

    def test_order_write_methods_make_zero_transport_calls_even_with_forged_live_policy(self) -> None:
        def login_only_handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]):
            del method, headers, body
            if url.endswith("/login/1.0/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                return 200, json.dumps(
                    {"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}}
                )
            raise AssertionError(f"Order write endpoint MUST NEVER be called: {url}")

        tr = _MockTransport(login_only_handler)
        client = KotakNeoClient(
            credentials=_dummy_creds(),
            policy=_forged_live_policy(),
            allow_live_orders=True,
            transport=tr,
            time_fn=lambda: 59.0,
        )
        self.assertFalse(client.live_orders_enabled)

        # Before login: zero transport calls at all
        with self.assertRaises(KotakSafetyError):
            client.place_order(
                exchange_segment="nse_fo",
                trading_symbol="NIFTY26D0825350PE",
                transaction_type="BUY",
                qty=65,
                order_type="LIMIT",
                limit_price=100.0,
                product=ProductType.NRML,
                tag="ORD-000001",
            )
        with self.assertRaises(KotakSafetyError):
            client.modify_order(
                broker_order_id="2501220001",
                exchange_segment="nse_fo",
                trading_symbol="NIFTY26D0825350PE",
                transaction_type="BUY",
                qty=65,
                order_type="LIMIT",
                limit_price=101.0,
                product=ProductType.NRML,
            )
        with self.assertRaises(KotakSafetyError):
            client.cancel_order("2501220001")
        self.assertEqual(len(tr.calls), 0)

        # After login with forged live policy + allow_live_orders=True: still ZERO write transport calls
        client.login()
        self.assertEqual(len(tr.calls), 2)
        with self.assertRaises(KotakSafetyError) as ctx_place:
            client.place_order(
                exchange_segment="nse_fo",
                trading_symbol="NIFTY26D0825350PE",
                transaction_type="BUY",
                qty=65,
                order_type="LIMIT",
                limit_price=100.0,
                product=ProductType.NRML,
                tag="ORD-000002",
            )
        self.assertIn("read-only", str(ctx_place.exception))
        with self.assertRaises(KotakSafetyError) as ctx_mod:
            client.modify_order(
                broker_order_id="2501220001",
                exchange_segment="nse_fo",
                trading_symbol="NIFTY26D0825350PE",
                transaction_type="BUY",
                qty=65,
                order_type="LIMIT",
                limit_price=101.0,
                product=ProductType.NRML,
            )
        self.assertIn("read-only", str(ctx_mod.exception))
        with self.assertRaises(KotakSafetyError) as ctx_cancel:
            client.cancel_order("2501220001")
        self.assertIn("read-only", str(ctx_cancel.exception))
        self.assertEqual(len(tr.calls), 2)


class TestCredentialsTotpAndLogin(unittest.TestCase):
    def test_credentials_env_precedence_keychain_fallback_and_redaction(self) -> None:
        kc_store = {
            "api_token": "KC_TOK",
            "totp_secret": "KC_TOTP",
            "ucc": "KC_UCC",
            "mobile": "KC_MOB",
            "mpin": "KC_MPIN",
        }
        creds = KotakCredentials.load(
            env={"KOTAK_API_TOKEN": "ENV_TOK", "KOTAK_UCC": "ENV_UCC"},
            keychain_lookup=lambda svc, acct: kc_store.get(acct, ""),
        )
        self.assertEqual(creds.api_token, "ENV_TOK")
        self.assertEqual(creds.ucc, "ENV_UCC")
        self.assertEqual(creds.totp_secret, "KC_TOTP")
        self.assertEqual(creds.mobile, "KC_MOB")
        self.assertEqual(creds.mpin, "KC_MPIN")
        # Redacted repr must never expose secrets
        r = repr(creds)
        for secret_val in ("ENV_TOK", "ENV_UCC", "KC_TOTP", "KC_MOB", "KC_MPIN"):
            self.assertNotIn(secret_val, r)

        with self.assertRaises(KotakAuthError) as ctx:
            KotakCredentials.load(env={}, keychain_lookup=lambda _s, _a: "")
        self.assertIn("KOTAK_API_TOKEN", str(ctx.exception))

    def test_rfc6238_totp_vectors(self) -> None:
        secret = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"
        self.assertEqual(generate_totp(secret, for_time=59, digits=8), "94287082")
        self.assertEqual(generate_totp(secret, for_time=59, digits=6), "287082")
        self.assertEqual(generate_totp(secret, for_time=1111111109, digits=6), "081804")
        self.assertEqual(
            generate_totp("gezd gnbv gy3t qojq gezd gnbv gy3t qojq", for_time=59, digits=6),
            "287082",
        )

    def test_mocked_two_step_login_and_readonly_endpoints(self) -> None:
        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]):
            if url.endswith("/login/1.0/tradeApiLogin"):
                self.assertEqual(method, "POST")
                self.assertEqual(headers["Authorization"], "TEST_API_TOKEN_DO_NOT_USE")
                self.assertEqual(headers["neo-fin-key"], "neotradeapi")
                data = json.loads(body.decode("utf-8"))
                self.assertEqual(data["totp"], "287082")
                return 200, json.dumps({"data": {"token": "VIEW_TOK", "sid": "VIEW_SID"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                self.assertEqual(headers["Auth"], "VIEW_TOK")
                self.assertEqual(headers["sid"], "VIEW_SID")
                return 200, json.dumps(
                    {
                        "data": {
                            "token": "TRD_TOK",
                            "sid": "TRD_SID",
                            "baseUrl": "https://e43.kotaksecurities.com",
                            "hsServerId": "H1",
                            "dataCenter": "E43",
                        }
                    }
                )
            if "/quick/user/positions" in url:
                self.assertIn("sId=H1", url)
                self.assertEqual(headers["Auth"], "TRD_TOK")
                self.assertEqual(headers["Sid"], "TRD_SID")
                return 200, json.dumps({"stCode": 5203, "errMsg": "No Data", "stat": "Not_Ok"})
            if "/quick/user/orders" in url:
                return 200, json.dumps({"stCode": 5203, "errMsg": "No Data", "stat": "Not_Ok"})
            if "/quick/user/limits" in url:
                self.assertEqual(method, "POST")
                self.assertEqual(_decode_jdata(body), {"seg": "ALL", "exch": "ALL", "prod": "ALL"})
                return 200, json.dumps({"stat": "Ok", "Net": "125000.00", "MarginUsed": "0.00"})
            raise AssertionError(f"Unexpected call: {method} {url}")

        tr = _MockTransport(handler)
        client = KotakNeoClient(
            credentials=_dummy_creds(),
            policy=load_policy(POLICY_PATH),
            allow_live_orders=False,
            transport=tr,
            time_fn=lambda: 59.0,
        )
        sess = client.login()
        self.assertEqual(sess.base_url_host, "e43.kotaksecurities.com")
        self.assertEqual(sess.server_id, "H1")
        self.assertNotIn("TRD_TOK", repr(sess))
        self.assertNotIn("TRD_SID", repr(sess))

        self.assertEqual(client.fetch_positions(), [])
        self.assertEqual(client.fetch_orders(), [])
        limits = client.fetch_limits()
        self.assertEqual(limits["Net"], "125000.00")

    def test_untrusted_base_url_and_http_redirects_blocked(self) -> None:
        def evil_base_handler(method, url, headers, body):
            del method, headers, body
            if url.endswith("/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            return 200, json.dumps(
                {"data": {"token": "TT", "sid": "TS", "baseUrl": "https://evil.example.com"}}
            )

        c_evil = KotakNeoClient(
            credentials=_dummy_creds(),
            policy=load_policy(POLICY_PATH),
            transport=_MockTransport(evil_base_handler),
            time_fn=lambda: 59.0,
        )
        with self.assertRaises(KotakAuthError):
            c_evil.login()

        with self.assertRaises(urllib.error.HTTPError) as ctx:
            _NoRedirectHandler().redirect_request(
                urllib.request.Request("https://e43.kotaksecurities.com/quick/user/orders"),
                None,
                302,
                "Found",
                {},
                "https://evil.example/",
            )
        self.assertEqual(ctx.exception.code, 302)


class TestScripMasterParsingAndNormalization(unittest.TestCase):
    def test_parse_real_format_nse_fo_csv_and_registry_merge(self) -> None:
        opts = parse_nse_fo_csv(SAMPLE_NSE_FO_CSV, underlying="NIFTY", include_futures=False)
        self.assertEqual(len(opts), 2)
        pe = next(i for i in opts if i.right == OptionRight.PE)
        ce = next(i for i in opts if i.right == OptionRight.CE)

        self.assertEqual(pe.canonical_id, "NFO:OPT:NIFTY:2026-12-08:25350:PE")
        self.assertEqual(pe.kotak_symbol, "NIFTY26D0825350PE")
        self.assertEqual(pe.kotak_segment, "nse_fo")
        self.assertEqual(pe.kotak_token, "42729")
        self.assertEqual(pe.lot_size, 65)
        self.assertEqual(pe.freeze_quantity, 1755)  # 1801 floored to legal 27 * 65
        self.assertEqual(pe.tick_size, 0.05)
        self.assertEqual(ce.canonical_id, "NFO:OPT:NIFTY:2026-12-08:25350:CE")

        with_futs = parse_nse_fo_csv(SAMPLE_NSE_FO_CSV, underlying="NIFTY", include_futures=True)
        self.assertEqual(len(with_futs), 3)

        reg = InstrumentRegistry()
        pre_existing = make_index_option(
            "NIFTY",
            "2026-12-08",
            25350,
            OptionRight.PE,
            65,
            1755,
            upstox_key="NSE_FO|42729",
        )
        reg.register(pre_existing)

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]):
            del method, headers, body
            if url.endswith("/login/1.0/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                return 200, json.dumps(
                    {"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}}
                )
            if "masterscrip/file-paths" in url:
                return 200, json.dumps(
                    {"data": {"filesPaths": ["https://lapi.kotaksecurities.com/test/nse_fo.csv"]}}
                )
            if url.endswith("nse_fo.csv"):
                return 200, SAMPLE_NSE_FO_CSV
            raise AssertionError(url)

        client = KotakNeoClient(
            credentials=_dummy_creds(),
            policy=load_policy(POLICY_PATH),
            transport=_MockTransport(handler),
            time_fn=lambda: 59.0,
        )
        client.login()
        loaded = client.load_nifty_option_symbols(registry=reg)
        self.assertEqual(len(loaded), 2)
        self.assertEqual(client.last_scrip_master_source, "api")

        by_kotak = reg.from_kotak_symbol("NIFTY26D0825350PE", kotak_segment="nse_fo")
        self.assertIsNotNone(by_kotak)
        assert by_kotak is not None
        self.assertEqual(by_kotak.canonical_id, "NFO:OPT:NIFTY:2026-12-08:25350:PE")
        self.assertEqual(by_kotak.upstox_key, "NSE_FO|42729")
        self.assertIsNotNone(reg.from_upstox_key("NSE_FO|42729"))

    def test_scrip_master_falls_back_to_public_lapi_when_api_returns_424(self) -> None:
        ts = datetime(2026, 11, 26, 1, 0, 0, tzinfo=IST).timestamp()

        def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]):
            del method, headers, body
            if url.endswith("/login/1.0/tradeApiLogin"):
                return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
            if url.endswith("/login/1.0/tradeApiValidate"):
                return 200, json.dumps(
                    {"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}}
                )
            if "masterscrip/file-paths" in url:
                return 424, '{"error":true,"message":"bridge error"}'
            if "2026-11-26/transformed/nse_fo.csv" in url:
                return 403, "<Error><Code>AccessDenied</Code></Error>"
            if "2026-11-25/transformed/nse_fo.csv" in url:
                return 200, SAMPLE_NSE_FO_CSV
            raise AssertionError(url)

        client = KotakNeoClient(
            credentials=_dummy_creds(),
            policy=load_policy(POLICY_PATH),
            transport=_MockTransport(handler),
            time_fn=lambda: ts,
        )
        client.login()
        opts = client.load_nifty_option_symbols()
        self.assertEqual(client.last_scrip_master_source, "lapi_fallback")
        self.assertEqual(len(opts), 2)

    def test_bse_fo_unix_expiry_monthly_vs_weekly_and_bom_csv(self) -> None:
        self.assertEqual(
            _parse_kotak_expiry_date("1796724000", segment="bse_fo", reference_year=2026),
            "2026-12-08",
        )
        bom_csv = "\ufeff" + SAMPLE_NSE_FO_CSV + (
            "42731,XX,nse_fo,OPTIDX,NIFTY,NIFTY26DEC25350PE,PE,NIFTY31DEC2625350.00PE,"
            ",,,,,,,5,65,1483194600,-1,2,2.535e+06,NSE,OPTIDX,1483194600,1801\n"
        )
        insts = parse_nse_fo_csv(bom_csv, underlying="NIFTY")
        by_sym = {i.kotak_symbol: i for i in insts}
        self.assertTrue(by_sym["NIFTY26D0825350PE"].is_weekly)
        self.assertFalse(by_sym["NIFTY26DEC25350PE"].is_weekly)
        self.assertEqual(by_sym["NIFTY26D0825350PE"].kotak_token, "42729")

    def test_segment_product_and_position_normalization(self) -> None:
        self.assertEqual(_normalize_kotak_segment("NFO"), "nse_fo")
        self.assertEqual(_normalize_kotak_segment("NSE"), "nse_cm")
        self.assertEqual(_validate_product_for_segment(ProductType.NRML, "nfo"), "NRML")
        self.assertEqual(_validate_product_for_segment(ProductType.MIS, "nse"), "MIS")
        with self.assertRaises(KotakSafetyError):
            _validate_product_for_segment(ProductType.MIS, "nse_fo")
        with self.assertRaises(KotakSafetyError):
            _validate_product_for_segment(ProductType.NRML, "nse_cm")

        reg = InstrumentRegistry()
        for inst in parse_nse_fo_csv(SAMPLE_NSE_FO_CSV, underlying="NIFTY"):
            reg.register(inst)
        pe_id = "NFO:OPT:NIFTY:2026-12-08:25350:PE"
        ce_id = "NFO:OPT:NIFTY:2026-12-08:25350:CE"

        # Clean NRML position + unmapped position + CNC ignored
        raw_clean = [
            {
                "exSeg": "nse_fo",
                "trdSym": "NIFTY26D0825350PE",
                "prod": "NRML",
                "cfBuyQty": "0",
                "flBuyQty": "65",
                "cfSellQty": "0",
                "flSellQty": "0",
            },
            {
                "exSeg": "nse_fo",
                "trdSym": "BANKNIFTY26D0852000CE",
                "cfBuyQty": "0",
                "flBuyQty": "0",
                "cfSellQty": "0",
                "flSellQty": "30",
            },
            {"exSeg": "nse_cm", "trdSym": "RELIANCE-EQ", "prod": "CNC", "flBuyQty": "10"},
        ]
        self.assertEqual(compute_kotak_position_net_qty(raw_clean[1]), -30)
        norm = normalize_kotak_positions(raw_clean, reg)
        self.assertEqual(norm[pe_id], 65)
        self.assertEqual(norm["UNMAPPED_KOTAK:nse_fo:BANKNIFTY26D0852000CE"], -30)
        self.assertNotIn("UNMAPPED_KOTAK:nse_cm:RELIANCE-EQ", norm)

        # Product mismatch (MIS on option) and cross-product conflict (NRML -65 vs MIS +65)
        raw_conflicts = [
            {"exSeg": "nse_fo", "trdSym": "NIFTY26D0825350CE", "prod": "MIS", "flBuyQty": "65"},
            {"exSeg": "nse_fo", "trdSym": "NIFTY26D0825350PE", "prod": "NRML", "flSellQty": "65"},
            {"exSeg": "nse_fo", "trdSym": "NIFTY26D0825350PE", "prod": "MIS", "flBuyQty": "65"},
        ]
        norm_c = normalize_kotak_positions(raw_conflicts, reg)
        self.assertEqual(norm_c[f"{ce_id}:PRODUCT_MISMATCH:MIS"], 65)
        self.assertEqual(norm_c[f"{pe_id}:PRODUCT_CONFLICT:NRML"], -65)
        self.assertEqual(norm_c[f"{pe_id}:PRODUCT_CONFLICT:MIS"], 65)


class TestScripMasterHygieneAndRegistryAliasCleanup(unittest.TestCase):
    def test_off_origin_and_non_https_scrip_master_csv_urls_rejected_before_http(self) -> None:
        bad_urls = [
            "http://lapi.kotaksecurities.com/wso2-scripmaster/nse_fo.csv",
            "https://evil.example/nse_fo.csv",
            "https://lapi.kotaksecurities.com.evil.com/nse_fo.csv",
            "https://user:pass@lapi.kotaksecurities.com/nse_fo.csv",
            "https://lapi.kotaksecurities.com:8443/nse_fo.csv",
        ]
        for bad_url in bad_urls:
            csv_downloads = 0

            def handler(method: str, url: str, headers: Dict[str, str], body: Optional[bytes]):
                nonlocal csv_downloads
                del method, headers, body
                if url.endswith("/login/1.0/tradeApiLogin"):
                    return 200, json.dumps({"data": {"token": "VT", "sid": "VS"}})
                if url.endswith("/login/1.0/tradeApiValidate"):
                    return 200, json.dumps(
                        {"data": {"token": "TT", "sid": "TS", "baseUrl": "https://e43.kotaksecurities.com"}}
                    )
                if "masterscrip/file-paths" in url:
                    return 200, json.dumps({"data": {"filesPaths": [bad_url]}})
                csv_downloads += 1
                raise AssertionError(f"Must NEVER fetch untrusted CSV URL: {url}")

            client = KotakNeoClient(
                credentials=_dummy_creds(),
                policy=load_policy(POLICY_PATH),
                transport=_MockTransport(handler),
                time_fn=lambda: 59.0,
            )
            client.login()
            with self.assertRaises(KotakSafetyError):
                client.load_nifty_option_symbols()
            self.assertEqual(csv_downloads, 0)

    def test_invalid_expiry_nan_tick_and_infinite_or_huge_precision_rejected(self) -> None:
        self.assertIsNone(_parse_kotak_expiry_date("2026-99-99", ref_key="NIFTY08DEC2625350.00PE"))
        self.assertIsNone(_parse_kotak_expiry_date("2026-02-30", ref_key="NIFTY08DEC2625350.00PE"))
        self.assertIsNone(_parse_kotak_expiry_date("", ref_key="NIFTY31FEB2625350.00PE"))

        header = (
            "pSymbol,pGroup,pExchSeg,pInstType,pSymbolName,pTrdSymbol,pOptionType,pScripRefKey,"
            "dTickSize,lLotSize,lExpiryDate,lPrecision,dStrikePrice,lFreezeQty\n"
        )
        corrupt_csv = (
            header
            + "50001,XX,nse_fo,OPTIDX,NIFTY,NIFTY26BADEXP,PE,NIFTY08DEC2625350.00PE,5,65,2026-99-99,2,2535000,1755\n"
            + "50002,XX,nse_fo,OPTIDX,NIFTY,NIFTY26NANTICK,PE,NIFTY08DEC2625350.00PE,NaN,65,2026-12-08,2,2535000,1755\n"
            + "50003,XX,nse_fo,OPTIDX,NIFTY,NIFTY26INFTICK,PE,NIFTY08DEC2625350.00PE,inf,65,2026-12-08,2,2535000,1755\n"
            + "50004,XX,nse_fo,OPTIDX,NIFTY,NIFTY26INFPREC,PE,NIFTY08DEC2625350.00PE,5,65,2026-12-08,inf,2535000,1755\n"
            + "50005,XX,nse_fo,OPTIDX,NIFTY,NIFTY26HUGEPREC,PE,NIFTY08DEC2625350.00PE,5,65,2026-12-08,9999999,2535000,1755\n"
            + "50006,XX,nse_fo,OPTIDX,NIFTY,NIFTY26FRACPREC,PE,NIFTY08DEC2625350.00PE,5,65,2026-12-08,2.5,2535000,1755\n"
            + "50007,XX,nse_fo,OPTIDX,NIFTY,NIFTY26D0825400CE,CE,NIFTY08DEC2625400.00CE,5,65,2026-12-08,2,2540000,1755\n"
        )
        insts = parse_nse_fo_csv(corrupt_csv, underlying="NIFTY")
        self.assertEqual(len(insts), 1)
        self.assertEqual(insts[0].kotak_symbol, "NIFTY26D0825400CE")
        self.assertEqual(insts[0].tick_size, 0.05)

    def test_conflicting_symbol_and_token_mappings_rejected(self) -> None:
        header = (
            "pSymbol,pGroup,pExchSeg,pInstType,pSymbolName,pTrdSymbol,pOptionType,pScripRefKey,"
            "dTickSize,lLotSize,lExpiryDate,lPrecision,dStrikePrice,lFreezeQty\n"
        )
        csv_conflict_cid = (
            header
            + "42729,XX,nse_fo,OPTIDX,NIFTY,NIFTY26D0825350PE,PE,NIFTY08DEC2625350.00PE,5,65,2026-12-08,2,2535000,1755\n"
            + "42999,XX,nse_fo,OPTIDX,NIFTY,NIFTY26D0825350PE,PE,NIFTY08DEC2625350.00PE,5,65,2026-12-08,2,2535000,1755\n"
        )
        with self.assertRaises(KotakSafetyError):
            parse_nse_fo_csv(csv_conflict_cid, underlying="NIFTY")

        csv_conflict_sym = (
            header
            + "42729,XX,nse_fo,OPTIDX,NIFTY,NIFTY26D08DUP,PE,NIFTY08DEC2625350.00PE,5,65,2026-12-08,2,2535000,1755\n"
            + "42730,XX,nse_fo,OPTIDX,NIFTY,NIFTY26D08DUP,CE,NIFTY08DEC2625350.00CE,5,65,2026-12-08,2,2535000,1755\n"
        )
        with self.assertRaises(KotakSafetyError):
            parse_nse_fo_csv(csv_conflict_sym, underlying="NIFTY")

        csv_conflict_tok = (
            header
            + "42729,XX,nse_fo,OPTIDX,NIFTY,NIFTY26D0825350PE,PE,NIFTY08DEC2625350.00PE,5,65,2026-12-08,2,2535000,1755\n"
            + "42729,XX,nse_fo,OPTIDX,NIFTY,NIFTY26D0825350CE,CE,NIFTY08DEC2625350.00CE,5,65,2026-12-08,2,2535000,1755\n"
        )
        with self.assertRaises(KotakSafetyError):
            parse_nse_fo_csv(csv_conflict_tok, underlying="NIFTY")

    def test_instrument_registry_reregister_atomically_cleans_superseded_aliases(self) -> None:
        reg = InstrumentRegistry()
        v1 = make_index_option(
            "NIFTY",
            "2026-12-08",
            25350.0,
            OptionRight.PE,
            65,
            1755,
            upstox_key="NSE_FO|OLD_UPSTOX",
            zerodha_symbol="NFO:OLD_ZERODHA",
            kotak_symbol="NIFTY26OLDPE",
            kotak_segment="nse_fo",
            kotak_token="11111",
        )
        reg.register(v1)
        self.assertIs(reg.from_upstox_key("NSE_FO|OLD_UPSTOX"), v1)
        self.assertIs(reg.from_zerodha_symbol("NFO:OLD_ZERODHA"), v1)
        self.assertIs(reg.from_kotak_symbol("NIFTY26OLDPE", kotak_segment="nse_fo"), v1)
        self.assertIs(reg.from_kotak_token("11111", kotak_segment="nse_fo"), v1)

        v2 = make_index_option(
            "NIFTY",
            "2026-12-08",
            25350.0,
            OptionRight.PE,
            65,
            1755,
            upstox_key="NSE_FO|NEW_UPSTOX",
            zerodha_symbol="NFO:NEW_ZERODHA",
            kotak_symbol="NIFTY26NEWPE",
            kotak_segment="nse_fo",
            kotak_token="22222",
        )
        reg.register(v2)

        self.assertIsNone(reg.from_upstox_key("NSE_FO|OLD_UPSTOX"))
        self.assertIsNone(reg.from_zerodha_symbol("NFO:OLD_ZERODHA"))
        self.assertIsNone(reg.from_kotak_symbol("NIFTY26OLDPE"))
        self.assertIsNone(reg.from_kotak_symbol("NIFTY26OLDPE", kotak_segment="nse_fo"))
        self.assertIsNone(reg.from_kotak_token("11111"))
        self.assertIsNone(reg.from_kotak_token("11111", kotak_segment="nse_fo"))

        self.assertIs(reg.find(v2.canonical_id), v2)
        self.assertIs(reg.from_upstox_key("NSE_FO|NEW_UPSTOX"), v2)
        self.assertIs(reg.from_zerodha_symbol("NFO:NEW_ZERODHA"), v2)
        self.assertIs(reg.from_kotak_symbol("NIFTY26NEWPE", kotak_segment="nse_fo"), v2)
        self.assertIs(reg.from_kotak_token("22222", kotak_segment="nse_fo"), v2)

        # Shared multi-segment token & symbol: re-registering one instrument must repoint
        # the unqualified index to the other still-registered owner instead of returning None!
        nfo_inst = make_index_option(
            "NIFTY",
            "2026-12-08",
            25500.0,
            OptionRight.CE,
            65,
            1755,
            exchange=Exchange.NFO,
            kotak_symbol="SHARED_SYM",
            kotak_segment="nse_fo",
            kotak_token="77777",
        )
        bfo_inst = make_index_option(
            "NIFTY",
            "2026-12-08",
            25500.0,
            OptionRight.CE,
            65,
            1755,
            exchange=Exchange.BFO,
            kotak_symbol="SHARED_SYM",
            kotak_segment="bse_fo",
            kotak_token="77777",
        )
        reg.register(nfo_inst)
        reg.register(bfo_inst)
        bfo_moved = make_index_option(
            "NIFTY",
            "2026-12-08",
            25500.0,
            OptionRight.CE,
            65,
            1755,
            exchange=Exchange.BFO,
            kotak_symbol="MOVED_SYM",
            kotak_segment="bse_fo",
            kotak_token="88888",
        )
        bfo_moved = Instrument(
            canonical_id=bfo_moved.canonical_id,
            exchange=bfo_moved.exchange,
            segment=bfo_moved.segment,
            symbol="NIFTY_BFO_MOVED_CE",
            tick_size=bfo_moved.tick_size,
            lot_size=bfo_moved.lot_size,
            freeze_quantity=bfo_moved.freeze_quantity,
            underlying=bfo_moved.underlying,
            expiry=bfo_moved.expiry,
            strike=bfo_moved.strike,
            right=bfo_moved.right,
            is_weekly=bfo_moved.is_weekly,
            kotak_symbol=bfo_moved.kotak_symbol,
            kotak_segment=bfo_moved.kotak_segment,
            kotak_token=bfo_moved.kotak_token,
        )
        reg.register(bfo_moved)
        self.assertIs(reg.from_kotak_token("77777"), nfo_inst)
        self.assertIs(reg.from_kotak_symbol("SHARED_SYM"), nfo_inst)
        self.assertIs(reg.from_symbol(nfo_inst.symbol), nfo_inst)

    def test_m1_review_kotak_malformed_expiry_no_fallback_and_conflicting_specs(self) -> None:
        bad_exp_csv = (
            "pSymbolName,pInstType,pTrdSymbol,pExchSeg,pSymbol,lExpiryDate,pScripRefKey,"
            "lPrecision,lLotSize,lFreezeQty,dTickSize,pOptionType,dStrikePrice\n"
            "NIFTY,OPTIDX,NIFTY26D0825350PE,nse_fo,44101,not-a-date,NIFTY08DEC2625350PE,"
            "2,65,1755,5,PE,2535000\n"
        )
        self.assertEqual(parse_nse_fo_csv(bad_exp_csv, underlying="NIFTY"), [])

        conflict_csv = (
            "pSymbolName,pInstType,pTrdSymbol,pExchSeg,pSymbol,lExpiryDate,pScripRefKey,"
            "lPrecision,lLotSize,lFreezeQty,dTickSize,pOptionType,dStrikePrice\n"
            "NIFTY,OPTIDX,NIFTY26D0825350PE,nse_fo,44101,2026-12-08,NIFTY08DEC2625350PE,"
            "2,65,1755,5,PE,2535000\n"
            "NIFTY,OPTIDX,NIFTY26D0825350PE,nse_fo,44101,2026-12-08,NIFTY08DEC2625350PE,"
            "2,75,1755,5,PE,2535000\n"
        )
        with self.assertRaises(KotakSafetyError):
            parse_nse_fo_csv(conflict_csv, underlying="NIFTY")


if __name__ == "__main__":
    unittest.main()
