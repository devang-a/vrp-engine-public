//! Native process-boundary integration tests for `daytrader-cli engine-batch`
//! and shared paper-policy enforcement across CLI subcommands.

use serde_json::{json, Value};
use std::io::Write;
use std::process::{Command, Stdio};
use std::thread;

fn cli_bin() -> &'static str {
    env!("CARGO_BIN_EXE_daytrader-cli")
}

/// Write arbitrary raw bytes to `engine-batch` on a background thread while draining
/// stdout/stderr concurrently so large batches can never deadlock on full OS pipe buffers.
fn run_batch_raw_bytes(payload: Vec<u8>) -> Vec<Value> {
    let mut child = Command::new(cli_bin())
        .arg("engine-batch")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn daytrader-cli engine-batch");
    let mut stdin = child.stdin.take().expect("stdin handle");
    let writer = thread::spawn(move || {
        stdin.write_all(&payload).expect("write raw batch payload");
        drop(stdin);
    });
    let output = child.wait_with_output().expect("wait for engine-batch");
    writer.join().expect("stdin writer thread panicked");
    assert!(
        output.status.success(),
        "engine-batch exited non-zero: stderr={}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("utf8 stdout");
    stdout
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).expect("valid response json"))
        .collect()
}

fn run_batch(lines: &[String]) -> Vec<Value> {
    let mut payload = Vec::new();
    for line in lines {
        payload.extend_from_slice(line.as_bytes());
        payload.push(b'\n');
    }
    run_batch_raw_bytes(payload)
}

#[test]
fn protocol_errors_malformed_json_unknown_version_unknown_op_and_invalid_inputs() {
    let lines = vec![
        "{not valid json".to_string(),
        json!({"version": 2, "id": "ver-bad", "op": "fees", "args": {}}).to_string(),
        json!({"version": 1, "id": "op-bad", "op": "submit_live_order", "args": {}}).to_string(),
        json!({"version": 1, "id": "bad-qty", "op": "fees", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "SELL",
            "qty": 0,
            "price_scaled": 1_000_000,
            "fee_profile": "zerodha_20"
        }})
        .to_string(),
        json!({"version": 1, "id": "bad-price", "op": "fees", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "SELL",
            "qty": 65,
            "price_scaled": -500,
            "fee_profile": "zerodha_20"
        }})
        .to_string(),
        json!({"version": 1, "id": "float-qty", "op": "fees", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "SELL",
            "qty": 65.5,
            "price_scaled": 1_000_000,
            "fee_profile": "zerodha_20"
        }})
        .to_string(),
        json!({"version": 1, "id": "unknown-field", "op": "black76", "args": {
            "forward": 25600.0,
            "strike": 25600.0,
            "tte_years": 0.02,
            "iv": 0.15,
            "right": "CE",
            "extra_field": 1
        }})
        .to_string(),
        json!({"version": 1, "id": "neg-tte", "op": "black76", "args": {
            "forward": 25600.0,
            "strike": 25600.0,
            "tte_years": -0.01,
            "iv": 0.15,
            "right": "CE"
        }})
        .to_string(),
    ];

    let res = run_batch(&lines);
    assert_eq!(res.len(), lines.len());

    assert_eq!(res[0]["ok"], false);
    assert_eq!(res[0]["error"]["code"], "INVALID_JSON");

    assert_eq!(res[1]["id"], "ver-bad");
    assert_eq!(res[1]["ok"], false);
    assert_eq!(res[1]["error"]["code"], "UNSUPPORTED_VERSION");

    assert_eq!(res[2]["id"], "op-bad");
    assert_eq!(res[2]["ok"], false);
    assert_eq!(res[2]["error"]["code"], "UNKNOWN_OP");

    for r in &res[3..] {
        assert_eq!(r["version"], 1);
        assert_eq!(r["ok"], false);
        assert_eq!(r["error"]["code"], "INVALID_INPUT", "unexpected resp: {r}");
    }
}

#[test]
fn framing_duplicate_keys_invalid_utf8_oversized_overflow_and_no_trailing_newline() {
    let mut payload = Vec::new();
    // 1. Duplicate top-level key
    payload.extend_from_slice(
        br#"{"version":1,"id":"dup-top","id":"dup-top-2","op":"fees","args":{}}"#,
    );
    payload.push(b'\n');
    // 2. Duplicate nested key inside args
    payload.extend_from_slice(
        br#"{"version":1,"id":"dup-nested","op":"black76","args":{"forward":25500.0,"forward":25600.0,"strike":25500.0,"tte_years":0.02,"iv":0.15,"right":"CE"}}"#,
    );
    payload.push(b'\n');
    // 3. Out-of-range numeric literal (1e400) with a nested "id" must NOT echo nested id
    payload.extend_from_slice(
        br#"{"version":1,"args":{"id":"nested-spoof","forward":1e400},"id":"real-id","op":"black76"}"#,
    );
    payload.push(b'\n');
    // 4. Invalid UTF-8 line followed by a valid request (batch must NOT abort!)
    payload.extend_from_slice(b"\xff\xfe{\"invalid\":\"utf8\"}\n");
    // 5. Oversized line (> 16 MiB) must emit FRAME_TOO_LARGE and continue cleanly
    payload.extend_from_slice(br#"{"version":1,"id":"huge","op":"fees","args":{"pad":""#);
    payload.resize(payload.len() + (16 * 1024 * 1024 + 64), b'a');
    payload.extend_from_slice(br#""}}"#);
    payload.push(b'\n');
    // 6. Final valid line with NO trailing newline
    payload.extend_from_slice(
        br#"{"version":1,"id":"after-errors","op":"fees","args":{"segment":"EQUITY_MIS","exchange":"NSE","side":"SELL","qty":1,"price_scaled":10000,"fee_profile":"zerodha_20"}}"#,
    );

    let res = run_batch_raw_bytes(payload);
    assert_eq!(res.len(), 6, "got responses: {res:?}");

    assert_eq!(res[0]["ok"], false);
    assert_eq!(res[0]["error"]["code"], "INVALID_JSON");

    assert_eq!(res[1]["ok"], false);
    assert_eq!(res[1]["error"]["code"], "INVALID_JSON");

    assert_eq!(res[2]["ok"], false);
    assert_eq!(res[2]["error"]["code"], "INVALID_INPUT");
    assert_eq!(res[2]["id"], "real-id", "must extract top-level id and ignore nested spoof id");

    assert_eq!(res[3]["ok"], false);
    assert_eq!(res[3]["error"]["code"], "INVALID_UTF8");

    assert_eq!(res[4]["ok"], false);
    assert_eq!(res[4]["error"]["code"], "FRAME_TOO_LARGE");

    assert_eq!(res[5]["ok"], true);
    assert_eq!(res[5]["id"], "after-errors");
    assert_eq!(res[5]["result"]["stt"], 0.0003);
}

#[test]
fn fees_incremental_fees_and_indicative_margin_all_profiles() {
    let lines = vec![
        json!({"version": 1, "id": "z-opt", "op": "fees", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "SELL",
            "qty": 65,
            "price_scaled": 1_000_000,
            "fee_profile": "zerodha_20"
        }})
        .to_string(),
        json!({"version": 1, "id": "k-opt", "op": "fees", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "SELL",
            "qty": 65,
            "price_scaled": 1_000_000,
            "fee_profile": "kotak_api_zero"
        }})
        .to_string(),
        json!({"version": 1, "id": "s-opt", "op": "fees", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "SELL",
            "qty": 65,
            "price_scaled": 1_000_000,
            "fee_profile": "shoonya_5"
        }})
        .to_string(),
        json!({"version": 1, "id": "inc-opt-2", "op": "incremental_fees", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "SELL",
            "qty": 65,
            "price_scaled": 1_000_000,
            "fee_profile": "zerodha_20",
            "prior_order_turnover_inr": 6500.0,
            "prior_order_brokerage_inr": 20.0
        }})
        .to_string(),
        // Inconsistent prior fill state (₹20 prior brokerage against ₹0 prior turnover) MUST fail
        json!({"version": 1, "id": "inc-forged", "op": "incremental_fees", "args": {
            "segment": "EQUITY_MIS",
            "exchange": "NSE",
            "side": "BUY",
            "qty": 100,
            "price_scaled": 10_000_000,
            "fee_profile": "zerodha_20",
            "prior_order_turnover_inr": 0.0,
            "prior_order_brokerage_inr": 20.0
        }})
        .to_string(),
        json!({"version": 1, "id": "m-buy", "op": "indicative_margin", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "BUY",
            "qty": 65,
            "price_scaled": 1_000_000,
            "spot_price_scaled": 256_000_000,
            "is_expiry_day": true,
            "has_protective_hedge": false
        }})
        .to_string(),
        json!({"version": 1, "id": "m-naked", "op": "indicative_margin", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "SELL",
            "qty": 65,
            "price_scaled": 1_000_000,
            "spot_price_scaled": 256_000_000,
            "is_expiry_day": true,
            "has_protective_hedge": false
        }})
        .to_string(),
        json!({"version": 1, "id": "m-hedged", "op": "indicative_margin", "args": {
            "segment": "INDEX_OPTION",
            "exchange": "NFO",
            "side": "SELL",
            "qty": 65,
            "price_scaled": 1_000_000,
            "spot_price_scaled": 256_000_000,
            "is_expiry_day": true,
            "has_protective_hedge": true
        }})
        .to_string(),
    ];

    let res = run_batch(&lines);
    assert_eq!(res.len(), 8);
    assert_eq!(res[0]["result"]["brokerage"], 20.0);
    assert_eq!(res[0]["result"]["stt"], 9.75);
    assert_eq!(res[1]["result"]["brokerage"], 0.0);
    assert_eq!(res[2]["result"]["brokerage"], 5.0);
    // Partial fill #2 on option charges ₹0 incremental brokerage
    assert_eq!(res[3]["result"]["brokerage"], 0.0);
    // Forged prior brokerage rejected
    assert_eq!(res[4]["ok"], false);
    assert_eq!(res[4]["error"]["code"], "INVALID_INPUT");

    let m_buy = res[5]["result"]["required_margin_inr"].as_f64().unwrap();
    let m_naked = res[6]["result"]["required_margin_inr"].as_f64().unwrap();
    let m_hedged = res[7]["result"]["required_margin_inr"].as_f64().unwrap();
    assert_eq!(m_buy, 6500.0);
    assert!(m_naked > m_hedged * 2.5);
}

#[test]
fn black76_put_call_parity_and_iv_solved_vs_no_solution_vs_invalid() {
    let t: f64 = 7.0 / 365.0;
    let t_1s: f64 = 1.0 / (365.0 * 86_400.0);
    let lines = vec![
        json!({"version": 1, "id": "ce", "op": "black76", "args": {
            "forward": 25650.0, "strike": 25500.0, "tte_years": t, "iv": 0.16, "right": "CE", "rate": 0.065
        }})
        .to_string(),
        json!({"version": 1, "id": "pe", "op": "black76", "args": {
            "forward": 25650.0, "strike": 25500.0, "tte_years": t, "iv": 0.16, "right": "PE", "rate": 0.065
        }})
        .to_string(),
        // Valid quote outside upper bound -> ok: true, status: no_solution
        json!({"version": 1, "id": "iv-nosol", "op": "implied_volatility", "args": {
            "option_price": 30000.0, "forward": 25650.0, "strike": 25500.0, "tte_years": t, "right": "CE", "rate": 0.065
        }})
        .to_string(),
        // Sub-intrinsic near-expiry quote (99.9999995 < 100.0) -> MUST be no_solution, never ~150% IV
        json!({"version": 1, "id": "iv-sub-intrinsic", "op": "implied_volatility", "args": {
            "option_price": 99.9999995, "forward": 25600.0, "strike": 25500.0, "tte_years": t_1s, "right": "CE", "rate": 0.0
        }})
        .to_string(),
        // Invalid negative price -> ok: false, code: INVALID_INPUT
        json!({"version": 1, "id": "iv-invalid", "op": "implied_volatility", "args": {
            "option_price": -5.0, "forward": 25650.0, "strike": 25500.0, "tte_years": t, "right": "CE", "rate": 0.065
        }})
        .to_string(),
    ];
    let res = run_batch(&lines);
    let c_px = res[0]["result"]["price"].as_f64().unwrap();
    let p_px = res[1]["result"]["price"].as_f64().unwrap();
    let expected = (-0.065 * t).exp() * (25650.0 - 25500.0);
    assert!(((c_px - p_px) - expected).abs() < 1e-4);

    assert_eq!(res[2]["ok"], true);
    assert_eq!(res[2]["result"]["status"], "no_solution");
    assert!(res[2]["result"]["iv"].is_null());

    assert_eq!(res[3]["ok"], true);
    assert_eq!(res[3]["result"]["status"], "no_solution");
    assert!(res[3]["result"]["iv"].is_null());

    assert_eq!(res[4]["ok"], false);
    assert_eq!(res[4]["error"]["code"], "INVALID_INPUT");

    // Roundtrip solved IV on exact call price
    let iv_res = run_batch(&[json!({"version": 1, "id": "iv-ok", "op": "implied_volatility", "args": {
        "option_price": c_px, "forward": 25650.0, "strike": 25500.0, "tte_years": t, "right": "CE", "rate": 0.065
    }})
    .to_string()]);
    assert_eq!(iv_res[0]["ok"], true);
    assert_eq!(iv_res[0]["result"]["status"], "solved");
    let solved = iv_res[0]["result"]["iv"].as_f64().unwrap();
    assert!((solved - 0.16).abs() < 1e-3);
}

#[test]
fn vrp_presets_and_daily_study_evaluator() {
    let lines = vec![
        json!({"version": 1, "id": "p-v1", "op": "vrp_presets", "args": {
            "preset": "v1",
            "prior_close_spot": 25500.0,
            "trailing_rv_pct": 11.2,
            "india_vix_pct": 14.5
        }})
        .to_string(),
        json!({"version": 1, "id": "p-v2", "op": "vrp_presets", "args": {
            "preset": "v2",
            "prior_close_spot": 25500.0,
            "trailing_rv_pct": 11.2,
            "india_vix_pct": 14.5
        }})
        .to_string(),
        json!({"version": 1, "id": "p-v3", "op": "vrp_presets", "args": {
            "preset": "v3-smart",
            "prior_close_spot": 25500.0,
            "trailing_rv_pct": 11.2,
            "india_vix_pct": 14.5,
            "blocked_by_macro_event": true,
            "macro_event_reason": "RBI_MPC_DAY",
            "risk_multiplier": 0.5
        }})
        .to_string(),
        json!({"version": 1, "id": "p-v4", "op": "vrp_presets", "args": {
            "preset": "v4-kotak-smart",
            "prior_close_spot": 25500.0,
            "trailing_rv_pct": 11.2,
            "india_vix_pct": 14.5,
            "blocked_by_macro_event": false,
            "risk_multiplier": 0.75
        }})
        .to_string(),
        json!({"version": 1, "id": "p-bad-mult", "op": "vrp_presets", "args": {
            "preset": "v3-smart",
            "risk_multiplier": 1.25
        }})
        .to_string(),
        json!({"version": 1, "id": "study-1", "op": "vrp_study_eval", "args": {
            "trade_date": "2026-07-28",
            "nearest_expiry": "2026-07-28",
            "open_spot": 24000.0,
            "close_spot": 24010.0,
            "day_high": 24250.0,
            "day_low": 23950.0,
            "open_gap_pct": 0.08,
            "entry_vix": 14.0,
            "offset_mode": "fixed",
            "offset_value": 200.0,
            "wing_width": 200.0,
            "min_vix": 10.0,
            "max_vix": 22.0,
            "max_open_gap_pct": 0.50,
            "dte_bucket": "0dte",
            "min_open_credit": 5.0,
            "chain": [
                {"strike": 24200.0, "right": "CE", "open": 30.0, "high": 120.0, "low": 5.0, "close": 10.0},
                {"strike": 24400.0, "right": "CE", "open": 10.0, "high": 40.0, "low": 2.0, "close": 2.0},
                {"strike": 23800.0, "right": "PE", "open": 28.0, "high": 45.0, "low": 4.0, "close": 8.0},
                {"strike": 23600.0, "right": "PE", "open": 8.0, "high": 15.0, "low": 1.0, "close": 1.0}
            ],
            "spread_cal": {
                "ATM_0_75": {"median_spread_inr": 0.175, "median_half_spread_bps": 12.15},
                "NEAR_OTM_100_200": {"median_spread_inr": 0.175, "median_half_spread_bps": 14.67},
                "WING_250_400": {"median_spread_inr": 0.35, "median_half_spread_bps": 20.47},
                "FAR_WING_450_PLUS": {"median_spread_inr": 0.075, "median_half_spread_bps": 35.72}
            },
            "spread_multipliers": [0.0, 1.0, 2.0, 3.0]
        }})
        .to_string(),
        // Duplicate strike/right quote MUST be rejected
        json!({"version": 1, "id": "study-dup", "op": "vrp_study_eval", "args": {
            "trade_date": "2026-07-28",
            "nearest_expiry": "2026-07-28",
            "open_spot": 24000.0,
            "close_spot": 24010.0,
            "open_gap_pct": 0.08,
            "entry_vix": 14.0,
            "offset_mode": "fixed",
            "offset_value": 200.0,
            "wing_width": 200.0,
            "min_vix": 10.0,
            "max_vix": 22.0,
            "max_open_gap_pct": 0.50,
            "dte_bucket": "0dte",
            "chain": [
                {"strike": 24200.0, "right": "CE", "open": 30.0, "high": 120.0, "low": 5.0, "close": 10.0},
                {"strike": 24200.0, "right": "CE", "open": 50.0, "high": 120.0, "low": 5.0, "close": 10.0}
            ],
            "spread_multipliers": [0.0]
        }})
        .to_string(),
    ];

    let res = run_batch(&lines);
    assert_eq!(res[0]["ok"], true);
    assert_eq!(res[0]["result"]["config"]["wing_width_points"], 200.0);
    assert_eq!(res[1]["ok"], true);
    assert_eq!(res[1]["result"]["config"]["wing_width_points"], 250.0);
    assert_eq!(res[1]["result"]["config"]["max_dte_calendar_days"], 0);
    assert_eq!(res[2]["ok"], true);
    assert_eq!(res[2]["result"]["config"]["smart_pricing_enabled"], true);
    assert_eq!(res[2]["result"]["config"]["blocked_by_macro_event"], true);
    assert_eq!(res[2]["result"]["config"]["macro_event_reason"], "RBI_MPC_DAY");
    assert_eq!(res[2]["result"]["config"]["risk_multiplier"], 0.5);

    assert_eq!(res[3]["ok"], true);
    assert_eq!(res[3]["result"]["config"]["wing_width_points"], 250.0);
    assert!(res[3]["result"]["config"]["max_dte_calendar_days"].is_null());
    assert_eq!(res[3]["result"]["config"]["enable_bid_ask_guard"], true);
    assert_eq!(res[3]["result"]["config"]["smart_pricing_enabled"], true);
    assert_eq!(res[3]["result"]["config"]["blocked_by_macro_event"], false);
    assert_eq!(res[3]["result"]["config"]["risk_multiplier"], 0.75);

    assert_eq!(res[4]["ok"], false);
    assert_eq!(res[4]["error"]["code"], "INVALID_INPUT");

    assert_eq!(res[5]["ok"], true);
    assert_eq!(res[5]["result"]["status"], "evaluated");
    let scenarios = res[5]["result"]["scenarios"].as_array().unwrap();
    assert_eq!(scenarios.len(), 4);
    assert!(
        scenarios[0]["net_pnl_inr"].as_f64().unwrap()
            > scenarios[2]["net_pnl_inr"].as_f64().unwrap()
    );

    assert_eq!(res[6]["ok"], false);
    assert_eq!(res[6]["error"]["code"], "INVALID_INPUT");
}

#[test]
fn cli_subcommands_reject_unsafe_or_missing_book_policies() {
    let base_dir = std::env::temp_dir().join(format!(
        "daytrader_policy_boundary_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&base_dir);
    std::fs::create_dir_all(&base_dir).unwrap();

    // 1. Unsafe max_orders_per_second=10 rejected by replay-demo
    let mut bad_ops: Value =
        serde_json::from_str(include_str!("../../../../config/policy.json")).unwrap();
    bad_ops["sebi_and_session"]["max_orders_per_second"] = json!(10);
    let bad_ops_path = base_dir.join("bad_ops.json");
    std::fs::write(&bad_ops_path, serde_json::to_string_pretty(&bad_ops).unwrap()).unwrap();
    let out_ops = Command::new(cli_bin())
        .arg("replay-demo")
        .env("DAYTRADER_POLICY_PATH", &bad_ops_path)
        .output()
        .expect("run replay-demo");
    assert!(!out_ops.status.success());
    assert!(String::from_utf8_lossy(&out_ops.stderr).contains("max_orders_per_second"));

    // 2. Policy missing equity_mis rejected by replay-demo, replay-archive (equity fixture), and paper-session (equity spec)
    let mut fno_only: Value =
        serde_json::from_str(include_str!("../../../../config/policy.json")).unwrap();
    fno_only["books"].as_object_mut().unwrap().remove("equity_mis");
    let fno_only_path = base_dir.join("fno_only.json");
    std::fs::write(&fno_only_path, serde_json::to_string_pretty(&fno_only).unwrap()).unwrap();

    let out_demo = Command::new(cli_bin())
        .arg("replay-demo")
        .env("DAYTRADER_POLICY_PATH", &fno_only_path)
        .output()
        .expect("run replay-demo missing equity_mis");
    assert!(!out_demo.status.success());
    assert!(String::from_utf8_lossy(&out_demo.stderr).contains("equity_mis"));

    // Tiny equity archive day -> replay-archive must fail cleanly (not panic) when equity_mis missing
    let arch_day = base_dir.join("archive").join("date=2026-11-25");
    std::fs::create_dir_all(&arch_day).unwrap();
    let ts_open = daytrader_core::clock::ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0);
    let ts_close = daytrader_core::clock::ist_ymd_hms_to_ns(2026, 11, 25, 9, 16, 0);
    std::fs::write(
        arch_day.join("bars_1m.jsonl"),
        format!(
            "{}\n",
            json!({
                "event_type": "BarEvent",
                "payload": {
                    "ts_open_ns": ts_open,
                    "ts_close_ns": ts_close,
                    "instrument_id": "NSE:EQ:ICICIBANK",
                    "interval_sec": 60,
                    "open": 1200.0,
                    "high": 1205.0,
                    "low": 1198.0,
                    "close": 1202.0,
                    "volume": 5000,
                    "vwap": 1201.0,
                    "oi": 0
                }
            })
        ),
    )
    .unwrap();
    let out_arch = Command::new(cli_bin())
        .args(["replay-archive", base_dir.join("archive").to_str().unwrap()])
        .env("DAYTRADER_POLICY_PATH", &fno_only_path)
        .output()
        .expect("run replay-archive missing equity_mis");
    assert!(!out_arch.status.success());
    let arch_err = String::from_utf8_lossy(&out_arch.stderr);
    assert!(arch_err.contains("equity_mis"), "stderr={arch_err}");

    // Equity-only paper-session spec with fno_only policy must fail cleanly before opening session
    let cli_bytes = std::fs::read(cli_bin()).unwrap();
    let cli_sha = daytrader_core::journal::hash_bytes(&cli_bytes);
    let eq_inst = daytrader_core::instruments::Instrument::equity_mis(
        "ICICIBANK",
        "INE090A01021",
        false,
    );
    let spec = json!({
        "version": 1,
        "session_id": "missing-book-check",
        "purpose": "synthetic_test",
        "start_ns": ts_open,
        "seed": 42,
        "engine_sha256": cli_sha,
        "model_sha256": "0".repeat(64),
        "policy": fno_only,
        "instruments": [eq_inst],
        "market_mode": "minute_bars"
    });
    let spec_path = base_dir.join("spec.json");
    let inputs_path = base_dir.join("inputs.jsonl");
    let db_path = base_dir.join("journal.sqlite");
    std::fs::write(&spec_path, serde_json::to_string_pretty(&spec).unwrap()).unwrap();
    std::fs::write(&inputs_path, "").unwrap();
    let out_ps = Command::new(cli_bin())
        .args([
            "paper-session",
            db_path.to_str().unwrap(),
            spec_path.to_str().unwrap(),
            inputs_path.to_str().unwrap(),
        ])
        .output()
        .expect("run paper-session missing equity_mis");
    assert!(!out_ps.status.success());
    let ps_err = String::from_utf8_lossy(&out_ps.stderr);
    assert!(ps_err.contains("equity_mis"), "stderr={ps_err}");

    // 3. Policy missing index_fno rejected by vrp-condor-stress
    let mut eq_only: Value =
        serde_json::from_str(include_str!("../../../../config/policy.json")).unwrap();
    eq_only["books"].as_object_mut().unwrap().remove("index_fno");
    let eq_only_path = base_dir.join("eq_only.json");
    std::fs::write(&eq_only_path, serde_json::to_string_pretty(&eq_only).unwrap()).unwrap();
    let out_vrp = Command::new(cli_bin())
        .arg("vrp-condor-stress")
        .env("DAYTRADER_POLICY_PATH", &eq_only_path)
        .output()
        .expect("run vrp-condor-stress missing index_fno");
    assert!(!out_vrp.status.success());
    assert!(String::from_utf8_lossy(&out_vrp.stderr).contains("index_fno"));

    let _ = std::fs::remove_dir_all(&base_dir);
}
