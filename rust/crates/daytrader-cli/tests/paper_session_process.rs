//! Native process-boundary adversarial tests for `daytrader-cli paper-session`
//! and `daytrader-cli paper-session-verify`.

use daytrader_core::clock::{ist_ymd_hms_to_ns, NS_PER_SEC};
use daytrader_core::events::{OrderIntentCommand, TickEvent};
use daytrader_core::instruments::{Instrument, Side};
use daytrader_core::journal::{
    hash_bytes, Envelope, MarketMode, ModelOrder, PaperInput, Purpose, SessionSpec,
};
use daytrader_core::money::FixedPrice;
use daytrader_core::orders::OrderType;
use serde_json::Value;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn cli_bin() -> &'static str {
    env!("CARGO_BIN_EXE_daytrader-cli")
}

fn cli_exe_sha256() -> String {
    let bytes = fs::read(cli_bin()).expect("read compiled daytrader-cli binary");
    hash_bytes(&bytes)
}

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let n = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "daytrader_cli_proc_{tag}_{}_{n}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn join(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn build_spec(session_id: &str) -> SessionSpec {
    let policy: Value =
        serde_json::from_str(include_str!("../../../../config/policy.json")).unwrap();
    SessionSpec {
        version: 1,
        session_id: session_id.to_string(),
        purpose: Purpose::SyntheticTest,
        start_ns: ist_ymd_hms_to_ns(2026, 11, 25, 9, 15, 0),
        seed: 42,
        engine_sha256: cli_exe_sha256(),
        model_sha256: hash_bytes(b"process-test-model-v1"),
        policy,
        instruments: vec![Instrument::equity_mis("ICICIBANK", "INE090A01021", false)],
        market_mode: MarketMode::TickQuotes,
        strategy: None,
        allow_multi_day_nrml: false,
    }
}

fn write_spec(path: &Path, spec: &SessionSpec) {
    let raw = serde_json::to_string_pretty(spec).expect("serialize SessionSpec");
    fs::write(path, raw).expect("write spec json");
}

fn write_envelopes(path: &Path, envs: &[Envelope]) {
    let mut buf = String::new();
    for e in envs {
        buf.push_str(&serde_json::to_string(e).expect("serialize envelope"));
        buf.push('\n');
    }
    fs::write(path, buf).expect("write envelopes jsonl");
}

fn tick_env(input_id: &str, ts_ns: i64, ltp: f64, bid: f64, ask: f64, depth: i64) -> Envelope {
    Envelope {
        input_id: input_id.to_string(),
        observed_ns: ts_ns,
        input: PaperInput::Tick(TickEvent {
            ts_event_ns: ts_ns,
            instrument_id: "NSE:EQ:ICICIBANK".to_string(),
            ltp: FixedPrice::from_inr(ltp),
            bid: FixedPrice::from_inr(bid),
            ask: FixedPrice::from_inr(ask),
            bid_qty: depth,
            ask_qty: depth,
            volume: 100_000,
            oi: 0,
            iv: None,
            delta: None,
        }),
    }
}

fn order_env(
    input_id: &str,
    spec: &SessionSpec,
    ts_ns: i64,
    side: Side,
    qty: i64,
    reduce_only: bool,
) -> Envelope {
    Envelope {
        input_id: input_id.to_string(),
        observed_ns: ts_ns,
        input: PaperInput::Order(ModelOrder {
            model_sha256: spec.model_sha256.clone(),
            feature_cutoff_ns: ts_ns,
            produced_ns: ts_ns,
            expires_ns: ts_ns + 10 * NS_PER_SEC,
            intent: OrderIntentCommand {
                ts_ns,
                strategy_id: "proc_model".to_string(),
                instrument_id: "NSE:EQ:ICICIBANK".to_string(),
                side,
                qty,
                order_type: OrderType::Limit,
                limit_price: FixedPrice::ZERO,
                trigger_price: None,
                stop_loss_price: None,
                reduce_only,
                has_protective_hedge: false,
                is_emergency_flatten: false,
                basket_id: None,
                tag: "proc_v1".to_string(),
            },
        }),
    }
}

fn run_cli(args: &[&str]) -> Output {
    Command::new(cli_bin())
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("run daytrader-cli")
}

fn wait_with_timeout(mut child: Child, timeout: Duration) -> Output {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait().expect("poll child status") {
            Some(_) => return child.wait_with_output().expect("collect child output"),
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("child process timed out after {:?}", timeout);
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

fn sample_session_envelopes(spec: &SessionSpec) -> Vec<Envelope> {
    let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
    let t_flat = ist_ymd_hms_to_ns(2026, 11, 25, 15, 12, 0);
    vec![
        tick_env("q-1", t0, 100.0, 99.95, 100.05, 500),
        order_env("ord-1", spec, t0, Side::Buy, 10, false),
        tick_env("q-2", t0 + NS_PER_SEC, 100.10, 100.05, 100.15, 500),
        tick_env("q-3", t0 + 2 * NS_PER_SEC, 100.40, 100.35, 100.45, 500),
        Envelope {
            input_id: "timer-1512".to_string(),
            observed_ns: t_flat,
            input: PaperInput::Timer,
        },
        tick_env("q-4", t_flat + NS_PER_SEC, 100.50, 100.45, 100.55, 500),
        Envelope {
            input_id: "stop-1".to_string(),
            observed_ns: t_flat + 2 * NS_PER_SEC,
            input: PaperInput::Stop,
        },
    ]
}

#[test]
fn batch_vs_single_commit_and_crash_restart_parity() {
    let tmp = TempDirGuard::new("batch_parity");
    let spec = build_spec("proc-batch-parity-2026-11-25");
    let spec_path = tmp.join("spec.json");
    write_spec(&spec_path, &spec);

    let envs = sample_session_envelopes(&spec);
    let full_input = tmp.join("full.jsonl");
    write_envelopes(&full_input, &envs);

    // 1. Reference single-commit run (--offline-batch-size 1)
    let db_single = tmp.join("single.sqlite");
    let out_single = run_cli(&[
        "paper-session",
        db_single.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        full_input.to_str().unwrap(),
        "--offline-batch-size",
        "1",
    ]);
    assert!(
        out_single.status.success(),
        "single-commit failed: {}",
        String::from_utf8_lossy(&out_single.stderr)
    );
    let single_lines: Vec<Value> = String::from_utf8(out_single.stdout)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect();
    assert_eq!(single_lines.len(), envs.len());
    let single_last = single_lines.last().unwrap();
    let single_last_seq = single_last["receipt"]["seq"].as_u64().unwrap();
    let single_last_hash = single_last["row_hash"].as_str().unwrap().to_string();
    assert_eq!(single_last_seq, envs.len() as u64);

    // 2. Batched run (--offline-batch-size 2000 --summary-only) split across a crash-restart
    // boundary WITH overlapping mid-session restart duplicate + intra-batch duplicate.
    let db_batch = tmp.join("batch.sqlite");
    let phase1_input = tmp.join("phase1.jsonl");
    write_envelopes(&phase1_input, &envs[..3]);

    let out_b1 = run_cli(&[
        "paper-session",
        db_batch.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        phase1_input.to_str().unwrap(),
        "--offline-batch-size",
        "2000",
        "--summary-only",
    ]);
    assert!(
        out_b1.status.success(),
        "batch phase1 failed: {}",
        String::from_utf8_lossy(&out_b1.stderr)
    );
    let b1_summary: Value =
        serde_json::from_str(String::from_utf8(out_b1.stdout).unwrap().trim()).unwrap();
    assert_eq!(b1_summary["submitted_count"], 3);
    assert_eq!(b1_summary["duplicates"], 0);
    assert_eq!(b1_summary["last_seq"], 3);

    // Phase 2 restarts on the same DB, re-submits overlapping envelopes [1, 2] (simulating
    // crash between commit and ack), plus an intra-batch duplicate of envelope [3], plus rest.
    let mut phase2_envs = vec![envs[1].clone(), envs[2].clone(), envs[3].clone(), envs[3].clone()];
    phase2_envs.extend_from_slice(&envs[4..]);
    let phase2_input = tmp.join("phase2.jsonl");
    write_envelopes(&phase2_input, &phase2_envs);

    let out_b2 = run_cli(&[
        "paper-session",
        db_batch.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        phase2_input.to_str().unwrap(),
        "--offline-batch-size",
        "2000",
        "--summary-only",
    ]);
    assert!(
        out_b2.status.success(),
        "batch phase2 failed: {}",
        String::from_utf8_lossy(&out_b2.stderr)
    );
    let b2_summary: Value =
        serde_json::from_str(String::from_utf8(out_b2.stdout).unwrap().trim()).unwrap();
    assert_eq!(b2_summary["submitted_count"], phase2_envs.len() as u64);
    assert_eq!(b2_summary["duplicates"], 3);
    assert_eq!(b2_summary["last_seq"], single_last_seq);
    assert_eq!(b2_summary["last_row_hash"], single_last_hash);

    // 3. `paper-session-verify` outputs must be bit-identical across both databases.
    let ver_single = run_cli(&[
        "paper-session-verify",
        db_single.to_str().unwrap(),
        spec_path.to_str().unwrap(),
    ]);
    let ver_batch = run_cli(&[
        "paper-session-verify",
        db_batch.to_str().unwrap(),
        spec_path.to_str().unwrap(),
    ]);
    assert!(
        ver_single.status.success(),
        "verify single failed: {}",
        String::from_utf8_lossy(&ver_single.stderr)
    );
    assert!(
        ver_batch.status.success(),
        "verify batch failed: {}",
        String::from_utf8_lossy(&ver_batch.stderr)
    );
    assert_eq!(ver_single.stdout, ver_batch.stdout);
    let verified: Value = serde_json::from_slice(&ver_batch.stdout).unwrap();
    assert_eq!(verified["seq"], single_last_seq);
    assert_eq!(verified["closed"], true);
    assert_eq!(verified["report"]["reconcile_clean"], true);
    assert!(verified["positions"].as_array().unwrap().is_empty());
}

#[test]
fn conflicting_duplicate_inside_batch_fails_and_rolls_back_atomically() {
    let tmp = TempDirGuard::new("batch_conflict");
    let spec = build_spec("proc-batch-conflict-2026-11-25");
    let spec_path = tmp.join("spec.json");
    write_spec(&spec_path, &spec);

    let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
    let db_path = tmp.join("session.sqlite");

    // Commit one valid baseline row first (seq=1).
    let base_input = tmp.join("base.jsonl");
    let e1 = tick_env("q-1", t0, 100.0, 99.95, 100.05, 500);
    write_envelopes(&base_input, std::slice::from_ref(&e1));
    let out_base = run_cli(&[
        "paper-session",
        db_path.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        base_input.to_str().unwrap(),
        "--offline-batch-size",
        "10",
        "--summary-only",
    ]);
    assert!(out_base.status.success());

    // Case 1: Intra-batch conflicting duplicate (same input_id "q-2", differing payload) after a valid row.
    let conflict_payload_input = tmp.join("conflict_payload.jsonl");
    let e2_a = tick_env("q-2", t0 + NS_PER_SEC, 100.2, 100.15, 100.25, 500);
    let e2_b_diff_payload = tick_env("q-2", t0 + NS_PER_SEC, 105.0, 104.95, 105.05, 500);
    write_envelopes(&conflict_payload_input, &[e2_a.clone(), e2_b_diff_payload]);

    let out_c1 = run_cli(&[
        "paper-session",
        db_path.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        conflict_payload_input.to_str().unwrap(),
        "--offline-batch-size",
        "10",
    ]);
    assert!(!out_c1.status.success(), "conflicting payload batch must fail");
    let stderr_c1 = String::from_utf8_lossy(&out_c1.stderr);
    assert!(
        stderr_c1.contains("Conflicting duplicate"),
        "expected conflicting duplicate error, got: {stderr_c1}"
    );

    // Case 2: Intra-batch conflicting duplicate (same input_id "q-2", differing observed_ns).
    let conflict_ts_input = tmp.join("conflict_ts.jsonl");
    let mut e2_b_diff_ts = e2_a.clone();
    e2_b_diff_ts.observed_ns += 1;
    write_envelopes(&conflict_ts_input, &[e2_a.clone(), e2_b_diff_ts]);

    let out_c2 = run_cli(&[
        "paper-session",
        db_path.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        conflict_ts_input.to_str().unwrap(),
        "--offline-batch-size",
        "10",
    ]);
    assert!(!out_c2.status.success(), "conflicting observed_ns batch must fail");
    let stderr_c2 = String::from_utf8_lossy(&out_c2.stderr);
    assert!(
        stderr_c2.contains("Conflicting duplicate"),
        "expected conflicting duplicate error, got: {stderr_c2}"
    );

    // Journal must still be uncorrupted and strictly rolled back to seq=1 ("q-1").
    let ver = run_cli(&[
        "paper-session-verify",
        db_path.to_str().unwrap(),
        spec_path.to_str().unwrap(),
    ]);
    assert!(
        ver.status.success(),
        "journal should remain intact after rolled-back conflict: {}",
        String::from_utf8_lossy(&ver.stderr)
    );
    let verified: Value = serde_json::from_slice(&ver.stdout).unwrap();
    assert_eq!(verified["seq"], 1);
    assert_eq!(verified["input_id"], "q-1");

    // Submitting clean e2_a afterwards succeeds cleanly as seq=2.
    let clean_next = tmp.join("clean_next.jsonl");
    write_envelopes(&clean_next, &[e2_a]);
    let out_ok = run_cli(&[
        "paper-session",
        db_path.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        clean_next.to_str().unwrap(),
        "--offline-batch-size",
        "10",
        "--summary-only",
    ]);
    assert!(out_ok.status.success());
    let summary_ok: Value =
        serde_json::from_str(String::from_utf8(out_ok.stdout).unwrap().trim()).unwrap();
    assert_eq!(summary_ok["last_seq"], 2);
}

#[test]
fn second_concurrent_writer_is_rejected_without_corrupting_db() {
    let tmp = TempDirGuard::new("concurrent_writer");
    let spec = build_spec("proc-lock-2026-11-25");
    let spec_path = tmp.join("spec.json");
    write_spec(&spec_path, &spec);

    let db_path = tmp.join("session.sqlite");
    let lock_path = db_path.with_extension("lock");
    let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);

    // Part 1: Direct OS flock held on `.lock` file rejects `paper-session`.
    {
        let held_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .expect("open lock file");
        held_lock.try_lock().expect("acquire exclusive lock");

        let inp = tmp.join("single.jsonl");
        write_envelopes(&inp, &[tick_env("q-1", t0, 100.0, 99.95, 100.05, 500)]);
        let out = run_cli(&[
            "paper-session",
            db_path.to_str().unwrap(),
            spec_path.to_str().unwrap(),
            inp.to_str().unwrap(),
        ]);
        assert!(!out.status.success(), "writer must fail while flock is held");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("lock unavailable"),
            "expected lock error, got: {stderr}"
        );
    }

    // Part 2: Live `paper-session` stdin writer holds the lock; a second `paper-session`
    // process fails cleanly while the live writer finishes and the DB verifies cleanly.
    let mut writer1 = Command::new(cli_bin())
        .args([
            "paper-session",
            db_path.to_str().unwrap(),
            spec_path.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn live writer1");

    let mut w1_in = writer1.stdin.take().unwrap();
    let mut w1_out = BufReader::new(writer1.stdout.take().unwrap());

    // Submit q-1 and wait for its ack so writer1 is guaranteed to own the lock & DB.
    let e1 = tick_env("q-1", t0, 100.0, 99.95, 100.05, 500);
    writeln!(w1_in, "{}", serde_json::to_string(&e1).unwrap()).unwrap();
    w1_in.flush().unwrap();
    let mut ack1 = String::new();
    w1_out.read_line(&mut ack1).unwrap();
    let ack1_json: Value = serde_json::from_str(ack1.trim()).unwrap();
    assert_eq!(ack1_json["receipt"]["seq"], 1);

    // Attempt a concurrent second writer while writer1 is alive.
    let e2_other = tick_env("q-intruder", t0 + NS_PER_SEC, 101.0, 100.95, 101.05, 500);
    let intruder_in = tmp.join("intruder.jsonl");
    write_envelopes(&intruder_in, &[e2_other]);
    let out_w2 = run_cli(&[
        "paper-session",
        db_path.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        intruder_in.to_str().unwrap(),
    ]);
    assert!(!out_w2.status.success(), "second concurrent writer must fail");
    let stderr_w2 = String::from_utf8_lossy(&out_w2.stderr);
    assert!(
        stderr_w2.contains("lock unavailable"),
        "expected lock unavailable from second writer, got: {stderr_w2}"
    );

    // Live writer1 continues unaffected, commits q-2, and exits cleanly.
    let e2 = tick_env("q-2", t0 + NS_PER_SEC, 100.2, 100.15, 100.25, 500);
    writeln!(w1_in, "{}", serde_json::to_string(&e2).unwrap()).unwrap();
    w1_in.flush().unwrap();
    let mut ack2 = String::new();
    w1_out.read_line(&mut ack2).unwrap();
    let ack2_json: Value = serde_json::from_str(ack2.trim()).unwrap();
    assert_eq!(ack2_json["receipt"]["seq"], 2);
    drop(w1_in);
    let w1_status = writer1.wait().unwrap();
    assert!(w1_status.success(), "writer1 must exit cleanly");

    // DB verifies cleanly with seq=2 ("q-2") and zero corruption.
    let ver = run_cli(&[
        "paper-session-verify",
        db_path.to_str().unwrap(),
        spec_path.to_str().unwrap(),
    ]);
    assert!(
        ver.status.success(),
        "verify failed after rejected second writer: {}",
        String::from_utf8_lossy(&ver.stderr)
    );
    let verified: Value = serde_json::from_slice(&ver.stdout).unwrap();
    assert_eq!(verified["seq"], 2);
    assert_eq!(verified["input_id"], "q-2");
}

#[test]
fn damaged_db_header_truncated_tail_and_tampered_row_hash_fail_verify_cleanly() {
    let tmp = TempDirGuard::new("tamper_detect");
    let spec = build_spec("proc-tamper-2026-11-25");
    let spec_path = tmp.join("spec.json");
    write_spec(&spec_path, &spec);

    let envs = sample_session_envelopes(&spec);
    let input_path = tmp.join("inputs.jsonl");
    write_envelopes(&input_path, &envs);

    let db_good = tmp.join("good.sqlite");
    let out = run_cli(&[
        "paper-session",
        db_good.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        input_path.to_str().unwrap(),
        "--offline-batch-size",
        "1",
    ]);
    assert!(out.status.success());
    let receipts: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect();
    let row1_hash = receipts[0]["row_hash"].as_str().unwrap().to_string();
    assert_eq!(row1_hash.len(), 64);

    // Baseline verification must succeed.
    let ver_good = run_cli(&[
        "paper-session-verify",
        db_good.to_str().unwrap(),
        spec_path.to_str().unwrap(),
    ]);
    assert!(ver_good.status.success());

    let orig_bytes = fs::read(&db_good).expect("read good sqlite bytes");

    // 1. Damaged SQLite header bytes (overwrite magic header 0..16).
    let db_bad_header = tmp.join("bad_header.sqlite");
    let mut header_bytes = orig_bytes.clone();
    for b in &mut header_bytes[..16] {
        *b = 0xFF;
    }
    fs::write(&db_bad_header, &header_bytes).unwrap();
    let ver_hdr = run_cli(&[
        "paper-session-verify",
        db_bad_header.to_str().unwrap(),
        spec_path.to_str().unwrap(),
    ]);
    assert!(
        !ver_hdr.status.success(),
        "damaged SQLite header must fail verification"
    );

    // 2. Truncated DB tail (chop last 1024 bytes).
    let db_trunc = tmp.join("truncated.sqlite");
    fs::write(&db_trunc, &orig_bytes[..orig_bytes.len().saturating_sub(1024)]).unwrap();
    let ver_trunc = run_cli(&[
        "paper-session-verify",
        db_trunc.to_str().unwrap(),
        spec_path.to_str().unwrap(),
    ]);
    assert!(
        !ver_trunc.status.success(),
        "truncated DB tail must fail verification"
    );

    // 3. Tampered stored WAL row_hash inside SQLite B-tree payload (preserves SQLite page format).
    let db_tampered = tmp.join("tampered_hash.sqlite");
    let mut tampered_bytes = orig_bytes;
    let needle = row1_hash.as_bytes();
    let pos = tampered_bytes
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("row1_hash must be present in committed sqlite file");
    // Flip a single ASCII hex character so SQLite B-tree structure & UTF-8 remain valid.
    tampered_bytes[pos] = if tampered_bytes[pos] == b'0' { b'1' } else { b'0' };
    fs::write(&db_tampered, &tampered_bytes).unwrap();

    let ver_tamper = run_cli(&[
        "paper-session-verify",
        db_tampered.to_str().unwrap(),
        spec_path.to_str().unwrap(),
    ]);
    assert!(
        !ver_tamper.status.success(),
        "tampered stored row_hash must fail verification"
    );
    let stderr_tamper = String::from_utf8_lossy(&ver_tamper.stderr);
    assert!(
        stderr_tamper.contains("hash/sequence mismatch")
            || stderr_tamper.contains("committed tail is missing or changed"),
        "expected hash mismatch error, got: {stderr_tamper}"
    );
}

#[test]
fn wrong_spec_or_wrong_engine_sha256_fails_verify_cleanly() {
    let tmp = TempDirGuard::new("wrong_spec");
    let spec = build_spec("proc-provenance-2026-11-25");
    let spec_path = tmp.join("spec.json");
    write_spec(&spec_path, &spec);

    let t0 = ist_ymd_hms_to_ns(2026, 11, 25, 10, 0, 0);
    let input_path = tmp.join("inputs.jsonl");
    write_envelopes(
        &input_path,
        &[tick_env("q-1", t0, 100.0, 99.95, 100.05, 500)],
    );

    let db_path = tmp.join("session.sqlite");
    let out = run_cli(&[
        "paper-session",
        db_path.to_str().unwrap(),
        spec_path.to_str().unwrap(),
        input_path.to_str().unwrap(),
    ]);
    assert!(out.status.success());

    // 1. Modified `model_sha256`
    let mut bad_model = spec.clone();
    bad_model.model_sha256 = hash_bytes(b"different-model-v2");
    let bad_model_path = tmp.join("spec_bad_model.json");
    write_spec(&bad_model_path, &bad_model);
    let ver_model = run_cli(&[
        "paper-session-verify",
        db_path.to_str().unwrap(),
        bad_model_path.to_str().unwrap(),
    ]);
    assert!(!ver_model.status.success(), "wrong model_sha256 must fail");
    assert!(
        String::from_utf8_lossy(&ver_model.stderr).contains("provenance changed"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&ver_model.stderr)
    );

    // 2. Modified `policy`
    let mut bad_policy = spec.clone();
    bad_policy.policy["books"]["equity_mis"]["initial_capital_inr"] = serde_json::json!(30000.0);
    let bad_policy_path = tmp.join("spec_bad_policy.json");
    write_spec(&bad_policy_path, &bad_policy);
    let ver_policy = run_cli(&[
        "paper-session-verify",
        db_path.to_str().unwrap(),
        bad_policy_path.to_str().unwrap(),
    ]);
    assert!(!ver_policy.status.success(), "wrong policy must fail");
    assert!(
        String::from_utf8_lossy(&ver_policy.stderr).contains("provenance changed"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&ver_policy.stderr)
    );

    // 3. Wrong `engine_sha256` (fails on both `paper-session-verify` AND `paper-session`)
    let mut bad_engine = spec.clone();
    bad_engine.engine_sha256 = hash_bytes(b"some-other-cli-binary");
    let bad_engine_path = tmp.join("spec_bad_engine.json");
    write_spec(&bad_engine_path, &bad_engine);

    let ver_engine = run_cli(&[
        "paper-session-verify",
        db_path.to_str().unwrap(),
        bad_engine_path.to_str().unwrap(),
    ]);
    assert!(!ver_engine.status.success(), "wrong engine_sha256 must fail verify");
    assert!(
        String::from_utf8_lossy(&ver_engine.stderr).contains("provenance mismatch"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&ver_engine.stderr)
    );

    let run_engine = run_cli(&[
        "paper-session",
        db_path.to_str().unwrap(),
        bad_engine_path.to_str().unwrap(),
        input_path.to_str().unwrap(),
    ]);
    assert!(!run_engine.status.success(), "wrong engine_sha256 must fail paper-session");
    assert!(
        String::from_utf8_lossy(&run_engine.stderr).contains("provenance mismatch"),
        "unexpected stderr: {}",
        String::from_utf8_lossy(&run_engine.stderr)
    );

    // 4. Verifying a missing DB fails cleanly and never creates `.sqlite` or `.lock`.
    let missing_db = tmp.join("does_not_exist.sqlite");
    let ver_missing = run_cli(&[
        "paper-session-verify",
        missing_db.to_str().unwrap(),
        spec_path.to_str().unwrap(),
    ]);
    assert!(!ver_missing.status.success());
    assert!(!missing_db.exists());
    assert!(!missing_db.with_extension("lock").exists());
}

#[cfg(unix)]
#[test]
fn fifo_input_is_rejected_immediately_without_blocking_or_creating_db_or_lock() {
    let tmp = TempDirGuard::new("fifo_reject");
    let spec = build_spec("proc-fifo-2026-11-25");
    let spec_path = tmp.join("spec.json");
    write_spec(&spec_path, &spec);

    let fifo_path = tmp.join("swapped_input.fifo");
    let mkfifo_status = Command::new("mkfifo")
        .arg(&fifo_path)
        .status()
        .expect("invoke mkfifo");
    assert!(mkfifo_status.success(), "mkfifo failed");

    // Case 1: Default flags (no --offline-batch-size / --summary-only)
    let db_default = tmp.join("fifo_default.sqlite");
    let child_default = Command::new(cli_bin())
        .args([
            "paper-session",
            db_default.to_str().unwrap(),
            spec_path.to_str().unwrap(),
            fifo_path.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn paper-session on fifo (default flags)");
    let out_default = wait_with_timeout(child_default, Duration::from_secs(3));
    assert_eq!(
        out_default.status.code(),
        Some(2),
        "expected exit code 2 on FIFO (default flags), got {:?}, stderr={}",
        out_default.status.code(),
        String::from_utf8_lossy(&out_default.stderr)
    );
    assert!(
        !db_default.exists(),
        "FIFO rejection must not create .sqlite file"
    );
    assert!(
        !db_default.with_extension("lock").exists(),
        "FIFO rejection must not create .lock file"
    );

    // Case 2: With `--offline-batch-size 4 --summary-only`
    let db_batch = tmp.join("fifo_batch.sqlite");
    let child_batch = Command::new(cli_bin())
        .args([
            "paper-session",
            db_batch.to_str().unwrap(),
            spec_path.to_str().unwrap(),
            fifo_path.to_str().unwrap(),
            "--offline-batch-size",
            "4",
            "--summary-only",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn paper-session on fifo (batch+summary flags)");
    let out_batch = wait_with_timeout(child_batch, Duration::from_secs(3));
    assert_eq!(
        out_batch.status.code(),
        Some(2),
        "expected exit code 2 on FIFO (--offline-batch-size 4 --summary-only), got {:?}, stderr={}",
        out_batch.status.code(),
        String::from_utf8_lossy(&out_batch.stderr)
    );
    assert!(
        !db_batch.exists(),
        "FIFO rejection (batch mode) must not create .sqlite file"
    );
    assert!(
        !db_batch.with_extension("lock").exists(),
        "FIFO rejection (batch mode) must not create .lock file"
    );

    // Case 3: Stdin with `--offline-batch-size 4 --summary-only` is also rejected with exit code 2
    // and creates zero DB/lock files.
    let db_stdin = tmp.join("stdin_batch.sqlite");
    let child_stdin = Command::new(cli_bin())
        .args([
            "paper-session",
            db_stdin.to_str().unwrap(),
            spec_path.to_str().unwrap(),
            "--offline-batch-size",
            "4",
            "--summary-only",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn paper-session on stdin with offline flags");
    let out_stdin = wait_with_timeout(child_stdin, Duration::from_secs(3));
    assert_eq!(out_stdin.status.code(), Some(2));
    assert!(!db_stdin.exists());
    assert!(!db_stdin.with_extension("lock").exists());
}

#[test]
fn live_paper_stream_batch_shutdown_reopen_and_rejects_malformed() {
    let tmp = TempDirGuard::new("live_paper_stream");
    let db = tmp.join("live.sqlite");
    let spec_path = tmp.join("spec.json");
    let spec = build_spec("live-stream-proc-test");
    write_spec(&spec_path, &spec);

    let t1 = ist_ymd_hms_to_ns(2026, 11, 25, 9, 30, 0);
    let t2 = t1 + NS_PER_SEC;
    let env1 = tick_env("ls-1", t1, 100.0, 99.95, 100.05, 500);
    let env2 = tick_env("ls-2", t2, 100.5, 100.45, 100.55, 500);

    // 1. Open stream, query status, submit batch, clean shutdown (NO Stop), verify reopen recovers seq=2
    let mut child1 = Command::new(cli_bin())
        .args([
            "live-paper-stream",
            db.to_str().unwrap(),
            spec_path.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn live-paper-stream");
    {
        let mut stdin = child1.stdin.take().unwrap();
        writeln!(stdin, r#"{{"op":"status"}}"#).unwrap();
        writeln!(
            stdin,
            "{}",
            serde_json::json!({"op": "batch", "envelopes": [env1, env2]})
        )
        .unwrap();
        writeln!(stdin, r#"{{"op":"shutdown"}}"#).unwrap();
        stdin.flush().unwrap();
    }
    let out1 = wait_with_timeout(child1, Duration::from_secs(30));
    assert!(
        out1.status.success(),
        "live-paper-stream run 1 failed: stderr={}",
        String::from_utf8_lossy(&out1.stderr)
    );
    let lines1: Vec<Value> = String::from_utf8_lossy(&out1.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json line"))
        .collect();
    assert_eq!(lines1.len(), 3);
    assert_eq!(lines1[0]["status"]["seq"], 0);
    assert_eq!(lines1[1]["applied"], 2);
    assert_eq!(lines1[1]["duplicates"], 0);
    assert_eq!(lines1[1]["status"]["seq"], 2);
    assert_eq!(lines1[2]["shutdown"], true);
    assert_eq!(lines1[2]["status"]["closed"], false);

    // 2. Reopen same WAL: status recovers seq=2, duplicate re-submit is idempotent, Stop closes cleanly
    let env_stop = Envelope {
        input_id: "ls-stop".to_string(),
        observed_ns: t2 + NS_PER_SEC,
        input: PaperInput::Stop,
    };
    let mut child2 = Command::new(cli_bin())
        .args([
            "live-paper-stream",
            db.to_str().unwrap(),
            spec_path.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn live-paper-stream run 2");
    {
        let mut stdin = child2.stdin.take().unwrap();
        writeln!(stdin, r#"{{"op":"status"}}"#).unwrap();
        writeln!(
            stdin,
            "{}",
            serde_json::json!({"op": "batch", "envelopes": [env2, env_stop]})
        )
        .unwrap();
        writeln!(stdin, r#"{{"op":"shutdown"}}"#).unwrap();
        stdin.flush().unwrap();
    }
    let out2 = wait_with_timeout(child2, Duration::from_secs(30));
    assert!(out2.status.success());
    let lines2: Vec<Value> = String::from_utf8_lossy(&out2.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json line"))
        .collect();
    assert_eq!(lines2.len(), 3);
    assert_eq!(lines2[0]["status"]["seq"], 2);
    assert_eq!(lines2[1]["applied"], 1);
    assert_eq!(lines2[1]["duplicates"], 1);
    assert_eq!(lines2[1]["status"]["closed"], true);

    // 3. Read-only paper-session-verify passes on the multi-run WAL
    let verify = Command::new(cli_bin())
        .args([
            "paper-session-verify",
            db.to_str().unwrap(),
            spec_path.to_str().unwrap(),
        ])
        .output()
        .expect("paper-session-verify");
    assert!(verify.status.success());

    // 4. Malformed stream op exits fail-closed with code 2
    let mut child_bad = Command::new(cli_bin())
        .args([
            "live-paper-stream",
            db.to_str().unwrap(),
            spec_path.to_str().unwrap(),
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn malformed test");
    {
        let mut stdin = child_bad.stdin.take().unwrap();
        writeln!(stdin, r#"{{"op":"unknown_op"}}"#).unwrap();
        stdin.flush().unwrap();
    }
    let out_bad = wait_with_timeout(child_bad, Duration::from_secs(30));
    assert_eq!(out_bad.status.code(), Some(2));
}
