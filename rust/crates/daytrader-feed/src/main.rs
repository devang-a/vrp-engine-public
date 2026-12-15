//! Read-only Upstox v3 collector. No execution kernel or order API is linked.
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{Datelike, FixedOffset, Timelike, Utc};
use clap::Parser;
use flate2::{write::GzEncoder, Compression};
use futures_util::{SinkExt, StreamExt};
use prost::Message as ProstMessage;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
mod proto {
    include!(concat!(
        env!("OUT_DIR"),
        "/com.upstox.marketdatafeederv3udapi.rpc.proto.rs"
    ));
}
type Keys = BTreeMap<String, String>;
#[derive(Parser)]
struct Args {
    #[arg(long)]
    keys_file: PathBuf,
    #[arg(long)]
    archive: PathBuf,
    #[arg(long, default_value_t = 0)]
    duration_sec: u64,
    /// Bounded connection test outside hours, with a separate output directory.
    #[arg(long)]
    smoke_test: bool,
}
fn now_ns() -> i64 {
    Utc::now().timestamp_nanos_opt().unwrap()
}
fn session_open() -> bool {
    let now = Utc::now().with_timezone(&FixedOffset::east_opt(19800).unwrap());
    now.weekday().number_from_monday() <= 5
        && (33300..55800).contains(&now.num_seconds_from_midnight())
}
fn keys(path: &Path) -> Result<Keys, &'static str> {
    let raw = fs::read(path).map_err(|_| "keys_read_failed")?;
    let map: Keys = serde_json::from_slice(&raw).map_err(|_| "keys_invalid")?;
    if map.is_empty()
        || map.len() > 1500
        || map.iter().any(|(k, v)| !k.contains('|') || v.is_empty())
    {
        return Err("keys_invalid");
    }
    Ok(map)
}
const MAX_BATCH_FRAMES: usize = 1_000;
const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;
const MAX_BATCH_TICKS: usize = 20_000;
const MAX_STALE_TICK_NS: i64 = 60_000_000_000;
const MAX_KEYS_PER_SUB_FRAME: usize = 100;

static SHARD_ATTEMPT: AtomicU64 = AtomicU64::new(0);

fn validate_token(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("token_missing");
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return Err("token_invalid");
    }
    Ok(trimmed.to_owned())
}

fn token() -> Result<String, &'static str> {
    if let Ok(v) = std::env::var("UPSTOX_ANALYTICS_TOKEN") {
        if !v.trim().is_empty() {
            return validate_token(&v);
        }
    }
    let r = Command::new("security")
        .args([
            "find-generic-password",
            "-s",
            "ai-daytrader-upstox",
            "-a",
            "analytics_token",
            "-w",
        ])
        .output()
        .map_err(|_| "token_missing")?;
    let v = String::from_utf8_lossy(&r.stdout);
    if !r.status.success() {
        Err("token_missing")
    } else {
        validate_token(&v)
    }
}
async fn authorize(client: &reqwest::Client) -> Result<String, &'static str> {
    // Never format HTTP/WS errors: they can contain the token or signed URL.
    let response = client
        .get("https://api.upstox.com/v3/feed/market-data-feed/authorize")
        .header("Accept", "application/json")
        .bearer_auth(token()?)
        .send()
        .await
        .map_err(|_| "authorize_network_failed")?;
    if [401, 403].contains(&response.status().as_u16()) {
        return Err("authorization_denied");
    }
    if !response.status().is_success() {
        return Err("authorize_http_failed");
    }
    let body: Value = response
        .json()
        .await
        .map_err(|_| "authorize_invalid_json")?;
    let uri = body["data"]["authorized_redirect_uri"]
        .as_str()
        .ok_or("authorize_missing_uri")?;
    let url = reqwest::Url::parse(uri).map_err(|_| "authorize_invalid_uri")?;
    if url.scheme() != "wss" || !url.host_str().is_some_and(|h| h.ends_with(".upstox.com")) {
        return Err("authorize_invalid_uri");
    }
    Ok(uri.to_owned())
}
fn subscription(method: &str, instruments: Vec<String>) -> Message {
    static SUB_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = SUB_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let guid = format!("ai-daytrader-recorder-{seq}");
    Message::Binary(
        serde_json::to_vec(&json!({"guid": guid, "method":method,
        "data":{"mode":"full", "instrumentKeys":instruments}}))
        .unwrap()
        .into(),
    )
}
fn finite_opt(v: f64) -> Option<f64> {
    v.is_finite().then_some(v)
}

fn ticks_with_stats(response: &proto::FeedResponse, mapping: &Keys) -> (Vec<Value>, u64) {
    use proto::{feed::FeedUnion, full_feed::FullFeedUnion};
    let mut out = Vec::new();
    let mut nonfinite_dropped = 0u64;
    if response.current_ts <= 0 {
        return (out, nonfinite_dropped);
    }
    let mut feeds: Vec<_> = response.feeds.iter().collect();
    feeds.sort_by_key(|(key, _)| *key);
    for (key, feed) in feeds {
        let Some(cid) = mapping.get(key) else {
            continue;
        };
        let (ltpc, depth, greeks, volume, oi, iv) = match &feed.feed_union {
            Some(FeedUnion::Ltpc(l)) => (Some(l), None, None, 0, 0.0, None),
            Some(FeedUnion::FirstLevelWithGreeks(f)) => (
                f.ltpc.as_ref(),
                f.first_depth.as_ref(),
                f.option_greeks.as_ref(),
                f.vtt,
                f.oi,
                Some(f.iv),
            ),
            Some(FeedUnion::FullFeed(f)) => match &f.full_feed_union {
                Some(FullFeedUnion::MarketFf(m)) => (
                    m.ltpc.as_ref(),
                    m.market_level
                        .as_ref()
                        .and_then(|d| d.bid_ask_quote.first()),
                    m.option_greeks.as_ref(),
                    m.vtt,
                    m.oi,
                    Some(m.iv),
                ),
                Some(FullFeedUnion::IndexFf(i)) => (i.ltpc.as_ref(), None, None, 0, 0.0, None),
                None => continue,
            },
            None => continue,
        };
        let Some(ltpc) = ltpc else {
            continue;
        };
        if !ltpc.ltp.is_finite() {
            nonfinite_dropped += 1;
            continue;
        }
        if ltpc.ltp <= 0.0 {
            continue;
        }
        let bid = depth.map_or(0.0, |q| q.bid_p);
        let ask = depth.map_or(0.0, |q| q.ask_p);
        if !bid.is_finite() || !ask.is_finite() || bid < 0.0 || ask < 0.0 {
            nonfinite_dropped += 1;
            continue;
        }
        let bid_qty = depth.map_or(0, |q| q.bid_q.max(0));
        let ask_qty = depth.map_or(0, |q| q.ask_q.max(0));
        let volume_clean = volume.max(0);
        let oi_i64 = if oi.is_finite() && oi >= 0.0 && oi <= (i64::MAX as f64) {
            oi as i64
        } else {
            0
        };
        let iv_opt = iv.and_then(finite_opt);
        let delta_opt = greeks.and_then(|g| finite_opt(g.delta));
        let gamma_opt = greeks.and_then(|g| finite_opt(g.gamma));
        let theta_opt = greeks.and_then(|g| finite_opt(g.theta));
        let vega_opt = greeks.and_then(|g| finite_opt(g.vega));
        out.push(json!({"event_type":"TickEvent", "payload":{
            "ts_event_ns":response.current_ts.saturating_mul(1_000_000), "instrument_id":cid,
            "ltp":ltpc.ltp, "bid":bid, "ask":ask,
            "bid_qty":bid_qty, "ask_qty":ask_qty,
            "volume":volume_clean, "oi":oi_i64, "iv":iv_opt,
            "delta":delta_opt, "gamma":gamma_opt,
            "theta":theta_opt, "vega":vega_opt
        }}));
    }
    (out, nonfinite_dropped)
}

/// Feed time preserves depth-only updates even when the last trade time is unchanged.
#[cfg(test)]
fn ticks(response: &proto::FeedResponse, mapping: &Keys) -> Vec<Value> {
    ticks_with_stats(response, mapping).0
}
/// Completed shards are fsynced and renamed atomically. An interrupted .tmp is
/// ignored by replay; the current five-second/1000-frame/20000-tick batch is not durable.
struct Archive {
    root: PathBuf,
    batch: Vec<Value>,
    raw: Vec<Value>,
    prefix: String,
    seq: u64,
    last_flush: Instant,
    batch_bytes: usize,
    max_batch_ticks: usize,
    enforce_freshness: bool,
    raw_flushed: bool,
    pending_date: Option<String>,
    frames: u64,
    tick_count: u64,
    executable_option_ticks: u64,
    missing_depth_option_ticks: u64,
    stale_ticks_dropped: u64,
    nonfinite_ticks_dropped: u64,
}
impl Archive {
    #[cfg(test)]
    fn new(root: PathBuf) -> Self {
        Self::new_with_options(root, false, MAX_BATCH_TICKS)
    }
    fn new_with_options(root: PathBuf, enforce_freshness: bool, max_batch_ticks: usize) -> Self {
        Self {
            root,
            batch: Vec::new(),
            raw: Vec::new(),
            prefix: format!("{}-{}", now_ns(), std::process::id()),
            seq: 0,
            last_flush: Instant::now(),
            batch_bytes: 0,
            max_batch_ticks: max_batch_ticks.max(1),
            enforce_freshness,
            raw_flushed: false,
            pending_date: None,
            frames: 0,
            tick_count: 0,
            executable_option_ticks: 0,
            missing_depth_option_ticks: 0,
            stale_ticks_dropped: 0,
            nonfinite_ticks_dropped: 0,
        }
    }
    fn push(
        &mut self,
        bytes: &[u8],
        response: &proto::FeedResponse,
        mapping: &Keys,
    ) -> Result<(usize, usize, usize), &'static str> {
        let local_now = self.enforce_freshness.then(now_ns);
        self.push_at(bytes, response, mapping, local_now)
    }
    fn push_at(
        &mut self,
        bytes: &[u8],
        response: &proto::FeedResponse,
        mapping: &Keys,
        local_now_ns: Option<i64>,
    ) -> Result<(usize, usize, usize), &'static str> {
        let (rows, nonfinite) = ticks_with_stats(response, mapping);
        self.nonfinite_ticks_dropped += nonfinite;
        let frame_ns = response.current_ts.saturating_mul(1_000_000);
        let is_stale = local_now_ns
            .is_some_and(|now| now.saturating_sub(frame_ns) > MAX_STALE_TICK_NS);
        if is_stale {
            self.stale_ticks_dropped += rows.len() as u64;
            self.batch_bytes += bytes.len();
            self.frames += 1;
            self.raw.push(json!({"received_ns":now_ns(), "encoding":"upstox_v3_protobuf_base64", "data":STANDARD.encode(bytes)}));
            if self.raw.len() >= MAX_BATCH_FRAMES
                || self.batch_bytes >= MAX_BATCH_BYTES
                || self.batch.len() >= self.max_batch_ticks
            {
                self.flush_with_retry()?;
            }
            return Ok((0, 0, 0));
        }
        if !self.raw.is_empty()
            && !rows.is_empty()
            && self.batch.len().saturating_add(rows.len()) > self.max_batch_ticks
        {
            self.flush_with_retry()?;
        }
        self.batch_bytes += bytes.len();
        let mapped_ticks = rows.len();
        let mut option_ticks = 0usize;
        let mut executable_option_ticks = 0usize;
        for r in &rows {
            let p = &r["payload"];
            if p["instrument_id"].as_str().is_some_and(|s| s.contains(":OPT:")) {
                option_ticks += 1;
                let bid = p["bid"].as_f64().unwrap_or(0.0);
                let ask = p["ask"].as_f64().unwrap_or(0.0);
                let bq = p["bid_qty"].as_i64().unwrap_or(0);
                let aq = p["ask_qty"].as_i64().unwrap_or(0);
                if bid > 0.0 && ask > 0.0 && bid < ask && bq > 0 && aq > 0 {
                    executable_option_ticks += 1;
                }
            }
        }
        self.tick_count += mapped_ticks as u64;
        self.executable_option_ticks += executable_option_ticks as u64;
        self.missing_depth_option_ticks += (option_ticks - executable_option_ticks) as u64;
        self.frames += 1;
        self.batch.extend(rows);
        self.raw.push(json!({"received_ns":now_ns(), "encoding":"upstox_v3_protobuf_base64", "data":STANDARD.encode(bytes)}));
        if self.raw.len() >= MAX_BATCH_FRAMES
            || self.batch_bytes >= MAX_BATCH_BYTES
            || self.batch.len() >= self.max_batch_ticks
        {
            self.flush_with_retry()?;
        }
        Ok((mapped_ticks, option_ticks, executable_option_ticks))
    }
    fn flush_with_retry(&mut self) -> Result<(), &'static str> {
        let mut last_err: &'static str = "archive_write_failed";
        for attempt in 0..3u32 {
            match self.flush() {
                Ok(()) => return Ok(()),
                Err(e) => {
                    last_err = e;
                    if attempt < 2 {
                        let delay_ms = 100u64 * (1u64 << attempt);
                        eprintln!(
                            "feed: shard_flush_retry attempt={} delay_ms={} raw_already_written={}",
                            attempt + 1,
                            delay_ms,
                            self.raw_flushed
                        );
                        std::thread::sleep(Duration::from_millis(delay_ms));
                    }
                }
            }
        }
        Err(last_err)
    }
    fn flush(&mut self) -> Result<(), &'static str> {
        if self.raw.is_empty() && self.batch.is_empty() {
            return Ok(());
        }
        let date = self
            .pending_date
            .get_or_insert_with(|| {
                Utc::now()
                    .with_timezone(&FixedOffset::east_opt(19800).unwrap())
                    .format("%Y-%m-%d")
                    .to_string()
            })
            .clone();
        let day = self.root.join(format!("date={date}"));
        let name = format!("{}-{:06}.jsonl.gz", self.prefix, self.seq);
        if !self.raw_flushed && !self.raw.is_empty() {
            write_shard(
                &day.join("raw").join(format!("upstox_v3-{name}")),
                &self.raw,
            )?;
            self.raw_flushed = true;
        }
        if !self.batch.is_empty() {
            if let Err(e) = write_shard(&day.join(format!("ws_ticks-{name}")), &self.batch) {
                eprintln!(
                    "feed: canonical_shard_write_failed seq={} raw_already_written={}",
                    self.seq, self.raw_flushed
                );
                return Err(e);
            }
        }
        self.seq += 1;
        self.raw_flushed = false;
        self.pending_date = None;
        self.batch_bytes = 0;
        self.raw.clear();
        self.batch.clear();
        if self.batch.capacity() > self.max_batch_ticks.saturating_mul(2) {
            self.batch.shrink_to(1024);
        }
        if self.raw.capacity() > MAX_BATCH_FRAMES * 2 {
            self.raw.shrink_to(256);
        }
        self.last_flush = Instant::now();
        Ok(())
    }
}
fn write_shard(path: &Path, rows: &[Value]) -> Result<(), &'static str> {
    let parent = path.parent().ok_or("archive_write_failed")?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("archive_write_failed")?;
    let attempt = SHARD_ATTEMPT.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!("{file_name}.attempt-{attempt}.tmp"));
    let result = (|| -> std::io::Result<()> {
        fs::create_dir_all(parent)?;
        let file = File::options().write(true).create_new(true).open(&tmp)?;
        let mut gz = GzEncoder::new(file, Compression::fast());
        for row in rows {
            serde_json::to_writer(&mut gz, row)?;
            gz.write_all(b"\n")?;
        }
        gz.finish()?.sync_all()?;
        fs::rename(&tmp, path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result.map_err(|_| "archive_write_failed")
}
async fn collect(args: &Args) -> Result<Value, &'static str> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let policy: Value = serde_json::from_slice(
        &fs::read(repo.join("config/policy.json")).map_err(|_| "policy_read_failed")?,
    )
    .map_err(|_| "policy_invalid")?;
    if policy["live_execution_enabled"] != false || policy["mode"] != "paper_only" {
        return Err("paper_policy_required");
    }
    if args.smoke_test {
        fs::create_dir_all(&args.archive).map_err(|_| "archive_write_failed")?;
        let output = fs::canonicalize(&args.archive).map_err(|_| "archive_write_failed")?;
        if let Ok(archive) = fs::canonicalize(repo.join("data/archive")) {
            if output.starts_with(archive) {
                return Err("smoke_requires_separate_archive");
            }
        }
        if args.duration_sec == 0 || args.duration_sec > 60 {
            return Err("smoke_duration_must_be_1_to_60");
        }
    }
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|_| "http_client_failed")?;
    let start = Instant::now();
    let mut archive = Archive::new_with_options(
        args.archive.clone(),
        !args.smoke_test,
        MAX_BATCH_TICKS,
    );
    let mut attempts = 0u32;
    let mut connections = 0u64;
    let mut invalid_frames = 0u64;
    let mut wake = tokio::time::interval(Duration::from_secs(1));
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| "signal_setup_failed")?;
    let deadline = async {
        if args.duration_sec == 0 {
            std::future::pending::<()>().await;
        } else {
            tokio::time::sleep(Duration::from_secs(args.duration_sec)).await;
        }
    };
    let stop = async {
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {}, _ = deadline => {} }
    };
    tokio::pin!(stop);
    let finished = || args.duration_sec > 0 && start.elapsed().as_secs() >= args.duration_sec;
    loop {
        if finished() || (!args.smoke_test && !session_open()) {
            break;
        }
        let mut mapping = keys(&args.keys_file)?;
        let connection = async {
            let uri = authorize(&client).await?;
            let (mut socket, _) =
                tokio::time::timeout(Duration::from_secs(10), connect_async(uri.as_str()))
                    .await
                    .map_err(|_| "connect_timeout")?
                    .map_err(|_| "connect_failed")?;
            let sub_keys: Vec<String> = mapping.keys().cloned().collect();
            for chunk in sub_keys.chunks(MAX_KEYS_PER_SUB_FRAME) {
                tokio::time::timeout(
                    Duration::from_secs(5),
                    socket.send(subscription("sub", chunk.to_vec())),
                )
                .await
                .map_err(|_| "subscribe_timeout")?
                .map_err(|_| "subscribe_failed")?;
            }
            Ok::<_, &'static str>(socket)
        };
        let mut socket = tokio::select! {
            _ = &mut stop => break,
            value = connection => match value {
                Ok(s) => { connections += 1; s },
                Err(e @ ("authorization_denied" | "token_missing" | "token_invalid")) => { archive.flush_with_retry()?; return Err(e); },
                Err(e) => {
                    eprintln!("feed: {e}"); attempts = attempts.saturating_add(1);
                    tokio::select! { _ = &mut stop => break, _ = tokio::time::sleep(backoff(attempts)) => {} }
                    continue;
                }
            }
        };
        eprintln!("feed: connected; instruments={}", mapping.len());
        let connected_at = Instant::now();
        let mut last_tick = Instant::now();
        let mut last_option_tick = Instant::now();
        let mut last_option_depth_tick = Instant::now();
        let mut fresh_frames = 0u64;
        loop {
            tokio::select! {
                _ = &mut stop => { archive.flush_with_retry()?; return Ok(summary(&archive, connections, invalid_frames)); },
                _ = wake.tick() => {
                    if archive.last_flush.elapsed() >= Duration::from_secs(5) { archive.flush_with_retry()?; }
                    if finished() || (!args.smoke_test && !session_open()) {
                        archive.flush_with_retry()?;
                        return Ok(summary(&archive, connections, invalid_frames));
                    }
                    let updated = match keys(&args.keys_file) {
                        Ok(k) => k,
                        Err(e) => { archive.flush_with_retry()?; return Err(e); }
                    };
                    let removed: Vec<_> = mapping.keys().filter(|k| !updated.contains_key(*k)).cloned().collect();
                    let added: Vec<_> = updated.keys().filter(|k| !mapping.contains_key(*k)).cloned().collect();
                    if !removed.is_empty() {
                        let mut unsub_ok = true;
                        for chunk in removed.chunks(MAX_KEYS_PER_SUB_FRAME) {
                            match tokio::time::timeout(Duration::from_secs(5), socket.send(subscription("unsub", chunk.to_vec()))).await {
                                Ok(Ok(())) => {},
                                _ => { unsub_ok = false; break; }
                            }
                        }
                        if !unsub_ok {
                            break;
                        }
                    }
                    if !added.is_empty() {
                        let mut sub_ok = true;
                        for chunk in added.chunks(MAX_KEYS_PER_SUB_FRAME) {
                            match tokio::time::timeout(Duration::from_secs(5), socket.send(subscription("sub", chunk.to_vec()))).await {
                                Ok(Ok(())) => {},
                                _ => { sub_ok = false; break; }
                            }
                        }
                        if !sub_ok {
                            break;
                        }
                    }
                    let had_option_subs = mapping.values().any(|cid| cid.contains(":OPT:"));
                    mapping = updated;
                    let has_option_subs = mapping.values().any(|cid| cid.contains(":OPT:"));
                    if !had_option_subs && has_option_subs {
                        let reset_now = Instant::now();
                        last_option_tick = reset_now;
                        last_option_depth_tick = reset_now;
                    }
                    if last_tick.elapsed() >= Duration::from_secs(30) {
                        eprintln!("feed: stale; reconnecting");
                        break;
                    }
                    if !args.smoke_test && has_option_subs {
                        if last_option_tick.elapsed() >= Duration::from_secs(45) {
                            eprintln!("feed: option_stream_stale; reconnecting");
                            break;
                        }
                        if last_option_depth_tick.elapsed() >= Duration::from_secs(45) {
                            eprintln!("feed: option_depth_missing_or_stale; reconnecting");
                            break;
                        }
                    }
                },
                frame = socket.next() => match frame {
                    Some(Ok(Message::Binary(bytes))) => match proto::FeedResponse::decode(bytes.as_ref()) {
                        Ok(response) => {
                            let (mapped, opt_mapped, opt_exec) = archive.push(&bytes, &response, &mapping)?;
                            let frame_fresh = args.smoke_test || (response.current_ts > 0 && {
                                let frame_ns = response.current_ts.saturating_mul(1_000_000);
                                let delta_ns = now_ns().saturating_sub(frame_ns);
                                delta_ns >= -5_000_000_000 && delta_ns <= 60_000_000_000
                            });
                            if mapped > 0 && frame_fresh {
                                last_tick = Instant::now();
                                if opt_mapped > 0 {
                                    last_option_tick = Instant::now();
                                }
                                if opt_exec > 0 {
                                    last_option_depth_tick = Instant::now();
                                }
                                fresh_frames = fresh_frames.saturating_add(1);
                                // Reset reconnect backoff only after sustained valid frames, not a single initial snapshot.
                                if fresh_frames >= 3 && (args.smoke_test || connected_at.elapsed() >= Duration::from_secs(5)) {
                                    attempts = 0;
                                }
                            }
                        },
                        Err(_) => { invalid_frames += 1; eprintln!("feed: invalid_protobuf"); break; }
                    },
                    Some(Ok(Message::Ping(_))) => {
                        match tokio::time::timeout(Duration::from_secs(5), socket.flush()).await {
                            Ok(Ok(())) => {},
                            _ => break,
                        }
                    },
                    Some(Ok(Message::Pong(_))) => {},
                    Some(Ok(Message::Text(_))) => { eprintln!("feed: server_text_error"); break; },
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {},
                }
            }
        }
        archive.flush_with_retry()?;
        attempts = attempts.saturating_add(1);
        tokio::select! { _ = &mut stop => break, _ = tokio::time::sleep(backoff(attempts)) => {} }
    }
    archive.flush_with_retry()?;
    Ok(summary(&archive, connections, invalid_frames))
}
fn backoff(attempts: u32) -> Duration {
    let base_ms = ((1u64 << attempts.min(5)).min(30)) * 1000;
    let jitter_ms = (now_ns().unsigned_abs() % 750) as u64;
    Duration::from_millis(base_ms + jitter_ms)
}
fn summary(a: &Archive, connections: u64, invalid_frames: u64) -> Value {
    json!({
        "frames": a.frames,
        "ticks": a.tick_count,
        "executable_option_ticks": a.executable_option_ticks,
        "missing_depth_option_ticks": a.missing_depth_option_ticks,
        "stale_ticks_dropped": a.stale_ticks_dropped,
        "nonfinite_ticks_dropped": a.nonfinite_ticks_dropped,
        "connections": connections,
        "invalid_frames": invalid_frames,
    })
}
#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args = Args::parse();
    match collect(&args).await {
        Ok(summary) => {
            println!("{summary}");
            if args.smoke_test && summary["ticks"].as_u64().unwrap_or(0) == 0 {
                eprintln!("feed: smoke_no_ticks");
                std::process::exit(1);
            }
        }
        Err(code) => {
            eprintln!("feed: {code}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{feed::FeedUnion, full_feed::FullFeedUnion};
    fn fixture() -> proto::FeedResponse {
        let market = proto::MarketFullFeed {
            ltpc: Some(proto::Ltpc {
                ltp: 100.5,
                ltt: 10,
                ltq: 65,
                cp: 99.0,
                iep: None,
            }),
            market_level: Some(proto::MarketLevel {
                bid_ask_quote: (0..5)
                    .map(|i| proto::Quote {
                        bid_q: 65,
                        bid_p: 100.0 - i as f64 * 0.05,
                        ask_q: 130,
                        ask_p: 101.0 + i as f64 * 0.05,
                    })
                    .collect(),
            }),
            option_greeks: Some(proto::OptionGreeks {
                delta: 0.5,
                gamma: 0.01,
                theta: -1.0,
                vega: 2.0,
                rho: 0.1,
            }),
            vtt: 12345,
            oi: 5678.0,
            iv: 0.15,
            ..Default::default()
        };
        proto::FeedResponse {
            current_ts: 1234567,
            feeds: [(
                "NSE_FO|1".into(),
                proto::Feed {
                    feed_union: Some(FeedUnion::FullFeed(proto::FullFeed {
                        full_feed_union: Some(FullFeedUnion::MarketFf(market)),
                    })),
                    request_mode: 1,
                },
            )]
            .into(),
            ..Default::default()
        }
    }
    fn mapping() -> Keys {
        [(
            "NSE_FO|1".into(),
            "NFO:OPT:NIFTY:2026-11-26:25000:CE".into(),
        )]
        .into()
    }
    #[test]
    fn protobuf_full_depth_to_canonical_tick() {
        let decoded = proto::FeedResponse::decode(fixture().encode_to_vec().as_slice()).unwrap();
        let row = &ticks(&decoded, &mapping())[0]["payload"];
        assert_eq!(row["ts_event_ns"], 1_234_567_000_000i64);
        assert_eq!(row["bid_qty"], 65);
        assert_eq!(row["ask"], 101.0);
        assert_eq!(row["delta"], 0.5);
        assert_eq!(row["oi"], 5678);
        assert_eq!(row["iv"], 0.15);
        assert!(ticks(&decoded, &Keys::new()).is_empty());
    }
    #[test]
    fn feed_variants_and_invalid_payloads() {
        let mut response = fixture();
        response.feeds.get_mut("NSE_FO|1").unwrap().feed_union = Some(
            FeedUnion::FirstLevelWithGreeks(proto::FirstLevelWithGreeks {
                ltpc: Some(proto::Ltpc {
                    ltp: 12.0,
                    ..Default::default()
                }),
                first_depth: Some(proto::Quote {
                    bid_p: 11.0,
                    ask_p: 13.0,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        assert_eq!(ticks(&response, &mapping())[0]["payload"]["bid"], 11.0);
        response.feeds.get_mut("NSE_FO|1").unwrap().feed_union =
            Some(FeedUnion::FullFeed(proto::FullFeed {
                full_feed_union: Some(FullFeedUnion::IndexFf(proto::IndexFullFeed {
                    ltpc: Some(proto::Ltpc {
                        ltp: 25000.0,
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
            }));
        assert!(ticks(&response, &mapping())[0]["payload"]["iv"].is_null());
        response.feeds.get_mut("NSE_FO|1").unwrap().feed_union =
            Some(FeedUnion::Ltpc(proto::Ltpc {
                ltp: f64::NAN,
                ..Default::default()
            }));
        assert!(ticks(&response, &mapping()).is_empty());
        assert!(proto::FeedResponse::decode(&[0xff][..]).is_err());
    }
    #[test]
    fn atomic_shards_preserve_raw_depth_and_roundtrip_ticks() {
        use std::io::Read;
        let root = std::env::temp_dir().join(format!(
            "daytrader-feed-test-{}-{}",
            std::process::id(),
            now_ns()
        ));
        let mut a = Archive::new(root.clone());
        let bytes = fixture().encode_to_vec();
        a.push(&bytes, &fixture(), &mapping()).unwrap();
        a.flush().unwrap();
        a.flush().unwrap();
        let day = fs::read_dir(&root).unwrap().next().unwrap().unwrap().path();
        let tick_file = fs::read_dir(&day)
            .unwrap()
            .filter_map(Result::ok)
            .find(|p| p.file_name().to_string_lossy().starts_with("ws_ticks-"))
            .unwrap()
            .path();
        let mut text = String::new();
        flate2::read::GzDecoder::new(File::open(tick_file).unwrap())
            .read_to_string(&mut text)
            .unwrap();
        assert_eq!(text.lines().count(), 1);
        assert_eq!(
            serde_json::from_str::<Value>(&text).unwrap()["event_type"],
            "TickEvent"
        );
        let raw = fs::read_dir(day.join("raw"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        text.clear();
        flate2::read::GzDecoder::new(File::open(raw).unwrap())
            .read_to_string(&mut text)
            .unwrap();
        let encoded: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            STANDARD.decode(encoded["data"].as_str().unwrap()).unwrap(),
            bytes
        );
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn binary_subscriptions_and_bounded_backoff() {
        let Message::Binary(b) = subscription("sub", vec!["NSE_INDEX|Nifty 50".into()]) else {
            panic!("must be binary");
        };
        let v: Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(v["data"]["mode"], "full");
        assert_eq!(v["method"], "sub");
        assert_eq!(backoff(1).as_secs(), 2);
        assert_eq!(backoff(u32::MAX).as_secs(), 30);
    }
    #[test]
    fn audit_m9_executable_option_depth_tracked_separately_from_ltp_only_frames() {
        let root = std::env::temp_dir().join(format!(
            "daytrader-feed-depth-test-{}-{}",
            std::process::id(),
            now_ns()
        ));
        let mut a = Archive::new(root.clone());
        // Full depth option tick -> executable_option_ticks += 1
        let full = fixture();
        let (_, opt_total, opt_exec) = a.push(&full.encode_to_vec(), &full, &mapping()).unwrap();
        assert_eq!(opt_total, 1);
        assert_eq!(opt_exec, 1);

        // Zero-depth LTP-only option tick -> option_ticks += 1, executable_option_ticks == 0
        let mut ltp_only = fixture();
        ltp_only.feeds.get_mut("NSE_FO|1").unwrap().feed_union =
            Some(FeedUnion::Ltpc(proto::Ltpc {
                ltp: 100.5,
                ltt: 1_234_568_000,
                ..Default::default()
            }));
        let (_, opt_total2, opt_exec2) = a.push(&ltp_only.encode_to_vec(), &ltp_only, &mapping()).unwrap();
        assert_eq!(opt_total2, 1);
        assert_eq!(opt_exec2, 0);
        assert_eq!(a.tick_count, 2);
        assert_eq!(a.executable_option_ticks, 1);
        assert_eq!(a.missing_depth_option_ticks, 1);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn bug2_failed_canonical_rename_cleans_tmp_and_allows_retry() {
        let root = std::env::temp_dir().join(format!(
            "daytrader-feed-retry-test-{}-{}",
            std::process::id(),
            now_ns()
        ));
        let mut a = Archive::new(root.clone());
        let bytes = fixture().encode_to_vec();
        a.push(&bytes, &fixture(), &mapping()).unwrap();
        let date = Utc::now()
            .with_timezone(&FixedOffset::east_opt(19800).unwrap())
            .format("%Y-%m-%d")
            .to_string();
        let day = root.join(format!("date={date}"));
        let blocker = day.join(format!("ws_ticks-{}-{:06}.jsonl.gz", a.prefix, a.seq));
        // Place a directory at the canonical target path so fs::rename fails after raw write succeeds.
        fs::create_dir_all(&blocker).unwrap();
        assert_eq!(a.flush(), Err("archive_write_failed"));
        assert!(a.raw_flushed);
        // No leftover .tmp files in the day directory!
        let leftover_tmps: Vec<_> = fs::read_dir(&day)
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftover_tmps.is_empty());

        // Remove blocker and retry flush: must succeed with fresh unique attempt staging name!
        fs::remove_dir(&blocker).unwrap();
        a.flush().unwrap();
        assert!(blocker.is_file());
        assert!(!a.raw_flushed);
        assert_eq!(a.seq, 1);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn bug7_nonfinite_and_stale_ticks_rejected_and_counted() {
        let root = std::env::temp_dir().join(format!(
            "daytrader-feed-sanit-test-{}-{}",
            std::process::id(),
            now_ns()
        ));
        let mut a = Archive::new_with_options(root.clone(), true, MAX_BATCH_TICKS);

        // 1. Non-finite bid/ask rejected and counted
        let mut bad_bid = fixture();
        let fresh_ms = 1_700_000_000_000i64;
        let fresh_ns = fresh_ms * 1_000_000;
        bad_bid.current_ts = fresh_ms;
        if let Some(FeedUnion::FullFeed(ff)) = &mut bad_bid.feeds.get_mut("NSE_FO|1").unwrap().feed_union {
            if let Some(FullFeedUnion::MarketFf(m)) = &mut ff.full_feed_union {
                m.market_level.as_mut().unwrap().bid_ask_quote[0].bid_p = f64::NAN;
            }
        }
        let (mapped, _, _) = a
            .push_at(&bad_bid.encode_to_vec(), &bad_bid, &mapping(), Some(fresh_ns))
            .unwrap();
        assert_eq!(mapped, 0);
        assert_eq!(a.nonfinite_ticks_dropped, 1);

        // 2. Non-finite iv/delta sanitized to null while keeping valid tick
        let mut bad_greeks = fixture();
        bad_greeks.current_ts = fresh_ms;
        if let Some(FeedUnion::FullFeed(ff)) = &mut bad_greeks.feeds.get_mut("NSE_FO|1").unwrap().feed_union {
            if let Some(FullFeedUnion::MarketFf(m)) = &mut ff.full_feed_union {
                m.iv = f64::INFINITY;
                m.option_greeks.as_mut().unwrap().delta = f64::NAN;
            }
        }
        let (mapped2, _, _) = a
            .push_at(
                &bad_greeks.encode_to_vec(),
                &bad_greeks,
                &mapping(),
                Some(fresh_ns),
            )
            .unwrap();
        assert_eq!(mapped2, 1);
        assert!(a.batch[0]["payload"]["iv"].is_null());
        assert!(a.batch[0]["payload"]["delta"].is_null());
        assert_eq!(a.batch[0]["payload"]["gamma"], 0.01);

        // 3. Stale tick (> 60s behind local wall clock) dropped from canonical batch and counted
        let mut stale = fixture();
        stale.current_ts = fresh_ms - 65_000; // 65 seconds behind
        let (mapped3, _, _) = a
            .push_at(&stale.encode_to_vec(), &stale, &mapping(), Some(fresh_ns))
            .unwrap();
        assert_eq!(mapped3, 0);
        assert_eq!(a.stale_ticks_dropped, 1);
        assert_eq!(a.batch.len(), 1); // Only the fresh tick is in canonical batch
        assert_eq!(a.raw.len(), 3); // Raw preserves all 3 frames for forensics

        // 4. Control chars in token rejected
        assert_eq!(validate_token("abc\r\ndef"), Err("token_invalid"));
        assert_eq!(validate_token("clean-token"), Ok("clean-token".into()));
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn bug8_bounded_batch_tick_cap_triggers_flush() {
        let root = std::env::temp_dir().join(format!(
            "daytrader-feed-cap-test-{}-{}",
            std::process::id(),
            now_ns()
        ));
        let mut a = Archive::new_with_options(root.clone(), false, 3);
        let bytes = fixture().encode_to_vec();
        a.push(&bytes, &fixture(), &mapping()).unwrap();
        assert_eq!(a.seq, 0);
        assert_eq!(a.batch.len(), 1);
        a.push(&bytes, &fixture(), &mapping()).unwrap();
        assert_eq!(a.seq, 0);
        assert_eq!(a.batch.len(), 2);
        // 3rd tick hits max_batch_ticks=3 -> flushes automatically without 1000 frames or 4 MiB!
        a.push(&bytes, &fixture(), &mapping()).unwrap();
        assert_eq!(a.seq, 1);
        assert!(a.batch.is_empty());
        assert!(a.raw.is_empty());
        let _ = fs::remove_dir_all(root);
    }
}
