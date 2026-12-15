//! Versioned JSONL `daytrader-cli engine-batch` protocol handler.
//!
//! Reads one JSON request per line from stdin and emits one JSON response per line on stdout:
//! - Request:  `{"version":1,"id":"<str>","op":"<op>","args":{...}}`
//! - Success:  `{"version":1,"id":"<str>","ok":true,"result":{...}}`
//! - Failure:  `{"version":1,"id":"<str>","ok":false,"error":{"code":"<CODE>","message":"<msg>"}}`
//!
//! Supported ops:
//! - `fees`
//! - `incremental_fees`
//! - `indicative_margin`
//! - `black76`
//! - `implied_volatility`
//! - `vrp_presets`
//! - `vrp_study_eval`

use daytrader_core::costs::{
    compute_incremental_leg_charges_checked, estimate_required_margin_checked, FeeProfile,
    MAX_SCALED_PRICE,
};
use daytrader_core::greeks::{black76_greeks_checked, implied_volatility_black76_checked};
use daytrader_core::instruments::{Exchange, Instrument, OptionRight, Segment, Side};
use daytrader_core::money::FixedPrice;
use daytrader_core::vrp::build_vrp_preset;
use daytrader_core::vrp_study::{eval_daily_condor_session, DailyCondorSessionRequest};
use serde_json::{json, Map, Value};
use std::io::{self, BufRead, Write};

const PROTOCOL_VERSION: u64 = 1;
/// Hard per-frame JSONL byte cap (16 MiB) preventing unbounded memory allocation on malformed streams.
pub const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;

/// Strict JSON value deserializer that rejects duplicate keys at any nesting depth
/// and rejects non-finite numbers before constructing a `serde_json::Value`.
struct StrictJsonValue(Value);

impl<'de> serde::Deserialize<'de> for StrictJsonValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct StrictVisitor;

        impl<'de> serde::de::Visitor<'de> for StrictVisitor {
            type Value = StrictJsonValue;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a valid JSON value with unique object keys")
            }

            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Bool(v)))
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Number(v.into())))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Number(v.into())))
            }

            fn visit_f64<E>(self, v: f64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                serde_json::Number::from_f64(v)
                    .map(|n| StrictJsonValue(Value::Number(n)))
                    .ok_or_else(|| E::custom("non-finite JSON number"))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::String(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::String(v)))
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Null))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Null))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut out = Vec::new();
                while let Some(elem) = seq.next_element::<StrictJsonValue>()? {
                    out.push(elem.0);
                }
                Ok(StrictJsonValue(Value::Array(out)))
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut out = Map::new();
                while let Some((k, v)) = map.next_entry::<String, StrictJsonValue>()? {
                    if out.contains_key(&k) {
                        return Err(serde::de::Error::custom(format!(
                            "duplicate JSON object key '{k}'"
                        )));
                    }
                    out.insert(k, v.0);
                }
                Ok(StrictJsonValue(Value::Object(out)))
            }
        }

        deserializer.deserialize_any(StrictVisitor)
    }
}

enum BoundedLine {
    Eof,
    Line(Vec<u8>),
    TooLarge,
}

fn read_bounded_line<R: BufRead>(reader: &mut R, max_bytes: usize) -> io::Result<BoundedLine> {
    let mut out = Vec::new();
    let mut oversized = false;
    let mut saw_any = false;
    loop {
        let buf = reader.fill_buf()?;
        if buf.is_empty() {
            if !saw_any {
                return Ok(BoundedLine::Eof);
            }
            if oversized {
                return Ok(BoundedLine::TooLarge);
            }
            if out.last() == Some(&b'\r') {
                out.pop();
            }
            return Ok(BoundedLine::Line(out));
        }
        saw_any = true;
        if let Some(nl_pos) = buf.iter().position(|&b| b == b'\n') {
            if !oversized {
                if out.len().saturating_add(nl_pos) > max_bytes {
                    oversized = true;
                    out.clear();
                } else {
                    out.extend_from_slice(&buf[..nl_pos]);
                }
            }
            reader.consume(nl_pos + 1);
            if oversized {
                return Ok(BoundedLine::TooLarge);
            }
            if out.last() == Some(&b'\r') {
                out.pop();
            }
            return Ok(BoundedLine::Line(out));
        }
        let chunk_len = buf.len();
        if !oversized {
            if out.len().saturating_add(chunk_len) > max_bytes {
                oversized = true;
                out.clear();
            } else {
                out.extend_from_slice(buf);
            }
        }
        reader.consume(chunk_len);
    }
}

fn ok_response(id: &str, result: Value) -> Value {
    json!({
        "version": PROTOCOL_VERSION,
        "id": id,
        "ok": true,
        "result": result,
    })
}

fn err_response(id: &str, code: &str, message: impl Into<String>) -> Value {
    json!({
        "version": PROTOCOL_VERSION,
        "id": id,
        "ok": false,
        "error": {
            "code": code,
            "message": message.into(),
        },
    })
}

fn reject_unknown_keys(map: &Map<String, Value>, allowed: &[&str]) -> Result<(), String> {
    for key in map.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(format!("unknown argument field '{key}'"));
        }
    }
    Ok(())
}

fn req_i64(map: &Map<String, Value>, key: &str) -> Result<i64, String> {
    let val = map
        .get(key)
        .ok_or_else(|| format!("missing required integer field '{key}'"))?;
    val.as_i64()
        .ok_or_else(|| format!("field '{key}' must be an integer"))
}

fn opt_i64(map: &Map<String, Value>, key: &str, default: i64) -> Result<i64, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(v) => v
            .as_i64()
            .ok_or_else(|| format!("field '{key}' must be an integer")),
    }
}

fn opt_some_i64(map: &Map<String, Value>, key: &str) -> Result<Option<i64>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_i64()
            .map(Some)
            .ok_or_else(|| format!("field '{key}' must be an integer or null")),
    }
}

fn req_f64(map: &Map<String, Value>, key: &str) -> Result<f64, String> {
    let val = map
        .get(key)
        .ok_or_else(|| format!("missing required numeric field '{key}'"))?;
    let f = val
        .as_f64()
        .ok_or_else(|| format!("field '{key}' must be a finite number"))?;
    if !f.is_finite() {
        return Err(format!("field '{key}' must be finite"));
    }
    Ok(f)
}

fn opt_f64(map: &Map<String, Value>, key: &str, default: f64) -> Result<f64, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(v) => {
            let f = v
                .as_f64()
                .ok_or_else(|| format!("field '{key}' must be a finite number"))?;
            if !f.is_finite() {
                return Err(format!("field '{key}' must be finite"));
            }
            Ok(f)
        }
    }
}

fn opt_some_f64(map: &Map<String, Value>, key: &str) -> Result<Option<f64>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => {
            let f = v
                .as_f64()
                .ok_or_else(|| format!("field '{key}' must be a finite number or null"))?;
            if !f.is_finite() {
                return Err(format!("field '{key}' must be finite"));
            }
            Ok(Some(f))
        }
    }
}

fn opt_bool(map: &Map<String, Value>, key: &str, default: bool) -> Result<bool, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(v) => v
            .as_bool()
            .ok_or_else(|| format!("field '{key}' must be a boolean")),
    }
}

fn req_str<'a>(map: &'a Map<String, Value>, key: &str) -> Result<&'a str, String> {
    let val = map
        .get(key)
        .ok_or_else(|| format!("missing required string field '{key}'"))?;
    val.as_str()
        .ok_or_else(|| format!("field '{key}' must be a string"))
}

fn opt_some_str(map: &Map<String, Value>, key: &str) -> Result<Option<String>, String> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_str()
            .map(|s| Some(s.to_string()))
            .ok_or_else(|| format!("field '{key}' must be a string or null")),
    }
}

fn req_segment(map: &Map<String, Value>, key: &str) -> Result<Segment, String> {
    match req_str(map, key)? {
        "EQUITY_MIS" => Ok(Segment::EquityMis),
        "INDEX_FUTURE" => Ok(Segment::IndexFuture),
        "INDEX_OPTION" => Ok(Segment::IndexOption),
        other => Err(format!(
            "invalid '{key}': '{other}' (expected EQUITY_MIS, INDEX_FUTURE, or INDEX_OPTION)"
        )),
    }
}

fn req_exchange(map: &Map<String, Value>, key: &str) -> Result<Exchange, String> {
    match req_str(map, key)? {
        "NSE" => Ok(Exchange::Nse),
        "NFO" => Ok(Exchange::Nfo),
        "BSE" => Ok(Exchange::Bse),
        "BFO" => Ok(Exchange::Bfo),
        other => Err(format!(
            "invalid '{key}': '{other}' (expected NSE, NFO, BSE, or BFO)"
        )),
    }
}

fn req_side(map: &Map<String, Value>, key: &str) -> Result<Side, String> {
    match req_str(map, key)? {
        "BUY" => Ok(Side::Buy),
        "SELL" => Ok(Side::Sell),
        other => Err(format!("invalid '{key}': '{other}' (expected BUY or SELL)")),
    }
}

fn req_right(map: &Map<String, Value>, key: &str) -> Result<OptionRight, String> {
    match req_str(map, key)? {
        "CE" => Ok(OptionRight::Ce),
        "PE" => Ok(OptionRight::Pe),
        other => Err(format!("invalid '{key}': '{other}' (expected CE or PE)")),
    }
}

fn build_cost_instrument(
    segment: Segment,
    exchange: Exchange,
    strike_scaled: Option<i64>,
) -> Result<Instrument, String> {
    match segment {
        Segment::EquityMis => {
            if !matches!(exchange, Exchange::Nse | Exchange::Bse) {
                return Err(format!(
                    "EQUITY_MIS requires exchange NSE or BSE (got {exchange:?})"
                ));
            }
            let mut inst = Instrument::equity_mis("BATCH", "INE000000000", false);
            inst.exchange = exchange;
            Ok(inst)
        }
        Segment::IndexFuture => {
            if !matches!(exchange, Exchange::Nfo | Exchange::Bfo) {
                return Err(format!(
                    "INDEX_FUTURE requires exchange NFO or BFO (got {exchange:?})"
                ));
            }
            Ok(Instrument::index_future("NIFTY", "2026-11-26", 65, 1755, exchange))
        }
        Segment::IndexOption => {
            if !matches!(exchange, Exchange::Nfo | Exchange::Bfo) {
                return Err(format!(
                    "INDEX_OPTION requires exchange NFO or BFO (got {exchange:?})"
                ));
            }
            let mut inst = Instrument::index_option(
                "NIFTY",
                "2026-11-26",
                0.0,
                OptionRight::Ce,
                65,
                1755,
                exchange,
            );
            inst.strike = match strike_scaled {
                Some(k) => {
                    if k <= 0 || k > MAX_SCALED_PRICE {
                        return Err(format!(
                            "strike_scaled must be in 1..={MAX_SCALED_PRICE} (got {k})"
                        ));
                    }
                    Some(FixedPrice(k))
                }
                None => None,
            };
            Ok(inst)
        }
    }
}

fn handle_fees(args: &Map<String, Value>, incremental: bool) -> Result<Value, String> {
    let allowed: &[&str] = if incremental {
        &[
            "segment",
            "exchange",
            "side",
            "qty",
            "price_scaled",
            "exercised_intrinsic_scaled",
            "fee_profile",
            "prior_order_turnover_inr",
            "prior_order_brokerage_inr",
        ]
    } else {
        &[
            "segment",
            "exchange",
            "side",
            "qty",
            "price_scaled",
            "exercised_intrinsic_scaled",
            "fee_profile",
        ]
    };
    reject_unknown_keys(args, allowed)?;

    let segment = req_segment(args, "segment")?;
    let exchange = req_exchange(args, "exchange")?;
    let side = req_side(args, "side")?;
    let qty = req_i64(args, "qty")?;
    let price_scaled = req_i64(args, "price_scaled")?;
    let exercised_scaled = opt_i64(args, "exercised_intrinsic_scaled", 0)?;
    if !(0..=MAX_SCALED_PRICE).contains(&exercised_scaled) {
        return Err(format!(
            "exercised_intrinsic_scaled must be in 0..={MAX_SCALED_PRICE} (got {exercised_scaled})"
        ));
    }
    let profile_str = req_str(args, "fee_profile")?;
    let profile = FeeProfile::from_name(profile_str)?;
    let (prior_turnover, prior_brokerage) = if incremental {
        (
            opt_f64(args, "prior_order_turnover_inr", 0.0)?,
            opt_f64(args, "prior_order_brokerage_inr", 0.0)?,
        )
    } else {
        (0.0, 0.0)
    };

    let inst = build_cost_instrument(segment, exchange, None)?;
    let fb = compute_incremental_leg_charges_checked(
        &inst,
        side,
        qty,
        FixedPrice(price_scaled),
        FixedPrice(exercised_scaled).to_inr(),
        profile,
        prior_turnover,
        prior_brokerage,
    )?;
    Ok(json!({
        "turnover": fb.turnover,
        "brokerage": fb.brokerage,
        "stt": fb.stt,
        "exchange_txn": fb.exchange_txn,
        "sebi_fee": fb.sebi_fee,
        "stamp_duty": fb.stamp_duty,
        "gst": fb.gst,
        "total": fb.total(),
    }))
}

fn handle_indicative_margin(args: &Map<String, Value>) -> Result<Value, String> {
    reject_unknown_keys(
        args,
        &[
            "segment",
            "exchange",
            "side",
            "qty",
            "price_scaled",
            "spot_price_scaled",
            "strike_scaled",
            "equity_mis_leverage",
            "is_expiry_day",
            "has_protective_hedge",
        ],
    )?;

    let segment = req_segment(args, "segment")?;
    let exchange = req_exchange(args, "exchange")?;
    let side = req_side(args, "side")?;
    let qty = req_i64(args, "qty")?;
    let price_scaled = req_i64(args, "price_scaled")?;
    let spot_price_scaled = opt_i64(args, "spot_price_scaled", 0)?;
    let strike_scaled = opt_some_i64(args, "strike_scaled")?;
    let equity_mis_leverage = opt_f64(args, "equity_mis_leverage", 3.0)?;
    let is_expiry_day = opt_bool(args, "is_expiry_day", false)?;
    let has_protective_hedge = opt_bool(args, "has_protective_hedge", false)?;

    let inst = build_cost_instrument(segment, exchange, strike_scaled)?;
    let margin = estimate_required_margin_checked(
        &inst,
        side,
        qty,
        FixedPrice(price_scaled),
        FixedPrice(spot_price_scaled),
        equity_mis_leverage,
        is_expiry_day,
        has_protective_hedge,
    )?;
    Ok(json!({
        "required_margin_inr": margin,
    }))
}

fn handle_black76(args: &Map<String, Value>) -> Result<Value, String> {
    reject_unknown_keys(args, &["forward", "strike", "tte_years", "iv", "right", "rate"])?;
    let forward = req_f64(args, "forward")?;
    let strike = req_f64(args, "strike")?;
    let tte_years = req_f64(args, "tte_years")?;
    let iv = req_f64(args, "iv")?;
    let right = req_right(args, "right")?;
    let rate = opt_f64(args, "rate", 0.065)?;
    let g = black76_greeks_checked(forward, strike, tte_years, iv, right, rate)?;
    serde_json::to_value(g).map_err(|e| format!("failed to serialize Greeks: {e}"))
}

fn handle_implied_volatility(args: &Map<String, Value>) -> Result<Value, String> {
    reject_unknown_keys(
        args,
        &["option_price", "forward", "strike", "tte_years", "right", "rate"],
    )?;
    let option_price = req_f64(args, "option_price")?;
    let forward = req_f64(args, "forward")?;
    let strike = req_f64(args, "strike")?;
    let tte_years = req_f64(args, "tte_years")?;
    let right = req_right(args, "right")?;
    let rate = opt_f64(args, "rate", 0.065)?;
    match implied_volatility_black76_checked(option_price, forward, strike, tte_years, right, rate)?
    {
        Some(iv) => Ok(json!({
            "iv": iv,
            "status": "solved",
        })),
        None => Ok(json!({
            "iv": Value::Null,
            "status": "no_solution",
        })),
    }
}

fn handle_vrp_presets(args: &Map<String, Value>) -> Result<Value, String> {
    reject_unknown_keys(
        args,
        &[
            "preset",
            "prior_close_spot",
            "trailing_rv_pct",
            "india_vix_pct",
            "blocked_by_macro_event",
            "macro_event_reason",
            "risk_multiplier",
        ],
    )?;
    let preset = req_str(args, "preset")?;
    let prior_close_spot = opt_some_f64(args, "prior_close_spot")?;
    let trailing_rv_pct = opt_some_f64(args, "trailing_rv_pct")?;
    let india_vix_pct = opt_some_f64(args, "india_vix_pct")?;
    let blocked_by_macro_event = opt_bool(args, "blocked_by_macro_event", false)?;
    let macro_event_reason = opt_some_str(args, "macro_event_reason")?;
    let risk_multiplier = opt_f64(args, "risk_multiplier", 1.0)?;

    if !blocked_by_macro_event && macro_event_reason.as_deref().is_some_and(|s| !s.is_empty()) {
        return Err(
            "macro_event_reason can only be non-empty when blocked_by_macro_event=true".into(),
        );
    }

    let mut cfg = build_vrp_preset(
        preset,
        prior_close_spot,
        trailing_rv_pct,
        india_vix_pct,
        blocked_by_macro_event,
        risk_multiplier,
    )?;
    if blocked_by_macro_event {
        cfg.macro_event_reason = macro_event_reason;
    }
    Ok(json!({
        "preset": preset,
        "config": cfg,
    }))
}

fn handle_vrp_study_eval(args: Value) -> Result<Value, String> {
    let req: DailyCondorSessionRequest =
        serde_json::from_value(args).map_err(|e| format!("invalid vrp_study_eval args: {e}"))?;
    let res = eval_daily_condor_session(&req)?;
    serde_json::to_value(res).map_err(|e| format!("failed to serialize vrp_study_eval result: {e}"))
}

fn extract_request_id_fallback(raw: &str) -> String {
    // Depth-aware top-level JSON `"id": "<string>"` scanner (root object at depth == 1 only).
    // Decodes escaped keys (e.g. `"\u0069d"`), rejects root arrays (`[...]`), ignores nested
    // `"id"` fields inside `args`, and refuses duplicate top-level `"id"` keys.
    let trimmed = raw.trim_start();
    if !trimmed.starts_with('{') {
        return String::new();
    }
    let bytes = trimmed.as_bytes();
    let mut i = 0usize;
    let mut depth: i32 = 0;
    let mut in_str = false;
    let mut escaped = false;
    let mut found_id: Option<String> = None;

    while i < bytes.len() {
        let b = bytes[i];
        if in_str {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'{' | b'[' => {
                depth += 1;
                i += 1;
            }
            b'}' | b']' => {
                depth -= 1;
                i += 1;
                if depth == 0 {
                    break;
                }
            }
            b'"' if depth == 1 => {
                let start = i;
                i += 1;
                let mut esc = false;
                while i < bytes.len() {
                    let c = bytes[i];
                    if esc {
                        esc = false;
                    } else if c == b'\\' {
                        esc = true;
                    } else if c == b'"' {
                        break;
                    }
                    i += 1;
                }
                if i >= bytes.len() {
                    break;
                }
                let key_decoded = serde_json::from_str::<String>(&trimmed[start..=i]).ok();
                i += 1;
                let mut j = i;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if key_decoded.as_deref() == Some("id") && j < bytes.len() && bytes[j] == b':' {
                    j += 1;
                    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                        j += 1;
                    }
                    if j < bytes.len() && bytes[j] == b'"' {
                        let vstart = j;
                        j += 1;
                        let mut vesc = false;
                        while j < bytes.len() {
                            let c = bytes[j];
                            if vesc {
                                vesc = false;
                            } else if c == b'\\' {
                                vesc = true;
                            } else if c == b'"' {
                                if let Ok(val) = serde_json::from_str::<String>(&trimmed[vstart..=j]) {
                                    if found_id.is_some() {
                                        return String::new(); // duplicate top-level "id" -> refuse echo
                                    }
                                    found_id = Some(val);
                                }
                                i = j + 1;
                                break;
                            }
                            j += 1;
                        }
                    }
                }
            }
            b'"' => {
                in_str = true;
                i += 1;
            }
            _ => {
                i += 1;
            }
        }
    }
    found_id.unwrap_or_default()
}

pub fn process_line(raw: &str) -> Value {
    let parsed: Value = match serde_json::from_str::<StrictJsonValue>(raw) {
        Ok(StrictJsonValue(v)) => v,
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("number out of range") {
                let id = extract_request_id_fallback(raw);
                return err_response(
                    &id,
                    "INVALID_INPUT",
                    format!("numeric value out of range: {msg}"),
                );
            }
            return err_response("", "INVALID_JSON", format!("malformed JSON: {msg}"));
        }
    };
    let Some(obj) = parsed.as_object() else {
        return err_response("", "INVALID_JSON", "request line must be a JSON object");
    };

    let id = match obj.get("id").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => {
            return err_response(
                "",
                "INVALID_JSON",
                "request must include a non-empty string 'id'",
            );
        }
    };

    if let Err(msg) = reject_unknown_keys(obj, &["version", "id", "op", "args"]) {
        return err_response(&id, "INVALID_INPUT", msg);
    }

    match obj.get("version").and_then(Value::as_u64) {
        Some(PROTOCOL_VERSION) => {}
        Some(other) => {
            return err_response(
                &id,
                "UNSUPPORTED_VERSION",
                format!("unsupported protocol version {other} (supported: {PROTOCOL_VERSION})"),
            );
        }
        None => {
            return err_response(
                &id,
                "UNSUPPORTED_VERSION",
                format!("missing or non-integer 'version' (supported: {PROTOCOL_VERSION})"),
            );
        }
    }

    let op = match obj.get("op").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s,
        _ => return err_response(&id, "INVALID_INPUT", "request must include a string 'op'"),
    };

    let args_val = match obj.get("args") {
        Some(v) if v.is_object() => v,
        _ => return err_response(&id, "INVALID_INPUT", "request must include an object 'args'"),
    };
    let args_map = args_val.as_object().unwrap();

    let res = match op {
        "fees" => handle_fees(args_map, false),
        "incremental_fees" => handle_fees(args_map, true),
        "indicative_margin" => handle_indicative_margin(args_map),
        "black76" => handle_black76(args_map),
        "implied_volatility" => handle_implied_volatility(args_map),
        "vrp_presets" => handle_vrp_presets(args_map),
        "vrp_study_eval" => handle_vrp_study_eval(args_val.clone()),
        other => {
            return err_response(&id, "UNKNOWN_OP", format!("unsupported op '{other}'"));
        }
    };

    match res {
        Ok(result) => ok_response(&id, result),
        Err(msg) => err_response(&id, "INVALID_INPUT", msg),
    }
}

pub fn run() {
    let stdin = io::stdin();
    let mut reader = stdin.lock();
    let mut stdout = io::BufWriter::new(io::stdout());
    loop {
        let resp = match read_bounded_line(&mut reader, MAX_LINE_BYTES) {
            Ok(BoundedLine::Eof) => break,
            Ok(BoundedLine::TooLarge) => err_response(
                "",
                "FRAME_TOO_LARGE",
                format!("request line exceeds maximum size of {MAX_LINE_BYTES} bytes"),
            ),
            Ok(BoundedLine::Line(bytes)) => {
                if bytes.iter().all(|b| b.is_ascii_whitespace()) {
                    continue;
                }
                match std::str::from_utf8(&bytes) {
                    Ok(s) => process_line(s.trim()),
                    Err(e) => err_response(
                        "",
                        "INVALID_UTF8",
                        format!("request line contains invalid UTF-8: {e}"),
                    ),
                }
            }
            Err(e) => {
                eprintln!("engine-batch stdin read error: {e}");
                std::process::exit(1);
            }
        };
        let serialized = match serde_json::to_string(&resp) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("engine-batch serialize error: {e}");
                std::process::exit(1);
            }
        };
        if let Err(e) = writeln!(stdout, "{serialized}") {
            eprintln!("engine-batch stdout write error: {e}");
            std::process::exit(1);
        }
        if let Err(e) = stdout.flush() {
            eprintln!("engine-batch stdout flush error: {e}");
            std::process::exit(1);
        }
    }
}
