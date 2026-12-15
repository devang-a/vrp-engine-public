//! Deterministic nanosecond clock & pure-Rust IST (`UTC+05:30`) calendar helpers.

pub const NS_PER_MS: i64 = 1_000_000;
pub const NS_PER_SEC: i64 = 1_000_000_000;
pub const IST_OFFSET_SEC: i64 = 5 * 3600 + 30 * 60;

/// Convert `(year, month, day, hour, min, sec)` in IST to Unix epoch nanoseconds.
pub fn ist_ymd_hms_to_ns(year: i32, month: u32, day: u32, h: u32, m: u32, s: u32) -> i64 {
    let days = days_from_civil(year, month, day);
    let ist_sec = days * 86_400 + (h as i64) * 3600 + (m as i64) * 60 + (s as i64);
    (ist_sec - IST_OFFSET_SEC) * NS_PER_SEC
}

/// Howard Hinnant's civil-from-days algorithm (zero external datetime crate).
fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
    let y = (y as i64) - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = m as u64;
    let d = d as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

fn civil_from_days(z: i64) -> (i32, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = (y + if m <= 2 { 1 } else { 0 }) as i32;
    (year, m as u32, d as u32)
}

/// Return `(year, month, day, weekday_mon0, hour, minute, second)` in IST for a nanosecond epoch timestamp.
/// `weekday_mon0`: 0 = Monday .. 6 = Sunday (matches Python `datetime.weekday()`).
#[inline]
pub fn ns_to_ist_parts(ts_ns: i64) -> (i32, u32, u32, u32, u32, u32, u32) {
    let ist_sec = ts_ns.div_euclid(NS_PER_SEC) + IST_OFFSET_SEC;
    let days = ist_sec.div_euclid(86_400);
    let sod = ist_sec.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    let weekday = (days + 3).rem_euclid(7) as u32;
    let h = (sod / 3600) as u32;
    let min = ((sod % 3600) / 60) as u32;
    let s = (sod % 60) as u32;
    (y, m, d, weekday, h, min, s)
}

/// Return `"HH:MM:SS"` in IST for a nanosecond epoch timestamp.
pub fn ns_to_ist_hms(ts_ns: i64) -> String {
    let ist_sec = ts_ns.div_euclid(NS_PER_SEC) + IST_OFFSET_SEC;
    let sod = ist_sec.rem_euclid(86_400);
    let h = sod / 3600;
    let m = (sod % 3600) / 60;
    let s = sod % 60;
    format!("{h:02}:{m:02}:{s:02}")
}

/// Return `"YYYY-MM-DD"` in IST for a nanosecond epoch timestamp.
pub fn ns_to_ist_date(ts_ns: i64) -> String {
    let ist_sec = ts_ns.div_euclid(NS_PER_SEC) + IST_OFFSET_SEC;
    let days = ist_sec.div_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Parse strict canonical `"YYYY-MM-DD"` (exactly 10 ASCII bytes, 4-digit year,
/// 2-digit month, 2-digit day, no signs or whitespace) validating Gregorian month lengths & leap years.
pub fn parse_ymd(ymd: &str) -> Option<(i32, u32, u32)> {
    let b = ymd.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    if !b[0..4].iter().all(|c| c.is_ascii_digit())
        || !b[5..7].iter().all(|c| c.is_ascii_digit())
        || !b[8..10].iter().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let y: i32 = ymd[0..4].parse().ok()?;
    let m: u32 = ymd[5..7].parse().ok()?;
    let d: u32 = ymd[8..10].parse().ok()?;
    if !(1..=12).contains(&m) {
        return None;
    }
    let max_day = days_in_month(y, m);
    if d < 1 || d > max_day {
        return None;
    }
    Some((y, m, d))
}

/// Parse `"HH:MM:SS"` into `(hour, minute, second)`.
pub fn parse_hms(hms: &str) -> Option<(u32, u32, u32)> {
    let mut parts = hms.trim().split(':');
    let h: u32 = parts.next()?.parse().ok()?;
    let m: u32 = parts.next()?.parse().ok()?;
    let s: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || h >= 24 || m >= 60 || s >= 60 {
        return None;
    }
    Some((h, m, s))
}

/// Parse `"YYYY-MM-DD"` into days since Unix epoch (1970-01-01).
pub fn parse_ymd_days(ymd: &str) -> Option<i64> {
    let (y, m, d) = parse_ymd(ymd)?;
    Some(days_from_civil(y, m, d))
}

/// Signed calendar days from `from_ymd` to `to_ymd` (`to - from`).
pub fn calendar_days_between(from_ymd: &str, to_ymd: &str) -> Option<i64> {
    Some(parse_ymd_days(to_ymd)? - parse_ymd_days(from_ymd)?)
}

#[derive(Debug, Clone)]
pub struct SimClock {
    now_ns: i64,
}

impl SimClock {
    pub fn new(start_ns: i64) -> Self {
        Self { now_ns: start_ns }
    }

    #[inline]
    pub fn now_ns(&self) -> i64 {
        self.now_ns
    }

    pub fn advance_to(&mut self, target_ns: i64) -> Result<(), String> {
        if target_ns < self.now_ns {
            return Err(format!(
                "SimClock cannot move backwards: {target_ns} < {}",
                self.now_ns
            ));
        }
        self.now_ns = target_ns;
        Ok(())
    }

    pub fn hms_ist(&self) -> String {
        ns_to_ist_hms(self.now_ns)
    }

    pub fn date_ist(&self) -> String {
        ns_to_ist_date(self.now_ns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ymd_validates_month_lengths_and_leap_years() {
        assert_eq!(parse_ymd("2026-02-28"), Some((2026, 2, 28)));
        assert_eq!(parse_ymd("2024-02-29"), Some((2024, 2, 29)));
        assert_eq!(parse_ymd("2000-02-29"), Some((2000, 2, 29)));
        assert_eq!(parse_ymd("2026-02-29"), None);
        assert_eq!(parse_ymd("2026-02-30"), None);
        assert_eq!(parse_ymd("1900-02-29"), None);
        assert_eq!(parse_ymd("2026-04-31"), None);
        assert_eq!(parse_ymd("2026-00-10"), None);
        assert_eq!(parse_ymd("2026-13-01"), None);
        assert_eq!(parse_ymd("2026-12-1"), None);
        assert_eq!(parse_ymd("+2026-12-01"), None);
        assert_eq!(parse_ymd(" 2026-12-01 "), None);
        assert_eq!(parse_ymd("2147483647-12-01"), None);
        assert_eq!(parse_ymd_days("2026-02-30"), None);
        assert!(parse_ymd_days("2024-02-29").is_some());
    }
}
