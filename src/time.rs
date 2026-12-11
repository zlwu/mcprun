use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// UTC wall-clock timestamp stored as Unix seconds and subsecond nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timestamp {
    secs: u64,
    nanos: u32,
}

impl Timestamp {
    pub fn now() -> Self {
        let d = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO);
        Self {
            secs: d.as_secs(),
            nanos: d.subsec_nanos(),
        }
    }

    pub fn from_unix(secs: u64, nanos: u32) -> Self {
        Self {
            secs: secs.saturating_add(u64::from(nanos / 1_000_000_000)),
            nanos: nanos % 1_000_000_000,
        }
    }

    pub fn elapsed_since(self, earlier: Self) -> Duration {
        if self <= earlier {
            return Duration::ZERO;
        }
        let mut secs = self.secs - earlier.secs;
        let nanos = if self.nanos >= earlier.nanos {
            self.nanos - earlier.nanos
        } else {
            secs -= 1;
            1_000_000_000 + self.nanos - earlier.nanos
        };
        Duration::new(secs, nanos)
    }

    pub fn sub_duration(self, d: Duration) -> Self {
        let d_secs = d.as_secs();
        let d_nanos = d.subsec_nanos();
        if self.secs < d_secs || (self.secs == d_secs && self.nanos <= d_nanos) {
            return Self::from_unix(0, 0);
        }
        if self.nanos >= d_nanos {
            Self {
                secs: self.secs - d_secs,
                nanos: self.nanos - d_nanos,
            }
        } else {
            Self {
                secs: self.secs - d_secs - 1,
                nanos: 1_000_000_000 + self.nanos - d_nanos,
            }
        }
    }

    pub fn format_rfc3339(self) -> String {
        let days = (self.secs / 86_400) as i64;
        let rem = self.secs % 86_400;
        let hour = rem / 3_600;
        let min = (rem % 3_600) / 60;
        let sec = rem % 60;
        let (year, month, day) = civil_from_days(days);
        format!(
            "{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{:09}Z",
            self.nanos
        )
    }
}

impl serde::Serialize for Timestamp {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.format_rfc3339())
    }
}

/// Converts days since 1970-01-01 to proleptic Gregorian `(year, month, day)`.
pub fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);
    (year, month as u32, day as u32)
}

/// Formats the current local time as `HH:MM:SS` using POSIX `localtime_r`.
pub fn format_local_hms() -> String {
    let mut now: libc::time_t = 0;
    unsafe {
        libc::time(&mut now);
    }
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let ok = unsafe { !libc::localtime_r(&now, &mut tm).is_null() };
    if !ok {
        return "00:00:00".to_string();
    }
    format!("{:02}:{:02}:{:02}", tm.tm_hour, tm.tm_min, tm.tm_sec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_rfc3339_dates() {
        assert_eq!(
            Timestamp::from_unix(0, 0).format_rfc3339(),
            "1970-01-01T00:00:00.000000000Z"
        );
        // 2024-02-29T12:34:56.789000000Z -> days = 19782
        let leap = Timestamp::from_unix(19_782 * 86_400 + 12 * 3600 + 34 * 60 + 56, 789_000_000);
        assert_eq!(leap.format_rfc3339(), "2024-02-29T12:34:56.789000000Z");

        // 2025-12-31T23:59:59.000000001Z -> days = 20453
        let year_end = Timestamp::from_unix(20_453 * 86_400 + 86_399, 1);
        assert_eq!(year_end.format_rfc3339(), "2025-12-31T23:59:59.000000001Z");
    }

    #[test]
    fn test_elapsed_since_and_sub_duration() {
        let a = Timestamp::from_unix(100, 200_000_000);
        let b = Timestamp::from_unix(102, 100_000_000);
        assert_eq!(b.elapsed_since(a), Duration::new(1, 900_000_000));
        assert_eq!(a.elapsed_since(b), Duration::ZERO);
        assert_eq!(a.elapsed_since(a), Duration::ZERO);

        assert_eq!(
            b.sub_duration(Duration::new(1, 900_000_000)),
            Timestamp::from_unix(100, 200_000_000)
        );
        assert_eq!(
            a.sub_duration(Duration::from_secs(500)),
            Timestamp::from_unix(0, 0)
        );
    }

    #[test]
    fn test_format_local_hms() {
        let s = format_local_hms();
        let bytes = s.as_bytes();
        assert_eq!(bytes.len(), 8);
        assert_eq!(bytes[2], b':');
        assert_eq!(bytes[5], b':');
    }
}
