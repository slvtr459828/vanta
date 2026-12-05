//! Thời gian ảo: số nguyên u64 nano giây. `std::time::Instant` bị cấm (clippy.toml); không có float.
use std::ops::{Add, Sub};

/// Khoảng thời gian ảo, đơn vị nano giây. Phép nhân bão hoà thay vì tràn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Duration(u64);

impl Duration {
    pub const ZERO: Duration = Duration(0);

    pub const fn from_nanos(n: u64) -> Self {
        Duration(n)
    }
    pub const fn from_micros(n: u64) -> Self {
        Duration(n.saturating_mul(1_000))
    }
    pub const fn from_millis(n: u64) -> Self {
        Duration(n.saturating_mul(1_000_000))
    }
    pub const fn from_secs(n: u64) -> Self {
        Duration(n.saturating_mul(1_000_000_000))
    }
    pub const fn as_nanos(self) -> u64 {
        self.0
    }
}

/// Thời điểm ảo: nano giây kể từ lúc `Runtime` được tạo (`Instant::ZERO`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant(u64);

impl Instant {
    pub const ZERO: Instant = Instant(0);

    pub const fn from_nanos(n: u64) -> Self {
        Instant(n)
    }

    pub const fn as_nanos(self) -> u64 {
        self.0
    }
    /// `self - earlier`, về 0 nếu `earlier` muộn hơn.
    pub const fn duration_since(self, earlier: Instant) -> Duration {
        Duration(self.0.saturating_sub(earlier.0))
    }
}

impl Add for Duration {
    type Output = Duration;
    fn add(self, o: Duration) -> Duration {
        Duration(self.0.saturating_add(o.0))
    }
}

impl Add<Duration> for Instant {
    type Output = Instant;
    fn add(self, d: Duration) -> Instant {
        Instant(self.0.saturating_add(d.0))
    }
}

impl Sub<Instant> for Instant {
    type Output = Duration;
    fn sub(self, earlier: Instant) -> Duration {
        self.duration_since(earlier)
    }
}

/// Đồng hồ cục bộ của một process: `local = global + global * drift_ppm / 10^6 + offset`, bão hoà ở 0.
/// Timer luôn nằm trên đồng hồ toàn cục; `to_global` đổi khoảng thời gian cục bộ sang toàn cục.
/// Chỉ số nguyên (ppm nguyên, i128 trung gian): không float, không libm.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Clock {
    pub offset_ns: i64,
    pub drift_ppm: i32,
}

const PPM: i128 = 1_000_000;

impl Clock {
    /// `drift_ppm` phải > -10^6 (đồng hồ không đứng yên hay chạy ngược).
    pub fn new(offset_ns: i64, drift_ppm: i32) -> Self {
        assert!(
            i128::from(drift_ppm) > -PPM,
            "drift_ppm must be > -1_000_000"
        );
        Clock {
            offset_ns,
            drift_ppm,
        }
    }

    pub fn local(self, global: Instant) -> Instant {
        let g = i128::from(global.as_nanos());
        let l = g + g * i128::from(self.drift_ppm) / PPM + i128::from(self.offset_ns);
        Instant(u64::try_from(l.max(0)).unwrap_or(u64::MAX))
    }

    /// Khoảng thời gian cục bộ `d` kéo dài bao lâu trên đồng hồ toàn cục (làm tròn xuống).
    pub fn to_global(self, d: Duration) -> Duration {
        let g = i128::from(d.as_nanos()) * PPM / (PPM + i128::from(self.drift_ppm));
        Duration(u64::try_from(g).unwrap_or(u64::MAX))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_clock_is_identity() {
        let c = Clock::default();
        assert_eq!(c.local(Instant::from_nanos(12345)).as_nanos(), 12345);
        assert_eq!(c.to_global(Duration::from_nanos(777)).as_nanos(), 777);
    }

    #[test]
    fn offset_and_drift() {
        let c = Clock::new(1_000, 500_000); // +50% nhanh hơn, +1us
        assert_eq!(
            c.local(Instant::from_nanos(2_000)).as_nanos(),
            2_000 + 1_000 + 1_000
        );
        assert_eq!(c.to_global(Duration::from_nanos(3_000)).as_nanos(), 2_000);
        let neg = Clock::new(-5_000, 0);
        assert_eq!(neg.local(Instant::from_nanos(1_000)).as_nanos(), 0); // bão hoà
    }
}
