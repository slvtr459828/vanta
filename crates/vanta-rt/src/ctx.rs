//! Ngữ cảnh của một seed: các luồng RNG đặt tên, kho buggify, trace digest. Sống trong `Executor`, không static.
use std::collections::BTreeMap;

use crate::digest::Digest;
use crate::rng::{Xoshiro256, below};

/// Luồng RNG đặt tên. Mỗi luồng suy ra độc lập từ seed, nên thêm rút ở luồng này không đổi luồng khác.
/// Chèn/đổi thứ tự biến thể = đổi cách tiêu thụ RNG => tăng `SEED_EPOCH`. Thêm ở CUỐI không đổi luồng cũ nên không
/// cần tăng (phase 05 thêm `Buggify`; golden digest chứng minh).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Stream {
    Sched,
    Net,
    Disk,
    Clock,
    /// Lịch fault của driver (`sim::faults::Driver`). Chỉ driver rút ở đây, nên lịch không dịch theo workload.
    Fault,
    App,
    /// Quyết định điểm `buggify!()`: bật/tắt theo điểm lúc chạm đầu tiên, rồi nổ theo xác suất.
    Buggify,
}

const STREAMS: usize = 7;

/// Tay cầm rút số ngẫu nhiên. Mọi lần rút được băm vào digest. Chỉ tồn tại bên trong `with_rng`.
pub struct Draw<'a> {
    rng: &'a mut Xoshiro256,
    digest: &'a mut Digest,
    stream: u64,
}

impl Draw<'_> {
    pub fn next_u64(&mut self) -> u64 {
        let v = self.rng.next();
        self.digest.event(crate::exec::TAG_RNG, self.stream, v);
        v
    }
    /// Đều trong `[0, n)`, `n > 0`.
    pub fn below(&mut self, n: u64) -> u64 {
        below(n, || self.next_u64())
    }
    /// Đúng với xác suất `num/den`.
    pub fn chance(&mut self, num: u64, den: u64) -> bool {
        self.below(den) < num
    }
}

/// Trạng thái một điểm buggify, khoá theo vị trí nguồn `(file, line, col)`. Logic: `sim::faults::buggify_at`.
#[derive(Clone, Copy, Debug, Default)]
pub struct BuggifySite {
    /// `None` = chưa quyết định điểm này bật hay tắt trong seed.
    pub enabled: Option<bool>,
    pub hits: u64,
    pub fired: u64,
}

/// Điểm await `(file, line, col)` của lời gọi leaf (sleep, đĩa, mạng) mà một task đang treo khi process bị kill.
pub type CrashSite = (&'static str, u32, u32);

pub(crate) struct Ctx {
    rngs: [Xoshiro256; STREAMS],
    pub(crate) digest: Digest,
    buggify: BTreeMap<(&'static str, u32, u32), BuggifySite>,
    /// Coverage phase 06: mỗi điểm await có task bị kill đang treo ở đó, kèm số lần. Chỉ quan sát, không vào digest.
    crash_sites: BTreeMap<CrashSite, u64>,
    /// Task bị kill khi đang treo ở chỗ không có nhãn (kênh, `select2`, `Notify`...) hoặc đang chạy (tự kill).
    crash_untracked: u64,
    /// Bộ đếm sự kiện fault theo loại (coverage của phase 06).
    #[cfg(vanta_sim)]
    faults: [u64; crate::simtypes::FAULT_KINDS],
    /// Có băm sự kiện fault vào digest không: bật cùng `FaultConfig::enabled`. Tắt => đường không-lỗi giữ nguyên
    /// digest cũ từng byte (bộ đếm vẫn tăng, không ảnh hưởng digest).
    #[cfg(vanta_sim)]
    pub(crate) digest_faults: bool,
}

impl Ctx {
    pub(crate) fn new(seed: u64) -> Self {
        let mk = |i: u64| Xoshiro256::from_seed(seed ^ (i + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        Ctx {
            rngs: [mk(0), mk(1), mk(2), mk(3), mk(4), mk(5), mk(6)],
            digest: Digest::default(),
            buggify: BTreeMap::new(),
            crash_sites: BTreeMap::new(),
            crash_untracked: 0,
            #[cfg(vanta_sim)]
            faults: [0; crate::simtypes::FAULT_KINDS],
            #[cfg(vanta_sim)]
            digest_faults: false,
        }
    }
    pub(crate) fn draw(&mut self, stream: Stream) -> Draw<'_> {
        Draw {
            rng: &mut self.rngs[stream as usize],
            digest: &mut self.digest,
            stream: stream as u64,
        }
    }
    pub(crate) fn buggify_site(
        &mut self,
        file: &'static str,
        line: u32,
        col: u32,
    ) -> &mut BuggifySite {
        self.buggify.entry((file, line, col)).or_default()
    }
    pub(crate) fn count_crash(&mut self, site: Option<CrashSite>) {
        match site {
            Some(k) => *self.crash_sites.entry(k).or_default() += 1,
            None => self.crash_untracked += 1,
        }
    }
    pub(crate) fn crash_sites(&self) -> (Vec<(CrashSite, u64)>, u64) {
        (
            self.crash_sites.iter().map(|(k, v)| (*k, *v)).collect(),
            self.crash_untracked,
        )
    }
    #[cfg(vanta_sim)]
    pub(crate) fn count_fault(&mut self, kind: crate::simtypes::FaultKind) {
        self.faults[kind as usize] += 1;
    }
    #[cfg(vanta_sim)]
    pub(crate) fn fault_counts(&self) -> crate::simtypes::FaultCounts {
        crate::simtypes::FaultCounts(self.faults)
    }
    /// Mọi điểm buggify đã chạm, theo thứ tự khoá.
    pub(crate) fn buggify_sites(&self) -> Vec<((&'static str, u32, u32), BuggifySite)> {
        self.buggify.iter().map(|(k, v)| (*k, *v)).collect()
    }
}
