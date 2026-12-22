//! Swarm testing: mỗi fault bật/tắt ĐỘC LẬP theo seed, tham số rút ngẫu nhiên trong khoảng (một cấu hình đồng
//! nhất bật mọi fault che mất bug cần ít fault; swarm phủ cả các tập con).
//!
//! `seed -> FaultConfig` là hàm thuần, chạy TRƯỚC khi có `Runtime`: không rút từ bất kỳ `Stream` nào của executor
//! nên không làm lệch luồng RNG nào. Mỗi nhóm fault có luồng con riêng suy ra từ `(seed, GROUP_id)`, nên thêm một
//! nhóm mới (id mới) không đổi tham số của nhóm cũ.
//!
//! **Đổi bất cứ thứ gì ở đây (hằng, khoảng, xác suất bật, thứ tự, id nhóm) = cùng seed ra cấu hình khác = PHẢI tăng
//! `vanta_rt::SEED_EPOCH`** rồi `vsim golden --update`. Golden digest đỏ nếu quên.
use vanta_rt::sim::{FaultConfig, FaultKind};
use vanta_rt::{Duration, SWARM_ZOMBIE_DELAY_MAX, SchedMode};

const SWARM_SALT: u64 = 0x5741_524D_5EED_0001;
const GOLDEN_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

/// SplitMix64 (Vigna), bản riêng của swarm; không dùng `Draw` vì chưa có executor và để không vào digest/stream nào.
struct Rng(u64);

impl Rng {
    fn new(seed: u64, group: u64) -> Self {
        Rng(seed ^ SWARM_SALT ^ group.wrapping_mul(GOLDEN_GAMMA))
    }
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(GOLDEN_GAMMA);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// `[0, n)`; thiên lệch ~n/2^64, không đáng kể cho việc chọn tham số.
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    /// `[lo, hi]`.
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.below(hi - lo + 1)
    }
    /// Đúng với xác suất `pct`%.
    fn pct(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
}

fn ppm(r: &mut Rng, lo: u32, hi: u32) -> u32 {
    u32::try_from(r.range(u64::from(lo), u64::from(hi))).expect("ppm fits u32")
}

/// Kế hoạch của một seed: chế độ lập lịch + cấu hình fault.
#[derive(Clone, Copy, Debug)]
pub struct Plan {
    pub sched: SchedMode,
    pub faults: FaultConfig,
}

pub fn plan(seed: u64, window: Duration) -> Plan {
    Plan {
        sched: SchedMode::from_seed(seed),
        faults: swarm(seed, window),
    }
}

/// Cấu hình fault của `seed`. `window` = độ dài giai đoạn lỗi (thời gian ảo): chu kỳ của driver tỉ lệ theo nó.
/// `enabled` = có ít nhất một nhóm bật (không có nhóm nào bật thì chính là `FaultConfig::none()`).
pub fn swarm(seed: u64, window: Duration) -> FaultConfig {
    let w = window.as_nanos().max(1_000_000);
    let mut f = FaultConfig::none();

    // 0: mất tập con sector pending khi crash máy
    let mut r = Rng::new(seed, 0);
    if r.pct(80) {
        f.survive_ppm = ppm(&mut r, 100_000, 900_000);
    }
    // 1: xé write nhiều sector
    let mut r = Rng::new(seed, 1);
    if r.pct(50) {
        f.torn_ppm = ppm(&mut r, 100_000, 900_000);
    }
    // 2: thay đổi thư mục chưa sync_dir sống sót
    let mut r = Rng::new(seed, 2);
    if r.pct(60) {
        f.dir_survive_ppm = ppm(&mut r, 100_000, 900_000);
    }
    // 3: bit rot lúc crash máy
    let mut r = Rng::new(seed, 3);
    if r.pct(30) {
        f.bitflip_ppm = ppm(&mut r, 20_000, 400_000);
    }
    // 4: sync lỗi
    let mut r = Rng::new(seed, 4);
    if r.pct(35) {
        f.sync_error_ppm = ppm(&mut r, 5_000, 150_000);
    }
    // 5: zombie write
    let mut r = Rng::new(seed, 5);
    if r.pct(40) {
        f.zombie_ppm = ppm(&mut r, 200_000, 900_000);
        f.zombie_delay_max =
            Duration::from_micros(r.range(1_000, SWARM_ZOMBIE_DELAY_MAX.as_nanos() / 1_000));
    }
    // 6: trễ đuôi dài
    let mut r = Rng::new(seed, 6);
    if r.pct(50) {
        f.tail_ppm = ppm(&mut r, 10_000, 200_000);
    }
    // 7: rớt kết nối
    let mut r = Rng::new(seed, 7);
    if r.pct(40) {
        f.conn_drop_ppm = ppm(&mut r, 2_000, 50_000);
    }
    // 8: buggify
    let mut r = Rng::new(seed, 8);
    if r.pct(60) {
        f.buggify_site_ppm = ppm(&mut r, 100_000, 600_000);
        f.buggify_fire_ppm = ppm(&mut r, 20_000, 300_000);
    }
    // 9: driver crash máy (kéo theo peer chết im lặng)
    let mut r = Rng::new(seed, 9);
    if r.pct(60) {
        f.crash_machine_every = Duration::from_nanos(r.range(w / 10, w * 2));
    }
    // 10: driver crash process
    let mut r = Rng::new(seed, 10);
    if r.pct(50) {
        f.crash_process_every = Duration::from_nanos(r.range(w / 10, w * 2));
    }
    // 11: driver partition (đối xứng / bất đối xứng, tự heal)
    let mut r = Rng::new(seed, 11);
    if r.pct(50) {
        f.partition_every = Duration::from_nanos(r.range(w / 10, w * 2));
        let lo = r.range(w / 200, w / 20);
        f.partition_len_min = Duration::from_nanos(lo);
        f.partition_len_max = Duration::from_nanos(lo + r.range(0, w / 5));
        f.partition_asym_ppm = match r.below(10) {
            0..=2 => 0,
            3..=4 => 1_000_000,
            _ => ppm(&mut r, 100_000, 900_000),
        };
    }

    // 12: chia/gộp khúc `recv` (nhóm thêm sau M0: ở CUỐI để không đổi tham số các nhóm cũ)
    let mut r = Rng::new(seed, 12);
    if r.pct(50) {
        f.rechunk_ppm = ppm(&mut r, 50_000, 800_000);
    }

    // 13: mất cả một AZ (nhóm thêm ở 06b, CUỐI: không đổi tham số các nhóm cũ). Harness xếp lịch theo fault budget
    // (`docs/fault-model.md`, M2a), `Driver` không đụng tới.
    let mut r = Rng::new(seed, 13);
    if r.pct(40) {
        f.az_loss_every = Duration::from_nanos(r.range(w / 5, w * 2));
    }
    // 14: partition giữa hai AZ, tự heal sau `[len/4, len]`
    let mut r = Rng::new(seed, 14);
    if r.pct(40) {
        f.az_partition_every = Duration::from_nanos(r.range(w / 5, w * 2));
        f.az_partition_len = Duration::from_nanos(r.range(w / 100, w / 10));
    }

    f.enabled = any_on(&f);
    f
}

/// Núm swarm của fault đĩa M3a (nhóm 15-17), TẮT mặc định: `swarm`/`plan` không gọi nó, nên cấu hình và digest của mọi workload
/// hiện có không đổi. Workload nào có file engine (tên bắt đầu `prefix`) gọi nó trên cấu hình `swarm` đã rút. Nhóm có luồng con
/// riêng `(seed, id)` như mọi nhóm, và nhóm cũ không bị đụng tới. Bật hàm này cho một workload là đổi lịch của nó: phải tăng
/// `vanta_rt::SEED_EPOCH` (M3a: một lần, ở phase 04a).
pub fn with_disk_faults(
    f: &mut FaultConfig,
    seed: u64,
    window: Duration,
    prefix: &'static str,
    dense_full: bool,
) {
    assert!(
        !prefix.is_empty(),
        "fault đĩa cần một tiền tố, rỗng = không áp"
    );
    let w = window.as_nanos().max(1_000_000);
    f.disk_fault_prefix = prefix;
    // 15: lỗi sector tiềm ẩn lúc crash máy
    let mut r = Rng::new(seed, 15);
    if r.pct(40) {
        f.lse_ppm = ppm(&mut r, 50_000, 500_000);
    }
    // 16: write chuyển hướng (theo write, nên xác suất nhỏ)
    let mut r = Rng::new(seed, 16);
    if r.pct(40) {
        f.misdirect_ppm = ppm(&mut r, 1_000, 30_000);
    }
    // 17: đĩa đầy do Driver xếp lịch
    let mut r = Rng::new(seed, 17);
    if r.pct(if dense_full { 70 } else { 40 }) {
        // `dense_full`: cửa sổ đầy dài và dày hơn, vì đích của `Driver` là một máy trong ~12 và storage chỉ ghi `eng-storage` mỗi nhịp
        // flush: lịch thưa hiếm khi trùng một `commit` (M3a 04a: 0 `NoSpace` trong 1500 seed).
        let (every, len) = if dense_full {
            ((w / 100, w / 10), (w / 20, w / 5))
        } else {
            ((w / 5, w * 2), (w / 100, w / 10))
        };
        f.disk_full_every = Duration::from_nanos(r.range(every.0, every.1));
        f.disk_full_len = Duration::from_nanos(r.range(len.0, len.1));
    }
    f.enabled = any_on(f);
}

/// Núm swarm của pause process (nhóm 18, M3a phase 01b), TẮT mặc định: `swarm`/`plan` không gọi nó (cấu hình và digest của mọi
/// workload hiện có không đổi); chỉ `vsim --with-pause` (`Opts::pause`) hoặc workload tự gọi. Cùng quy tắc với
/// `with_disk_faults`: luồng con riêng `(seed, 18)`, nhóm cũ không bị đụng; bật cho một workload là đổi lịch của nó nên phải
/// tăng `vanta_rt::SEED_EPOCH` (M3a: một lần, ở phase 04a).
pub fn with_pause(f: &mut FaultConfig, seed: u64, window: Duration) {
    let w = window.as_nanos().max(1_000_000);
    // 18: pause process; độ dài tối đa cỡ `[w/100, w/10]` để vượt timeout RPC/lease (120 ms ở cửa sổ 10 s) trong phần lớn seed bật
    let mut r = Rng::new(seed, 18);
    if r.pct(50) {
        f.pause_every = Duration::from_nanos(r.range(w / 20, w));
        f.pause_len_max = Duration::from_nanos(r.range(w / 100, w / 10));
    }
    f.enabled = any_on(f);
}

/// Có ít nhất một nhóm fault bật (không có nhóm nào bật thì chính là `FaultConfig::none()`).
fn any_on(f: &FaultConfig) -> bool {
    f.survive_ppm > 0
        || f.torn_ppm > 0
        || f.dir_survive_ppm > 0
        || f.bitflip_ppm > 0
        || f.sync_error_ppm > 0
        || f.zombie_ppm > 0
        || f.tail_ppm > 0
        || f.conn_drop_ppm > 0
        || f.rechunk_ppm > 0
        || f.buggify_site_ppm > 0
        || f.crash_machine_every.as_nanos() > 0
        || f.crash_process_every.as_nanos() > 0
        || f.partition_every.as_nanos() > 0
        || f.az_loss_every.as_nanos() > 0
        || f.az_partition_every.as_nanos() > 0
        || f.lse_ppm > 0
        || f.misdirect_ppm > 0
        || f.disk_full_every.as_nanos() > 0
        || f.pause_every.as_nanos() > 0
}

/// Ablation (`vsim run --disable-fault`): ép các loại fault trong `kinds` về 0 trên cấu hình đã rút (hàm thuần, không rút
/// gì, không đổi cấu hình khi `kinds` rỗng). "Tắt" = đặt núm điều khiển của loại đó về 0 như `docs/fault-model.md` (với
/// `survive_ppm`/`dir_survive_ppm` = 0 là mất hết dữ liệu chưa bền vững, tức đĩa không lỗi, KHÔNG phải "không mất gì").
/// Loại dẫn xuất tắt theo núm sinh ra nó: `SilentPeerDeath` theo MỌI cách mất máy (crash máy và mất AZ); `Heal`, `PartitionBlocked` theo cả partition;
/// `PartitionSym` thì mọi partition thành bất đối xứng, `PartitionAsym` thì thành đối xứng, cả hai thì không có partition.
pub fn disable(f: &mut FaultConfig, kinds: &[FaultKind]) {
    if kinds.is_empty() {
        return;
    }
    let has = |k| kinds.contains(&k);
    if has(FaultKind::MachineCrash) || has(FaultKind::SilentPeerDeath) {
        f.crash_machine_every = Duration::ZERO;
    }
    if has(FaultKind::AzLoss) || has(FaultKind::SilentPeerDeath) {
        f.az_loss_every = Duration::ZERO;
    }
    if has(FaultKind::AzPartition) || has(FaultKind::Heal) || has(FaultKind::PartitionBlocked) {
        f.az_partition_every = Duration::ZERO;
    }
    if has(FaultKind::ProcessCrash) {
        f.crash_process_every = Duration::ZERO;
    }
    if has(FaultKind::SubsetLoss) {
        f.survive_ppm = 0;
    }
    if has(FaultKind::TornWrite) {
        f.torn_ppm = 0;
    }
    if has(FaultKind::MetaLost) {
        f.dir_survive_ppm = 0;
    }
    if has(FaultKind::SyncError) {
        f.sync_error_ppm = 0;
    }
    if has(FaultKind::BitFlip) {
        f.bitflip_ppm = 0;
    }
    if has(FaultKind::ZombieWrite) {
        f.zombie_ppm = 0;
    }
    if has(FaultKind::LatencyTail) {
        f.tail_ppm = 0;
    }
    if has(FaultKind::ConnDrop) {
        f.conn_drop_ppm = 0;
    }
    if has(FaultKind::Rechunk) {
        f.rechunk_ppm = 0;
    }
    if has(FaultKind::Lse) {
        f.lse_ppm = 0;
    }
    if has(FaultKind::MisdirectedWrite) {
        f.misdirect_ppm = 0;
    }
    if has(FaultKind::DiskFull) {
        f.disk_full_every = Duration::ZERO;
    }
    if has(FaultKind::Pause) {
        f.pause_every = Duration::ZERO;
    }
    let (sym, asym) = (has(FaultKind::PartitionSym), has(FaultKind::PartitionAsym));
    if (sym && asym) || has(FaultKind::Heal) || has(FaultKind::PartitionBlocked) {
        f.partition_every = Duration::ZERO;
    } else if sym {
        f.partition_asym_ppm = 1_000_000;
    } else if asym {
        f.partition_asym_ppm = 0;
    }
    f.enabled = any_on(f);
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: Duration = Duration::from_millis(200);

    #[test]
    fn pure_function_of_seed() {
        for s in 0..200 {
            assert_eq!(swarm(s, W), swarm(s, W));
        }
        assert_ne!(swarm(1, W), swarm(2, W));
    }

    #[test]
    fn disable_is_noop_when_empty_and_zeroes_the_knob() {
        for s in 0..200 {
            let base = swarm(s, W);
            let mut f = base;
            disable(&mut f, &[]);
            assert_eq!(f, base);
            disable(&mut f, &[FaultKind::MachineCrash, FaultKind::LatencyTail]);
            assert_eq!(f.crash_machine_every, Duration::ZERO);
            assert_eq!(f.tail_ppm, 0);
            assert_eq!(f.crash_process_every, base.crash_process_every);
            assert_eq!(f.enabled, any_on(&f));
        }
        let mut f = swarm(0, W);
        f.partition_every = Duration::from_millis(10);
        disable(&mut f, &[FaultKind::PartitionSym]);
        assert_eq!(f.partition_asym_ppm, 1_000_000);
        disable(&mut f, &[FaultKind::PartitionSym, FaultKind::PartitionAsym]);
        assert_eq!(f.partition_every, Duration::ZERO);
    }

    /// `swarm` không đụng tới núm đĩa M3a: giữ digest của mọi workload hiện có (golden). Chỉ `with_disk_faults` bật chúng.
    #[test]
    fn swarm_leaves_the_m3a_disk_knobs_off() {
        let none = FaultConfig::none();
        for s in 0..2000 {
            let f = swarm(s, W);
            assert_eq!(f.disk_fault_prefix, "");
            assert_eq!((f.lse_ppm, f.misdirect_ppm), (0, 0));
            assert_eq!(
                (f.disk_full_every, f.disk_full_len),
                (none.disk_full_every, none.disk_full_len)
            );
        }
    }

    #[test]
    fn disk_fault_groups_are_independent_in_range_and_leave_old_groups_alone() {
        let n = 2000u32;
        let mut on = [0u32; 3];
        for s in 0..u64::from(n) {
            let old = swarm(s, W);
            let mut f = old;
            with_disk_faults(&mut f, s, W, "eng-", false);
            let mut g = f;
            with_disk_faults(&mut g, s, W, "eng-", false);
            assert_eq!(f, g, "hàm thuần của seed");
            // chỉ các trường mới (và `enabled`) đổi
            let back = FaultConfig {
                disk_fault_prefix: "",
                lse_ppm: 0,
                misdirect_ppm: 0,
                disk_full_every: Duration::ZERO,
                disk_full_len: Duration::ZERO,
                enabled: old.enabled,
                ..f
            };
            assert_eq!(back, old, "seed {s}");
            assert_eq!(f.disk_fault_prefix, "eng-");
            assert_eq!(f.enabled, any_on(&f));
            assert!(f.lse_ppm <= 500_000 && f.misdirect_ppm <= 30_000);
            assert_eq!(
                f.disk_full_every.as_nanos() > 0,
                f.disk_full_len.as_nanos() > 0
            );
            on[0] += u32::from(f.lse_ppm > 0);
            on[1] += u32::from(f.misdirect_ppm > 0);
            on[2] += u32::from(f.disk_full_every.as_nanos() > 0);
        }
        for (i, c) in on.iter().enumerate() {
            let pct = c * 100 / n;
            assert!((20..=60).contains(&pct), "nhóm đĩa {i}: bật ở {pct}% seed");
        }
    }

    #[test]
    fn disable_zeroes_the_m3a_disk_knobs() {
        let mut f = FaultConfig::none();
        f.enabled = true;
        f.lse_ppm = 1;
        f.misdirect_ppm = 1;
        f.disk_full_every = Duration::from_millis(1);
        f.disk_full_len = Duration::from_millis(1);
        disable(&mut f, &[FaultKind::Lse]);
        assert_eq!((f.lse_ppm, f.misdirect_ppm), (0, 1));
        disable(&mut f, &[FaultKind::MisdirectedWrite]);
        assert!(f.enabled, "đĩa đầy vẫn bật");
        disable(&mut f, &[FaultKind::DiskFull]);
        assert_eq!(f.disk_full_every, Duration::ZERO);
        assert!(!f.enabled);
    }

    /// `swarm` không bật pause (giữ digest mọi workload hiện có); `with_pause` chỉ đổi hai trường pause và `enabled`.
    #[test]
    fn pause_is_off_in_swarm_and_group_is_independent() {
        let n = 2000u32;
        let mut on = 0;
        for s in 0..u64::from(n) {
            let old = swarm(s, W);
            assert_eq!(
                (old.pause_every, old.pause_len_max),
                (Duration::ZERO, Duration::ZERO)
            );
            let mut f = old;
            with_pause(&mut f, s, W);
            let mut g = f;
            with_pause(&mut g, s, W);
            assert_eq!(f, g, "hàm thuần của seed");
            let back = FaultConfig {
                pause_every: Duration::ZERO,
                pause_len_max: Duration::ZERO,
                enabled: old.enabled,
                ..f
            };
            assert_eq!(back, old, "seed {s}");
            assert_eq!(f.enabled, any_on(&f));
            assert_eq!(f.pause_every.as_nanos() > 0, f.pause_len_max.as_nanos() > 0);
            on += u32::from(f.pause_every.as_nanos() > 0);
        }
        assert!(
            (35..=65).contains(&(on * 100 / n)),
            "pause bật ở {on}/{n} seed"
        );
        // `--disable-fault pause` tắt đúng núm
        let mut f = FaultConfig::none();
        f.enabled = true;
        f.pause_every = Duration::from_millis(1);
        f.pause_len_max = Duration::from_millis(1);
        disable(&mut f, &[FaultKind::Pause]);
        assert_eq!(f.pause_every, Duration::ZERO);
        assert!(!f.enabled);
    }

    #[test]
    fn splitmix_known_vector() {
        // SplitMix64 seed 0 (cùng vector với vanta-rt/src/rng.rs): khoá hàm sinh của swarm.
        let mut r = Rng(0);
        assert_eq!(r.next(), 0xE220_A839_7B1D_CDAF);
        assert_eq!(r.next(), 0x6E78_9E6A_A1B9_65F4);
    }

    /// Mỗi fault bật trong một tỉ lệ hợp lý số seed, và không fault nào bật ở mọi seed (độc lập).
    #[test]
    fn each_fault_is_on_in_a_reasonable_fraction() {
        let n = 2000u32;
        let mut on = [0u32; 15];
        let mut enabled = 0;
        for s in 0..u64::from(n) {
            let f = swarm(s, W);
            enabled += u32::from(f.enabled);
            let flags = [
                f.survive_ppm > 0,
                f.torn_ppm > 0,
                f.dir_survive_ppm > 0,
                f.bitflip_ppm > 0,
                f.sync_error_ppm > 0,
                f.zombie_ppm > 0,
                f.tail_ppm > 0,
                f.conn_drop_ppm > 0,
                f.buggify_site_ppm > 0,
                f.crash_machine_every.as_nanos() > 0,
                f.crash_process_every.as_nanos() > 0,
                f.partition_every.as_nanos() > 0,
                f.rechunk_ppm > 0,
                f.az_loss_every.as_nanos() > 0,
                f.az_partition_every.as_nanos() > 0,
            ];
            for (c, b) in on.iter_mut().zip(flags) {
                *c += u32::from(b);
            }
        }
        for (i, c) in on.iter().enumerate() {
            let pct = c * 100 / n;
            assert!((20..=90).contains(&pct), "nhóm {i}: bật ở {pct}% seed");
        }
        assert!(enabled > n * 95 / 100, "enabled={enabled}");
    }

    #[test]
    fn parameters_stay_in_range_and_vary() {
        let mut survive = std::collections::BTreeSet::new();
        for s in 0..500 {
            let f = swarm(s, W);
            assert!(f.partition_len_min <= f.partition_len_max);
            assert!(f.survive_ppm <= 900_000 && f.partition_asym_ppm <= 1_000_000);
            if f.zombie_ppm > 0 {
                assert!(f.zombie_delay_max.as_nanos() >= 1_000_000);
            }
            survive.insert(f.survive_ppm);
        }
        assert!(survive.len() > 100, "ppm không đa dạng: {}", survive.len());
    }

    /// Bổ sung một nhóm không đổi tham số nhóm cũ: mô phỏng bằng cách kiểm nhóm 0 chỉ phụ thuộc `(seed, 0)`.
    #[test]
    fn group_stream_independent_of_other_groups() {
        let a = Rng::new(42, 3).next();
        let b = Rng::new(42, 3).next();
        assert_eq!(a, b);
        assert_ne!(Rng::new(42, 3).next(), Rng::new(42, 4).next());
    }
}
