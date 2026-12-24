//! Kiểu dữ liệu thuần của sim, biên dịch ở MỌI cấu hình (kể cả không-sim) để crate lõi `vanta-sim`/`vanta-workload`
//! (không được chứa `cfg(vanta_sim)`) vẫn build được ở bản thường. Hành vi nằm ở `sim/` (chỉ `--cfg vanta_sim`); ở bản
//! không-sim, `vanta_rt::sim` là stub panic (`sim_stub.rs`).
use vanta_io::MachineId;

use crate::exec::ProcessId;
use crate::time::{Duration, Instant};

pub const PPM: u64 = 1_000_000;

/// Đặc tính một chiều của đường truyền giữa hai miền: trễ = `base` + đều trong `[0, jitter)` (rút từ `Stream::Net`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Link {
    pub base: Duration,
    pub jitter: Duration,
    /// Gói đi qua đường này (tính lúc TỚI NƠI) bị giữ lại, theo thứ tự, và giao khi heal (`net.rs`, `partition`/
    /// `heal`/`set_link`). Mặc định `false`.
    pub partitioned: bool,
}

/// Giữa hai machine khác nhau, chưa cấu hình.
pub const DEFAULT_LINK: Link = Link {
    base: Duration::from_micros(200),
    jitter: Duration::from_micros(100),
    partitioned: false,
};
// ---------------------------------------------------------------- trần trễ đĩa (nguồn chung của sim và engine)

/// Trễ hoàn tất của một write đĩa: `base` cộng đều trong `[0, jitter)` (`sim/disk.rs`).
pub const DISK_WRITE_LAT: (Duration, Duration) =
    (Duration::from_micros(100), Duration::from_micros(100));
/// Trễ hoàn tất của một `sync` (cùng dạng `DISK_WRITE_LAT`).
pub const DISK_SYNC_LAT: (Duration, Duration) =
    (Duration::from_micros(500), Duration::from_micros(500));
/// Hệ số lớn nhất của trễ đuôi dài (`TAIL_Q8` cuối bảng = 128x, `sim/faults.rs`).
pub const TAIL_MAX_FACTOR: u64 = 128;
/// Trần `zombie_delay_max` mà swarm rút (`vanta_sim::swarm`, nhóm 5).
pub const SWARM_ZOMBIE_DELAY_MAX: Duration = Duration::from_micros(30_000);
/// Một I/O mồ côi (của incarnation đã chết) hoàn tất muộn nhất sau chừng này kể từ lúc process chết. Engine chờ khoảng này
/// lúc `open` (ADR-0018 E-4). Lấy trần của hai loại op mà sự hoàn tất muộn làm đổi trạng thái đĩa:
/// - write: trễ write chậm nhất (đuôi 128x) cộng độ hoãn zombie (`zombie_delay_max`, chỉ áp cho write);
/// - `sync` lỗi: hoàn tất muộn thì `discard` write mà incarnation mới đã đọc thấy, nên `open` phải chờ nó xong. `sync` chậm
///   hơn write (`DISK_SYNC_LAT`) nên đuôi 128x của nó là trần lớn hơn.
pub const ZOMBIE_LANDING_MAX: Duration = {
    let write = SWARM_ZOMBIE_DELAY_MAX.as_nanos()
        + (DISK_WRITE_LAT.0.as_nanos() + DISK_WRITE_LAT.1.as_nanos()) * TAIL_MAX_FACTOR;
    let sync = (DISK_SYNC_LAT.0.as_nanos() + DISK_SYNC_LAT.1.as_nanos()) * TAIL_MAX_FACTOR;
    Duration::from_nanos(if write > sync { write } else { sync })
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AzId(pub u32);

/// Miền lỗi dùng làm đầu của một cặp link.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Domain {
    Az(AzId),
    Machine(MachineId),
}

/// Hướng cắt của một partition giữa miền `a` và `b`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    /// Cả hai chiều (đối xứng).
    Both,
    /// Chỉ `a -> b`: `b -> a` vẫn đi được (bất đối xứng).
    AtoB,
    /// Chỉ `b -> a`.
    BtoA,
}

// ---------------------------------------------------------------- cấu hình

/// Tham số fault của một seed. Dữ liệu thuần; phase 06 suy ra nó từ seed (swarm). `0` ở một `*_ppm` hoặc
/// `Duration::ZERO` ở một chu kỳ = tắt fault đó. `enabled = false` = tắt TẤT CẢ fault ngẫu nhiên và driver
/// (các điều khiển tường minh vẫn dùng được).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FaultConfig {
    pub enabled: bool,

    // ---- chính sách mất dữ liệu khi crash máy (áp lên mọi thứ chưa bền vững)
    /// Xác suất một mảnh (sector `unit` byte) pending sống qua crash, độc lập từng mảnh/op. 0 = mất hết (như sim
    /// không lỗi).
    pub survive_ppm: u32,
    /// Xác suất một write nhiều sector là NON-ATOMIC lúc crash: từng sector của nó sống/mất độc lập (xé ở ranh giới
    /// `unit`). Còn lại: cả write sống hoặc mất cùng nhau (theo `survive_ppm`).
    pub torn_ppm: u32,
    /// Xác suất một thay đổi thư mục chưa `sync_dir` sống qua crash (độc lập từng thay đổi).
    pub dir_survive_ppm: u32,
    /// Xác suất mỗi file có dữ liệu bền vững bị lật một bit, tại mỗi lần crash máy (bit rot, phát hiện khi khởi động).
    pub bitflip_ppm: u32,

    // ---- theo op đĩa
    /// Xác suất `sync` hoàn tất với `Err(Io(EIO))` và các write chưa bền vững của file bị mất.
    pub sync_error_ppm: u32,
    /// Xác suất write mồ côi (của incarnation đã chết) bị hoãn thêm `[1, zombie_delay_max]` ns, để đáp xuống
    /// SAU khi restart (zombie write).
    pub zombie_ppm: u32,
    pub zombie_delay_max: Duration,

    // ---- trễ và kết nối
    /// Xác suất một op đĩa / một gói tin có trễ đuôi dài (nhân với hệ số từ `TAIL_Q8`, 2x..128x).
    pub tail_ppm: u32,
    /// Xác suất mỗi `send` làm kết nối bị reset (cả hai đầu thấy `Reset`, tin đó mất).
    pub conn_drop_ppm: u32,
    /// Xác suất một gói dữ liệu tới nơi bị chia thành nhiều khúc, hoặc gộp với các khúc đang chờ trong `recv_q`
    /// (giữ thứ tự byte). Không bao giờ mất, lặp hay đảo byte: chỉ đổi ranh giới `recv`, như TCP.
    pub rechunk_ppm: u32,

    // ---- buggify
    /// Xác suất một điểm `buggify!()` được BẬT trong seed (quyết định ở lần chạm đầu tiên).
    pub buggify_site_ppm: u32,
    /// Xác suất một điểm đã bật nổ ở mỗi lần chạm.
    pub buggify_fire_ppm: u32,

    // ---- lịch của `Driver` (chu kỳ trung bình; khoảng cách giữa hai lần ~ đều trong `(0, 2 * chu kỳ]`)
    pub crash_machine_every: Duration,
    pub crash_process_every: Duration,
    pub partition_every: Duration,
    /// Thời gian một partition kéo dài trước khi tự heal: đều trong `[min, max]`.
    pub partition_len_min: Duration,
    pub partition_len_max: Duration,
    /// Tỉ lệ partition một chiều (bất đối xứng); còn lại cắt cả hai chiều.
    pub partition_asym_ppm: u32,
    /// Chu kỳ trung bình của mất cả một AZ (`sim::lose_az`) và của partition giữa hai AZ. `Driver` KHÔNG xếp lịch hai
    /// loại này (cần fault budget và dựng lại của workload, xem `docs/fault-model.md` mục M2a): chỉ harness đọc.
    pub az_loss_every: Duration,
    pub az_partition_every: Duration,
    /// Độ dài tối đa một partition AZ (harness rút đều trong `[len/4, len]`).
    pub az_partition_len: Duration,

    // ---- fault đĩa trong phạm vi (M3a, thêm ở CUỐI: không đổi digest khi tắt)
    /// Chỉ file có tên bắt đầu bằng chuỗi này bị fault đĩa mới và được ghi vào sổ fault. Rỗng = không file nào.
    pub disk_fault_prefix: &'static str,
    /// Tại mỗi lần crash máy, xác suất mỗi file trong phạm vi có dữ liệu bền vững bị một sector ngẫu nhiên thành lỗi sector
    /// tiềm ẩn (LSE): `read_at` chạm sector đó trả `Err(Io(EIO))`; ghi đè trọn sector thì hết. Không có LSE tự phát lúc chạy.
    pub lse_ppm: u32,
    /// Xác suất mỗi write vào file trong phạm vi đáp xuống offset khác trong cùng file (chỗ đích giữ dữ liệu cũ).
    pub misdirect_ppm: u32,
    /// Chu kỳ trung bình `Driver` làm một máy hết chỗ cho file trong phạm vi, và thời gian nó kéo dài (rồi trả lại vô hạn).
    pub disk_full_every: Duration,
    pub disk_full_len: Duration,

    // ---- pause process (M3a phase 01b, thêm ở CUỐI: không đổi digest khi tắt)
    /// Chu kỳ trung bình `Driver` pause một process trong `Targets.processes` (máy 0 không bao giờ là đích), và thời gian
    /// pause tối đa (đều trong `[1 ns, pause_len_max]`, rồi `Driver` tự resume). `Duration::ZERO` ở một trong hai = tắt.
    pub pause_every: Duration,
    pub pause_len_max: Duration,
}

impl FaultConfig {
    /// Không fault nào. Đường chạy giữ nguyên digest cũ.
    pub const fn none() -> Self {
        FaultConfig {
            enabled: false,
            survive_ppm: 0,
            torn_ppm: 0,
            dir_survive_ppm: 0,
            bitflip_ppm: 0,
            sync_error_ppm: 0,
            zombie_ppm: 0,
            zombie_delay_max: Duration::ZERO,
            tail_ppm: 0,
            conn_drop_ppm: 0,
            rechunk_ppm: 0,
            buggify_site_ppm: 0,
            buggify_fire_ppm: 0,
            crash_machine_every: Duration::ZERO,
            crash_process_every: Duration::ZERO,
            partition_every: Duration::ZERO,
            partition_len_min: Duration::ZERO,
            partition_len_max: Duration::ZERO,
            partition_asym_ppm: 0,
            az_loss_every: Duration::ZERO,
            az_partition_every: Duration::ZERO,
            az_partition_len: Duration::ZERO,
            disk_fault_prefix: "",
            lse_ppm: 0,
            misdirect_ppm: 0,
            disk_full_every: Duration::ZERO,
            disk_full_len: Duration::ZERO,
            pause_every: Duration::ZERO,
            pause_len_max: Duration::ZERO,
        }
    }

    /// `tail_ppm` hiệu lực (0 khi tắt).
    #[cfg_attr(not(vanta_sim), allow(dead_code, reason = "chỉ sim đọc"))]
    pub(crate) fn tail(&self) -> u32 {
        if self.enabled { self.tail_ppm } else { 0 }
    }
    #[cfg_attr(not(vanta_sim), allow(dead_code, reason = "chỉ sim đọc"))]
    pub(crate) fn conn_drop(&self) -> u32 {
        if self.enabled { self.conn_drop_ppm } else { 0 }
    }
    #[cfg_attr(not(vanta_sim), allow(dead_code, reason = "chỉ sim đọc"))]
    pub(crate) fn rechunk(&self) -> u32 {
        if self.enabled { self.rechunk_ppm } else { 0 }
    }
}

impl Default for FaultConfig {
    fn default() -> Self {
        Self::none()
    }
}

// ---------------------------------------------------------------- sổ fault

/// Vì sao một sector được ghi vào sổ fault (`sim::disk_bad_sectors`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum BadReason {
    /// Bit rot lúc crash máy (`FaultKind::BitFlip`).
    BitFlip,
    /// Sector thuộc một write nhiều sector bị xé lúc crash (`FaultKind::TornWrite`): cả extent của write.
    Torn,
    /// Lỗi sector tiềm ẩn: đọc trả `EIO`.
    Lse,
    /// Nạn nhân của write bị chuyển hướng: giữ dữ liệu của chỗ khác.
    MisdirectVictim,
    /// Đích đúng của write bị chuyển hướng: giữ dữ liệu cũ (lost write).
    MisdirectTarget,
}

/// Một sector hỏng còn sống của một file. `off` = `sector * unit`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BadSector {
    pub sector: u64,
    pub off: u64,
    pub reason: BadReason,
}

/// Một khoảng thời gian đĩa của `machine` hết chỗ (`FaultKind::DiskFull`): trong `[start, end)` tổng byte của file trong
/// phạm vi không được vượt `capacity`; write/set_len làm vượt trả `IoError::NoSpace`. `end = None` = còn đang đầy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiskFullSpan {
    pub machine: MachineId,
    pub start: Instant,
    pub end: Option<Instant>,
    pub capacity: u64,
}

// ---------------------------------------------------------------- bộ đếm

pub const FAULT_KINDS: usize = 22;

/// Loại sự kiện fault, để đếm coverage. Một dòng của bảng M0 trong `docs/fault-model.md`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FaultKind {
    /// Một máy mất điện (tường minh hoặc do driver).
    MachineCrash,
    /// Một lần crash máy trong đó một phần mảnh pending sống, một phần mất.
    SubsetLoss,
    /// Một write nhiều sector bị xé ở ranh giới `unit` (một phần sector sống, một phần mất).
    TornWrite,
    /// Một thay đổi thư mục chưa `sync_dir` bị mất lúc crash (chỉ đếm khi `enabled`).
    MetaLost,
    SyncError,
    BitFlip,
    /// Write của incarnation cũ đáp xuống SAU khi process restart.
    ZombieWrite,
    /// Crash process (đĩa còn nguyên).
    ProcessCrash,
    /// Op đĩa hoặc gói tin bị nhân trễ đuôi dài.
    LatencyTail,
    ConnDrop,
    PartitionSym,
    PartitionAsym,
    Heal,
    /// Một gói bị partition chặn (xếp hàng chờ heal).
    PartitionBlocked,
    /// Một đầu socket biến mất im lặng vì máy mất điện, peer còn sống không nhận gì.
    SilentPeerDeath,
    /// Một gói dữ liệu bị chia thành nhiều khúc hoặc gộp với khúc đang chờ trong `recv_q` (chỉ đổi ranh giới `recv`).
    /// Thêm ở CUỐI: không đổi chỉ số các loại cũ.
    Rechunk,
    /// Mất điện cả một AZ (`sim::lose_az`). Mỗi máy trong AZ vẫn đếm thêm một `MachineCrash`.
    AzLoss,
    /// Partition giữa hai AZ (`sim::partition` với hai `Domain::Az`).
    AzPartition,
    /// Một sector của file trong phạm vi thành lỗi sector tiềm ẩn lúc crash máy (đọc trả `EIO`).
    Lse,
    /// Một write đáp xuống offset khác trong cùng file.
    MisdirectedWrite,
    /// Đĩa của một máy hết chỗ cho file trong phạm vi (đầu mỗi khoảng đầy).
    DiskFull,
    /// Một process bị pause (đồng hồ chạy, task không được poll; xem `docs/fault-model.md`).
    Pause,
}

impl FaultKind {
    pub const ALL: [FaultKind; FAULT_KINDS] = [
        FaultKind::MachineCrash,
        FaultKind::SubsetLoss,
        FaultKind::TornWrite,
        FaultKind::MetaLost,
        FaultKind::SyncError,
        FaultKind::BitFlip,
        FaultKind::ZombieWrite,
        FaultKind::ProcessCrash,
        FaultKind::LatencyTail,
        FaultKind::ConnDrop,
        FaultKind::PartitionSym,
        FaultKind::PartitionAsym,
        FaultKind::Heal,
        FaultKind::PartitionBlocked,
        FaultKind::SilentPeerDeath,
        FaultKind::Rechunk,
        FaultKind::AzLoss,
        FaultKind::AzPartition,
        FaultKind::Lse,
        FaultKind::MisdirectedWrite,
        FaultKind::DiskFull,
        FaultKind::Pause,
    ];
    pub fn name(self) -> &'static str {
        match self {
            FaultKind::MachineCrash => "machine_crash",
            FaultKind::SubsetLoss => "subset_loss",
            FaultKind::TornWrite => "torn_write",
            FaultKind::MetaLost => "meta_lost",
            FaultKind::SyncError => "sync_error",
            FaultKind::BitFlip => "bit_flip",
            FaultKind::ZombieWrite => "zombie_write",
            FaultKind::ProcessCrash => "process_crash",
            FaultKind::LatencyTail => "latency_tail",
            FaultKind::ConnDrop => "conn_drop",
            FaultKind::PartitionSym => "partition_sym",
            FaultKind::PartitionAsym => "partition_asym",
            FaultKind::Heal => "heal",
            FaultKind::PartitionBlocked => "partition_blocked",
            FaultKind::SilentPeerDeath => "silent_peer_death",
            FaultKind::Rechunk => "rechunk",
            FaultKind::AzLoss => "az_loss",
            FaultKind::AzPartition => "az_partition",
            FaultKind::Lse => "lse",
            FaultKind::MisdirectedWrite => "misdirected_write",
            FaultKind::DiskFull => "disk_full",
            FaultKind::Pause => "pause",
        }
    }
}

/// Số lần mỗi loại fault đã xảy ra trong seed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FaultCounts(pub(crate) [u64; FAULT_KINDS]);

impl FaultCounts {
    pub const ZERO: FaultCounts = FaultCounts([0; FAULT_KINDS]);
    pub fn get(&self, k: FaultKind) -> u64 {
        self.0[k as usize]
    }
    pub fn iter(&self) -> impl Iterator<Item = (FaultKind, u64)> + '_ {
        FaultKind::ALL.iter().map(|k| (*k, self.0[*k as usize]))
    }
}

/// Mục tiêu của driver. Machine 0 (harness) không được đưa vào `machines`.
#[derive(Clone, Debug, Default)]
pub struct Targets {
    pub machines: Vec<MachineId>,
    pub processes: Vec<ProcessId>,
}

/// Fault mà driver vừa áp. Harness dùng nó để phục hồi (restart machine/process): driver KHÔNG restart gì, vì
/// phục hồi cần code của workload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultEvent {
    MachineCrash(MachineId),
    ProcessCrash(ProcessId),
    Partition {
        a: MachineId,
        b: MachineId,
        cut: Cut,
    },
    Heal {
        a: MachineId,
        b: MachineId,
    },
}
