//! Fault injection của sim (phase 05). Mô hình đầy đủ + lý do từng quyết định: `docs/fault-model.md`.
//!
//! Hai loại fault:
//! - **ngẫu nhiên theo op** (`FaultConfig::enabled`): chính sách mất dữ liệu lúc crash máy, bit flip, `sync` lỗi,
//!   zombie write, trễ đuôi dài, rớt kết nối, `buggify!()`. Mỗi quyết định rút từ stream của chính subsystem đó
//!   (`Disk`/`Net`/`Buggify`), nên tắt fault (`enabled = false`) không rút gì và digest giữ nguyên từng byte.
//! - **điều khiển tường minh** (`crash_machine`, `crash_process`, `partition`, `heal` ở `sim/mod.rs`): luôn dùng
//!   được, không phụ thuộc `enabled`. `Driver` xếp lịch chúng theo thời gian ảo từ stream `Fault`.
//!
//! Chỉ số nguyên: xác suất là phần triệu (`*_ppm`), trễ đuôi dài lấy bằng bảng tra fixed-point `TAIL_Q8`.
use vanta_io::MachineId;

use super::store::{Disk, FileId};

use super::{
    crash_machine, crash_process, heal, link_between, partition, pause_process, resume_process,
};
use crate::Stream;
use crate::exec::{Dead, Executor, ProcessId, cur, process_alive, sleep, with_rng};
use crate::simtypes::{
    Cut, DiskFullSpan, Domain, FaultConfig, FaultEvent, FaultKind, PPM, Targets,
};
use crate::time::{Duration, Instant};

use super::store::{DirOp, PendingOp};

pub(crate) const TAG_FAULT: u64 = 25;

/// Đếm một sự kiện fault và (khi `enabled`) băm nó vào digest. Gọi được khi đang giữ borrow `bk`.
pub(crate) fn fault(e: &Executor, kind: FaultKind, a: u64, b: u64) {
    e.with_ctx(|c| {
        c.count_fault(kind);
        if c.digest_faults {
            c.digest.event(TAG_FAULT, kind as u64, a);
            c.digest.write_u64(b);
        }
    });
}

/// Đếm mà KHÔNG băm: cho sự kiện đã có nhãn digest riêng từ trước (crash máy, kill) để đường không-lỗi không đổi.
pub(crate) fn count(e: &Executor, kind: FaultKind) {
    e.with_ctx(|c| c.count_fault(kind));
}

/// Rút một lần: đúng với xác suất `ppm`/10^6. `ppm == 0` không rút gì.
pub(crate) fn roll(e: &Executor, stream: Stream, ppm: u32) -> bool {
    ppm > 0 && e.with_rng(stream, |r| r.chance(u64::from(ppm), PPM))
}

// ---------------------------------------------------------------- trễ đuôi dài

/// Phân vị Pareto(alpha = 1) lấy mẫu sẵn, fixed-point Q8 (256 = 1x): hệ số `64 / (31.5 - i)` cho `i` trong
/// `0..32`, tức `1 / (1 - q)` với `q = 0.5 + (i + 0.5) / 64`. Rút một chỉ số đều ==> nửa trên của phân bố đuôi.
/// Sinh một lần bằng script ngoài; không có float trong crate.
const TAIL_Q8: [u32; 32] = [
    520, 537, 555, 575, 596, 618, 643, 669, 697, 728, 762, 799, 840, 886, 936, 993, 1057, 1130,
    1214, 1311, 1425, 1560, 1725, 1928, 2185, 2521, 2979, 3641, 4681, 6554, 10923, 32768,
];

/// Với xác suất `tail_ppm`, nhân `d` với một hệ số đuôi dài. Mọi lần rút từ `stream`.
pub(crate) fn tail_latency(e: &Executor, stream: Stream, d: Duration, tail_ppm: u32) -> Duration {
    if !roll(e, stream, tail_ppm) {
        return d;
    }
    let i = e.with_rng(stream, |r| r.below(TAIL_Q8.len() as u64)) as usize;
    fault(e, FaultKind::LatencyTail, i as u64, d.as_nanos());
    Duration::from_nanos(d.as_nanos().saturating_mul(u64::from(TAIL_Q8[i])) >> 8)
}

// ---------------------------------------------------------------- chính sách crash máy

/// Chính sách cho dữ liệu pending: `survives(op, piece)` của `Disk::crash`. Mỗi op (theo `seq`) rút một lần
/// `keep_op` (cả op sống) và một lần `tear` (op non-atomic); mảnh của op non-atomic sống độc lập theo
/// `survive_ppm`. Mảnh là sector theo ranh giới `unit` tuyệt đối của file, nên "xé" chỉ xảy ra ở ranh giới đó.
pub(crate) struct DataPolicy<'a> {
    e: &'a Executor,
    f: FaultConfig,
    seq: Option<u64>,
    keep_op: bool,
    tear: bool,
    op_kept: u32,
    op_lost: u32,
    kept: u32,
    lost: u32,
}

impl<'a> DataPolicy<'a> {
    pub(crate) fn new(e: &'a Executor, f: FaultConfig) -> Self {
        DataPolicy {
            e,
            f,
            seq: None,
            keep_op: false,
            tear: false,
            op_kept: 0,
            op_lost: 0,
            kept: 0,
            lost: 0,
        }
    }

    pub(crate) fn survives(&mut self, op: &PendingOp, piece: usize) -> bool {
        if self.seq != Some(op.seq) {
            self.close_op();
            self.seq = Some(op.seq);
            self.keep_op = roll(self.e, Stream::Disk, self.f.survive_ppm);
            self.tear = roll(self.e, Stream::Disk, self.f.torn_ppm);
        }
        let keep = if self.tear && piece > 0 {
            roll(self.e, Stream::Disk, self.f.survive_ppm)
        } else {
            self.keep_op
        };
        if keep {
            self.op_kept += 1;
        } else {
            self.op_lost += 1;
        }
        keep
    }

    fn close_op(&mut self) {
        if self.op_kept > 0 && self.op_lost > 0 {
            fault(
                self.e,
                FaultKind::TornWrite,
                self.seq.unwrap_or(0),
                u64::from(self.op_kept),
            );
        }
        self.kept += self.op_kept;
        self.lost += self.op_lost;
        self.op_kept = 0;
        self.op_lost = 0;
    }

    /// Kết thúc crash: chốt op cuối và đếm `SubsetLoss` nếu có cả mảnh sống lẫn mất.
    pub(crate) fn finish(mut self) {
        self.close_op();
        if self.kept > 0 && self.lost > 0 {
            fault(
                self.e,
                FaultKind::SubsetLoss,
                u64::from(self.kept),
                u64::from(self.lost),
            );
        }
    }
}

/// Chính sách cho thay đổi thư mục chưa `sync_dir`: mỗi thay đổi sống độc lập.
pub(crate) fn dir_survives(e: &Executor, f: &FaultConfig, op: &DirOp) -> bool {
    let keep = roll(e, Stream::Disk, f.dir_survive_ppm);
    if !keep {
        let code = match op {
            DirOp::Create(..) => 1,
            DirOp::Rename(..) => 2,
            DirOp::Remove(..) => 3,
        };
        fault(e, FaultKind::MetaLost, code, 0);
    }
    keep
}

/// Bit rot: sau crash, mỗi file có dữ liệu bền vững bị lật một bit với xác suất `bitflip_ppm`.
pub(crate) fn flip_at_rest(e: &Executor, f: &FaultConfig, disk: &mut super::store::Disk) {
    if f.bitflip_ppm == 0 {
        return;
    }
    for file in 0..disk.file_count() {
        let len = disk.durable_len(file);
        if len == 0 || !roll(e, Stream::Disk, f.bitflip_ppm) {
            continue;
        }
        let byte = e.with_rng(Stream::Disk, |r| r.below(len));
        let bit = e.with_rng(Stream::Disk, |r| r.below(8)) as u32;
        disk.flip_bit(file, byte, bit);
        fault(
            e,
            FaultKind::BitFlip,
            file as u64,
            byte * 8 + u64::from(bit),
        );
    }
}

/// Lỗi sector tiềm ẩn: sau crash, mỗi file trong phạm vi có dữ liệu bền vững bị một sector ngẫu nhiên thành LSE với xác
/// suất `lse_ppm`. Không có LSE tự phát lúc máy đang chạy.
pub(crate) fn lse_at_rest(e: &Executor, f: &FaultConfig, disk: &mut Disk) {
    if f.lse_ppm == 0 {
        return;
    }
    let unit = disk.unit() as u64;
    for file in 0..disk.file_count() {
        let len = disk.durable_len(file);
        if len == 0 || !disk.in_scope(file) || !roll(e, Stream::Disk, f.lse_ppm) {
            continue;
        }
        let sector = e.with_rng(Stream::Disk, |r| r.below(len.div_ceil(unit)));
        disk.mark_lse(file, sector);
        fault(e, FaultKind::Lse, file as u64, sector);
    }
}

/// Write chuyển hướng: với xác suất `misdirect_ppm`, write vào file trong phạm vi đáp xuống offset khác trong `[0, len)`
/// của cùng file. Write có độ dài là bội của 4096 và offset căn 4096 thì đích cũng căn 4096 (để lọt vào chỗ của một page);
/// write khác thì đích căn sector. Trả offset đích, hoặc `None` (không chọn, hoặc không có chỗ nào khác để đáp).
pub(crate) fn misdirect_target(
    e: &Executor,
    f: &FaultConfig,
    disk: &Disk,
    file: FileId,
    off: u64,
    len: u64,
) -> Option<u64> {
    const PAGE: u64 = 4096;
    if !f.enabled
        || f.misdirect_ppm == 0
        || !disk.in_scope(file)
        || !roll(e, Stream::Disk, f.misdirect_ppm)
    {
        return None;
    }
    let (unit, file_len) = (disk.unit() as u64, disk.len(file));
    if len == 0 || len > file_len {
        return None;
    }
    let align = if len.is_multiple_of(PAGE) && off.is_multiple_of(PAGE) && PAGE.is_multiple_of(unit)
    {
        PAGE
    } else {
        unit
    };
    let slots = (file_len - len) / align + 1;
    // Loại chỗ đúng (nếu nó là một ô hợp lệ) ra khỏi các ô chọn được.
    let own = (off.is_multiple_of(align) && off / align < slots).then_some(off / align);
    let choices = slots - u64::from(own.is_some());
    if choices == 0 {
        return None;
    }
    let j = e.with_rng(Stream::Disk, |r| r.below(choices));
    Some((j + u64::from(own.is_some_and(|o| j >= o))) * align)
}

// ---------------------------------------------------------------- đĩa đầy

/// Số byte ngẫu nhiên tối đa cộng thêm vào mức đang dùng khi đĩa bắt đầu đầy: đủ nhỏ để write kế tiếp thường bị từ chối.
const FULL_SLACK_MAX: u64 = 16 * 1024;

/// Đĩa của `m` bắt đầu đầy: file trong phạm vi chỉ được dùng thêm `extra` byte so với bây giờ. `false` nếu đã đang đầy.
fn disk_full_begin(m: MachineId, extra: u64) -> bool {
    cur(|e| {
        let now = e.now_global();
        let mut w = e.bk().borrow_mut();
        let w = &mut *w;
        let disk = &mut w.machines[m.0 as usize].disk;
        if disk.quota().is_some() {
            return false;
        }
        let capacity = disk.scoped_used() + extra;
        disk.set_quota(Some(capacity));
        w.disk_full_log.push(DiskFullSpan {
            machine: m,
            start: now,
            end: None,
            capacity,
        });
        fault(e, FaultKind::DiskFull, u64::from(m.0), capacity);
        true
    })
}

/// Đĩa của `m` hết đầy: hạn mức bỏ, khoảng đầy cuối cùng của nó khép lại.
fn disk_full_end(m: MachineId) {
    cur(|e| {
        let now = e.now_global();
        let mut w = e.bk().borrow_mut();
        let w = &mut *w;
        w.machines[m.0 as usize].disk.set_quota(None);
        if let Some(span) = w
            .disk_full_log
            .iter_mut()
            .rev()
            .find(|s| s.machine == m && s.end.is_none())
        {
            span.end = Some(now);
        }
        e.event(TAG_FAULT, 0xDF, u64::from(m.0));
    });
}

// ---------------------------------------------------------------- buggify

/// Điểm `buggify!()` ở `(file, line, col)`. Luôn `false` khi fault tắt hoặc ngoài executor (không rút gì, không
/// đụng ctx). Khi bật: lần chạm đầu quyết định điểm này bật/tắt cho cả seed (`buggify_site_ppm`), điểm bật nổ
/// với xác suất `buggify_fire_ppm` mỗi lần chạm. Cả hai quyết định rút từ `Stream::Buggify`.
pub(crate) fn buggify_at(file: &'static str, line: u32, col: u32) -> bool {
    crate::exec::try_cur(|e| {
        let f = e.bk().borrow().faults;
        if !f.enabled || f.buggify_site_ppm == 0 || f.buggify_fire_ppm == 0 {
            return false;
        }
        let known = e.with_ctx(|c| {
            let s = c.buggify_site(file, line, col);
            s.hits += 1;
            s.enabled
        });
        let on = match known {
            Some(b) => b,
            None => {
                let b = roll(e, Stream::Buggify, f.buggify_site_ppm);
                e.with_ctx(|c| c.buggify_site(file, line, col).enabled = Some(b));
                b
            }
        };
        let fire = on && roll(e, Stream::Buggify, f.buggify_fire_ppm);
        if fire {
            e.with_ctx(|c| {
                c.buggify_site(file, line, col).fired += 1;
                if c.digest_faults {
                    c.digest.event(TAG_FAULT, 0xB0, u64::from(line));
                    c.digest.write_u64(u64::from(col));
                }
            });
        }
        fire
    })
    .unwrap_or(false)
}

// ---------------------------------------------------------------- driver

#[derive(Clone, Copy)]
enum Src {
    Heal,
    CrashMachine,
    CrashProcess,
    Partition,
    DiskFull,
    DiskFullEnd,
    Pause,
    Resume,
}

/// Xếp lịch crash/partition/heal theo thời gian ảo, rút từ `Stream::Fault` (chỉ driver rút ở đó). Chạy trong
/// một task của ROOT: `while let Ok(ev) = driver.next().await { ... }`.
pub struct Driver {
    f: FaultConfig,
    t: Targets,
    crash_m: Option<Instant>,
    crash_p: Option<Instant>,
    part: Option<Instant>,
    full: Option<Instant>,
    heals: Vec<(Instant, MachineId, MachineId)>,
    /// Các máy đang hết chỗ và lúc hết đầy.
    fulls: Vec<(Instant, MachineId)>,
    pause: Option<Instant>,
    /// Các process đang pause và lúc resume.
    resumes: Vec<(Instant, ProcessId)>,
}

fn now_global() -> Instant {
    cur(|e| e.now_global())
}

fn every(d: Duration) -> Duration {
    Duration::from_nanos(with_rng(Stream::Fault, |r| r.below(2 * d.as_nanos())) + 1)
}

fn schedule(f: &FaultConfig, d: Duration) -> Option<Instant> {
    (f.enabled && d.as_nanos() > 0).then(|| now_global() + every(d))
}

/// Lịch đĩa đầy: cần phạm vi (tiền tố) khác rỗng và thời gian đầy khác 0, nếu không không có file nào để làm đầy.
fn schedule_full(f: &FaultConfig) -> Option<Instant> {
    if f.disk_fault_prefix.is_empty() || f.disk_full_len.as_nanos() == 0 {
        return None;
    }
    schedule(f, f.disk_full_every)
}

/// Lịch pause: cần cả chu kỳ và độ dài tối đa khác 0.
fn schedule_pause(f: &FaultConfig) -> Option<Instant> {
    if f.pause_len_max.as_nanos() == 0 {
        return None;
    }
    schedule(f, f.pause_every)
}

fn pick<T: Copy>(v: &[T]) -> Option<T> {
    if v.is_empty() {
        return None;
    }
    let i = with_rng(Stream::Fault, |r| r.below(v.len() as u64));
    Some(v[i as usize])
}

impl Driver {
    pub fn new(f: FaultConfig, t: Targets) -> Self {
        assert!(
            !t.machines.contains(&MachineId(0)),
            "machine 0 (harness) is not a fault target"
        );
        Driver {
            crash_m: schedule(&f, f.crash_machine_every),
            crash_p: schedule(&f, f.crash_process_every),
            part: schedule(&f, f.partition_every),
            full: schedule_full(&f),
            pause: schedule_pause(&f),
            heals: Vec::new(),
            fulls: Vec::new(),
            resumes: Vec::new(),
            f,
            t,
        }
    }

    /// Thôi xếp lịch crash/partition mới (harness kết thúc giai đoạn lỗi). Các heal đang chờ vẫn chạy: lấy chúng ra
    /// bằng `next()` tới khi `pending_heals() == 0`.
    pub fn stop_scheduling(&mut self) {
        self.crash_m = None;
        self.crash_p = None;
        self.part = None;
        self.full = None;
        self.pause = None;
        self.f.enabled = false;
        for (_, m) in self.fulls.drain(..) {
            disk_full_end(m); // giai đoạn lỗi đã kết thúc: đĩa có chỗ lại ngay
        }
        for (_, p) in self.resumes.drain(..) {
            let _ = resume_process(p); // như trên: không process nào còn pause sau giai đoạn lỗi
        }
    }

    /// Số partition đang chờ heal tự động.
    pub fn pending_heals(&self) -> usize {
        self.heals.len()
    }

    fn earliest(&self) -> Option<(Src, Instant)> {
        let mut best = self.heals.iter().map(|h| h.0).min().map(|t| (Src::Heal, t));
        if let Some(t) = self.fulls.iter().map(|x| x.0).min()
            && best.is_none_or(|(_, b)| t < b)
        {
            best = Some((Src::DiskFullEnd, t));
        }
        if let Some(t) = self.resumes.iter().map(|x| x.0).min()
            && best.is_none_or(|(_, b)| t < b)
        {
            best = Some((Src::Resume, t));
        }
        for (s, t) in [
            (Src::CrashMachine, self.crash_m),
            (Src::CrashProcess, self.crash_p),
            (Src::Partition, self.part),
            (Src::DiskFull, self.full),
            (Src::Pause, self.pause),
        ] {
            if let Some(t) = t
                && best.is_none_or(|(_, b)| t < b)
            {
                best = Some((s, t));
            }
        }
        best
    }

    /// Ngủ tới fault kế tiếp, áp nó, trả mô tả. Fault không áp dụng được (máy đã tắt, process đã chết, cặp đang
    /// partition) bị bỏ qua và lịch của nó vẫn tiến. Không còn gì xếp lịch thì treo mãi.
    pub async fn next(&mut self) -> Result<FaultEvent, Dead> {
        loop {
            let Some((src, at)) = self.earliest() else {
                return std::future::pending().await;
            };
            let now = now_global();
            if at > now {
                sleep(at.duration_since(now)).await;
            }
            if let Some(ev) = self.fire(src)? {
                return Ok(ev);
            }
        }
    }

    fn fire(&mut self, src: Src) -> Result<Option<FaultEvent>, Dead> {
        match src {
            Src::Heal => {
                let i = self
                    .heals
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, h)| h.0)
                    .map(|(i, _)| i)
                    .expect("earliest() saw a heal");
                let (_, a, b) = self.heals.remove(i);
                heal(Domain::Machine(a), Domain::Machine(b))?;
                Ok(Some(FaultEvent::Heal { a, b }))
            }
            Src::DiskFullEnd => {
                let i = self
                    .fulls
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, x)| x.0)
                    .map(|(i, _)| i)
                    .expect("earliest() saw a disk-full end");
                disk_full_end(self.fulls.remove(i).1);
                Ok(None) // `Driver` tự phục hồi: harness không có gì để làm
            }
            Src::Resume => {
                let i = self
                    .resumes
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, x)| x.0)
                    .map(|(i, _)| i)
                    .expect("earliest() saw a resume");
                resume_process(self.resumes.remove(i).1)?;
                Ok(None) // `Driver` tự resume: harness không có gì để làm
            }
            Src::Pause => {
                self.pause = schedule_pause(&self.f);
                let Some(p) = pick(&self.t.processes) else {
                    return Ok(None);
                };
                // Máy 0 (harness) không bao giờ là đích; process đang pause hay không `Alive` thì bỏ qua.
                if !process_alive(p)
                    || cur(|e| e.process_machine(p)) == MachineId(0)
                    || self.resumes.iter().any(|x| x.1 == p)
                {
                    return Ok(None);
                }
                let len = 1 + with_rng(Stream::Fault, |r| r.below(self.f.pause_len_max.as_nanos()));
                pause_process(p)?;
                self.resumes
                    .push((now_global() + Duration::from_nanos(len), p));
                Ok(None)
            }
            Src::DiskFull => {
                self.full = schedule_full(&self.f);
                let Some(m) = pick(&self.t.machines) else {
                    return Ok(None);
                };
                if !cur(|e| e.bk().borrow().machine_up(m)) || self.fulls.iter().any(|x| x.1 == m) {
                    return Ok(None);
                }
                let extra = with_rng(Stream::Fault, |r| r.below(FULL_SLACK_MAX + 1));
                if disk_full_begin(m, extra) {
                    let len = self.f.disk_full_len.as_nanos().max(1);
                    self.fulls
                        .push((now_global() + Duration::from_nanos(len), m));
                }
                Ok(None)
            }
            Src::CrashMachine => {
                self.crash_m = schedule(&self.f, self.f.crash_machine_every);
                let Some(m) = pick(&self.t.machines) else {
                    return Ok(None);
                };
                if !cur(|e| e.bk().borrow().machine_up(m)) {
                    return Ok(None);
                }
                crash_machine(m)?;
                Ok(Some(FaultEvent::MachineCrash(m)))
            }
            Src::CrashProcess => {
                self.crash_p = schedule(&self.f, self.f.crash_process_every);
                let Some(p) = pick(&self.t.processes) else {
                    return Ok(None);
                };
                if !process_alive(p) {
                    return Ok(None);
                }
                crash_process(p)?;
                Ok(Some(FaultEvent::ProcessCrash(p)))
            }
            Src::Partition => {
                self.part = schedule(&self.f, self.f.partition_every);
                let ms = &self.t.machines;
                if ms.len() < 2 {
                    return Ok(None);
                }
                let n = ms.len() as u64;
                let i = with_rng(Stream::Fault, |r| r.below(n));
                let j = with_rng(Stream::Fault, |r| r.below(n - 1));
                let (a, b) = (ms[i as usize], ms[(j + u64::from(j >= i)) as usize]);
                let asym = with_rng(Stream::Fault, |r| {
                    r.chance(u64::from(self.f.partition_asym_ppm), PPM)
                });
                let cut = if !asym {
                    Cut::Both
                } else if with_rng(Stream::Fault, |r| r.below(2)) == 0 {
                    Cut::AtoB
                } else {
                    Cut::BtoA
                };
                let span = self
                    .f
                    .partition_len_max
                    .as_nanos()
                    .saturating_sub(self.f.partition_len_min.as_nanos());
                let len = self.f.partition_len_min.as_nanos()
                    + with_rng(Stream::Fault, |r| r.below(span + 1));
                if link_between(a, b).partitioned
                    || link_between(b, a).partitioned
                    || self
                        .heals
                        .iter()
                        .any(|h| (h.1, h.2) == (a, b) || (h.1, h.2) == (b, a))
                {
                    return Ok(None); // cặp này đang bị cắt: không chồng
                }
                partition(Domain::Machine(a), Domain::Machine(b), cut)?;
                self.heals
                    .push((now_global() + Duration::from_nanos(len.max(1)), a, b));
                Ok(Some(FaultEvent::Partition { a, b, cut }))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tail_table_is_a_monotone_heavy_tail() {
        assert!(TAIL_Q8.windows(2).all(|w| w[0] < w[1]));
        assert!(
            TAIL_Q8[0] > 2 * 256,
            "nhỏ nhất > 2x: mọi lần nổ đều thật sự chậm hơn nền"
        );
        assert_eq!(
            u64::from(TAIL_Q8[31]),
            crate::simtypes::TAIL_MAX_FACTOR * 256
        );
    }

    #[test]
    fn kinds_are_dense_and_named() {
        for (i, k) in FaultKind::ALL.iter().enumerate() {
            assert_eq!(*k as usize, i);
            assert!(!k.name().is_empty());
        }
    }
}
