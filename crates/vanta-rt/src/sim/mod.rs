//! Backend sim (Net/Disk/Clock/Rng/Process), không lỗi. Chỉ biên dịch khi `--cfg vanta_sim`.
//!
//! Hợp đồng ngữ nghĩa: `docs/disk-contract.md` (đĩa), `docs/net-contract.md` (mạng), `docs/fault-model.md` (fault).
//! Fault (phase 05, `faults.rs`) cắm vào ĐÚNG các điểm đã chừa sẵn: `store::Disk::crash` (chính sách mất dữ liệu),
//! `deliver` trong `net.rs` (partition có heal), `complete` trong `disk.rs` (zombie write, sync lỗi).
//!
//! Mô hình I/O: một lời gọi I/O là một `Op` trong bảng `World::ops`, giữ `IoBuf` của caller cho tới khi hoàn tất,
//! và được hẹn hoàn tất ở thời điểm ảo `now + latency` bằng timer `Source::Backend`. Future chỉ giữ `id` của op.
//! Drop future (kể cả do kill) KHÔNG huỷ op: op vẫn hoàn tất (write vẫn đáp xuống đĩa), rồi runtime thu hồi buffer.
use std::collections::BTreeMap;
use std::future::Future;
use std::panic::Location;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use vanta_io::{Addr, IoBuf, IoError, IoResult, MachineId};

use crate::exec::{Dead, Executor, ProcessId, cur, try_cur};
use crate::time::{Clock, Duration};

/// `vanta_rt::disk::{open, rename, remove, list, sync_dir}` + `File`.
pub mod disk;
/// Fault injection: `FaultConfig`, bộ đếm, `Driver`, `buggify!()`.
pub mod faults;
/// `vanta_rt::net::{listen, connect}` + `Conn`, `Listener`.
pub mod net;
mod store;

pub use crate::simtypes::{
    AzId, BadReason, BadSector, Cut, DiskFullSpan, Domain, FAULT_KINDS, FaultConfig, FaultCounts,
    FaultEvent, FaultKind, PPM, Targets,
};
pub use disk::File;
pub use faults::Driver;
pub use net::{Conn, Listener, SEND_BUF_BYTES};

// Nhãn digest của backend (nhãn 1..=10 thuộc executor).
const TAG_TOPO: u64 = 16;
const TAG_CRASH_MACHINE: u64 = 17;
// 25 = `faults::TAG_FAULT`.
pub(crate) const TAG_DISK_SUBMIT: u64 = 18;
pub(crate) const TAG_DISK_DONE: u64 = 19;
pub(crate) const TAG_DISK_META: u64 = 20;
pub(crate) const TAG_NET_SEND: u64 = 21;
pub(crate) const TAG_NET_RECV: u64 = 22;
pub(crate) const TAG_NET_CTL: u64 = 23;
pub(crate) const TAG_CONNECT: u64 = 24;

// ---------------------------------------------------------------- topology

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
/// Trong cùng một machine: không bao giờ partition, không đọc bảng link.
pub const LOOPBACK: Link = Link {
    base: Duration::from_micros(10),
    jitter: Duration::ZERO,
    partitioned: false,
};

pub(crate) struct Machine {
    az: AzId,
    up: bool,
    /// Tăng mỗi lần mất điện: I/O đang bay của kỷ nguyên cũ không còn đáp xuống đĩa.
    epoch: u32,
    pub(crate) disk: store::Disk,
}

// ---------------------------------------------------------------- bảng op

#[derive(Clone, Copy)]
pub(crate) enum DiskIo {
    Read {
        off: u64,
    },
    Write {
        off: u64,
    },
    /// `upto` = mốc `Disk::next_seq()` lúc sync BẮT ĐẦU.
    Sync {
        upto: u64,
    },
}

pub(crate) enum OpKind {
    Disk {
        machine: MachineId,
        file: store::FileId,
        epoch: u32,
        who: store::Who,
        io: DiskIo,
        /// Đã rút quyết định hoãn zombie cho op này (mỗi op rút tối đa một lần).
        zombied: bool,
    },
    Connect {
        from: MachineId,
        owner: ProcessId,
        addr: Addr,
    },
}

pub(crate) enum Done {
    Buf(IoResult<usize>, IoBuf),
    /// id endpoint của phía client.
    Conn(IoResult<u64>),
}

pub(crate) struct Op {
    pub(crate) kind: OpKind,
    /// Buffer của caller, được runtime giữ tới khi hoàn tất.
    pub(crate) buf: Option<IoBuf>,
    pub(crate) waker: Option<Waker>,
    /// Future đã bị drop: hoàn tất xong thì thu hồi, không ai nhận kết quả.
    pub(crate) abandoned: bool,
    /// Có timer hoàn tất đang chờ (connect tới đích im lặng thì không có).
    pub(crate) scheduled: bool,
    pub(crate) done: Option<Done>,
}

/// Sự kiện backend hẹn trên timer `Source::Backend`.
pub(crate) enum Event {
    DiskDone(u64),
    ConnectDone(u64),
    Net {
        from_machine: MachineId,
        from_ep: u64,
        to_machine: MachineId,
        to_ep: u64,
        payload: net::Payload,
    },
}

/// Chờ một op trong bảng. Drop = đánh dấu bỏ rơi, không huỷ.
pub(crate) struct OpFut {
    pub(crate) id: u64,
    /// Nơi gọi: điểm await cho coverage crash.
    pub(crate) loc: &'static Location<'static>,
}

/// Leaf trả `Pending` thì ghi điểm await `loc` của task đang poll (`Executor::note_site`).
pub(crate) fn noted<T>(loc: &'static Location<'static>, p: Poll<T>) -> Poll<T> {
    if p.is_pending() {
        cur(|e| e.note_site(loc));
    }
    p
}

impl Future for OpFut {
    type Output = Done;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Done> {
        let id = self.id;
        cur(|e| {
            let mut w = e.bk().borrow_mut();
            let op = w.ops.get_mut(&id).expect("op of a live future exists");
            if let Some(d) = op.done.take() {
                w.ops.remove(&id);
                Poll::Ready(d)
            } else {
                op.waker = Some(cx.waker().clone());
                e.note_site(self.loc);
                Poll::Pending
            }
        })
    }
}

impl Drop for OpFut {
    fn drop(&mut self) {
        let id = self.id;
        try_cur(|e| {
            let mut w = e.bk().borrow_mut();
            let remove = match w.ops.get_mut(&id) {
                Some(op) if op.done.is_some() || !op.scheduled => true,
                Some(op) => {
                    op.abandoned = true;
                    op.waker = None;
                    false
                }
                None => false,
            };
            if remove {
                w.ops.remove(&id);
            }
        });
    }
}

// ---------------------------------------------------------------- world

pub struct World {
    azs: u32,
    pub(crate) machines: Vec<Machine>,
    links: BTreeMap<(Domain, Domain), Link>,
    pub(crate) ops: BTreeMap<u64, Op>,
    next_op: u64,
    pub(crate) net: net::Net,
    pub(crate) faults: FaultConfig,
    /// Các khoảng đĩa đầy (`FaultKind::DiskFull`) theo thứ tự bắt đầu.
    pub(crate) disk_full_log: Vec<DiskFullSpan>,
}

impl World {
    /// Az 0 và machine 0 có sẵn: machine 0 chứa ROOT và mọi process tạo bằng `spawn_process()` (cũ).
    pub(crate) fn new(atomic_unit: usize) -> Self {
        World {
            azs: 1,
            machines: vec![Machine {
                az: AzId(0),
                up: true,
                epoch: 0,
                disk: store::Disk::new(atomic_unit),
            }],
            links: BTreeMap::new(),
            ops: BTreeMap::new(),
            next_op: 0,
            net: net::Net::default(),
            faults: FaultConfig::none(),
            disk_full_log: Vec::new(),
        }
    }

    pub(crate) fn machine_up(&self, m: MachineId) -> bool {
        self.machines.get(m.0 as usize).is_some_and(|x| x.up)
    }

    pub(crate) fn ops_live(&self) -> usize {
        self.ops.len()
    }

    pub(crate) fn is_flipped(&self, m: MachineId, path: &str) -> bool {
        self.machines[m.0 as usize].disk.is_flipped(path)
    }

    pub(crate) fn bad_sectors(&self, m: MachineId, path: &str) -> Vec<BadSector> {
        let d = &self.machines[m.0 as usize].disk;
        d.lookup(path).map_or_else(Vec::new, |f| d.bad_sectors(f))
    }

    pub(crate) fn damaged(&self, m: MachineId, path: &str, a: u64, b: u64) -> bool {
        let d = &self.machines[m.0 as usize].disk;
        d.lookup(path).is_some_and(|f| d.damaged(f, a, b, None))
    }

    pub(crate) fn pending_writers(&self, m: MachineId, path: &str) -> Vec<(ProcessId, u32)> {
        self.machines[m.0 as usize].disk.pending_writers(path)
    }

    /// Bật/tắt cờ partition của MỘT bản ghi (một chiều), giữ `base`/`jitter` hiệu lực hiện tại (cặp machine: tra như `link`).
    /// Chỉ ghi bản ghi của chính cặp `(from, to)`: cờ partition của cặp AZ chứa nó không được chép vào bản ghi machine
    /// (nếu chép, `on = true` lúc AZ đang cắt sẽ không ghi gì, và heal AZ sau đó mở nhầm cặp machine vẫn đang bị cắt).
    fn set_partitioned(&mut self, from: Domain, to: Domain, on: bool) {
        let own = self.links.get(&(from, to)).copied();
        let base = match (from, to) {
            (Domain::Machine(a), Domain::Machine(b)) => self.link(a, b),
            _ => own.unwrap_or(DEFAULT_LINK),
        };
        if own.is_some() || on {
            self.links.insert(
                (from, to),
                Link {
                    partitioned: on,
                    ..base
                },
            );
        }
    }

    pub(crate) fn insert_op(&mut self, op: Op) -> u64 {
        self.next_op += 1;
        self.ops.insert(self.next_op, op);
        self.next_op
    }

    /// Đặc tính hiệu lực của đường `from -> to`: loopback; rồi `base`/`jitter` của bản ghi cặp machine, cặp AZ, mặc định
    /// (theo thứ tự). Đường bị cắt nếu BẤT KỲ bản ghi nào áp lên nó đang cắt: bản ghi cặp machine đã heal không được che
    /// partition AZ đang bật (và ngược lại).
    pub(crate) fn link(&self, from: MachineId, to: MachineId) -> Link {
        if from == to {
            return LOOPBACK;
        }
        let az = |m: MachineId| self.machines[m.0 as usize].az;
        let by_machine = self
            .links
            .get(&(Domain::Machine(from), Domain::Machine(to)));
        let by_az = self.links.get(&(Domain::Az(az(from)), Domain::Az(az(to))));
        Link {
            partitioned: by_machine.is_some_and(|l| l.partitioned)
                || by_az.is_some_and(|l| l.partitioned),
            ..by_machine.or(by_az).copied().unwrap_or(DEFAULT_LINK)
        }
    }
}

/// Trễ một chiều: `base` + rút đều trong `[0, jitter)` từ `Stream::Net`; tối thiểu 1ns để mọi hoàn tất nằm sau
/// lúc phát (không rút khi `jitter == 0`). `tail_ppm` > 0: có thể nhân thêm hệ số đuôi dài (`faults::tail_latency`).
pub(crate) fn draw_latency(e: &Executor, l: &Link, tail_ppm: u32) -> Duration {
    let j = if l.jitter.as_nanos() > 0 {
        e.with_rng(crate::Stream::Net, |r| r.below(l.jitter.as_nanos()))
    } else {
        0
    };
    let d = Duration::from_nanos((l.base.as_nanos() + j).max(1));
    faults::tail_latency(e, crate::Stream::Net, d, tail_ppm)
}

// ---------------------------------------------------------------- dispatch từ executor

pub(crate) fn on_event(e: &Executor, ev: Event) {
    match ev {
        Event::DiskDone(id) => disk::complete(e, id),
        Event::ConnectDone(id) => net::complete_connect(e, id),
        Event::Net {
            from_machine,
            from_ep,
            to_machine,
            to_ep,
            payload,
        } => net::deliver(e, from_machine, from_ep, to_machine, to_ep, payload),
    }
}

pub(crate) fn on_process_killed(e: &Executor, pid: ProcessId) {
    net::on_process_killed(e, pid);
}

// ---------------------------------------------------------------- điều khiển sim (gọi từ task, thường là ROOT)

fn ctl<R>(f: impl FnOnce(&Executor) -> R) -> Result<R, Dead> {
    cur(|e| {
        e.gate_alive()?;
        Ok(f(e))
    })
}

pub fn create_az() -> Result<AzId, Dead> {
    ctl(|e| {
        let mut w = e.bk().borrow_mut();
        let az = AzId(w.azs);
        w.azs += 1;
        e.event(TAG_TOPO, 0, u64::from(az.0));
        az
    })
}

pub fn create_machine(az: AzId) -> Result<MachineId, Dead> {
    ctl(|e| {
        let mut w = e.bk().borrow_mut();
        assert!(az.0 < w.azs, "unknown az");
        let unit = w.machines[0].disk.unit(); // mọi machine dùng chung đơn vị ghi nguyên tử của `Config`
        let mut disk = store::Disk::new(unit);
        disk.set_scope(w.faults.disk_fault_prefix);
        let id = MachineId(u32::try_from(w.machines.len()).expect("machines fit u32"));
        w.machines.push(Machine {
            az,
            up: true,
            epoch: 0,
            disk,
        });
        e.event(TAG_TOPO, 1, u64::from(id.0));
        id
    })
}

/// Process mới trên `machine`. `Err(Dead)` nếu machine đang mất điện.
pub fn spawn_process_on(machine: MachineId) -> Result<ProcessId, Dead> {
    cur(|e| {
        e.gate_alive()?;
        if !e.bk().borrow().machine_up(machine) {
            return Err(Dead);
        }
        e.spawn_process_at(machine)
    })
}

/// Crash process: disk còn nguyên, write đang bay vẫn đáp xuống (kèm incarnation cũ); socket bị đóng => peer thấy
/// reset. Chính là `kill` của executor.
pub fn crash_process(pid: ProcessId) -> Result<(), Dead> {
    crate::exec::kill(pid)?;
    cur(|e| faults::count(e, FaultKind::ProcessCrash));
    Ok(())
}

/// Pause process (đồng hồ vẫn chạy, task không được poll, timer dồn lại tới `resume_process`; I/O đang bay vẫn hoàn tất,
/// socket giữ nguyên). Không làm gì nếu process không `Alive` hoặc đã pause. Đếm `FaultKind::Pause` mỗi lần pause thật.
pub fn pause_process(pid: ProcessId) -> Result<(), Dead> {
    if cur(|e| e.pause(pid))? {
        cur(|e| faults::count(e, FaultKind::Pause));
    }
    Ok(())
}

/// Resume: timer đến hạn trong lúc pause nổ hết theo khoá `(hạn, nguồn, seq)`, rồi task chạy lại. Không làm gì nếu process
/// không đang pause (kể cả đã bị kill).
pub fn resume_process(pid: ProcessId) -> Result<(), Dead> {
    cur(|e| e.resume(pid)).map(|_| ())
}

/// Mất điện một machine: mọi process của nó chết, I/O đang bay biến mất, mọi thứ chưa bền vững đi qua chính sách
/// mất dữ liệu (`FaultConfig` khi `enabled`, ngược lại mất hết), socket biến mất IM LẶNG (peer không nhận reset).
pub fn crash_machine(m: MachineId) -> Result<(), Dead> {
    crash_machines(&[m])
}

/// Mất cả AZ = crash mọi machine trong AZ (theo `MachineId` tăng dần). AZ0 chứa machine 0 (harness) không mất được: chỉ
/// AZ1 trở đi (M2a: AZ1-3).
pub fn lose_az(az: AzId) -> Result<(), Dead> {
    assert!(az != AzId(0), "az 0 (harness/ROOT) cannot be lost");
    let ms: Vec<MachineId> = cur(|e| {
        let w = e.bk().borrow();
        w.machines
            .iter()
            .enumerate()
            .filter(|(_, m)| m.az == az)
            .map(|(i, _)| MachineId(u32::try_from(i).expect("fits")))
            .collect()
    });
    ctl(|e| faults::fault(e, FaultKind::AzLoss, u64::from(az.0), ms.len() as u64))?;
    crash_machines(&ms)
}

fn crash_machines(ms: &[MachineId]) -> Result<(), Dead> {
    ctl(|e| {
        assert!(
            !ms.contains(&MachineId(0)),
            "machine 0 (harness/ROOT) cannot be crashed"
        );
        {
            let mut w = e.bk().borrow_mut();
            for m in ms {
                w.machines[m.0 as usize].up = false;
                e.event(TAG_CRASH_MACHINE, u64::from(m.0), 0);
            }
        }
        // Giết trước, process của người gọi (nếu nằm trong tập) giết sau cùng: tự kill khiến mọi `kill` sau đó bị
        // cổng `Dying` từ chối.
        let me = e.caller().0;
        let pids: Vec<ProcessId> = ms.iter().flat_map(|m| e.processes_on(*m)).collect();
        for pid in pids.iter().filter(|p| **p != me) {
            e.kill(*pid).expect("caller still alive");
        }
        if pids.contains(&me) {
            e.kill(me).expect("caller still alive");
        }
        let mut w = e.bk().borrow_mut();
        let w = &mut *w;
        let f = w.faults;
        let up: Vec<bool> = w.machines.iter().map(|x| x.up).collect();
        for m in ms {
            faults::count(e, FaultKind::MachineCrash);
            let mach = &mut w.machines[m.0 as usize];
            mach.epoch += 1;
            if f.enabled {
                let mut data = faults::DataPolicy::new(e, f);
                mach.disk.crash(
                    |op, piece| data.survives(op, piece),
                    |op| faults::dir_survives(e, &f, op),
                );
                data.finish();
                faults::flip_at_rest(e, &f, &mut mach.disk);
                faults::lse_at_rest(e, &f, &mut mach.disk);
            } else {
                // Không fault: không mảnh pending nào sống (tất định, không rút gì).
                mach.disk.crash(|_, _| false, |_| false);
            }
            for _ in 0..w.net.drop_machine(*m, &up) {
                faults::fault(e, FaultKind::SilentPeerDeath, u64::from(m.0), 0);
            }
        }
    })
}

/// Bật điện lại. Process vẫn phải `restart(pid)` từng cái.
pub fn restart_machine(m: MachineId) -> Result<(), Dead> {
    ctl(|e| {
        e.bk().borrow_mut().machines[m.0 as usize].up = true;
        e.event(TAG_TOPO, 2, u64::from(m.0));
    })
}

/// Đặt đặc tính một chiều `from -> to`. Nếu đường vừa hết partition, gói đang bị giữ được giao ngay (heal).
pub fn set_link(from: Domain, to: Domain, link: Link) -> Result<(), Dead> {
    ctl(|e| {
        e.bk().borrow_mut().links.insert((from, to), link);
        e.event(TAG_TOPO, 3, u64::from(link.partitioned));
        net::release_healed(e);
    })
}

fn domain_code(d: Domain) -> u64 {
    match d {
        Domain::Az(a) => (1 << 32) | u64::from(a.0),
        Domain::Machine(m) => u64::from(m.0),
    }
}

/// Cắt đường giữa hai miền (giữ nguyên `base`/`jitter`). Gói tới nơi trong lúc cắt bị GIỮ LẠI theo thứ tự cho tới
/// `heal` (`docs/net-contract.md`). Loopback không bao giờ bị cắt. Đếm `PartitionSym`/`PartitionAsym`.
pub fn partition(a: Domain, b: Domain, cut: Cut) -> Result<(), Dead> {
    ctl(|e| {
        {
            let mut w = e.bk().borrow_mut();
            if cut != Cut::BtoA {
                w.set_partitioned(a, b, true);
            }
            if cut != Cut::AtoB {
                w.set_partitioned(b, a, true);
            }
        }
        e.event(TAG_TOPO, 4, domain_code(a) ^ domain_code(b).rotate_left(17));
        let kind = match (a, b, cut) {
            (Domain::Az(_), Domain::Az(_), _) => FaultKind::AzPartition,
            (_, _, Cut::Both) => FaultKind::PartitionSym,
            _ => FaultKind::PartitionAsym,
        };
        faults::fault(e, kind, domain_code(a), domain_code(b));
    })
}

/// Chữa lành cả hai chiều giữa `a` và `b`; gói đang bị giữ được giao ngay, theo thứ tự.
pub fn heal(a: Domain, b: Domain) -> Result<(), Dead> {
    ctl(|e| {
        {
            let mut w = e.bk().borrow_mut();
            w.set_partitioned(a, b, false);
            w.set_partitioned(b, a, false);
        }
        e.event(TAG_TOPO, 5, domain_code(a) ^ domain_code(b).rotate_left(17));
        faults::fault(e, FaultKind::Heal, domain_code(a), domain_code(b));
        net::release_healed(e);
    })
}

/// Bật bộ fault ngẫu nhiên của seed (gọi từ ROOT, thường đầu `main`). `FaultConfig::none()` = tắt, không đổi gì
/// trong digest. Điều khiển tường minh (`crash_*`, `partition`, `heal`) không cần bật.
pub fn set_faults(f: FaultConfig) -> Result<(), Dead> {
    ctl(|e| {
        {
            let mut w = e.bk().borrow_mut();
            w.faults = f;
            for m in &mut w.machines {
                m.disk.set_scope(f.disk_fault_prefix);
            }
        }
        e.with_ctx(|c| c.digest_faults = f.enabled);
        if f.enabled {
            e.event(TAG_TOPO, 6, 1);
        }
    })
}

/// Bộ đếm sự kiện fault của seed tới lúc này.
pub fn fault_counts() -> FaultCounts {
    cur(|e| e.with_ctx(|c| c.fault_counts()))
}

/// Đặc tính hiệu lực của `from -> to` (loopback khi cùng machine).
pub fn link_between(from: MachineId, to: MachineId) -> Link {
    cur(|e| e.bk().borrow().link(from, to))
}

/// Đồng hồ cục bộ của `pid`: `offset_ns` và trôi `drift_ppm` (ppm nguyên, > -10^6).
pub fn set_clock(pid: ProcessId, offset_ns: i64, drift_ppm: i32) -> Result<(), Dead> {
    cur(|e| e.set_clock(pid, Clock::new(offset_ns, drift_ppm)))
}

/// Đổi lỗi `Dead` của cổng thành `IoError::Dead`.
pub(crate) fn alive(e: &Executor) -> IoResult<()> {
    e.gate_alive().map_err(|Dead| IoError::Dead)
}

/// Số I/O đang nằm trong bảng backend (đang bay, hoặc xong chưa ai nhận). 0 khi mọi I/O đã hoàn tất và mọi
/// future đã nhận kết quả hoặc bị drop => runtime không còn giữ `IoBuf` nào.
pub fn io_ops_live() -> usize {
    cur(|e| e.bk().borrow().ops_live())
}

/// Quan sát cho test/checker: `(process, incarnation)` đã ghi từng extent còn `pending` (đã hoàn tất, chưa bền
/// vững) của `path` trên đĩa của `machine`, theo thứ tự hoàn tất. Chỉ tính extent dữ liệu.
pub fn disk_pending_writers(machine: MachineId, path: &str) -> Vec<(ProcessId, u32)> {
    cur(|e| e.bk().borrow().pending_writers(machine, path))
}

/// Quan sát cho checker: ảnh bền vững của `path` trên đĩa của `machine` đã bị bit rot (`FaultKind::BitFlip`) chưa.
/// Dữ liệu của file đó (và chỉ file đó) có thể mất hợp lệ: một bản sao, rot không sửa được, chỉ phát hiện được.
pub fn disk_flipped(machine: MachineId, path: &str) -> bool {
    cur(|e| e.bk().borrow().is_flipped(machine, path))
}

/// Sổ fault: các sector hỏng còn sống của `path` trên đĩa của `machine` (rỗng nếu file ngoài `disk_fault_prefix`, hoặc
/// không có tên). Mỗi lý do ghi một dòng riêng; một write phủ trọn sector (còn sống ở trạng thái nhìn thấy) gỡ dòng đó.
/// Sổ chỉ quan sát, không rút số ngẫu nhiên: bật/tắt nó không đổi digest.
pub fn disk_bad_sectors(machine: MachineId, path: &str) -> Vec<BadSector> {
    cur(|e| e.bk().borrow().bad_sectors(machine, path))
}

/// Sổ fault: byte `[a, b)` của `path` có chạm sector hỏng còn sống nào không (mọi lý do)? Đây là câu hỏi của oracle
/// tầng E: engine báo `Corrupt` cho vùng này có chính đáng không.
pub fn disk_damaged(machine: MachineId, path: &str, a: u64, b: u64) -> bool {
    cur(|e| e.bk().borrow().damaged(machine, path, a, b))
}

/// Các khoảng đĩa của `machine` hết chỗ (`FaultKind::DiskFull`) tới lúc này, theo thứ tự bắt đầu. Oracle dùng nó để biết
/// `NoSpace` ở thời điểm `t` có chính đáng không.
pub fn disk_full_log(machine: MachineId) -> Vec<DiskFullSpan> {
    cur(|e| {
        e.bk()
            .borrow()
            .disk_full_log
            .iter()
            .filter(|s| s.machine == machine)
            .copied()
            .collect()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// m0 (AZ0), m1 và m2 (AZ1), m3 (AZ2): hai cặp khác AZ (m1-m3, m2-m3) và một cặp cùng AZ (m1-m2).
    fn world() -> World {
        let mut w = World::new(512);
        w.azs = 3;
        for az in [1, 1, 2] {
            w.machines.push(Machine {
                az: AzId(az),
                up: true,
                epoch: 0,
                disk: store::Disk::new(512),
            });
        }
        w
    }

    const M: fn(u32) -> Domain = |i| Domain::Machine(MachineId(i));
    const AZ: fn(u32) -> Domain = |i| Domain::Az(AzId(i));

    fn cut(w: &World, a: u32, b: u32) -> (bool, bool) {
        (
            w.link(MachineId(a), MachineId(b)).partitioned,
            w.link(MachineId(b), MachineId(a)).partitioned,
        )
    }

    fn both(w: &mut World, a: Domain, b: Domain, on: bool) {
        w.set_partitioned(a, b, on);
        w.set_partitioned(b, a, on);
    }

    #[test]
    fn az_partition_cuts_only_cross_az_pairs() {
        let mut w = world();
        both(&mut w, AZ(1), AZ(2), true);
        assert_eq!(cut(&w, 1, 3), (true, true));
        assert_eq!(cut(&w, 2, 3), (true, true));
        assert_eq!(cut(&w, 1, 2), (false, false), "cùng AZ không bị cắt");
        assert_eq!(cut(&w, 0, 3), (false, false), "AZ khác không dính vào");
        assert_eq!(w.link(MachineId(1), MachineId(1)), LOOPBACK);
        both(&mut w, AZ(1), AZ(2), false);
        assert_eq!(cut(&w, 1, 3), (false, false));
    }

    #[test]
    fn healed_machine_pair_record_does_not_mask_an_az_partition() {
        let mut w = world();
        // cặp machine từng bị cắt rồi heal (bản ghi `partitioned: false` còn nằm trong bảng), sau đó AZ bị cắt
        both(&mut w, M(1), M(3), true);
        both(&mut w, M(1), M(3), false);
        both(&mut w, AZ(1), AZ(2), true);
        assert_eq!(cut(&w, 1, 3), (true, true));
        assert_eq!(cut(&w, 2, 3), (true, true));
    }

    #[test]
    fn healing_the_machine_pair_during_an_az_partition_keeps_it_cut() {
        let mut w = world();
        both(&mut w, AZ(1), AZ(2), true);
        both(&mut w, M(1), M(3), true);
        both(&mut w, M(1), M(3), false); // heal cặp trong lúc AZ đang cắt
        assert_eq!(cut(&w, 1, 3), (true, true));
        both(&mut w, AZ(1), AZ(2), false);
        assert_eq!(cut(&w, 1, 3), (false, false));
    }

    #[test]
    fn healing_the_az_during_a_machine_partition_keeps_the_pair_cut() {
        let mut w = world();
        both(&mut w, M(1), M(3), true);
        both(&mut w, AZ(1), AZ(2), true); // AZ chồng lên cặp machine đang cắt
        both(&mut w, AZ(1), AZ(2), false);
        assert_eq!(cut(&w, 1, 3), (true, true), "cặp machine vẫn bị cắt");
        assert_eq!(cut(&w, 2, 3), (false, false));
        both(&mut w, M(1), M(3), false);
        assert_eq!(cut(&w, 1, 3), (false, false));
    }

    #[test]
    fn machine_partition_started_during_an_az_partition_survives_the_az_heal() {
        let mut w = world();
        both(&mut w, AZ(1), AZ(2), true);
        both(&mut w, M(1), M(3), true); // cờ AZ đã bật, vẫn phải ghi bản ghi của cặp machine
        both(&mut w, AZ(1), AZ(2), false);
        assert_eq!(cut(&w, 1, 3), (true, true));
        assert_eq!(cut(&w, 2, 3), (false, false));
    }

    #[test]
    fn one_way_cuts_combine_per_direction() {
        let mut w = world();
        w.set_partitioned(AZ(1), AZ(2), true); // chỉ AZ1 -> AZ2
        w.set_partitioned(M(3), M(1), true); // chỉ m3 -> m1
        assert_eq!(cut(&w, 1, 3), (true, true));
        assert_eq!(cut(&w, 2, 3), (true, false));
        w.set_partitioned(AZ(1), AZ(2), false);
        assert_eq!(cut(&w, 1, 3), (false, true));
        assert_eq!(cut(&w, 2, 3), (false, false));
    }

    #[test]
    fn partition_keeps_base_and_jitter_of_the_pair_record() {
        let mut w = world();
        let slow = Link {
            base: Duration::from_millis(5),
            jitter: Duration::from_millis(1),
            partitioned: false,
        };
        w.links.insert((M(1), M(3)), slow);
        both(&mut w, AZ(1), AZ(2), true);
        let l = w.link(MachineId(1), MachineId(3));
        assert!(l.partitioned);
        assert_eq!((l.base, l.jitter), (slow.base, slow.jitter));
    }
}
