//! Executor đơn luồng, tất định. Một instance mỗi seed (sim) / mỗi core (real, phase 04).
//!
//! Dữ liệu (xem phase-02): `Slab<Task>` với `TaskId = (index, generation)`, hàng đợi `ready` + cờ `queued`,
//! `timers: BTreeMap<(Instant, Source, seq), TaskId>`, `processes: BTreeMap<ProcessId, Process>`, `Ctx` (RNG, digest).
//! Mô hình kill: `Dying` (mọi lời gọi API của process bị từ chối) -> drop task theo TaskId tăng dần -> `Dead`.
//!
//! Phần dùng chung với backend real (poll, wake, spawn, kill, timers) không giả định sim. Chỉ `advance_time`
//! (nhảy đồng hồ ảo tới timer kế tiếp khi `ready` rỗng) là riêng của sim; backend real thay nhánh "idle" của
//! `Runtime::run` bằng `exec/real.rs`: đỗ trong reactor của `vanta-rt-real` (chỉ lưu `std::task::Waker`).

// Ngoại lệ DUY NHẤT cho `unsafe_code` của crate lõi. `scripts/check-structure.sh` chỉ chấp nhận đúng dòng này.
// (Ngoại lệ `thread_local!` nằm ở `lib.rs`, xem `raw.rs`.)
#[allow(unsafe_code, reason = "module raw đã audit; CI ép duy nhất một dòng")]
mod raw;
#[cfg(not(vanta_sim))]
mod real;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::panic::Location;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use vanta_io::MachineId;

use crate::ctx::{BuggifySite, Ctx, Draw, Stream};
use crate::rng::SplitMix64;
use crate::time::{Clock, Duration, Instant};

/// Phiên bản "ngôn ngữ seed". PHẢI tăng mỗi khi đổi cách lập lịch hoặc cách tiêu thụ RNG (thứ tự rút, thêm/bớt
/// một lần rút, đổi `Stream`, đổi `SchedMode::from_seed`): sau đó cùng seed không còn cùng lịch sử. Golden digest
/// trong `tests/golden.rs` đỏ nếu đổi mà quên tăng.
pub const SEED_EPOCH: u32 = 21;

// Nhãn sự kiện trong digest.
pub(crate) const TAG_RNG: u64 = 1;
const TAG_SPAWN: u64 = 2;
const TAG_POLL: u64 = 3;
#[cfg(vanta_sim)]
const TAG_TIME: u64 = 4;
#[cfg(vanta_sim)]
const TAG_TIMER: u64 = 5;
const TAG_KILL: u64 = 6;
const TAG_RESTART: u64 = 7;
const TAG_PROC: u64 = 8;
#[cfg(vanta_sim)]
const TAG_BACKEND: u64 = 9;
#[cfg(vanta_sim)]
const TAG_CLOCK: u64 = 10;
/// Pause (`a` = process, `b` = 1) và resume (`b` = 0). Chỉ xuất hiện khi có pause: không đổi digest khi tắt.
#[cfg(vanta_sim)]
const TAG_PAUSE: u64 = 11;

/// Lỗi trả về khi process gọi API runtime lúc không còn `Alive` (hoặc đích không `Alive`).
/// Phase 03 (I/O, send) dùng cùng lỗi này qua `check_alive()` / `process_alive()`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dead;

impl fmt::Display for Dead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("process is not alive")
    }
}
impl std::error::Error for Dead {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId {
    index: u32,
    generation: u32,
}

impl TaskId {
    pub fn index(self) -> u32 {
        self.index
    }
    pub fn generation(self) -> u32 {
        self.generation
    }
    fn raw(self) -> u64 {
        (u64::from(self.index) << 32) | u64::from(self.generation)
    }
}

/// Process mô phỏng. `ProcessId::ROOT` là process của harness/`main`, không bao giờ bị kill.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProcessId(u32);

impl ProcessId {
    pub const ROOT: ProcessId = ProcessId(0);
    pub fn as_u32(self) -> u32 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcState {
    Alive,
    /// Đang bị kill: mọi lời gọi API từ process này bị từ chối; task đang được drop.
    Dying,
    Dead,
}

/// Chế độ chọn task kế tiếp. Chọn theo seed (`from_seed`) trừ khi `Config::sched` ép.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchedMode {
    Random,
    Fifo,
    Lifo,
}

impl SchedMode {
    /// Random chiếm một nửa số seed vì là chế độ bắt bug; Fifo/Lifo mỗi chế độ một phần tư.
    pub fn from_seed(seed: u64) -> Self {
        match SplitMix64::new(seed ^ 0x5CED_0000_5CED_0000).next() % 4 {
            0 | 1 => SchedMode::Random,
            2 => SchedMode::Fifo,
            _ => SchedMode::Lifo,
        }
    }
}

/// Loại nguồn của timer, dùng làm khoá hoà thứ hai: cùng thời điểm thì `Sleep` đến trước `Backend`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Source {
    Sleep,
    /// Hoàn tất I/O do backend sim hẹn giờ (phase 03).
    Backend,
}

type TimerKey = (Instant, Source, u64);

/// Việc cần làm khi timer đến hạn: đánh thức một task, hoặc (sim) hoàn tất một sự kiện của backend.
enum Timer {
    Task(TaskId),
    #[cfg(vanta_sim)]
    Backend(crate::sim::Event),
}
type BoxFut = Pin<Box<dyn Future<Output = ()>>>;

#[derive(Clone, Debug)]
pub struct Config {
    /// `None` = chọn theo seed.
    pub sched: Option<SchedMode>,
    /// Số lần poll tối đa cho cả seed.
    pub poll_budget: u64,
    /// Thời gian ảo tối đa (kể từ `Instant::ZERO`).
    pub time_budget: Duration,
    /// Đơn vị ghi nguyên tử của đĩa sim, byte (`docs/disk-contract.md`, ADR-0012). Mặc định 512.
    pub disk_atomic_unit: usize,
    /// Ghi trace sự kiện (`Runtime::take_trace`). Tắt mặc định; không đổi digest, chỉ tốn bộ nhớ.
    pub trace: bool,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            sched: None,
            poll_budget: 10_000_000,
            time_budget: Duration::from_secs(3600),
            disk_atomic_unit: 512,
            trace: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LivenessKind {
    PollBudget,
    TimeBudget,
    /// `ready` và `timers` đều rỗng mà `main` chưa xong.
    Deadlock,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LivenessViolation {
    pub seed: u64,
    pub kind: LivenessKind,
    pub polls: u64,
    pub now: Instant,
}

#[derive(Debug)]
pub struct Outcome<T> {
    pub value: T,
    /// Trace digest của cả lần chạy: so hai lần chạy cùng seed.
    pub digest: u64,
    pub polls: u64,
    pub end: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    pub live_tasks: usize,
    pub pending_timers: usize,
    pub polls: u64,
    /// Số lời gọi API bị từ chối vì process gọi không `Alive`.
    pub rejected_calls: u64,
    pub now: Instant,
}

/// Tên nhãn sự kiện trong trace (executor 1..=11, backend sim 16..=25).
pub fn tag_name(tag: u64) -> &'static str {
    match tag {
        TAG_RNG => "rng",
        TAG_SPAWN => "spawn",
        TAG_POLL => "poll",
        4 => "time",
        5 => "timer",
        TAG_KILL => "kill",
        TAG_RESTART => "restart",
        TAG_PROC => "process",
        9 => "backend",
        10 => "clock",
        11 => "pause",
        16 => "topology",
        17 => "crash_machine",
        18 => "disk_submit",
        19 => "disk_done",
        20 => "disk_meta",
        21 => "net_send",
        22 => "net_recv",
        23 => "net_ctl",
        24 => "connect",
        25 => "fault",
        _ => "?",
    }
}

// ---------------------------------------------------------------- slab

struct Task {
    /// `None` khi đang được poll (future nằm trên stack của `poll_task`).
    fut: Option<BoxFut>,
    process: ProcessId,
    queued: bool,
    waker: Waker,
    /// Điểm await leaf đang treo (xoá trước mỗi lần poll, đặt lại bởi leaf trả `Pending`): coverage crash của phase 06.
    site: Option<&'static Location<'static>>,
}

struct Slot {
    generation: u32,
    task: Option<Task>,
}

/// Slab tự viết: slot tái dùng LIFO (tất định), generation tăng mỗi lần giải phóng.
/// generation là u32: sau 2^32 lần dùng lại cùng một slot waker cũ mới có thể trùng; ngân sách poll chặn trước.
#[derive(Default)]
struct Slab {
    slots: Vec<Slot>,
    free: Vec<u32>,
    live: usize,
}

impl Slab {
    fn insert(&mut self, make: impl FnOnce(TaskId) -> Task) -> TaskId {
        self.live += 1;
        if let Some(index) = self.free.pop() {
            let slot = &mut self.slots[index as usize];
            let id = TaskId {
                index,
                generation: slot.generation,
            };
            slot.task = Some(make(id));
            id
        } else {
            let index = u32::try_from(self.slots.len()).expect("slab overflow");
            let id = TaskId {
                index,
                generation: 0,
            };
            self.slots.push(Slot {
                generation: 0,
                task: Some(make(id)),
            });
            id
        }
    }
    fn get(&self, id: TaskId) -> Option<&Task> {
        let s = self.slots.get(id.index as usize)?;
        if s.generation == id.generation {
            s.task.as_ref()
        } else {
            None
        }
    }
    fn get_mut(&mut self, id: TaskId) -> Option<&mut Task> {
        let s = self.slots.get_mut(id.index as usize)?;
        if s.generation == id.generation {
            s.task.as_mut()
        } else {
            None
        }
    }
    fn remove(&mut self, id: TaskId) -> Option<Task> {
        let s = self.slots.get_mut(id.index as usize)?;
        if s.generation != id.generation {
            return None;
        }
        let t = s.task.take()?;
        s.generation = s.generation.wrapping_add(1);
        self.free.push(id.index);
        self.live -= 1;
        Some(t)
    }
}

// ---------------------------------------------------------------- state

struct Process {
    incarnation: u32,
    state: ProcState,
    tasks: BTreeSet<TaskId>,
    #[cfg_attr(not(vanta_sim), allow(dead_code, reason = "topology chỉ có ở sim"))]
    machine: MachineId,
    clock: Clock,
    /// Đang bị pause (`Executor::pause`): task không được poll, wake chỉ đặt `queued`. Chỉ `Alive` mới pause được.
    paused: bool,
}

#[derive(Clone, Copy)]
struct Cur {
    task: TaskId,
    pid: ProcessId,
}

struct State {
    slab: Slab,
    ready: VecDeque<TaskId>,
    timers: BTreeMap<TimerKey, Timer>,
    timer_seq: u64,
    /// Số process đang pause: 0 thì wake/spawn không phải tra process (đường nóng khi pause tắt).
    paused: u32,
    /// Timer `Sleep` đã đến hạn trong lúc process của nó pause, chờ nổ khi resume (khoá cũ, theo thứ tự khoá).
    held: BTreeMap<TimerKey, (ProcessId, TaskId)>,
    processes: BTreeMap<ProcessId, Process>,
    next_pid: u32,
    now: Instant,
    /// Task đang được poll/drop. `None` = lời gọi từ phía harness (ngoài mọi task): luôn được phép.
    cur: Option<Cur>,
    polls: u64,
    rejected: u64,
}

impl State {
    fn proc_state(&self, pid: ProcessId) -> Option<ProcState> {
        self.processes.get(&pid).map(|p| p.state)
    }
    fn alive(&self, pid: ProcessId) -> bool {
        self.proc_state(pid) == Some(ProcState::Alive)
    }
    /// Task `id` thuộc process đang pause (không được vào `ready`).
    fn is_paused(&self, pid: ProcessId) -> bool {
        self.paused > 0 && self.processes[&pid].paused
    }
    fn caller_alive(&self) -> bool {
        self.cur.is_none_or(|c| self.alive(c.pid))
    }
    /// Cổng chung cho API từ process: từ chối và đếm nếu người gọi không còn `Alive`.
    fn gate(&mut self) -> Result<(), Dead> {
        if self.caller_alive() {
            Ok(())
        } else {
            self.rejected += 1;
            Err(Dead)
        }
    }
}

// ---------------------------------------------------------------- executor

pub(crate) struct Executor {
    id: u64,
    seed: u64,
    mode: SchedMode,
    cfg: Config,
    st: RefCell<State>,
    ctx: RefCell<Ctx>,
    #[cfg(vanta_sim)]
    bk: RefCell<crate::sim::World>,
}

impl Executor {
    fn new(seed: u64, cfg: Config) -> Self {
        let mut ctx = Ctx::new(seed);
        if cfg.trace {
            ctx.digest.enable_trace();
        }
        #[cfg(vanta_sim)]
        let cfg_atomic_unit = cfg.disk_atomic_unit;
        let mut processes = BTreeMap::new();
        processes.insert(
            ProcessId::ROOT,
            Process {
                incarnation: 0,
                state: ProcState::Alive,
                tasks: BTreeSet::new(),
                machine: MachineId(0),
                clock: Clock::default(),
                paused: false,
            },
        );
        Executor {
            id: raw::next_exec_id(),
            seed,
            mode: cfg.sched.unwrap_or_else(|| SchedMode::from_seed(seed)),
            cfg,
            st: RefCell::new(State {
                slab: Slab::default(),
                ready: VecDeque::new(),
                timers: BTreeMap::new(),
                timer_seq: 0,
                paused: 0,
                held: BTreeMap::new(),
                processes,
                next_pid: 1,
                now: Instant::ZERO,
                cur: None,
                polls: 0,
                rejected: 0,
            }),
            ctx: RefCell::new(ctx),
            #[cfg(vanta_sim)]
            bk: RefCell::new(crate::sim::World::new(cfg_atomic_unit)),
        }
    }

    pub(crate) fn event(&self, tag: u64, a: u64, b: u64) {
        self.ctx.borrow_mut().digest.event(tag, a, b);
    }

    /// Băm payload (I/O, tin nhắn) vào digest.
    #[cfg(vanta_sim)]
    pub(crate) fn event_bytes(&self, tag: u64, a: u64, bytes: &[u8]) {
        let d = &mut self.ctx.borrow_mut().digest;
        d.write_u64(tag);
        d.write_u64(a);
        d.write_bytes(bytes);
    }

    pub(crate) fn with_rng<R>(&self, stream: Stream, f: impl FnOnce(&mut Draw<'_>) -> R) -> R {
        f(&mut self.ctx.borrow_mut().draw(stream))
    }

    /// Truy cập ctx của seed (bộ đếm fault, kho buggify, digest) cho backend sim.
    #[cfg(vanta_sim)]
    pub(crate) fn with_ctx<R>(&self, f: impl FnOnce(&mut Ctx) -> R) -> R {
        f(&mut self.ctx.borrow_mut())
    }

    /// Incarnation hiện tại của `pid` (zombie write: so với incarnation đã phát op).
    #[cfg(vanta_sim)]
    pub(crate) fn incarnation(&self, pid: ProcessId) -> u32 {
        self.st.borrow().processes[&pid].incarnation
    }

    fn violation(&self, kind: LivenessKind) -> LivenessViolation {
        let st = self.st.borrow();
        LivenessViolation {
            seed: self.seed,
            kind,
            polls: st.polls,
            now: st.now,
        }
    }

    // -- spawn

    fn insert_task(&self, st: &mut State, pid: ProcessId, fut: BoxFut) -> TaskId {
        let exec_id = self.id;
        let id = st.slab.insert(|id| Task {
            fut: Some(fut),
            process: pid,
            queued: true,
            waker: raw::make_waker(exec_id, id),
            site: None,
        });
        if !st.is_paused(pid) {
            st.ready.push_back(id);
        }
        st.processes
            .get_mut(&pid)
            .expect("process exists")
            .tasks
            .insert(id);
        id
    }

    fn spawn_in(&self, pid: ProcessId, fut: BoxFut) -> Result<TaskId, Dead> {
        let id = {
            let mut st = self.st.borrow_mut();
            st.gate()?;
            if !st.alive(pid) {
                st.rejected += 1;
                return Err(Dead);
            }
            self.insert_task(&mut st, pid, fut)
        };
        self.event(TAG_SPAWN, id.raw(), u64::from(pid.0));
        Ok(id)
    }

    /// Spawn vào process của người gọi (ROOT nếu gọi từ phía harness).
    fn spawn(&self, fut: BoxFut) -> Result<TaskId, Dead> {
        let pid = self.st.borrow().cur.map_or(ProcessId::ROOT, |c| c.pid);
        self.spawn_in(pid, fut)
    }

    // -- wake / timers

    /// Đánh thức từ waker (ngoài runtime): bị từ chối nếu người gọi đang `Dying`.
    pub(super) fn wake(&self, id: TaskId) {
        if self.st.borrow_mut().gate().is_ok() {
            self.wake_internal(id);
        }
    }

    /// Đánh thức nội bộ (timer, hàng đợi): không qua cổng. Waker cũ (generation lệch) bị bỏ qua.
    fn wake_internal(&self, id: TaskId) {
        let mut st = self.st.borrow_mut();
        let st = &mut *st;
        let Some(t) = st.slab.get_mut(id) else { return };
        if !t.queued {
            t.queued = true;
            // Process đang pause: chỉ đặt cờ, `resume` mới đẩy vào `ready`.
            if !(st.paused > 0 && st.processes[&t.process].paused) {
                st.ready.push_back(id);
            }
        }
    }

    /// Leaf trả `Pending`: ghi điểm await của task đang poll.
    #[cfg_attr(not(vanta_sim), allow(dead_code, reason = "leaf sim gọi"))]
    pub(crate) fn note_site(&self, loc: &'static Location<'static>) {
        let mut st = self.st.borrow_mut();
        let st = &mut *st;
        if let Some(c) = st.cur
            && let Some(t) = st.slab.get_mut(c.task)
        {
            t.site = Some(loc);
        }
    }

    fn poll_sleep(&self, s: &mut Sleep) -> Poll<()> {
        let mut st = self.st.borrow_mut();
        if st.now >= s.deadline {
            if let Some(k) = s.key.take() {
                st.timers.remove(&k);
            }
            return Poll::Ready(());
        }
        if st.gate().is_err() {
            return Poll::Pending; // timer của process không `Alive`: no-op
        }
        if let Some(c) = st.cur
            && let Some(t) = st.slab.get_mut(c.task)
        {
            t.site = Some(s.loc);
        }
        if s.key.is_none() {
            let task = st.cur.expect("sleep polled outside a task").task;
            let key = (s.deadline, Source::Sleep, st.timer_seq);
            st.timer_seq += 1;
            st.timers.insert(key, Timer::Task(task));
            s.key = Some(key);
        }
        Poll::Pending
    }

    fn cancel_timer(&self, key: TimerKey) {
        let mut st = self.st.borrow_mut();
        st.timers.remove(&key);
        if st.paused > 0 {
            st.held.remove(&key);
        }
    }

    // -- scheduling

    fn pick(&self) -> Option<TaskId> {
        let len = self.st.borrow().ready.len();
        if len == 0 {
            return None;
        }
        match self.mode {
            SchedMode::Fifo => self.st.borrow_mut().ready.pop_front(),
            SchedMode::Lifo => self.st.borrow_mut().ready.pop_back(),
            SchedMode::Random => {
                let idx = self.with_rng(Stream::Sched, |r| r.below(len as u64));
                self.st.borrow_mut().ready.swap_remove_back(idx as usize)
            }
        }
    }

    fn poll_task(&self, id: TaskId) {
        let (mut fut, waker, pid) = {
            let mut st = self.st.borrow_mut();
            let Some(t) = st.slab.get_mut(id) else { return };
            t.queued = false;
            t.site = None;
            let Some(fut) = t.fut.take() else { return };
            let (waker, pid) = (t.waker.clone(), t.process);
            st.cur = Some(Cur { task: id, pid });
            st.polls += 1;
            (fut, waker, pid)
        };
        self.event(TAG_POLL, id.raw(), u64::from(pid.0));
        let r = fut.as_mut().poll(&mut Context::from_waker(&waker));
        let mut st = self.st.borrow_mut();
        if r.is_pending() && st.alive(pid) {
            if let Some(t) = st.slab.get_mut(id) {
                t.fut = Some(fut);
            }
            st.cur = None;
        } else {
            // Xong, hoặc process vừa tự kill mình trong lúc poll (kill hoãn task đang chạy): drop ở đây.
            drop(st);
            self.finish_task(id, pid, fut);
        }
    }

    fn finish_task(&self, id: TaskId, pid: ProcessId, fut: BoxFut) {
        let task = {
            let mut st = self.st.borrow_mut();
            if let Some(p) = st.processes.get_mut(&pid) {
                p.tasks.remove(&id);
            }
            st.cur = Some(Cur { task: id, pid });
            st.slab.remove(id)
        };
        drop(fut); // Drop chạy với `cur` = task này: nếu process đang `Dying` thì mọi API bị từ chối
        drop(task);
        let mut st = self.st.borrow_mut();
        st.cur = None;
        if let Some(p) = st.processes.get_mut(&pid)
            && p.state == ProcState::Dying
            && p.tasks.is_empty()
        {
            p.state = ProcState::Dead;
        }
    }

    /// Sim: nhảy đồng hồ ảo tới timer kế tiếp rồi đánh thức mọi timer đến hạn theo thứ tự khoá.
    #[cfg(vanta_sim)]
    fn advance_time(&self) -> Result<(), LivenessKind> {
        let next = self.st.borrow().timers.first_key_value().map(|(k, _)| k.0);
        let Some(t) = next else {
            return Err(LivenessKind::Deadlock);
        };
        if t > Instant::ZERO + self.cfg.time_budget {
            return Err(LivenessKind::TimeBudget);
        }
        let now = {
            let mut st = self.st.borrow_mut();
            st.now = st.now.max(t);
            st.now
        };
        self.event(TAG_TIME, now.as_nanos(), 0);
        loop {
            let fired = {
                let mut st = self.st.borrow_mut();
                match st.timers.first_key_value() {
                    Some((k, _)) if k.0 <= now => st.timers.pop_first(),
                    _ => None,
                }
            };
            let Some((key, target)) = fired else { break };
            match target {
                Timer::Task(task) => {
                    if self.hold_if_paused(key, task) {
                        continue;
                    }
                    self.event(TAG_TIMER, task.raw(), key.2);
                    self.wake_internal(task);
                }
                #[cfg(vanta_sim)]
                Timer::Backend(ev) => {
                    self.event(TAG_BACKEND, key.2, 0);
                    crate::sim::on_event(self, ev);
                }
            }
        }
        Ok(())
    }

    // -- pause (sim)

    /// Timer `Sleep` đến hạn mà process của task đang pause: giữ lại theo khoá cũ, nổ khi `resume`. True = đã giữ.
    #[cfg(vanta_sim)]
    fn hold_if_paused(&self, key: TimerKey, task: TaskId) -> bool {
        let mut st = self.st.borrow_mut();
        if st.paused == 0 {
            return false;
        }
        let Some(pid) = st.slab.get(task).map(|t| t.process) else {
            return false;
        };
        if !st.processes[&pid].paused {
            return false;
        }
        st.held.insert(key, (pid, task));
        true
    }

    /// Pause process (đồng hồ vẫn chạy): task rời `ready` nhưng giữ cờ `queued`; wake chỉ đặt cờ; timer đến hạn dồn lại;
    /// I/O đang bay vẫn hoàn tất; socket giữ nguyên. `Ok(false)` nếu process không `Alive` hoặc đã pause.
    #[cfg(vanta_sim)]
    pub(crate) fn pause(&self, pid: ProcessId) -> Result<bool, Dead> {
        assert!(pid != ProcessId::ROOT, "ROOT process cannot be paused");
        {
            let mut st = self.st.borrow_mut();
            st.gate()?;
            let st = &mut *st;
            let p = st.processes.get_mut(&pid).expect("unknown process");
            if p.state != ProcState::Alive || p.paused {
                return Ok(false);
            }
            p.paused = true;
            st.paused += 1;
            st.ready
                .retain(|id| st.slab.get(*id).is_none_or(|t| t.process != pid));
        }
        self.event(TAG_PAUSE, u64::from(pid.0), 1);
        Ok(true)
    }

    /// Resume: nổ hết timer dồn lại theo khoá `(hạn, nguồn, seq)`, rồi mọi task đang `queued` vào `ready` (task do timer
    /// đánh thức trước, còn lại theo `TaskId` tăng dần). `Ok(false)` nếu process không đang pause (kể cả đã bị kill).
    #[cfg(vanta_sim)]
    pub(crate) fn resume(&self, pid: ProcessId) -> Result<bool, Dead> {
        let due: Vec<(TimerKey, TaskId)> = {
            let mut st = self.st.borrow_mut();
            st.gate()?;
            if !st.processes.get(&pid).is_some_and(|p| p.paused) {
                return Ok(false);
            }
            let keys: Vec<TimerKey> = st
                .held
                .iter()
                .filter(|(_, (p, _))| *p == pid)
                .map(|(k, _)| *k)
                .collect();
            keys.into_iter()
                .filter_map(|k| st.held.remove(&k).map(|(_, t)| (k, t)))
                .collect()
        };
        self.event(TAG_PAUSE, u64::from(pid.0), 0);
        let mut order = Vec::with_capacity(due.len());
        for (key, task) in due {
            self.event(TAG_TIMER, task.raw(), key.2);
            self.wake_internal(task); // vẫn pause: chỉ đặt `queued`
            if !order.contains(&task) {
                order.push(task);
            }
        }
        let mut st = self.st.borrow_mut();
        let st = &mut *st;
        let p = st.processes.get_mut(&pid).expect("checked");
        p.paused = false;
        st.paused -= 1;
        let rest: Vec<TaskId> = p
            .tasks
            .iter()
            .copied()
            .filter(|id| !order.contains(id) && st.slab.get(*id).is_some_and(|t| t.queued))
            .collect();
        order.extend(rest);
        for id in order {
            if st.slab.get(id).is_some_and(|t| t.queued) {
                st.ready.push_back(id);
            }
        }
        Ok(true)
    }

    // -- hook cho backend sim (crate::sim)

    pub(crate) fn local_now(&self) -> Instant {
        let st = self.st.borrow();
        let pid = st.cur.map_or(ProcessId::ROOT, |c| c.pid);
        st.processes[&pid].clock.local(st.now)
    }

    #[cfg(vanta_sim)]
    pub(crate) fn set_clock(&self, pid: ProcessId, clock: Clock) -> Result<(), Dead> {
        self.st.borrow_mut().gate()?;
        self.st
            .borrow_mut()
            .processes
            .get_mut(&pid)
            .expect("unknown process")
            .clock = clock;
        self.event(TAG_CLOCK, u64::from(pid.0), clock.offset_ns as u64);
        self.event(TAG_CLOCK, u64::from(pid.0), clock.drift_ppm as u64);
        Ok(())
    }

    #[cfg(vanta_sim)]
    pub(crate) fn gate_alive(&self) -> Result<(), Dead> {
        self.st.borrow_mut().gate()
    }

    #[cfg(vanta_sim)]
    pub(crate) fn caller(&self) -> (ProcessId, u32) {
        let st = self.st.borrow();
        let pid = st.cur.map_or(ProcessId::ROOT, |c| c.pid);
        (pid, st.processes[&pid].incarnation)
    }

    #[cfg(vanta_sim)]
    pub(crate) fn process_machine(&self, pid: ProcessId) -> MachineId {
        self.st.borrow().processes[&pid].machine
    }

    /// Mọi process thuộc `machine`, theo `ProcessId` tăng dần.
    #[cfg(vanta_sim)]
    pub(crate) fn processes_on(&self, machine: MachineId) -> Vec<ProcessId> {
        let st = self.st.borrow();
        st.processes
            .iter()
            .filter(|(_, p)| p.machine == machine)
            .map(|(id, _)| *id)
            .collect()
    }

    #[cfg(vanta_sim)]
    pub(crate) fn alive(&self, pid: ProcessId) -> bool {
        self.st.borrow().alive(pid)
    }

    /// Hẹn một sự kiện backend hoàn tất sau `delay` (đồng hồ toàn cục). Hoà thời điểm: sau mọi `Sleep`.
    #[cfg(vanta_sim)]
    pub(crate) fn schedule_backend(&self, delay: Duration, ev: crate::sim::Event) {
        let mut st = self.st.borrow_mut();
        let key = (st.now + delay, Source::Backend, st.timer_seq);
        st.timer_seq += 1;
        st.timers.insert(key, Timer::Backend(ev));
    }

    #[cfg(vanta_sim)]
    pub(crate) fn now_global(&self) -> Instant {
        self.st.borrow().now
    }

    #[cfg(vanta_sim)]
    pub(crate) fn bk(&self) -> &RefCell<crate::sim::World> {
        &self.bk
    }

    // -- processes

    fn spawn_process(&self) -> Result<ProcessId, Dead> {
        self.spawn_process_at(MachineId(0))
    }

    /// Tạo process mới thuộc `machine` (machine 0 = machine của harness/ROOT).
    pub(crate) fn spawn_process_at(&self, machine: MachineId) -> Result<ProcessId, Dead> {
        let pid = {
            let mut st = self.st.borrow_mut();
            st.gate()?;
            let pid = ProcessId(st.next_pid);
            st.next_pid += 1;
            st.processes.insert(
                pid,
                Process {
                    incarnation: 0,
                    state: ProcState::Alive,
                    tasks: BTreeSet::new(),
                    machine,
                    clock: Clock::default(),
                    paused: false,
                },
            );
            pid
        };
        self.event(TAG_PROC, u64::from(pid.0), u64::from(machine.0));
        Ok(pid)
    }

    /// Drop một task (ngoài mọi borrow). `cur` = task đó trong lúc Drop chạy.
    fn drop_task(&self, id: TaskId) {
        let (task, prev) = {
            let mut st = self.st.borrow_mut();
            let Some(task) = st.slab.remove(id) else {
                return;
            };
            let prev = st.cur.replace(Cur {
                task: id,
                pid: task.process,
            });
            (task, prev)
        };
        drop(task);
        self.st.borrow_mut().cur = prev;
    }

    /// Kill process. Task đang chạy (nếu process tự kill mình) được hoãn tới khi poll trả về.
    pub(crate) fn kill(&self, pid: ProcessId) -> Result<(), Dead> {
        assert!(pid != ProcessId::ROOT, "ROOT process cannot be killed");
        let (ids, running, incarnation) = {
            let mut st = self.st.borrow_mut();
            st.gate()?;
            let running = st.cur.map(|c| c.task);
            let p = st.processes.get_mut(&pid).expect("unknown process");
            if p.state != ProcState::Alive {
                return Ok(());
            }
            p.state = ProcState::Dying;
            let tasks = std::mem::take(&mut p.tasks);
            let incarnation = p.incarnation;
            if std::mem::take(&mut p.paused) {
                // Kill một process đang pause là hợp lệ: bỏ trạng thái pause và timer dồn lại của nó.
                st.paused -= 1;
                st.held.retain(|_, (owner, _)| *owner != pid);
            }
            (tasks, running, incarnation)
        };
        self.event(TAG_KILL, u64::from(pid.0), u64::from(incarnation));
        for id in &ids {
            // BTreeSet: TaskId tăng dần.
            let site = if Some(*id) == running {
                None
            } else {
                self.st.borrow().slab.get(*id).and_then(|t| t.site)
            };
            self.ctx
                .borrow_mut()
                .count_crash(site.map(|l| (l.file(), l.line(), l.column())));
            if Some(*id) == running {
                self.st
                    .borrow_mut()
                    .processes
                    .get_mut(&pid)
                    .expect("exists")
                    .tasks
                    .insert(*id);
            } else {
                self.drop_task(*id);
            }
        }
        {
            let mut st = self.st.borrow_mut();
            let st = &mut *st;
            st.ready.retain(|id| st.slab.get(*id).is_some());
            let p = st.processes.get_mut(&pid).expect("exists");
            if p.tasks.is_empty() {
                p.state = ProcState::Dead;
            }
        }
        // Crash process (machine còn sống): kernel đóng socket của process => peer thấy reset.
        #[cfg(vanta_sim)]
        crate::sim::on_process_killed(self, pid);
        Ok(())
    }

    fn restart(&self, pid: ProcessId) -> Result<u32, Dead> {
        let inc = {
            let mut st = self.st.borrow_mut();
            st.gate()?;
            #[cfg(vanta_sim)]
            {
                let m = st.processes.get(&pid).expect("unknown process").machine;
                assert!(
                    self.bk.borrow().machine_up(m),
                    "restart of a process on a crashed machine (restart_machine first)"
                );
            }
            let p = st.processes.get_mut(&pid).expect("unknown process");
            assert!(
                p.state == ProcState::Dead,
                "restart of a process that is not Dead (after a self-kill, restart from another task)"
            );
            p.incarnation += 1;
            p.state = ProcState::Alive;
            p.incarnation
        };
        self.event(TAG_RESTART, u64::from(pid.0), u64::from(inc));
        Ok(inc)
    }

    /// Kết thúc `Runtime`: mọi process `Dying` rồi drop mọi task theo TaskId tăng dần, như một lần kill chung.
    fn shutdown(&self) {
        let ids: Vec<TaskId> = {
            let mut st = self.st.borrow_mut();
            st.cur = None;
            for p in st.processes.values_mut() {
                p.state = ProcState::Dying;
                p.tasks.clear();
            }
            st.ready.clear();
            st.slab
                .slots
                .iter()
                .enumerate()
                .filter(|(_, s)| s.task.is_some())
                .map(|(i, s)| TaskId {
                    index: u32::try_from(i).expect("fits"),
                    generation: s.generation,
                })
                .collect()
        };
        for id in ids {
            self.drop_task(id);
        }
        let mut st = self.st.borrow_mut();
        st.timers.clear();
        st.held.clear();
        for p in st.processes.values_mut() {
            p.state = ProcState::Dead;
        }
    }
}

// ---------------------------------------------------------------- Runtime

/// Một seed = một `Runtime`, tạo và chạy trên cùng một thread (`!Send`).
pub struct Runtime {
    exec: Box<Executor>,
}

impl Runtime {
    pub fn new(seed: u64, cfg: Config) -> Self {
        Runtime {
            exec: Box::new(Executor::new(seed, cfg)),
        }
    }

    pub fn seed(&self) -> u64 {
        self.exec.seed
    }
    pub fn sched_mode(&self) -> SchedMode {
        self.exec.mode
    }
    pub fn now(&self) -> Instant {
        self.exec.st.borrow().now
    }
    pub fn digest(&self) -> u64 {
        self.exec.ctx.borrow().digest.finish()
    }
    pub fn with_rng<R>(&self, stream: Stream, f: impl FnOnce(&mut Draw<'_>) -> R) -> R {
        self.exec.with_rng(stream, f)
    }
    /// Bộ đếm sự kiện fault của seed (coverage, phase 06). Đọc được cả sau khi `run` trả lỗi liveness.
    /// Bản không-sim: luôn 0.
    pub fn fault_counts(&self) -> crate::simtypes::FaultCounts {
        #[cfg(vanta_sim)]
        {
            self.exec.ctx.borrow().fault_counts()
        }
        #[cfg(not(vanta_sim))]
        {
            crate::simtypes::FaultCounts::ZERO
        }
    }
    /// Điểm await khác nhau mà tại đó có task bị kill đang treo (kèm số lần), cộng số task bị kill ở chỗ không có
    /// nhãn. Nhãn = nơi gọi `sleep`/đĩa/mạng; kênh, `select2`, `Notify` không có nhãn nên dồn vào `untracked`.
    pub fn crash_sites(&self) -> (Vec<(crate::CrashSite, u64)>, u64) {
        self.exec.ctx.borrow().crash_sites()
    }
    /// Lấy trace sự kiện `[tag, a, b]` (rỗng nếu `Config::trace` tắt). Xem `tag_name`.
    pub fn take_trace(&self) -> Vec<[u64; 3]> {
        self.exec.ctx.borrow_mut().digest.take_trace()
    }
    /// Các điểm `buggify!()` đã chạm: `((file, line, col), trạng thái)`, theo thứ tự khoá.
    pub fn buggify_sites(&self) -> Vec<((&'static str, u32, u32), BuggifySite)> {
        self.exec.ctx.borrow().buggify_sites()
    }
    pub fn stats(&self) -> Stats {
        let st = self.exec.st.borrow();
        Stats {
            live_tasks: st.slab.live,
            pending_timers: st.timers.len() + st.held.len(),
            polls: st.polls,
            rejected_calls: st.rejected,
            now: st.now,
        }
    }
    pub fn process_state(&self, pid: ProcessId) -> Option<(ProcState, u32)> {
        self.exec
            .st
            .borrow()
            .processes
            .get(&pid)
            .map(|p| (p.state, p.incarnation))
    }

    // Điều khiển phía sim (harness). Ngoài `run()` nên không có người gọi bị kill: không thể trả `Dead`.
    pub fn spawn_process(&self) -> ProcessId {
        self.exec
            .spawn_process()
            .expect("harness-side call cannot be rejected")
    }
    pub fn spawn_in(
        &self,
        pid: ProcessId,
        fut: impl Future<Output = ()> + 'static,
    ) -> Result<TaskId, Dead> {
        self.exec.spawn_in(pid, Box::pin(fut))
    }
    pub fn kill(&self, pid: ProcessId) {
        let _g = raw::enter(&self.exec);
        self.exec
            .kill(pid)
            .expect("harness-side call cannot be rejected");
    }
    /// Trả về incarnation mới. Panic nếu process chưa `Dead`.
    pub fn restart(&self, pid: ProcessId) -> u32 {
        self.exec
            .restart(pid)
            .expect("harness-side call cannot be rejected")
    }

    /// Chạy `main` (trong `ProcessId::ROOT`) tới khi xong. Trả `LivenessViolation{seed,..}` nếu vượt ngân sách
    /// poll, ngân sách thời gian ảo, hoặc kẹt (không còn gì để chạy).
    pub fn run<T: 'static>(
        &self,
        main: impl Future<Output = T> + 'static,
    ) -> Result<Outcome<T>, LivenessViolation> {
        let _g = raw::enter(&self.exec);
        let e = &*self.exec;
        let slot: Rc<RefCell<Option<T>>> = Rc::new(RefCell::new(None));
        let out = Rc::clone(&slot);
        e.spawn_in(
            ProcessId::ROOT,
            Box::pin(async move {
                let v = main.await;
                *out.borrow_mut() = Some(v);
            }),
        )
        .expect("ROOT is always alive");
        #[cfg(not(vanta_sim))]
        let base_ns = vanta_rt_real::mono_ns();
        loop {
            #[cfg(not(vanta_sim))]
            e.real_turn(base_ns);
            if let Some(value) = slot.borrow_mut().take() {
                let st = e.st.borrow();
                return Ok(Outcome {
                    value,
                    digest: e.ctx.borrow().digest.finish(),
                    polls: st.polls,
                    end: st.now,
                });
            }
            if e.st.borrow().polls >= e.cfg.poll_budget {
                return Err(e.violation(LivenessKind::PollBudget));
            }
            match e.pick() {
                Some(id) => e.poll_task(id),
                None => {
                    #[cfg(vanta_sim)]
                    e.advance_time().map_err(|k| e.violation(k))?;
                    #[cfg(not(vanta_sim))]
                    e.real_park().map_err(|k| e.violation(k))?;
                }
            }
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        let _g = raw::enter(&self.exec);
        self.exec.shutdown();
    }
}

// ---------------------------------------------------------------- API trong task

pub(crate) fn cur<R>(f: impl FnOnce(&Executor) -> R) -> R {
    raw::with_current(f).expect("vanta-rt: no current executor (call from inside Runtime::run)")
}

/// Như `cur` nhưng `None` ngoài executor (cho `Drop` của handle sống lâu hơn `run()`).
#[cfg(vanta_sim)]
pub(crate) fn try_cur<R>(f: impl FnOnce(&Executor) -> R) -> Option<R> {
    raw::with_current(f)
}

/// Spawn vào process của task gọi. `Err(Dead)` nếu process gọi không còn `Alive`.
/// Không có JoinHandle: lấy kết quả bằng `oneshot`.
pub fn spawn(fut: impl Future<Output = ()> + 'static) -> Result<TaskId, Dead> {
    cur(|e| e.spawn(Box::pin(fut)))
}

pub fn spawn_in(pid: ProcessId, fut: impl Future<Output = ()> + 'static) -> Result<TaskId, Dead> {
    cur(|e| e.spawn_in(pid, Box::pin(fut)))
}

/// Giờ cục bộ của process gọi (đồng hồ có offset và trôi của riêng nó; mặc định = giờ toàn cục).
pub fn now() -> Instant {
    cur(|e| e.local_now())
}

pub fn with_rng<R>(stream: Stream, f: impl FnOnce(&mut Draw<'_>) -> R) -> R {
    cur(|e| e.with_rng(stream, f))
}

/// Kho buggify của seed (chỉ lưu trữ, khoá `(file, line, col)`); logic bật/nổ ở `buggify!()` (`sim::faults`).
pub fn with_buggify_site<R>(
    file: &'static str,
    line: u32,
    col: u32,
    f: impl FnOnce(&mut BuggifySite) -> R,
) -> R {
    cur(|e| f(e.ctx.borrow_mut().buggify_site(file, line, col)))
}

// Điều khiển sim từ trong task (thường là task ROOT làm bộ điều khiển).
pub fn spawn_process() -> Result<ProcessId, Dead> {
    cur(Executor::spawn_process)
}
pub fn kill(pid: ProcessId) -> Result<(), Dead> {
    cur(|e| e.kill(pid))
}
pub fn restart(pid: ProcessId) -> Result<u32, Dead> {
    cur(|e| e.restart(pid))
}

/// Hook cho I/O/send của phase 03: process còn `Alive` không.
pub fn process_alive(pid: ProcessId) -> bool {
    cur(|e| e.st.borrow().alive(pid))
}

/// Hook cho I/O/send của phase 03: gọi đầu mỗi API có hiệu ứng ngoài. `Err(Dead)` (và đếm một lần từ chối)
/// nếu process của task gọi không còn `Alive`.
pub fn check_alive() -> Result<(), Dead> {
    cur(|e| e.st.borrow_mut().gate())
}

/// Hook cho I/O đang bay (phase 03/05): `(process, incarnation)` của task gọi. Backend gắn cặp này vào lời gọi
/// I/O; khi hoàn tất, nếu incarnation hiện tại của process khác thì không đánh thức ai (vẫn có thể đáp xuống đĩa).
pub fn current_process() -> (ProcessId, u32) {
    cur(|e| {
        let st = e.st.borrow();
        let pid = st.cur.map_or(ProcessId::ROOT, |c| c.pid);
        (pid, st.processes[&pid].incarnation)
    })
}

/// True nếu thread này đang ở trong `run()`/`kill()`/drop của một `Runtime`. Dùng để kiểm guard reset.
pub fn in_executor() -> bool {
    raw::is_set()
}

// ---------------------------------------------------------------- sleep / yield

#[track_caller]
pub fn sleep(d: Duration) -> Sleep {
    let loc = Location::caller();
    cur(|e| {
        let st = e.st.borrow();
        let pid = st.cur.map_or(ProcessId::ROOT, |c| c.pid);
        Sleep {
            exec_id: e.id,
            deadline: st.now + st.processes[&pid].clock.to_global(d),
            key: None,
            loc,
        }
    })
}

pub struct Sleep {
    exec_id: u64,
    deadline: Instant,
    key: Option<TimerKey>,
    /// Nơi gọi `sleep(..)`: điểm await cho coverage crash.
    loc: &'static Location<'static>,
}

impl Future for Sleep {
    type Output = ();
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        cur(|e| e.poll_sleep(this))
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        if let Some(k) = self.key {
            // Huỷ timer của chính mình là việc nội bộ, không qua cổng `Dying`.
            raw::with_current(|e| {
                if e.id == self.exec_id {
                    e.cancel_timer(k);
                }
            });
        }
    }
}

/// Nhường một lượt: tự đánh thức rồi `Pending` một lần.
pub async fn yield_now() {
    let mut done = false;
    std::future::poll_fn(|cx| {
        if done {
            Poll::Ready(())
        } else {
            done = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}
