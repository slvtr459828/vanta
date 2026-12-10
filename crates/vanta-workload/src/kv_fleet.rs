//! Hạ tầng recovery của harness KV (M2a phase 05a): coordinator, worker và "kicker" kích master.
//!
//! - **Coordinator** mỗi AZ (cổng `P_COORD`), harness giám sát: chết (crash do lịch fault hoặc `sync` lỗi) thì `restart`
//!   tại chỗ và chạy lại `coord::run` (mẫu của `coord_register`).
//! - **Worker** mỗi máy AZ1-3 (`worker::run`); harness chỉ `Recruit` master, mọi vai trò khác do master tuyển.
//! - **Kicker** đóng vai failure-detector oracle (không có detector thật ở M2a, plan `Quyết định chốt`): gen mới =
//!   `max(promised) + 1`; kích khi một vai trò lõi của gen hiện tại chết, khi master thoát/chết (Rejected, quá hạn bước),
//!   khi watchdog `REC_WATCHDOG` hết, và (trong cửa sổ fault) ngẫu nhiên, kể cả chồng lên recovery đang chạy: master cũ
//!   không bị giết nên thành zombie, đúng thứ cần kiểm. `die_at` cho master chết khi vào bước k (nhãn crash).
//! - **Log của `CoreState` chốt** chết (crash hoặc `sync` lỗi) thì `revive_logs` dựng lại tại chỗ từ đĩa sau một độ trễ ngẫu
//!   nhiên: process log không tự về, và nếu cả ba log của gen chốt chết thì `Lock` không bao giờ có trả lời.
//! - **Sổ vai trò** là `worker::Roster`: chaos chọn đích crash theo `CoreState` đã chốt, tra pid ở đây.
//!
//! Master mà kicker kích không là kẻ duy nhất sống: gen cũ còn process (sequencer, resolver) tới hết seed. Chỉ proxy cũ tự
//! chết (log từ chối append); phần còn lại vô hại vì mọi đường vào chúng đều qua proxy hoặc master mới hơn.
use std::cell::{Cell, RefCell};
use std::rc::Rc;

use vanta_kv::core_state::CoreState;
use vanta_kv::master::{GenState, Probe};
use vanta_kv::msg::{Role, WorkerReq, WorkerResp};
use vanta_kv::rpc::RpcClient;
use vanta_kv::types::Gen;
use vanta_kv::worker::{self, Env, Row, WORKER_PORT};
use vanta_kv::{BugFlags, RPC_TIMEOUT, coord};
use vanta_rt::sim::spawn_process_on;
use vanta_rt::{
    Addr, Duration, Instant, MachineId, Port, ProcessId, net, now, process_alive, restart, sleep,
    spawn_in,
};

use crate::kv_harness::below;

pub(crate) const P_COORD: Port = 9100;
/// Ngưỡng (ms) của `rec_ge`: số recovery chậm hơn từng ngưỡng; ngưỡng đầu 0 = tổng số recovery.
pub(crate) const REC_LIMITS_MS: [u64; 4] = [0, 50, 200, 800];
/// Nhịp của kicker.
const TICK: Duration = Duration::from_millis(5);
/// Δ_rec: recovery của một gen không `Opened` sau chừng này thì kích gen mới (chồng lên, không giết master cũ).
/// Hiệu chỉnh từ `--faults off` (plan.md mục "Quyết định chốt"): phải lớn hơn mọi recovery không lỗi quan sát được.
pub(crate) const REC_WATCHDOG: Duration = Duration::from_millis(1000);
/// Xác suất mỗi nhịp (1/N) kích ngẫu nhiên khi mọi thứ khỏe (chỉ trong cửa sổ fault).
const RANDOM_KICK_ODDS: u64 = 400;
/// Xác suất mỗi nhịp (1/N) kích CHỒNG khi một recovery đang chạy (chỉ trong cửa sổ fault).
const STACK_KICK_ODDS: u64 = 150;
/// Log chết được `revive_logs` dựng lại sau tối đa 200 ms; chờ hơn mức đó mới kích gen mới vì vai trò chết (chết thật thì
/// chỉ chậm thêm chừng này, không mất liveness).
const DEAD_GRACE: Duration = Duration::from_millis(300);
/// Phần trăm master của cửa sổ fault được dặn chết ở một bước ngẫu nhiên.
const DIE_PCT: u64 = 40;

pub(crate) struct Fleet {
    pub(crate) env: Rc<Env>,
    pub(crate) coords: [Addr; 3],
    coord_pids: [ProcessId; 3],
    coord_events: coord::Events,
    workers: Vec<RpcClient<WorkerReq, WorkerResp>>,
    bugs: BugFlags,
    last_kicked: Cell<Gen>,
    /// Recovery đang chờ kết quả: gen và lúc kích.
    inflight: Cell<Option<(Gen, Instant)>>,
    /// Crash vai trò lõi đang treo: gen đã chốt lúc crash (xoá khi có gen lớn hơn `Opened`). Tối đa một cái.
    core_down_since: Cell<Option<Gen>>,
    /// Coordinator vừa bị crash chủ ý: chưa crash thêm vai trò lõi/coordinator trước thời điểm này.
    hold_until: Cell<Instant>,
    /// Từ lúc nào `CoreState` chốt có vai trò chết (xoá khi đủ sống); kick dead_role chỉ sau `DEAD_GRACE`.
    dead_since: Cell<Option<Instant>>,
    /// Kicker còn được phép kích ngẫu nhiên và dặn chết (cửa sổ fault); tắt khi heal.
    pub(crate) chaos: Cell<bool>,
    /// Lịch kích cố định của `--faults off`: một lần kích master giữa giai đoạn lỗi để `heal` đo có kèm một recovery.
    pub(crate) force_kick: Cell<bool>,
    pub(crate) counters: RefCell<Counters>,
    /// Log của `CoreState` chốt đã chết (chaos hoặc `sync` lỗi) và lúc dựng lại tại chỗ (từ đĩa).
    log_down: RefCell<Vec<(ProcessId, Instant)>>,
}

/// Số đo của kicker (vào `stats`, không vào digest).
#[derive(Default, Clone, Copy)]
pub(crate) struct Counters {
    pub(crate) kicks: u64,
    pub(crate) rekick_failed: u64,
    pub(crate) rekick_watchdog: u64,
    pub(crate) kick_dead_role: u64,
    pub(crate) kick_random: u64,
    pub(crate) kick_stacked: u64,
    pub(crate) core_crashes: u64,
    pub(crate) coord_crashes: u64,
    /// Thời gian từ lúc kích tới lúc proxy mở (ms, phân giải một nhịp), theo ngưỡng: `vsim` cộng số đo qua seed nên
    /// đếm số lần vượt ngưỡng chứ không lưu max.
    pub(crate) rec_ge: [u64; 4],
}

impl Fleet {
    /// Dựng coordinator và worker. `az[i]` là ba máy của AZ i+1.
    pub(crate) fn boot(az: &[[MachineId; 3]; 3], bugs: BugFlags) -> Rc<Fleet> {
        let coord_events: coord::Events = Rc::default();
        let coords = az.map(|a| (a[0], P_COORD));
        let coord_pids = az.map(|a| spawn_process_on(a[0]).expect("up"));
        for (i, pid) in coord_pids.iter().enumerate() {
            let id = u8::try_from(i).expect("3 coordinator");
            spawn_in(
                *pid,
                coord::run(P_COORD, id, bugs, Rc::clone(&coord_events)),
            )
            .expect("alive");
        }
        let machines: Vec<MachineId> = az.iter().flatten().copied().collect();
        let workers: Vec<Addr> = machines.iter().map(|m| (*m, WORKER_PORT)).collect();
        let env = Rc::new(Env {
            bugs,
            expires: Rc::default(),
            roster: Rc::default(),
            probe: Rc::default(),
            coords,
            workers: workers.clone(),
        });
        for m in machines {
            let (pid, e) = (spawn_process_on(m).expect("up"), Rc::clone(&env));
            spawn_in(pid, async move {
                worker::run(net::listen(WORKER_PORT).expect("listen"), m, e).await;
            })
            .expect("alive");
        }
        Rc::new(Fleet {
            env,
            coords,
            coord_pids,
            coord_events,
            workers: workers.into_iter().map(RpcClient::new).collect(),
            bugs,
            last_kicked: Cell::new(0),
            inflight: Cell::new(None),
            core_down_since: Cell::new(None),
            hold_until: Cell::new(now()),
            dead_since: Cell::new(None),
            chaos: Cell::new(false),
            force_kick: Cell::new(false),
            log_down: RefCell::default(),
            counters: RefCell::default(),
        })
    }

    pub(crate) fn probe(&self) -> &Probe {
        &self.env.probe
    }

    /// `CoreState` đã chốt mới nhất mà MỌI vai trò lõi còn sống và proxy đã mở.
    pub(crate) fn stable_core(&self) -> Option<CoreState> {
        let core = self.probe().confirmed()?;
        (self.probe().state(core.generation) == Some(GenState::Opened) && self.core_alive(&core))
            .then_some(core)
    }

    pub(crate) fn coord_pid(&self, i: usize) -> ProcessId {
        self.coord_pids[i]
    }

    fn core_alive(&self, c: &CoreState) -> bool {
        let addrs = [
            c.master, c.proxy, c.resolver, c.logs[0], c.logs[1], c.logs[2],
        ];
        addrs.iter().all(|a| self.env.alive_at(*a))
            && self.coord_pids.iter().all(|p| process_alive(*p))
    }

    pub(crate) fn pid_of(&self, a: Addr) -> Option<ProcessId> {
        self.env
            .roster
            .borrow()
            .iter()
            .rev()
            .find(|r| r.addr == a)
            .map(|r| r.pid)
    }

    /// Storage đầu tiên (tuyển ở genesis, giữ qua các gen): dòng sổ để restart tại chỗ.
    pub(crate) fn storage_row(&self) -> Option<Row> {
        self.env
            .roster
            .borrow()
            .iter()
            .find(|r| r.role == Role::Storage)
            .copied()
    }

    /// Restart tại chỗ storage vừa crash: rỗng, kéo lại từ log (`CoreState` qua `peek`).
    pub(crate) fn respawn_storage(&self, row: &Row) {
        let _ = restart(row.pid);
        worker::spawn_role(
            &self.env,
            row.pid,
            row.addr,
            Role::Storage,
            row.generation,
            0,
            Vec::new(),
            true,
        );
    }

    /// Dựng lại coordinator đang chết (crash do lịch fault hoặc `sync` lỗi). `restart` lỗi (machine tắt) thì nhịp sau thử lại.
    fn revive_coords(&self) {
        for (i, pid) in self.coord_pids.iter().enumerate() {
            if !process_alive(*pid) && restart(*pid).is_ok() {
                let id = u8::try_from(i).expect("3 coordinator");
                spawn_in(
                    *pid,
                    coord::run(P_COORD, id, self.bugs, Rc::clone(&self.coord_events)),
                )
                .expect("alive");
            }
        }
    }

    /// Dựng lại tại chỗ (từ đĩa, sau một độ trễ ngẫu nhiên) log đã chết của `CoreState` chốt. Process log chết không tự về: nếu
    /// cả ba log của gen chốt chết thì Lock không bao giờ có trả lời (dữ liệu đã ack chỉ còn trên đĩa của chúng) và recovery
    /// kẹt vĩnh viễn; init của máy (crash process) phải đưa chúng về như M1. Cả log của gen cao hơn gen chốt (master đã tuyển
    /// nhưng `write` chưa chốt): master kế đọc lại `CoreState` đã ghi dở đó làm `old`, Lock xong mà log chết thì `InitSegment`
    /// (bước 4) chờ tới watchdog (seed 234349 của kv-bank: 1 s, ăn hết ngân sách heal).
    fn revive_logs(&self) {
        let Some(core) = self.probe().confirmed() else {
            return;
        };
        let mut down = self.log_down.borrow_mut();
        let newer = self
            .env
            .roster
            .borrow()
            .iter()
            .filter(|r| r.role == Role::Log && r.generation > core.generation)
            .map(|r| r.addr)
            .collect::<Vec<_>>();
        for a in core.logs.into_iter().chain(newer) {
            let Some(row) = self
                .env
                .roster
                .borrow()
                .iter()
                .rev()
                .find(|r| r.addr == a)
                .copied()
            else {
                continue;
            };
            if process_alive(row.pid)
                || !self.newest_log_on_machine(&row)
                || down.iter().any(|(p, _)| *p == row.pid)
            {
                continue;
            }
            down.push((row.pid, now() + Duration::from_millis(below(200))));
        }
        down.retain(|(pid, at)| {
            if *at > now() {
                return true;
            }
            let row = self
                .env
                .roster
                .borrow()
                .iter()
                .rev()
                .find(|r| r.pid == *pid)
                .copied();
            if let Some(row) = row
                && self.newest_log_on_machine(&row)
            {
                self.respawn_log(&row);
            }
            false
        });
    }

    /// `row` là log mới nhất của máy nó. Mỗi máy một đĩa và một log sống (`Recruit(Log)` giết log gen thấp hơn của máy): dựng lại
    /// log đã bị gen sau thay ra hai process ghi chung file (`record độ dài khác chỉ mục`, `Gap` lệch của proxy).
    fn newest_log_on_machine(&self, row: &Row) -> bool {
        self.env
            .roster
            .borrow()
            .iter()
            .rev()
            .find(|r| r.role == Role::Log && r.addr.0 == row.addr.0)
            .is_some_and(|r| r.pid == row.pid)
    }

    /// Giữ log đã chết `pid` khỏi `revive_logs` trong lúc chaos sửa đĩa của nó; `release_log` dựng lại.
    pub(crate) fn hold_log(&self, pid: ProcessId) {
        self.log_down
            .borrow_mut()
            .push((pid, now() + Duration::from_secs(3600)));
    }

    pub(crate) fn release_log(&self, pid: ProcessId) {
        self.log_down.borrow_mut().retain(|(p, _)| *p != pid);
        if let Some(row) = self.row_of(pid) {
            self.respawn_log(&row);
        }
    }

    /// Dòng sổ vai trò của process `pid`.
    pub(crate) fn row_of(&self, pid: ProcessId) -> Option<Row> {
        self.env
            .roster
            .borrow()
            .iter()
            .rev()
            .find(|r| r.pid == pid)
            .copied()
    }

    /// Dựng lại tại chỗ log vừa chết (từ đĩa; process log không tự về).
    pub(crate) fn respawn_log(&self, row: &Row) {
        if restart(row.pid).is_ok() {
            worker::spawn_role(
                &self.env,
                row.pid,
                row.addr,
                Role::Log,
                row.generation,
                0,
                Vec::new(),
                true,
            );
        }
    }

    /// Chaos có được crash thêm vai trò lõi (hoặc coordinator) không: tối đa một cái treo cùng lúc.
    pub(crate) fn may_crash_core(&self) -> bool {
        if let Some(g) = self.core_down_since.get() {
            if self.probe().opened_gen.get() > g && self.stable_core().is_some() {
                self.core_down_since.set(None);
            } else {
                return false;
            }
        }
        now() >= self.hold_until.get() && self.stable_core().is_some()
    }

    /// Crash chủ ý một process lõi (`ProcessCrash` đếm). Coordinator được dựng lại ở nhịp kế; vai trò khác chờ kicker.
    pub(crate) fn crash_core(&self, pid: ProcessId, coordinator: bool) {
        if !process_alive(pid) || vanta_rt::sim::crash_process(pid).is_err() {
            return;
        }
        let mut c = self.counters.borrow_mut();
        if coordinator {
            c.coord_crashes += 1;
            // Quiesce của coordinator (60 ms) cộng dư: chưa crash thêm gì trước đó.
            self.hold_until.set(now() + Duration::from_millis(200));
        } else {
            c.core_crashes += 1;
            self.core_down_since
                .set(Some(self.probe().confirmed().map_or(0, |c| c.generation)));
        }
    }

    /// `Recruit` master gen `generation` ở một worker (xoay vòng, thử lần lượt tới khi có worker trả lời).
    async fn kick(&self, generation: Gen, die_at: u8) {
        self.last_kicked.set(generation);
        let req = WorkerReq::Recruit {
            role: Role::Master,
            generation,
            arg: u64::from(die_at),
            addrs: Vec::new(),
        };
        let n = self.workers.len();
        let start = usize::try_from(generation).expect("gen nhỏ") % n;
        loop {
            for i in 0..n {
                if let Ok(WorkerResp::Recruited { .. }) =
                    self.workers[(start + i) % n].call(&req, RPC_TIMEOUT).await
                {
                    self.inflight.set(Some((generation, now())));
                    self.counters.borrow_mut().kicks += 1;
                    return;
                }
            }
            sleep(TICK).await;
        }
    }

    fn next_die_at(&self) -> u8 {
        if self.chaos.get() && below(100) < DIE_PCT {
            u8::try_from(1 + below(8)).expect("1..=8")
        } else {
            0
        }
    }

    async fn kick_next(&self) {
        let g = self.probe().top_promised.get().max(self.last_kicked.get()) + 1;
        self.kick(g, self.next_die_at()).await;
    }

    /// Một nhịp của kicker.
    async fn tick(&self) {
        self.revive_coords();
        self.revive_logs();
        if let Some((g, at)) = self.inflight.get() {
            let st = self.probe().state(g);
            let master_dead = self
                .env
                .roster
                .borrow()
                .iter()
                .any(|r| r.generation == g && r.role == Role::Master && !process_alive(r.pid));
            if st == Some(GenState::Opened) {
                let ms = (now() - at).as_nanos() / 1_000_000;
                let mut c = self.counters.borrow_mut();
                for (n, lim) in c.rec_ge.iter_mut().zip(REC_LIMITS_MS) {
                    *n += u64::from(ms >= lim);
                }
                drop(c);
                self.inflight.set(None);
            } else if matches!(st, Some(GenState::Exited(_))) || master_dead {
                self.counters.borrow_mut().rekick_failed += 1;
                self.kick_next().await;
            } else if now() - at >= REC_WATCHDOG {
                self.counters.borrow_mut().rekick_watchdog += 1;
                self.kick_next().await;
            } else if self.chaos.get() && below(STACK_KICK_ODDS) == 0 {
                self.counters.borrow_mut().kick_stacked += 1;
                self.kick_next().await;
            }
            return;
        }
        let confirmed = self.probe().confirmed();
        // Gen chốt mà master của nó đã thoát (bị gen cao hơn chặn rồi gen đó không chốt được) và không recovery nào đang chạy:
        // không ai mở gen mới, cluster kẹt vĩnh viễn nếu harness không kích.
        let finished =
            |c: &CoreState| matches!(self.probe().state(c.generation), Some(GenState::Exited(_)));
        if confirmed
            .as_ref()
            .is_some_and(|c| self.core_alive(c) && !finished(c))
        {
            self.dead_since.set(None);
        }
        match confirmed {
            None => self.kick_next().await,
            Some(core) if !self.core_alive(&core) || finished(&core) => {
                let since = self.dead_since.get().unwrap_or_else(now);
                self.dead_since.set(Some(since));
                if now() - since >= DEAD_GRACE {
                    self.dead_since.set(None);
                    self.counters.borrow_mut().kick_dead_role += 1;
                    self.kick_next().await;
                }
            }
            Some(_)
                if self.force_kick.replace(false)
                    || (self.chaos.get() && below(RANDOM_KICK_ODDS) == 0) =>
            {
                self.counters.borrow_mut().kick_random += 1;
                self.kick_next().await;
            }
            Some(_) => {}
        }
    }
}

/// Task kicker (chạy ở ROOT) tới hết seed.
pub(crate) async fn kicker(f: Rc<Fleet>) {
    loop {
        f.tick().await;
        sleep(TICK).await;
    }
}
