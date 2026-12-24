//! Hạ tầng của harness KV (M2a): coordinator, worker và "init" của máy.
//!
//! - **Coordinator** mỗi AZ (cổng `P_COORD`), harness giám sát: chết (crash do lịch fault hoặc `sync` lỗi) thì `restart`
//!   tại chỗ và chạy lại `coord::run` (mẫu của `coord_register`). Đây là init của máy, không phải failure detector.
//! - **Worker** mỗi máy AZ1-3 (`worker::run`); máy đầu mỗi AZ còn chạy candidate (`vanta_kv::fd`). Harness không `Recruit`
//!   gì: master đầu tiên do candidate tuyển, mọi recovery sau do hệ tự phát hiện (ADR-0017 R5, phase 06a).
//! - **Log của `CoreState`** chết (crash hoặc `sync` lỗi) KHÔNG được harness dựng lại: master phát hiện bằng `Hb` và tuyển log
//!   mới. Chỉ các lịch tường minh của `kv_sched` (D5, D8: "crash rồi dựng lại ngay từ đĩa") dùng `respawn_log`.
//! - **Sổ vai trò** là `worker::Roster`: chaos chọn đích crash theo `CoreState` đã chốt, tra pid ở đây.
//!
//! - **Miền lỗi** (06b): máy / AZ tắt rồi bật lại (`lose`/`restore`). Một miền mở tại một thời điểm (`domain_busy`), và chỉ
//!   khi `may_crash_core`; máy bật lại thì harness dựng lại worker, coordinator và storage trên máy đó (init của máy).
//!
//! Master cũ không bị giết khi gen mới chốt: gen cũ còn process (sequencer, resolver) tới hết seed. Chỉ proxy cũ tự chết (log
//! từ chối append); phần còn lại vô hại vì mọi đường vào chúng đều qua proxy hoặc master mới hơn.
use std::cell::{Cell, RefCell};
use std::rc::Rc;

use vanta_kv::BugFlags;
use vanta_kv::coord::{self, BootKind, Event};
use vanta_kv::core_state::CoreState;
use vanta_kv::master::{GenState, Probe};
use vanta_kv::msg::Role;
use vanta_kv::types::Gen;
use vanta_kv::worker::{self, Env, Row, WORKER_PORT};
use vanta_rt::sim::{self, AzId, FaultConfig, spawn_process_on};
use vanta_rt::{
    Addr, Duration, Instant, MachineId, Port, ProcessId, net, now, process_alive, restart, sleep,
    spawn_in,
};

use crate::kv_harness::below;

pub(crate) const P_COORD: Port = 9100;
/// Nhịp của init.
const TICK: Duration = Duration::from_millis(5);
/// Xác suất mỗi nhịp (1/N) đặt nhãn "master chết ở bước k" (chỉ trong cửa sổ fault): `Probe::die_plan`.
const ARM_ODDS: u64 = 300;

pub(crate) struct Fleet {
    pub(crate) env: Rc<Env>,
    pub(crate) coords: [Addr; 3],
    coord_pids: [ProcessId; 3],
    /// Process worker theo máy (dựng lại khi máy bật lại).
    worker_pids: Vec<(MachineId, ProcessId)>,
    coord_events: coord::Events,
    bugs: BugFlags,
    /// Crash vai trò lõi đang treo: gen đã chốt lúc crash (xoá khi có gen lớn hơn `Opened`). Tối đa một cái.
    core_down_since: Cell<Option<Gen>>,
    /// Coordinator vừa bị crash chủ ý: chưa crash thêm vai trò lõi/coordinator trước thời điểm này.
    hold_until: Cell<Instant>,
    /// Máy đang tắt (miền lỗi): `restart` process trên máy tắt là panic nên mọi chỗ dựng lại phải hỏi `is_down`.
    down: RefCell<Vec<MachineId>>,
    /// Một miền lỗi (máy, AZ, partition giữa hai AZ) đang mở: không mở thêm miền, không crash vai trò lõi/coordinator.
    domain_busy: Cell<bool>,
    /// Cấu hình fault của seed khi cửa sổ fault đang mở (`None` ngoài cửa sổ): để tắt bit flip sau `Corrupt` đầu tiên.
    pub(crate) fault_cfg: Cell<Option<FaultConfig>>,
    /// Cổng thời gian (`--one-fault`): `(giờ sim ns lúc tiêm, gen đã chốt lúc đó)` của lần tiêm duy nhất.
    pub(crate) strike: Cell<Option<(u64, Gen)>>,
    /// Còn được phép dặn master chết ở bước ngẫu nhiên (cửa sổ fault); tắt khi heal.
    pub(crate) chaos: Cell<bool>,
    pub(crate) counters: RefCell<Counters>,
}

/// Số đo của chaos (vào `stats`, không vào digest).
#[derive(Default, Clone, Copy)]
pub(crate) struct Counters {
    pub(crate) core_crashes: u64,
    pub(crate) coord_crashes: u64,
    /// Coordinator `Corrupt` lúc khởi động (ngân sách: tối đa 1 mỗi seed, sau đó bit flip tắt).
    pub(crate) coord_corrupt: u64,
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
            storage: Rc::default(),
            roster: Rc::default(),
            probe: Rc::default(),
            coords,
            workers,
        });
        let worker_pids: Vec<(MachineId, ProcessId)> = machines
            .into_iter()
            .map(|m| (m, spawn_process_on(m).expect("up")))
            .collect();
        for (m, pid) in &worker_pids {
            spawn_worker(*m, *pid, Rc::clone(&env));
        }
        Rc::new(Fleet {
            env,
            coords,
            coord_pids,
            worker_pids,
            coord_events,
            bugs,
            core_down_since: Cell::new(None),
            hold_until: Cell::new(now()),
            down: RefCell::default(),
            domain_busy: Cell::new(false),
            fault_cfg: Cell::new(None),
            strike: Cell::new(None),
            chaos: Cell::new(false),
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

    /// Restart tại chỗ storage vừa crash: mở lại engine trên đĩa của máy (`D` bền, hoặc rỗng nếu file vừa bị xoá vì `Corrupt`), rồi kéo log
    /// từ `D` (`CoreState` qua `peek`).
    pub(crate) fn respawn_storage(&self, row: &Row) {
        if self.is_down(row.addr.0) || process_alive(row.pid) || restart(row.pid).is_err() {
            return;
        }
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
            if !process_alive(*pid) && !self.is_down(self.coords[i].0) && restart(*pid).is_ok() {
                let id = u8::try_from(i).expect("3 coordinator");
                spawn_in(
                    *pid,
                    coord::run(P_COORD, id, self.bugs, Rc::clone(&self.coord_events)),
                )
                .expect("alive");
            }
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
        if !self.is_down(row.addr.0) && restart(row.pid).is_ok() {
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

    /// Giết hẳn log tại `log` cùng worker của máy đó, nên không ai dựng lại được tới hết seed (coordinator trên máy vẫn sống,
    /// đĩa còn nguyên). Lịch gọi phải giữ miền lỗi để không `restore` nào dựng lại worker. `false` nếu log đã chết.
    pub(crate) fn bury_log(&self, log: Addr) -> bool {
        let Some(pid) = self.pid_of(log).filter(|p| process_alive(*p)) else {
            return false;
        };
        if let Some((_, worker)) = self.worker_pids.iter().find(|w| w.0 == log.0) {
            let _ = sim::crash_process(*worker);
        }
        sim::crash_process(pid).is_ok()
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
        !self.domain_busy.get() && now() >= self.hold_until.get() && self.stable_core().is_some()
    }

    fn is_down(&self, m: MachineId) -> bool {
        self.down.borrow().contains(&m)
    }

    /// Mở một miền lỗi nếu ngân sách cho phép (một miền một lúc, không treo crash lõi, đã có gen ổn định).
    pub(crate) fn try_open_domain(&self) -> bool {
        let ok = self.may_crash_core();
        if ok {
            self.domain_busy.set(true);
        }
        ok
    }

    /// Đóng miền: máy đang tắt đã bật lại hoặc partition đã heal.
    pub(crate) fn close_domain(&self) {
        self.domain_busy.set(false);
    }

    /// Tắt cả AZ (`Some`) hoặc một máy (`ms[0]`). `false` nếu sim từ chối. Vai trò lõi của gen chốt chết thì treo ngân sách
    /// tới khi có gen lớn hơn `Opened` (cùng luật với `crash_core`); chỉ coordinator/worker/storage chết thì không treo.
    pub(crate) fn lose(&self, az: Option<AzId>, ms: &[MachineId]) -> bool {
        let gen_ = self.probe().confirmed();
        let r = match az {
            Some(a) => sim::lose_az(a),
            None => sim::crash_machine(ms[0]),
        };
        if r.is_err() {
            return false;
        }
        self.down.borrow_mut().extend_from_slice(ms);
        if let Some(core) = gen_ {
            let roles = [
                core.master,
                core.proxy,
                core.resolver,
                core.logs[0],
                core.logs[1],
                core.logs[2],
            ];
            if roles.iter().any(|a| !self.env.alive_at(*a)) {
                self.core_down_since.set(Some(core.generation));
            }
        }
        true
    }

    /// Bật máy lại và dựng lại thứ harness chịu trách nhiệm trên đó: worker (kèm candidate), storage. Coordinator do init.
    pub(crate) fn restore(&self, ms: &[MachineId]) {
        for m in ms {
            let _ = sim::restart_machine(*m);
        }
        self.down.borrow_mut().retain(|d| !ms.contains(d));
        for (m, pid) in &self.worker_pids {
            if ms.contains(m) && !process_alive(*pid) && restart(*pid).is_ok() {
                spawn_worker(*m, *pid, Rc::clone(&self.env));
            }
        }
        if let Some(row) = self.storage_row()
            && ms.contains(&row.addr.0)
        {
            self.respawn_storage(&row);
        }
        // Coordinator vừa dựng lại cần quiesce (60 ms) trước khi crash thêm gì.
        self.hold_until.set(now() + Duration::from_millis(200));
    }

    /// Đếm `Boot::Corrupt` mới của coordinator. Ngân sách M2a: tối đa một mỗi seed; thấy cái đầu thì tắt bit flip (nguồn
    /// duy nhất làm hỏng file coordinator) cho phần cửa sổ fault còn lại.
    fn watch_corrupt(&self, seen: &mut usize) {
        let evs = self.coord_events.borrow();
        for e in &evs[*seen..] {
            if matches!(
                e,
                Event::Boot {
                    boot: BootKind::Corrupt,
                    ..
                }
            ) {
                let first = self.counters.borrow().coord_corrupt == 0;
                self.counters.borrow_mut().coord_corrupt += 1;
                if first && let Some(f) = self.fault_cfg.get() {
                    let _ = sim::set_faults(FaultConfig {
                        bitflip_ppm: 0,
                        ..f
                    });
                }
            }
        }
        *seen = evs.len();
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

    /// Trạng thái cluster cho thông điệp kẹt: gen chốt, gen đã mở, recovery đang chạy, vai trò lõi nào chết.
    pub(crate) fn describe(&self) -> String {
        let p = self.probe();
        let dead = p.confirmed().map(|c| {
            let roles = [
                ("master", c.master),
                ("proxy", c.proxy),
                ("resolver", c.resolver),
                ("log0", c.logs[0]),
                ("log1", c.logs[1]),
                ("log2", c.logs[2]),
            ];
            let dead: Vec<_> = roles
                .iter()
                .filter(|(_, a)| !self.env.alive_at(*a))
                .map(|(n, _)| *n)
                .collect();
            (c.generation, dead)
        });
        let storage = self.storage_row().map(|r| process_alive(r.pid));
        format!(
            "confirmed/dead {dead:?}, storage alive {storage:?}, down {:?}, opened_gen {}, running {:?}, gens {}",
            self.down.borrow(),
            p.opened_gen.get(),
            p.running(),
            p.summary()
        )
    }

    /// Crash process master của `CoreState` đã chốt (thay cho kích recovery của harness: hệ tự phát hiện master chết).
    /// `true` nếu crash được.
    pub(crate) fn crash_master(&self) -> bool {
        if self.domain_busy.get() {
            return false;
        }
        let pid = self
            .probe()
            .confirmed()
            .and_then(|c| self.pid_of(c.master))
            .filter(|p| process_alive(*p));
        pid.is_some_and(|p| {
            let before = self.counters.borrow().core_crashes;
            self.crash_core(p, false);
            self.counters.borrow().core_crashes > before
        })
    }

    /// Dặn master kế tiếp chết khi vào một bước ngẫu nhiên (nhãn crash; cửa sổ fault).
    fn arm_die(&self) {
        let plan = &self.probe().die_plan;
        if self.chaos.get() && plan.get() == 0 && below(ARM_ODDS) == 0 {
            plan.set(u8::try_from(1 + below(8)).expect("1..=8"));
        }
    }
}

/// Init của các máy (chạy ở ROOT) tới hết seed: dựng lại coordinator và storage chết, đặt nhãn crash cho master. Storage tự chết khi
/// engine `sync` lỗi hoặc `Corrupt` (xoá file rồi `crash_self`); `respawn_storage` bỏ qua máy đang tắt và process còn sống.
pub(crate) async fn init(f: Rc<Fleet>) {
    let mut seen = 0;
    loop {
        f.revive_coords();
        if let Some(row) = f.storage_row() {
            f.respawn_storage(&row);
        }
        f.watch_corrupt(&mut seen);
        f.arm_die();
        sleep(TICK).await;
    }
}

/// Worker của máy `m` trong process `pid` (candidate chạy trong chính process này, xem `worker::run`).
fn spawn_worker(m: MachineId, pid: ProcessId, env: Rc<Env>) {
    spawn_in(pid, async move {
        worker::run(net::listen(WORKER_PORT).expect("listen"), m, env).await;
    })
    .expect("alive");
}
