//! Worker: một process mỗi máy AZ1-3, dựng vai trò khi master gửi `Recruit`; master đầu tiên và mọi master thay thế do candidate (`fd`, máy đầu mỗi AZ, chạy trong chính process worker)
//! tuyển.
//!
//! - Mỗi `(role, gen)` là một process riêng, cổng `role_port(gen, role)` và tên file do chính vai trò quyết (log dùng
//!   `log-{gen}-...` trên đĩa của máy, nên MỘT máy chỉ chạy một log sống: `Recruit(Log)` giết log cũ của máy trước,
//!   rồi log mới tự phục hồi từ đĩa như một log khởi động lại).
//! - `Recruit` idempotent theo `(role, gen)` khi process còn sống (master retry sau reply mất).
//! - Worker không tự dựng lại vai trò: máy khởi động lại thì harness dựng lại worker; master tự phát hiện vai trò chết (`Hb`, `LogStuck`) và tuyển lại, log chết thì khởi động lại tại chỗ từ đĩa (`Recruit(Log, gen cũ)`).
//! - [`Roster`] là sổ vai trò (`gen, role -> addr, pid`) worker ghi, harness đọc để chọn đích fault và biết vai trò nào
//!   chết. Trạng thái "đang tuyển" không có: `Recruit` spawn đồng bộ trong handler nên không có khoảng giữa để quan sát.
use std::cell::{Cell, RefCell};
use std::rc::Rc;

use vanta_rt::sim::spawn_process_on;
use vanta_rt::{
    Addr, Listener, MachineId, Port, ProcessId, crash_self, kill, net, process_alive, spawn,
    spawn_in,
};

use crate::BugFlags;
use crate::fd::{self, CAND_PORT};
use crate::log;
use crate::master::{self, Probe};
use crate::msg::{LogResp, Role, WorkerReq, WorkerResp};
use crate::proxy::{self, ProxyError};
use crate::resolver::{Resolver, serve_resolver};
use crate::rpc::serve;
use crate::storage::{self, Source};
use crate::types::Gen;

/// Cổng của worker trên mỗi máy.
pub const WORKER_PORT: Port = 9000;
/// Cổng vai trò = `PORT_BASE + gen * 10 + role` (role 0..5); cổng điều khiển `fd::ctl_of` = cổng vai trò + 5. Gen vượt
/// `MAX_GEN` thì cổng tràn `u16`.
const PORT_BASE: Port = 10_000;
pub const MAX_GEN: Gen = 5_500;

pub fn role_port(generation: Gen, role: Role) -> Port {
    assert!(
        generation < MAX_GEN,
        "generation {generation} vượt MAX_GEN: cổng vai trò tràn u16"
    );
    PORT_BASE + Port::try_from(generation).expect("generation < MAX_GEN") * 10 + role as Port
}

/// Gen đã tuyển vai trò tại `a` (đảo của `role_port`): log được giữ qua các gen nên cổng của nó mang gen lúc tuyển.
pub fn gen_of_port(a: Addr) -> Gen {
    Gen::from((a.1 - PORT_BASE) / 10)
}

/// Một dòng của sổ vai trò.
#[derive(Clone, Copy, Debug)]
pub struct Row {
    pub generation: Gen,
    pub role: Role,
    pub addr: Addr,
    pub pid: ProcessId,
}

/// Sổ vai trò: `Row` theo thứ tự tuyển (gen tăng dần). Dữ liệu thuần, worker ghi, harness đọc.
pub type Roster = Rc<RefCell<Vec<Row>>>;

/// Những gì mọi vai trò dùng chung (một `Rc` trong cả sim, như `expires` của resolver).
pub struct Env {
    pub bugs: BugFlags,
    pub expires: Rc<Cell<u32>>,
    /// Bộ đếm độ phủ của storage, chung cho mọi incarnation.
    pub storage: Rc<storage::StorageStats>,
    pub roster: Roster,
    pub probe: Rc<Probe>,
    pub coords: [Addr; 3],
    /// Mọi worker xếp theo AZ (3 mỗi AZ): `master::Params::workers`.
    pub workers: Vec<Addr>,
}

impl Env {
    /// Process sống của vai trò tại `addr`.
    pub fn alive_at(&self, addr: Addr) -> bool {
        self.roster
            .borrow()
            .iter()
            .any(|r| r.addr == addr && process_alive(r.pid))
    }
}

/// Phục vụ `Recruit` trên `listener` cho tới khi process worker chết. Máy đầu mỗi AZ còn chạy candidate (`fd`).
pub async fn run(listener: Listener, machine: MachineId, env: Rc<Env>) {
    if let Some(i) = env.workers.iter().position(|w| w.0 == machine)
        && i % 3 == 0
        && let Ok(l) = net::listen(CAND_PORT)
    {
        let _ = spawn(fd::run_candidate(
            Rc::clone(&env),
            machine,
            (i / 3) as u64,
            l,
        ));
    }
    serve(listener, move |q: WorkerReq| {
        let env = Rc::clone(&env);
        async move {
            let WorkerReq::Recruit {
                role,
                generation,
                arg,
                addrs,
            } = q;
            recruit(&env, machine, role, generation, arg, addrs).await
        }
    })
    .await;
}

pub(crate) async fn recruit(
    env: &Rc<Env>,
    machine: MachineId,
    role: Role,
    generation: Gen,
    arg: u64,
    addrs: Vec<Addr>,
) -> WorkerResp {
    let addr = (machine, role_port(generation, role));
    if env.alive_at(addr) {
        return WorkerResp::Recruited { addr };
    }
    if role == Role::Log {
        // Một log sống mỗi máy (chung đĩa). Log của gen THẤP hơn không còn thuộc `CoreState` nào master đang dựng nên bị thay;
        // log của gen cao hơn (master mới hơn đã tuyển ở đây) thì master cũ này không được giết: nó phải thử máy khác.
        let live: Vec<Row> = env
            .roster
            .borrow()
            .iter()
            .filter(|r| r.role == Role::Log && r.addr.0 == machine && process_alive(r.pid))
            .copied()
            .collect();
        if live.iter().any(|r| r.generation >= generation) {
            return std::future::pending().await;
        }
        for r in live {
            let _ = kill(r.pid);
        }
    }
    let Ok(pid) = spawn_process_on(machine) else {
        // Máy tắt: không trả lời, bên gọi timeout và thử máy khác.
        return std::future::pending().await;
    };
    env.roster.borrow_mut().push(Row {
        generation,
        role,
        addr,
        pid,
    });
    spawn_role(env, pid, addr, role, generation, arg, addrs, false);
    WorkerResp::Recruited { addr }
}

/// Chạy vai trò trong process `pid`. `restarted`: incarnation sau crash (harness dựng lại storage tại chỗ; K9/C1 chỉ áp ở đó).
#[allow(
    clippy::too_many_arguments,
    reason = "mỗi tham số là một trường của Recruit; gom vào struct chỉ để đặt tên"
)]
pub fn spawn_role(
    env: &Rc<Env>,
    pid: ProcessId,
    addr: Addr,
    role: Role,
    generation: Gen,
    arg: u64,
    addrs: Vec<Addr>,
    restarted: bool,
) {
    let env = Rc::clone(env);
    spawn_in(
        pid,
        role_main(env, addr, role, generation, arg, addrs, restarted),
    )
    .expect("process mới còn sống");
}

async fn role_main(
    env: Rc<Env>,
    addr: Addr,
    role: Role,
    generation: Gen,
    arg: u64,
    addrs: Vec<Addr>,
    restarted: bool,
) {
    let bugs = env.bugs;
    if role == Role::Master {
        let p = master::Params {
            generation,
            coords: env.coords,
            workers: env.workers.clone(),
            me: addr,
            bugs,
            respread: arg,
        };
        let why = master::run(p, Rc::clone(&env.probe)).await;
        master::exit(&env.probe, generation, why).await;
        return;
    }
    let Ok(listener) = net::listen(addr.1) else {
        return;
    };
    if matches!(role, Role::Log | Role::Resolver | Role::Proxy)
        && let Ok(l) = net::listen(fd::ctl_of(addr).1)
    {
        let _ = spawn(fd::serve_hb(l, generation));
    }
    match role {
        Role::Master => {}
        Role::Log => log::run(listener, bugs).await,
        Role::Resolver => {
            serve_resolver(listener, Resolver::from(bugs, arg), Rc::clone(&env.expires)).await
        }
        Role::Proxy => {
            let p = proxy::Params {
                generation,
                seq: addrs[0],
                resolver: addrs[1],
                logs: [addrs[2], addrs[3], addrs[4]],
                open: false,
            };
            match proxy::run(listener, p, bugs).await {
                Ok(()) => {}
                // Log đã sang gen khác (recovery): proxy hết quyền, chết như mọi vai trò bị thay. `Gap` cũng vậy: log
                // dựng lại từ đĩa trong cùng gen (máy mất điện, bit rot cắt đuôi) mất batch đã 3/3 ack; proxy không còn
                // gì để gửi lại, chết để master phát hiện (`Hb`) và recovery khoá các log (log đó nghi ngờ, ADR-0017 R3).
                Err(ProxyError::Log { resp, .. })
                    if matches!(
                        *resp,
                        LogResp::Locked { .. } | LogResp::WrongGen { .. } | LogResp::Gap { .. }
                    ) =>
                {
                    let _ = crash_self("proxy bị fence hoặc log mất batch đã ack").await;
                }
                Err(e) => panic!("proxy generation {generation} thoát: {e:?}"),
            }
        }
        Role::Storage => {
            let bugs = BugFlags {
                k9: bugs.k9 && restarted,
                c1: bugs.c1 && restarted,
                ..bugs
            };
            if let Err(e) = storage::run(
                listener,
                Source::Coord(env.coords),
                bugs,
                Rc::clone(&env.storage),
            )
            .await
            {
                panic!("storage thoát: {e:?}");
            }
        }
    }
}
