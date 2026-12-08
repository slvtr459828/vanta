//! Nền chung của các workload trên đường commit M1 (client -> proxy -> sequencer -> log -> storage): `kv-random`,
//! `kv-bank`, `kv-write-skew`, `kv-register`. Mỗi workload chỉ viết `Scenario` (dữ liệu ban đầu và MỘT transaction của
//! client) và hàm `check` trên history; topology, fault, liveness và barrier dùng chung ở đây.
//!
//! # Topology và lỗi
//! Topology tĩnh của M2a phase 03 (`topology`): AZ0 = machine 0 (ROOT, không bao giờ là đích fault) + máy client; AZ1-3 mỗi
//! AZ 3 máy. Ba log ở ba AZ khác nhau (không hai log cùng máy); sequencer + storage ở AZ1, proxy ở AZ2, resolver ở AZ3,
//! mỗi vai trò một máy (máy còn lại để trống: đích partition vô nghĩa, như M1). Harness spawn vai trò trực tiếp, gen = 1
//! (không worker, `Recruit`, sổ vai trò: phase 05a). `Driver` chạy với mọi machine (trừ machine 0) làm đích partition, NHƯNG
//! `MachineCrash` và `SyncError` bị tắt (`swarm::disable`) và chỉ process client và storage là đích crash:
//! sequencer/proxy/resolver/log không có recovery. Không sửa `Driver`.
//!
//! - **Storage crash** => restart ngay, rỗng, kéo lại từ một log; đọc chờ `applied >= rv` trong lúc đó.
//! - **Client crash** => transaction đang dở là `Unknown` (invoke đã ghi trước RPC đầu); client thay thế dùng `cid` MỚI
//!   nên marker và trường `client` của history không trùng client cũ.
//! - **Partition tường minh** (`chaos`): `Driver` chọn cặp machine không theo vai trò (phần lớn vô nghĩa), nên thêm một
//!   task cắt đúng các cặp quan trọng (proxy-từng log, proxy-resolver, storage-từng log) và, khi cắt proxy-log, thường crash
//!   storage ngay giữa lúc đó (C1 của phase 06 cần tổ hợp này). Cùng núm với `Driver` (`partition_every`,
//!   `crash_process_every`) nên `--faults off`/`--disable-fault` tắt chúng theo.
//!
//! # Heal, liveness và kết thúc (ADR-0015 V6)
//! `heal` (ngân sách `T`) gồm ba bước theo thứ tự, vượt ngân sách ở bất kỳ bước nào là `LivenessViolation` kèm tên
//! bước kẹt: (1) mỗi slot client commit được ít nhất một transaction MỚI (bắt đầu sau heal); (2) giết MỌI process client
//! (không còn commit nào đang bay từ client), commit transaction barrier từ ROOT và kéo một log tới hết version của nó. Mọi
//! commit của client có `cv` nhỏ hơn `cv` barrier nên đã nằm trong log kéo về: log là bản chốt để checker so;
//! (3) storage đuổi kịp `committed_version` của proxy: một đọc tại GRV mới phải trả đúng giá trị barrier.
//!
//! Transaction chạy trong task phụ (`spawn`) của process client (ví dụ transaction "ngủ" của `kv-bank`) chết cùng
//! process: không tính cho liveness của slot, và ở lúc heal bị giết như mọi thứ của client.
use std::cell::{Cell, RefCell};
use std::rc::Rc;

use vanta_kv::client::{Client, Error, Transaction};
use vanta_kv::msg::{LogReq, LogResp};
use vanta_kv::rpc::RpcClient;
use vanta_kv::types::{Batch, Version};
use vanta_kv::{BugFlags, RPC_TIMEOUT, log, proxy, resolver, sequencer, storage};
use vanta_rt::sim::{
    self, AzId, Cut, Domain, FaultConfig, FaultEvent, FaultKind, Targets, create_az,
    create_machine, spawn_process_on,
};
use vanta_rt::sync::oneshot;
use vanta_rt::{
    Addr, Duration, Instant, MachineId, Port, ProcessId, Stream, kill, net, now, process_alive,
    restart, sleep, spawn, spawn_in, with_rng,
};
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, swarm};

use crate::history::{Op, Outcome, Recorder, Txn, feed_log};
use crate::witness::{BARRIER_KEY, MARKER};

const P_SEQ: Port = 9001;
const P_PX: Port = 9002;
const P_LOG: Port = 9003;
const P_ST: Port = 9004;
const P_RS: Port = 9005;
pub(crate) const CLIENTS: u8 = 3;

pub(crate) fn below(n: u64) -> u64 {
    with_rng(Stream::App, |r| r.below(n))
}

/// Lý do của lỗi trước/trong lúc đọc: transaction bị bỏ, chưa gửi commit nên chắc chắn không vào log.
pub(crate) fn why(e: Error) -> &'static str {
    match e {
        Error::Conflict => "conflict",
        Error::TooOld => "too_old",
        Error::FutureVersion => "future_version",
        Error::TooLarge => "too_large",
        Error::Reset => "reset",
        Error::NotSent => "not_sent",
        Error::Unknown => "unknown",
        // Phản hồi ngoài giao thức: gen tĩnh nên là bug, không phải lỗi thường. Giữ như panic của M1 (seed fail rõ ràng).
        Error::Unexpected => panic!("client: phản hồi ngoài giao thức"),
    }
}

/// Một kịch bản trên đường commit M1: dữ liệu ban đầu và một transaction của client.
pub(crate) trait Scenario: 'static {
    /// Trạng thái dùng chung của các client trong một seed (ví dụ số op đã dùng của từng key).
    type State: Default + 'static;

    /// Ghi dữ liệu ban đầu, một lần, TRƯỚC khi client chạy và trước fault (nên commit được ngay). Phải đi qua `begin` và
    /// `commit_marked` để vào history như transaction thường.
    async fn setup(_rec: &Recorder, _px: Addr, _st: Addr) {}

    /// Chạy một transaction (từ `invoke` tới `finish`); `true` nếu nó `Committed`.
    async fn txn(rec: &Recorder, state: &Self::State, cl: &Client, cid: u8) -> bool;
}

/// Mở transaction trong history: `invoke` trước RPC đầu, `rv` ngay sau GRV. `None` = GRV lỗi (đã ghi `Aborted`).
pub(crate) async fn begin<'a>(
    rec: &Recorder,
    cl: &'a Client,
    cid: u8,
) -> Option<(u64, usize, Transaction<'a>)> {
    let (id, idx) = rec.invoke(cid);
    match cl.begin().await {
        Ok(t) => {
            rec.set_rv(idx, t.read_version());
            Some((id, idx, t))
        }
        Err(e) => {
            rec.finish(idx, Outcome::Aborted(why(e)));
            None
        }
    }
}

/// Bỏ giữa chừng vì lỗi đọc (chưa gửi commit): luôn trả `false` ("không commit").
pub(crate) fn abort(rec: &Recorder, idx: usize, e: Error) -> bool {
    rec.finish(idx, Outcome::Aborted(why(e)));
    false
}

/// Đuôi chung của transaction ghi: marker (cũng là một ghi của transaction, vào history để write set của history khớp
/// từng mutation của slice trong log), commit, ghi outcome. `true` nếu `Committed`.
pub(crate) async fn commit_marked(
    rec: &Recorder,
    idx: usize,
    id: u64,
    cid: u8,
    mut t: Transaction<'_>,
) -> bool {
    let mut mk = MARKER.to_vec();
    mk.push(b'0'.wrapping_add(cid));
    let value = id.to_be_bytes().to_vec();
    t.set(&mk, &value);
    rec.op(idx, Op::Set { key: mk, value });
    let outcome = match t.commit().await {
        Ok((cv, i)) => Outcome::Committed(cv, i),
        Err(Error::Unknown) => Outcome::Unknown,
        Err(e) => Outcome::Aborted(why(e)),
    };
    let committed = matches!(outcome, Outcome::Committed(..));
    rec.finish(idx, outcome);
    committed
}

/// Trạng thái dùng chung của các client trong một seed: cấp `cid`, và sổ liveness của giai đoạn heal.
struct Live {
    /// `cid` kế tiếp cho client thay thế (slot `i` khởi đầu với `cid = i`): marker và history không bao giờ trùng client chết.
    next_cid: Cell<u8>,
    /// Đã vào `heal_phase`: transaction BẮT ĐẦU từ giờ mới tính là "mới" cho liveness.
    healing: Cell<bool>,
    /// Slot đã commit thành công một transaction mới sau khi heal bắt đầu.
    fresh: RefCell<[bool; CLIENTS as usize]>,
}

impl Live {
    fn missing(&self) -> Vec<usize> {
        let f = self.fresh.borrow();
        (0..f.len()).filter(|i| !f[*i]).collect()
    }
}

async fn client_loop<S: Scenario>(c: Rc<Cluster<S>>, slot: usize, cid: u8) {
    let cl = Client::new(c.px, c.st).with_bugs(c.bugs);
    loop {
        // Nghỉ 10..30 ms: ~1000 transaction mỗi seed với 3 client trong 10 s giả lập.
        sleep(Duration::from_millis(10 + below(21))).await;
        let after_heal = c.live.healing.get();
        if S::txn(&c.rec, &c.state, &cl, cid).await && after_heal {
            c.live.fresh.borrow_mut()[slot] = true;
        }
    }
}

/// Dựng và chạy lại các vai trò; giữ địa chỉ và process để phục hồi sau crash.
pub(crate) struct Cluster<S: Scenario> {
    pub(crate) rec: Recorder,
    pub(crate) state: S::State,
    live: Live,
    pub(crate) px: Addr,
    pub(crate) st: Addr,
    /// Ba log, mỗi log một AZ.
    pub(crate) logs: [Addr; 3],
    bugs: BugFlags,
    /// Số lần `expire` của resolver đã chạy (`resolver::run`).
    expires: Rc<Cell<u32>>,
    /// Process storage (restart cùng `ProcessId` nên `Targets` của `Driver` vẫn đúng).
    pub(crate) pst: ProcessId,
    /// Process client theo slot.
    pub(crate) clients: Vec<ProcessId>,
}

/// `restarted`: incarnation sau crash. `k9` và `c1` là đột biến của storage sau restart nên bị tắt ở lần boot đầu.
fn spawn_storage(pst: ProcessId, logs: [Addr; 3], bugs: BugFlags, restarted: bool) {
    let bugs = BugFlags {
        k9: bugs.k9 && restarted,
        c1: bugs.c1 && restarted,
        ..bugs
    };
    spawn_in(pst, async move {
        // Gen tĩnh: storage không có lý do thoát (`PullError` là bug giao thức), nên coi là seed fail.
        if let Err(e) = storage::run(net::listen(P_ST).expect("listen"), logs, bugs).await {
            panic!("storage thoát: {e:?}");
        }
    })
    .expect("alive");
}

/// Vị trí các vai trò (xem đầu file). `machines`: mọi machine trừ machine 0 (đích partition của `Driver`).
pub(crate) struct Topo {
    seq: MachineId,
    px: MachineId,
    rs: MachineId,
    st: MachineId,
    logs: [MachineId; 3],
    clients: Vec<MachineId>,
    pub(crate) machines: Vec<MachineId>,
}

/// Dựng AZ và machine: AZ1-3 mỗi AZ 3 máy (máy 0 = log của AZ đó), AZ0 = ROOT + `CLIENTS` máy client.
pub(crate) fn topology() -> Topo {
    let azs = [
        create_az().expect("root"),
        create_az().expect("root"),
        create_az().expect("root"),
    ];
    let m = |az| create_machine(az).expect("root alive");
    let rows = azs.map(|az| [m(az), m(az), m(az)]);
    let clients: Vec<MachineId> = (0..CLIENTS).map(|_| m(AzId(0))).collect();
    let mut machines: Vec<MachineId> = rows.iter().flatten().copied().collect();
    machines.extend(&clients);
    Topo {
        seq: rows[0][1],
        st: rows[0][2],
        px: rows[1][1],
        rs: rows[2][1],
        logs: [rows[0][0], rows[1][0], rows[2][0]],
        clients,
        machines,
    }
}

impl<S: Scenario> Cluster<S> {
    pub(crate) fn boot(t: &Topo, bugs: BugFlags) -> Rc<Cluster<S>> {
        let p = |m| spawn_process_on(m).expect("up");
        let expires = Rc::new(Cell::new(0));
        let (ps, pp, pt, pr) = (p(t.seq), p(t.px), p(t.st), p(t.rs));
        let logs = t.logs.map(|m| (m, P_LOG));
        let (seq, rs) = (t.seq, t.rs);
        spawn_in(ps, async {
            sequencer::run(net::listen(P_SEQ).expect("listen")).await
        })
        .expect("alive");
        for m in t.logs {
            spawn_in(p(m), async move {
                log::run_genesis(net::listen(P_LOG).expect("listen"), bugs).await
            })
            .expect("alive");
        }
        let ex = Rc::clone(&expires);
        spawn_in(pr, async move {
            resolver::run(net::listen(P_RS).expect("listen"), bugs, ex).await
        })
        .expect("alive");
        spawn_in(pp, async move {
            let listener = net::listen(P_PX).expect("listen");
            if let Err(e) = proxy::run(listener, (seq, P_SEQ), (rs, P_RS), logs, bugs).await {
                panic!("proxy thoát: {e:?}");
            }
        })
        .expect("alive");
        spawn_storage(pt, logs, bugs, false);
        Rc::new(Cluster {
            rec: Recorder::default(),
            state: S::State::default(),
            live: Live {
                next_cid: Cell::new(CLIENTS),
                healing: Cell::new(false),
                fresh: RefCell::new([false; CLIENTS as usize]),
            },
            px: (t.px, P_PX),
            st: (t.st, P_ST),
            logs,
            bugs,
            expires,
            pst: pt,
            clients: t.clients.iter().map(|m| p(*m)).collect(),
        })
    }

    /// Chạy client của mọi slot (`cid` = slot). Gọi sau `Scenario::setup`.
    pub(crate) fn start_clients(self: &Rc<Self>) {
        for (slot, pc) in self.clients.iter().enumerate() {
            let cid = u8::try_from(slot).expect("few clients");
            spawn_in(*pc, client_loop(Rc::clone(self), slot, cid)).expect("alive");
        }
    }

    /// Đích crash của `Driver`: client và storage.
    fn crash_targets(&self) -> Vec<ProcessId> {
        let mut v = self.clients.clone();
        v.push(self.pst);
        v
    }

    /// Process `pid` vừa bị crash: dựng lại ngay. Storage về rỗng (kéo lại từ log); client thay thế dùng `cid` mới.
    pub(crate) fn recover(self: &Rc<Self>, pid: ProcessId) {
        let _ = restart(pid);
        if pid == self.pst {
            spawn_storage(pid, self.logs, self.bugs, true);
        } else if let Some(slot) = self.clients.iter().position(|c| *c == pid) {
            let cid = self.live.next_cid.get();
            self.live
                .next_cid
                .set(cid.checked_add(1).expect("quá 255 client trong một seed"));
            spawn_in(pid, client_loop(Rc::clone(self), slot, cid)).expect("alive");
        }
    }

    /// Crash storage rồi dựng lại ngay (lịch tường minh của `chaos`).
    pub(crate) fn crash_storage(self: &Rc<Self>) {
        if process_alive(self.pst) && sim::crash_process(self.pst).is_ok() {
            self.recover(self.pst);
        }
    }
}

/// Partition tường minh giữa các vai trò quan trọng (`pairs`: ba cặp proxy-log đứng đầu), cộng crash storage giữa lúc cắt proxy-log. Cùng cadence và độ dài
/// với `Driver` (`partition_every`, `partition_len_*`, `partition_asym_ppm`); crash chỉ khi `crash_process_every > 0`.
/// Chạy tới `end`, mọi partition của nó đã heal khi trả về.
async fn chaos<S: Scenario>(
    c: Rc<Cluster<S>>,
    f: FaultConfig,
    pairs: &[(MachineId, MachineId)],
    end: Instant,
) {
    let every = f.partition_every.as_nanos();
    if every == 0 {
        return;
    }
    loop {
        let gap = Duration::from_nanos(1 + below(2 * every));
        if now() + gap >= end {
            return;
        }
        sleep(gap).await;
        // Có crash thì một nửa số lần cắt là một cặp proxy-log (ba cặp đầu), đi kèm crash storage; còn lại chọn đều.
        let combo = f.crash_process_every.as_nanos() > 0 && below(2) == 0;
        let i = if combo {
            usize::try_from(below(3)).expect("small")
        } else {
            usize::try_from(below(pairs.len() as u64)).expect("small")
        };
        let (a, b) = pairs[i];
        let cut = if below(1_000_000) >= u64::from(f.partition_asym_ppm) {
            Cut::Both
        } else if below(2) == 0 {
            Cut::AtoB
        } else {
            Cut::BtoA
        };
        let span = f.partition_len_max.as_nanos() - f.partition_len_min.as_nanos();
        let len = f.partition_len_min.as_nanos() + below(span + 1);
        if sim::partition(Domain::Machine(a), Domain::Machine(b), cut).is_err() {
            return;
        }
        // Crash storage tại một điểm ngẫu nhiên của khoảng cắt proxy-log.
        let at = combo.then(|| below(len + 1));
        if let Some(at) = at {
            sleep(Duration::from_nanos(at)).await;
            c.crash_storage();
            sleep(Duration::from_nanos(len - at)).await;
        } else {
            sleep(Duration::from_nanos(len)).await;
        }
        let _ = sim::heal(Domain::Machine(a), Domain::Machine(b));
    }
}

/// Barrier (V6): commit tới khi `Committed`, rồi kéo log từ đầu tới hết version đó. Log chỉ giao tới KCV nên `cv` tới được
/// khi proxy gửi batch kế (GRV của harness, hoặc nhịp `proxy::HEARTBEAT`). Chạy trong ROOT. Trả `(cv, log,
/// lần thử thành công)`.
async fn barrier(px: Addr, st: Addr, log_addr: Addr) -> (Version, Vec<Batch>, u64) {
    let cl = Client::new(px, st);
    let mut attempt = 0u64;
    let cv = loop {
        attempt += 1;
        if let Ok(mut t) = cl.begin().await {
            t.set(BARRIER_KEY, &attempt.to_be_bytes());
            if let Ok((cv, _)) = t.commit().await {
                break cv;
            }
        }
        sleep(Duration::from_millis(1)).await;
    };
    let rpc = RpcClient::<LogReq, LogResp>::new(log_addr);
    let (mut from, mut all) = (0, Vec::new());
    loop {
        let req = LogReq::Pull {
            generation: 1,
            from,
            max_bytes: 1 << 20,
        };
        match rpc.call(&req, RPC_TIMEOUT).await {
            Ok(LogResp::Batches {
                last_version,
                batches,
                ..
            }) => {
                if let Some(b) = batches.last() {
                    from = b.0;
                }
                all.extend(batches);
                // Không đòi một pull rỗng: cụm đột biến K6/D12 đẩy KCV liên tục (mỗi 1 ms một batch rỗng) nên pull
                // luôn thấy batch mới. `last_version >= cv` là đủ: mọi batch `<= cv` đã nằm trong `all`.
                if last_version >= cv {
                    return (cv, all, attempt);
                }
            }
            Ok(other) => panic!("log trả {other:?} cho pull"),
            Err(_) => sleep(Duration::from_millis(1)).await,
        }
    }
}

/// Kết quả giai đoạn heal.
pub(crate) struct Fin {
    /// `cv` của barrier.
    pub(crate) barrier_cv: Version,
    /// Log chốt.
    pub(crate) log: Vec<Batch>,
    /// Storage (đã kéo kịp `committed_version` của proxy) trả đúng giá trị barrier.
    pub(crate) storage_ok: bool,
}

/// Giai đoạn heal (ba bước, xem đầu file). `stage` ghi bước đang chạy để báo kẹt ở đâu khi quá ngân sách.
pub(crate) async fn heal<S: Scenario>(c: Rc<Cluster<S>>, stage: Rc<Cell<&'static str>>) -> Fin {
    c.live.healing.set(true);
    stage.set("clients commit a new transaction");
    while !c.live.missing().is_empty() {
        sleep(Duration::from_millis(1)).await;
    }
    // V6: giết mọi client TRƯỚC barrier; từ đây không còn commit nào của client đang bay hay sắp gửi. `kill` không đếm
    // `ProcessCrash` nên không làm phồng coverage của crash do lịch fault.
    for pc in &c.clients {
        let _ = kill(*pc);
    }
    stage.set("barrier and log pull");
    let (barrier_cv, log, attempt) = barrier(c.px, c.st, c.logs[0]).await;
    stage.set("storage catches up with the proxy");
    let cl = Client::new(c.px, c.st);
    let value = loop {
        if let Ok(mut t) = cl.begin().await
            && let Ok(v) = t.get(BARRIER_KEY).await
        {
            break v;
        }
        sleep(Duration::from_millis(1)).await;
    };
    Fin {
        barrier_cv,
        log,
        storage_ok: value.as_deref() == Some(&attempt.to_be_bytes()[..]),
    }
}

pub struct History {
    pub(crate) txns: Vec<Txn>,
    /// `None` nếu heal quá hạn; khi đó `stuck` nói kẹt ở bước nào.
    pub(crate) fin: Option<Fin>,
    pub(crate) stuck: Option<String>,
    /// Số lần `expire` của resolver đã chạy (số đo; không vào digest).
    pub(crate) expires: u32,
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        self.txns.feed(h);
        match &self.fin {
            None => h.write_u64(0),
            Some(f) => {
                h.write_u64(1);
                h.write_u64(f.barrier_cv);
                feed_log(&f.log, h);
                h.write_u64(u64::from(f.storage_ok));
            }
        }
        match &self.stuck {
            None => h.write_u64(0),
            Some(m) => {
                h.write_u64(1);
                h.write_bytes(m.as_bytes());
            }
        }
    }
}

/// Chạy một seed: dựng cluster, `setup`, client + chaos + fault, heal. `bugs` là cờ đột biến của fixture.
pub(crate) async fn run_kv<S: Scenario>(ctx: Ctx, bugs: BugFlags) -> History {
    let topo = topology();
    let c = Cluster::<S>::boot(&topo, bugs);
    S::setup(&c.rec, c.px, c.st).await;
    c.start_clients();

    // M1 không crash máy (docs/fault-model.md): `Driver` dùng `Targets.machines` cho cả crash máy lẫn partition, nên
    // tắt `MachineCrash`, giữ mọi machine làm đích partition và chỉ đưa process client/storage vào đích crash.
    // `SyncError` cũng tắt: log đã bền nên `sync` lỗi làm log tự crash (đúng, `docs/disk-contract.md`), mà harness M1 chỉ
    // dựng lại client và storage. Đường crash/sync lỗi của log do workload `log-server` kiểm.
    let mut ctx = ctx;
    swarm::disable(
        &mut ctx.faults,
        &[FaultKind::MachineCrash, FaultKind::SyncError],
    );
    let end = now() + ctx.fault_window;
    // Ba cặp đầu là proxy-log (cặp combo của `chaos`), rồi proxy-resolver, rồi storage-từng log.
    let mut pairs: Vec<(MachineId, MachineId)> = topo.logs.iter().map(|l| (topo.px, *l)).collect();
    pairs.push((topo.px, topo.rs));
    pairs.extend(topo.logs.iter().map(|l| (topo.st, *l)));
    let (done_tx, done_rx) = oneshot::channel();
    let (cc, faults) = (Rc::clone(&c), ctx.faults);
    let _ = spawn(async move {
        chaos(cc, faults, &pairs, end).await;
        let _ = done_tx.send(());
    });
    let cc = Rc::clone(&c);
    ctx.fault_phase(
        Targets {
            machines: topo.machines.clone(),
            processes: c.crash_targets(),
        },
        move |ev| {
            if let FaultEvent::ProcessCrash(p) = ev {
                cc.recover(p);
            }
        },
    )
    .await;
    let _ = done_rx.await;

    let stage = Rc::new(Cell::new("not started"));
    let fin = ctx
        .heal_phase(Box::pin(heal(Rc::clone(&c), Rc::clone(&stage))))
        .await;
    let stuck = fin.is_none().then(|| {
        format!(
            "heal phase did not finish within T: stuck at step '{}', slots without a new commit {:?}",
            stage.get(),
            c.live.missing()
        )
    });
    History {
        txns: c.rec.snapshot(),
        fin,
        stuck,
        expires: c.expires.get(),
    }
}

/// Phần `check` chung: liveness của heal, log tới barrier, storage phục vụ đúng barrier; rồi `f(txns, log)` là phần riêng
/// của workload (witness cộng bất biến của nó).
pub(crate) fn check_kv(h: &History, f: impl FnOnce(&[Txn], &[Batch]) -> Verdict) -> Verdict {
    let Some(fin) = &h.fin else {
        return Verdict::LivenessViolation(
            h.stuck
                .clone()
                .unwrap_or_else(|| "heal phase did not finish within T".into()),
        );
    };
    // Log phải tới barrier: nếu không, `fin` sai và mọi kết luận sau đó vô nghĩa.
    if fin.log.last().map(|b| b.0) < Some(fin.barrier_cv) {
        return Verdict::SafetyViolation("log does not reach the barrier version".into());
    }
    if !fin.storage_ok {
        return Verdict::SafetyViolation(
            "storage, caught up with the proxy, does not serve the barrier write".into(),
        );
    }
    f(&h.txns, &fin.log)
}

/// `Workload::stats` chung: cơ cấu outcome của mọi transaction và số lần `expire` của resolver.
pub(crate) fn stats(h: &History) -> Vec<(&'static str, u64)> {
    let n = |f: &dyn Fn(&Outcome) -> bool| h.txns.iter().filter(|t| f(&t.outcome)).count() as u64;
    let aborted = |why: &str| n(&|o| matches!(o, Outcome::Aborted(w) if *w == why));
    let (conflict, too_old) = (aborted("conflict"), aborted("too_old"));
    vec![
        ("txns", h.txns.len() as u64),
        ("committed", n(&|o| matches!(o, Outcome::Committed(..)))),
        ("read_only", n(&|o| matches!(o, Outcome::ReadOnly))),
        ("unknown", n(&|o| matches!(o, Outcome::Unknown))),
        ("aborted_conflict", conflict),
        ("aborted_too_old", too_old),
        (
            "aborted_other",
            n(&|o| matches!(o, Outcome::Aborted(_))) - conflict - too_old,
        ),
        ("resolver_expires", u64::from(h.expires)),
    ]
}
