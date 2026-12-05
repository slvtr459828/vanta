//! `kv-random` (plan M1 phase 03a/03b/05): 3 client chạy transaction ngẫu nhiên trên đường commit M1 (client -> proxy ->
//! sequencer -> log -> storage) dưới mô hình lỗi M1 (`docs/fault-model.md`). `check` chạy witness (`witness::check`) trên
//! history và log chốt sau barrier.
//!
//! # Bản đúng và fixture đột biến
//! `KvRandom<OK>` (`kv-random`) chạy ba kiểu transaction: ghi mù, chỉ đọc, và trộn đọc-ghi trên 16 key chung (tranh chấp
//! cao): resolver phải bắt `Conflict` để lịch sử vẫn serializable theo `(cv, idx)`. Các fixture CỐ Ý fail
//! (`golden = false`, không vào CI), mỗi cái chứng minh witness có răng:
//! - `NORESOLVER` (`kv-noresolver`): proxy bỏ qua resolver (`BugFlags::no_resolver`) ⇒ lost update/write skew;
//! - `K4` (`kv-k4`): storage trả đọc khi `applied < rv` (`BugFlags::k4`);
//! - `K5` (`kv-k5`): proxy ack trước khi log nhận, append lỗi thì bỏ batch (`BugFlags::k5`);
//! - `K1` (`kv-k1`): resolver bỏ kiểm read range (`BugFlags::k1`);
//! - `K3` (`kv-k3`): client mở sai biên read range của `get_range` bị `limit` cắt, thiếu key cuối (`BugFlags::k3`).
//!
//! # Topology và lỗi
//! Sequencer, proxy, log, storage, resolver mỗi vai trò một machine, rải trên 3 AZ; mỗi client một machine. `Driver` chạy
//! với mọi machine (trừ machine 0) làm đích partition, NHƯNG `MachineCrash` bị tắt (`swarm::disable`) và chỉ process
//! client và storage là đích crash: sequencer/proxy/resolver/log không có recovery ở M1. Không sửa `Driver`.
//!
//! - **Storage crash** ⇒ restart ngay, rỗng, kéo lại từ log; đọc chờ `applied >= rv` trong lúc đó.
//! - **Client crash** ⇒ transaction đang dở là `Unknown` (invoke đã ghi trước RPC đầu); client thay thế dùng `cid` MỚI
//!   nên marker và trường `client` của history không trùng client cũ.
//! - **Partition tường minh** (`chaos`): `Driver` chọn cặp machine không theo vai trò (phần lớn vô nghĩa), nên thêm một
//!   task cắt đúng các cặp quan trọng (proxy-log, proxy-resolver, storage-log) và, khi cắt proxy-log, thường crash
//!   storage ngay giữa lúc đó (C1 của phase 06 cần tổ hợp này). Cùng núm với `Driver` (`partition_every`,
//!   `crash_process_every`) nên `--faults off`/`--disable-fault` tắt chúng theo.
//!
//! # Heal, liveness và kết thúc (ADR-0015 V6)
//! `heal_phase` (ngân sách `T`) gồm ba bước theo thứ tự, vượt ngân sách ở bất kỳ bước nào là `LivenessViolation` kèm tên
//! bước kẹt: (1) mỗi slot client commit được ít nhất một transaction MỚI (bắt đầu sau heal); (2) giết MỌI process client
//! (không còn commit nào đang bay từ client), commit transaction barrier từ ROOT và kéo log tới hết version của nó. Mọi
//! commit của client có `cv` nhỏ hơn `cv` barrier nên đã nằm trong log kéo về: log là bản chốt để checker so;
//! (3) storage đuổi kịp `committed_version` của proxy: một đọc tại GRV mới phải trả đúng giá trị barrier.
use std::cell::{Cell, RefCell};
use std::rc::Rc;

use vanta_kv::client::{Client, Error, Transaction};
use vanta_kv::msg::{LogReq, LogResp};
use vanta_kv::rpc::RpcClient;
use vanta_kv::types::{Batch, KeyRange, Version};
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
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, Workload, swarm};

use crate::history::{Op, Outcome, Recorder, Txn, feed_log};
use crate::witness::{self, BARRIER_KEY, MARKER};

const P_SEQ: Port = 9001;
const P_PX: Port = 9002;
const P_LOG: Port = 9003;
const P_ST: Port = 9004;
const P_RS: Port = 9005;
const CLIENTS: u8 = 3;
const KEYS: u64 = 16;

pub const OK: u8 = 0;
pub const NORESOLVER: u8 = 1;
pub const K4: u8 = 2;
pub const K5: u8 = 3;
pub const K1: u8 = 4;
pub const K3: u8 = 5;

/// `BUG` chọn bản đúng (`OK`) hoặc một fixture đột biến. Marker (`witness::MARKER`) và key barrier do `witness` định nghĩa.
pub struct KvRandom<const BUG: u8>;

/// Số kiểu transaction: 0 = ghi mù, 1 = chỉ đọc, 2 = trộn.
const MODES: u64 = 3;

fn below(n: u64) -> u64 {
    with_rng(Stream::App, |r| r.below(n))
}

fn key(i: u64) -> Vec<u8> {
    format!("k{i:02}").into_bytes()
}

fn rand_range() -> KeyRange {
    let (a, b) = (below(KEYS), below(KEYS + 1));
    KeyRange::new(key(a.min(b)), key(a.max(b) + u64::from(a == b)))
}

/// Lý do của lỗi trước/trong lúc đọc: transaction bị bỏ, chưa gửi commit nên chắc chắn không vào log.
fn why(e: Error) -> &'static str {
    match e {
        Error::Conflict => "conflict",
        Error::TooOld => "too_old",
        Error::FutureVersion => "future_version",
        Error::TooLarge => "too_large",
        Error::Reset => "reset",
        Error::NotSent => "not_sent",
        Error::Unknown => "unknown",
    }
}

/// Chạy phần đọc/ghi của một transaction. `Err` = bỏ giữa chừng.
async fn run_ops(
    rec: &Recorder,
    idx: usize,
    id: u64,
    mode: u64,
    t: &mut Transaction<'_>,
) -> Result<(), Error> {
    for n in 0..=below(4) {
        // mode 0 = blind write, 1 = chỉ đọc, 2 = trộn.
        let kind = match mode {
            0 => 2 + below(2),
            1 => below(2),
            _ => below(4),
        };
        match kind {
            0 => {
                let k = key(below(KEYS));
                let value = t.get(&k).await?;
                rec.op(idx, Op::Get { key: k, value });
            }
            1 => {
                let range = rand_range();
                let limit = 1 + usize::try_from(below(5)).expect("small");
                let rows = t.get_range(&range, limit).await?;
                rec.op(idx, Op::Range { range, limit, rows });
            }
            2 => {
                let (k, value) = (key(below(KEYS)), format!("{id}.{n}").into_bytes());
                t.set(&k, &value);
                rec.op(idx, Op::Set { key: k, value });
            }
            _ => {
                let r = rand_range();
                t.clear_range(r.clone());
                rec.op(idx, Op::Clear(r));
            }
        }
    }
    Ok(())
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

/// Chạy một transaction; `true` nếu nó `Committed`.
async fn one_txn(rec: &Recorder, cl: &Client, cid: u8) -> bool {
    let (id, idx) = rec.invoke(cid);
    let mut t = match cl.begin().await {
        Ok(t) => t,
        Err(e) => {
            rec.finish(idx, Outcome::Aborted(why(e)));
            return false;
        }
    };
    rec.set_rv(idx, t.read_version());
    let mode = below(MODES);
    if let Err(e) = run_ops(rec, idx, id, mode, &mut t).await {
        rec.finish(idx, Outcome::Aborted(why(e)));
        return false;
    }
    if mode == 1 {
        rec.finish(idx, Outcome::ReadOnly);
        return false;
    }
    // Marker cũng là một ghi của transaction: vào history để write set của history khớp từng mutation của slice trong log.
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

async fn client_loop(c: Rc<Cluster>, slot: usize, cid: u8) {
    let cl = Client::new(c.px, c.st).with_bugs(c.bugs);
    loop {
        // Nghỉ 10..30 ms: ~1000 transaction mỗi seed với 3 client trong 10 s giả lập.
        sleep(Duration::from_millis(10 + below(21))).await;
        let after_heal = c.live.healing.get();
        if one_txn(&c.rec, &cl, cid).await && after_heal {
            c.live.fresh.borrow_mut()[slot] = true;
        }
    }
}

/// Dựng và chạy lại các vai trò; giữ địa chỉ và process để phục hồi sau crash.
struct Cluster {
    rec: Recorder,
    live: Live,
    px: Addr,
    st: Addr,
    lg: Addr,
    bugs: BugFlags,
    /// Process storage (restart cùng `ProcessId` nên `Targets` của `Driver` vẫn đúng).
    pst: ProcessId,
    /// Process client theo slot.
    clients: Vec<ProcessId>,
}

fn spawn_storage(pst: ProcessId, lg: Addr, bugs: BugFlags) {
    spawn_in(pst, async move {
        storage::run(net::listen(P_ST).expect("listen"), lg, bugs).await
    })
    .expect("alive");
}

impl Cluster {
    /// `machines`: sequencer, proxy, log, storage, resolver, rồi một machine cho mỗi client.
    fn boot(machines: &[MachineId], bugs: BugFlags) -> Rc<Cluster> {
        let p = |m| spawn_process_on(m).expect("up");
        let (ps, pp, pl, pt, pr) = (
            p(machines[0]),
            p(machines[1]),
            p(machines[2]),
            p(machines[3]),
            p(machines[4]),
        );
        let (seq, px, lg, st, rs) = (
            machines[0],
            machines[1],
            machines[2],
            machines[3],
            machines[4],
        );
        spawn_in(ps, async {
            sequencer::run(net::listen(P_SEQ).expect("listen")).await
        })
        .expect("alive");
        spawn_in(pl, async {
            log::run(net::listen(P_LOG).expect("listen")).await
        })
        .expect("alive");
        spawn_in(pr, async move {
            resolver::run(net::listen(P_RS).expect("listen"), bugs).await
        })
        .expect("alive");
        spawn_in(pp, async move {
            proxy::run(
                net::listen(P_PX).expect("listen"),
                (seq, P_SEQ),
                (rs, P_RS),
                (lg, P_LOG),
                bugs,
            )
            .await
        })
        .expect("alive");
        spawn_storage(pt, (lg, P_LOG), bugs);
        let c = Rc::new(Cluster {
            rec: Recorder::default(),
            live: Live {
                next_cid: Cell::new(CLIENTS),
                healing: Cell::new(false),
                fresh: RefCell::new([false; CLIENTS as usize]),
            },
            px: (px, P_PX),
            st: (st, P_ST),
            lg: (lg, P_LOG),
            bugs,
            pst: pt,
            clients: machines[5..5 + usize::from(CLIENTS)]
                .iter()
                .map(|m| p(*m))
                .collect(),
        });
        for (slot, pc) in c.clients.iter().enumerate() {
            let cid = u8::try_from(slot).expect("few clients");
            spawn_in(*pc, client_loop(Rc::clone(&c), slot, cid)).expect("alive");
        }
        c
    }

    /// Đích crash của `Driver`: client và storage.
    fn crash_targets(&self) -> Vec<ProcessId> {
        let mut v = self.clients.clone();
        v.push(self.pst);
        v
    }

    /// Process `pid` vừa bị crash: dựng lại ngay. Storage về rỗng (kéo lại từ log); client thay thế dùng `cid` mới.
    fn recover(self: &Rc<Self>, pid: ProcessId) {
        let _ = restart(pid);
        if pid == self.pst {
            spawn_storage(pid, self.lg, self.bugs);
        } else if let Some(slot) = self.clients.iter().position(|c| *c == pid) {
            let cid = self.live.next_cid.get();
            self.live
                .next_cid
                .set(cid.checked_add(1).expect("quá 255 client trong một seed"));
            spawn_in(pid, client_loop(Rc::clone(self), slot, cid)).expect("alive");
        }
    }

    /// Crash storage rồi dựng lại ngay (lịch tường minh của `chaos`).
    fn crash_storage(self: &Rc<Self>) {
        if process_alive(self.pst) && sim::crash_process(self.pst).is_ok() {
            self.recover(self.pst);
        }
    }
}

/// Partition tường minh giữa các vai trò quan trọng, cộng crash storage giữa lúc cắt proxy-log. Cùng cadence và độ dài
/// với `Driver` (`partition_every`, `partition_len_*`, `partition_asym_ppm`); crash chỉ khi `crash_process_every > 0`.
/// Chạy tới `end`, mọi partition của nó đã heal khi trả về.
async fn chaos(c: Rc<Cluster>, f: FaultConfig, pairs: [(MachineId, MachineId); 3], end: Instant) {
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
        // Có crash thì một nửa số lần cắt là cặp 0 (proxy-log), đi kèm crash storage; còn lại chọn đều.
        let combo = f.crash_process_every.as_nanos() > 0 && below(2) == 0;
        let i = if combo {
            0
        } else {
            usize::try_from(below(3)).expect("small")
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

/// Barrier (V6): commit tới khi `Committed`, rồi kéo log từ đầu tới hết version đó. Chạy trong ROOT. Trả `(cv, log,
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
            from,
            max_bytes: 1 << 20,
        };
        match rpc.call(&req, RPC_TIMEOUT).await {
            Ok(LogResp::Batches {
                last_version,
                batches,
            }) => {
                if let Some(b) = batches.last() {
                    from = b.0;
                }
                let empty = batches.is_empty();
                all.extend(batches);
                if empty && last_version >= cv {
                    return (cv, all, attempt);
                }
            }
            Ok(other) => panic!("log trả {other:?} cho pull"),
            Err(_) => sleep(Duration::from_millis(1)).await,
        }
    }
}

/// Kết quả giai đoạn heal.
struct Fin {
    /// `cv` của barrier.
    barrier_cv: Version,
    /// Log chốt.
    log: Vec<Batch>,
    /// Storage (đã kéo kịp `committed_version` của proxy) trả đúng giá trị barrier.
    storage_ok: bool,
}

/// Giai đoạn heal (ba bước, xem đầu file). `stage` ghi bước đang chạy để báo kẹt ở đâu khi quá ngân sách.
async fn heal(c: Rc<Cluster>, stage: Rc<Cell<&'static str>>) -> Fin {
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
    let (barrier_cv, log, attempt) = barrier(c.px, c.st, c.lg).await;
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
    txns: Vec<Txn>,
    /// `None` nếu heal quá hạn; khi đó `stuck` nói kẹt ở bước nào.
    fin: Option<Fin>,
    stuck: Option<String>,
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

impl<const BUG: u8> Workload for KvRandom<BUG> {
    type History = History;
    const NAME: &'static str = match BUG {
        OK => "kv-random",
        NORESOLVER => "kv-noresolver",
        K4 => "kv-k4",
        K5 => "kv-k5",
        K1 => "kv-k1",
        K3 => "kv-k3",
        _ => "kv-?",
    };
    const FAULT_WINDOW: Duration = Duration::from_secs(10);
    // Hiệu chỉnh từ `vsim run --workload kv-random --faults off` (heal = mỗi client commit một transaction mới + barrier +
    // kéo log + storage đuổi kịp).
    const HEAL_BASE: Duration = Duration::from_millis(240);

    async fn run(ctx: Ctx) -> History {
        let azs = [
            AzId(0),
            create_az().expect("root"),
            create_az().expect("root"),
        ];
        let mut machines: Vec<MachineId> = Vec::new();
        for i in 0..5 + usize::from(CLIENTS) {
            machines.push(create_machine(azs[i % 3]).expect("root alive"));
        }
        let bugs = BugFlags {
            k4: BUG == K4,
            k5: BUG == K5,
            k1: BUG == K1,
            k3: BUG == K3,
            no_resolver: BUG == NORESOLVER,
        };
        let c = Cluster::boot(&machines, bugs);

        // M1 không crash máy (docs/fault-model.md): `Driver` dùng `Targets.machines` cho cả crash máy lẫn partition, nên
        // tắt `MachineCrash`, giữ mọi machine làm đích partition và chỉ đưa process client/storage vào đích crash.
        let mut ctx = ctx;
        swarm::disable(&mut ctx.faults, &[FaultKind::MachineCrash]);
        let end = now() + ctx.fault_window;
        let [_, px, lg, st, rs] = [
            machines[0],
            machines[1],
            machines[2],
            machines[3],
            machines[4],
        ];
        let (done_tx, done_rx) = oneshot::channel();
        let (cc, faults) = (Rc::clone(&c), ctx.faults);
        let _ = spawn(async move {
            chaos(cc, faults, [(px, lg), (px, rs), (st, lg)], end).await;
            let _ = done_tx.send(());
        });
        let cc = Rc::clone(&c);
        ctx.fault_phase(
            Targets {
                machines: machines.clone(),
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
        }
    }

    fn check(h: &History) -> Verdict {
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
        witness::check(&h.txns, &fin.log)
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;

    use vanta_kv::types::Mutation;
    use vanta_rt::{Config, Runtime, SIM_BACKEND};

    use super::*;

    /// Chạy `f` trong ROOT của một `Runtime` seed `seed` (chỉ có nghĩa ở build `--cfg vanta_sim`).
    fn run<T: 'static>(seed: u64, f: impl Future<Output = T> + 'static) -> T {
        Runtime::new(seed, Config::default())
            .run(f)
            .expect("no liveness violation")
            .value
    }

    fn cluster() -> Rc<Cluster> {
        let machines: Vec<MachineId> = (0..5 + usize::from(CLIENTS))
            .map(|_| create_machine(AzId(0)).expect("root alive"))
            .collect();
        Cluster::boot(&machines, BugFlags::default())
    }

    /// `(client, id)` của mọi marker trong log.
    fn markers(log: &[Batch]) -> Vec<(u8, u64)> {
        log.iter()
            .flat_map(|b| b.1.iter().flatten())
            .filter_map(|m| match m {
                Mutation::Set(k, v) => k.strip_prefix(MARKER).map(|c| {
                    (
                        c[0].wrapping_sub(b'0'),
                        u64::from_be_bytes(v[..8].try_into().expect("8 byte")),
                    )
                }),
                Mutation::ClearRange(_) => None,
            })
            .collect()
    }

    /// Ca "transaction `Unknown` có batch đang retry lúc heal": partition proxy-log dài hơn nhiều `RPC_TIMEOUT` (client
    /// ghi `Unknown`, proxy kẹt retry `append`), crash storage giữa lúc cắt (storage về rỗng), rồi heal. Các batch retry
    /// vào log SAU heal nên witness phải xếp đúng các `Unknown` đó là đã commit; storage kéo lại từ log phục vụ đúng barrier.
    #[test]
    fn unknown_whose_batch_retries_across_heal_is_resolved_by_the_witness() {
        if !SIM_BACKEND {
            return;
        }
        let mut in_log = 0;
        for seed in 0..8 {
            let (txns, fin) = run(seed, async move {
                let c = cluster();
                let (pxm, logm) = (c.px.0, c.lg.0);
                sleep(Duration::from_millis(100)).await;
                sim::partition(Domain::Machine(pxm), Domain::Machine(logm), Cut::Both)
                    .expect("root");
                sleep(Duration::from_millis(150)).await;
                c.crash_storage();
                sleep(Duration::from_millis(350)).await;
                sim::heal(Domain::Machine(pxm), Domain::Machine(logm)).expect("root");
                let fin = heal(Rc::clone(&c), Rc::new(Cell::new(""))).await;
                (c.rec.snapshot(), fin)
            });
            assert!(fin.storage_ok, "seed {seed}: storage restart lost data");
            assert_eq!(
                witness::check(&txns, &fin.log),
                Verdict::Pass,
                "seed {seed}"
            );
            let logged = markers(&fin.log);
            in_log += txns
                .iter()
                .filter(|t| t.outcome == Outcome::Unknown && logged.contains(&(t.client, t.id)))
                .count();
        }
        assert!(in_log > 0, "không seed nào có Unknown đã vào log sau heal");
    }

    /// Client crash: transaction dở vẫn nằm trong history (`Unknown`, không response), client thay thế dùng `cid` mới nên
    /// không trộn thứ tự chương trình với client cũ, và witness vẫn qua.
    #[test]
    fn replacement_client_has_a_fresh_cid_and_the_dead_ones_txn_stays_in_history() {
        if !SIM_BACKEND {
            return;
        }
        let mut dead_mid_txn = 0;
        for seed in 0..12 {
            let (txns, crashed_at, fin) = run(seed, async move {
                let c = cluster();
                sleep(Duration::from_millis(137)).await;
                let crashed_at = now().as_nanos();
                for pc in c.clients.clone() {
                    sim::crash_process(pc).expect("root");
                    c.recover(pc);
                }
                sleep(Duration::from_millis(200)).await;
                let fin = heal(Rc::clone(&c), Rc::new(Cell::new(""))).await;
                (c.rec.snapshot(), crashed_at, fin)
            });
            assert_eq!(
                witness::check(&txns, &fin.log),
                Verdict::Pass,
                "seed {seed}"
            );
            assert!(
                txns.iter()
                    .filter(|t| t.client < CLIENTS)
                    .all(|t| t.invoke < crashed_at),
                "seed {seed}: client cũ còn chạy sau crash"
            );
            assert!(
                txns.iter()
                    .any(|t| (CLIENTS..2 * CLIENTS).contains(&t.client)),
                "seed {seed}: không có client thay thế nào chạy"
            );
            dead_mid_txn += txns
                .iter()
                .filter(|t| t.client < CLIENTS && t.response.is_none())
                .count();
        }
        assert!(
            dead_mid_txn > 0,
            "không seed nào giết client giữa transaction"
        );
    }

    #[test]
    fn heal_timeout_is_a_liveness_violation_naming_the_stuck_step() {
        let h = History {
            txns: Vec::new(),
            fin: None,
            stuck: Some("heal phase did not finish within T: stuck at step 'barrier'".into()),
        };
        let v = KvRandom::<OK>::check(&h);
        assert_eq!(v.kind(), "liveness");
        assert!(v.message().contains("stuck at step 'barrier'"), "{v:?}");
    }
}
