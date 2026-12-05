//! `kv-random` (plan M1 phase 03a/03b): 3 client chạy transaction ngẫu nhiên trên đường commit M1 (client -> proxy ->
//! sequencer -> log -> storage). Chưa có fault crash (chỉ swarm mạng/partition/trễ). `check` chạy witness
//! (`witness::check`) trên history và log chốt sau barrier.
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
//! # Topology
//! Sequencer, proxy, log, storage, resolver mỗi vai trò một machine, rải trên 3 AZ; mỗi client một machine. Mọi machine và
//! process là mục tiêu của driver, NHƯNG crash bị tắt (phase 03a chưa có recovery). Partition/rớt kết nối/trễ vẫn có.
//!
//! # Kết thúc (ADR-0015 V6)
//! Hết giai đoạn lỗi: giết MỌI process client (nên không còn commit nào đang bay từ client), rồi trong `heal_phase`
//! commit một transaction barrier từ ROOT (thử lại tới khi `Committed`) và kéo log tới hết version của barrier.
//! Mọi commit của client có `cv` nhỏ hơn `cv` barrier nên đã nằm trong log kéo về: log là bản chốt để checker so.
use std::rc::Rc;

use vanta_kv::client::{Client, Error, Transaction};
use vanta_kv::msg::{LogReq, LogResp};
use vanta_kv::rpc::RpcClient;
use vanta_kv::types::{Batch, KeyRange, Version};
use vanta_kv::{BugFlags, RPC_TIMEOUT, log, proxy, resolver, sequencer, storage};
use vanta_rt::sim::{self, AzId, Targets, create_az, create_machine, spawn_process_on};
use vanta_rt::{
    Addr, Duration, MachineId, Port, ProcessId, Stream, net, sleep, spawn_in, with_rng,
};
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, Workload};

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

async fn one_txn(rec: &Recorder, cl: &Client, cid: u8) {
    let (id, idx) = rec.invoke(cid);
    let mut t = match cl.begin().await {
        Ok(t) => t,
        Err(e) => return rec.finish(idx, Outcome::Aborted(why(e))),
    };
    rec.set_rv(idx, t.read_version());
    let mode = below(MODES);
    if let Err(e) = run_ops(rec, idx, id, mode, &mut t).await {
        return rec.finish(idx, Outcome::Aborted(why(e)));
    }
    if mode == 1 {
        return rec.finish(idx, Outcome::ReadOnly);
    }
    // Marker cũng là một ghi của transaction: vào history để write set của history khớp từng mutation của slice trong log.
    let mut mk = MARKER.to_vec();
    mk.push(b'0' + cid);
    let value = id.to_be_bytes().to_vec();
    t.set(&mk, &value);
    rec.op(idx, Op::Set { key: mk, value });
    let outcome = match t.commit().await {
        Ok((cv, i)) => Outcome::Committed(cv, i),
        Err(Error::Unknown) => Outcome::Unknown,
        Err(e) => Outcome::Aborted(why(e)),
    };
    rec.finish(idx, outcome);
}

async fn client_loop(rec: Rc<Recorder>, cid: u8, px: Addr, st: Addr, bugs: BugFlags) {
    let cl = Client::new(px, st).with_bugs(bugs);
    loop {
        // Nghỉ 10..30 ms: ~1000 transaction mỗi seed với 3 client trong 10 s giả lập.
        sleep(Duration::from_millis(10 + below(21))).await;
        one_txn(&rec, &cl, cid).await;
    }
}

/// Barrier (V6): commit tới khi `Committed`, rồi kéo log từ đầu tới hết version đó. Chạy trong ROOT.
async fn barrier(px: Addr, st: Addr, log_addr: Addr) -> (Version, Vec<Batch>) {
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
                    return (cv, all);
                }
            }
            Ok(other) => panic!("log trả {other:?} cho pull"),
            Err(_) => sleep(Duration::from_millis(1)).await,
        }
    }
}

pub struct History {
    txns: Vec<Txn>,
    /// `(cv của barrier, log chốt)`; `None` nếu heal quá hạn.
    fin: Option<(Version, Vec<Batch>)>,
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        self.txns.feed(h);
        match &self.fin {
            None => h.write_u64(0),
            Some((cv, log)) => {
                h.write_u64(1);
                h.write_u64(*cv);
                feed_log(log, h);
            }
        }
    }
}

fn spawn_roles(machines: &[MachineId], bugs: BugFlags) -> (Addr, Addr, Addr, Vec<ProcessId>) {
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
    spawn_in(pt, async move {
        storage::run(net::listen(P_ST).expect("listen"), (lg, P_LOG), bugs).await
    })
    .expect("alive");
    (
        (px, P_PX),
        (st, P_ST),
        (lg, P_LOG),
        vec![ps, pp, pl, pt, pr],
    )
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
    // Hiệu chỉnh từ `vsim run --workload kv-random --faults off` (heal = barrier + kéo log).
    const HEAL_BASE: Duration = Duration::from_millis(60);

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
        let (px, st, lg, mut procs) = spawn_roles(&machines, bugs);
        let rec = Rc::new(Recorder::default());
        let mut clients = Vec::new();
        for cid in 0..CLIENTS {
            let pc = spawn_process_on(machines[5 + usize::from(cid)]).expect("up");
            spawn_in(pc, client_loop(Rc::clone(&rec), cid, px, st, bugs)).expect("alive");
            clients.push(pc);
        }
        procs.extend(&clients);

        // Phase 03a: không crash (chưa có recovery). Partition, rớt kết nối, trễ vẫn do swarm bật.
        let mut ctx = ctx;
        ctx.faults.crash_machine_every = Duration::ZERO;
        ctx.faults.crash_process_every = Duration::ZERO;
        ctx.fault_phase(
            Targets {
                machines: machines.clone(),
                processes: procs,
            },
            |_| {},
        )
        .await;

        // V6: giết mọi client TRƯỚC barrier; từ đây không còn commit nào của client đang bay hay sắp gửi.
        for pc in clients {
            let _ = sim::crash_process(pc);
        }
        let fin = ctx.heal_phase(Box::pin(barrier(px, st, lg))).await;
        History {
            txns: rec.snapshot(),
            fin,
        }
    }

    fn check(h: &History) -> Verdict {
        let Some((barrier_cv, log)) = &h.fin else {
            return Verdict::LivenessViolation(
                "heal phase (barrier + pull log) did not finish within T".into(),
            );
        };
        // Log phải tới barrier: nếu không, `fin` sai và mọi kết luận sau đó vô nghĩa.
        if log.last().map(|b| b.0) < Some(*barrier_cv) {
            return Verdict::SafetyViolation("log does not reach the barrier version".into());
        }
        witness::check(&h.txns, log)
    }
}
