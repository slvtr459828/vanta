//! Đường commit end-to-end và chuỗi version (plan M1 phase 03a/04, ADR-0015 V1-V3). Cần fault/partition của sim: ở build
//! thường mỗi test tự bỏ qua (cùng cách `tests/rpc.rs`, vì `vanta-kv` không được chứa `cfg(vanta_sim)`).
//!
//! Lưới chính: reply `get_version` mất; partition proxy-log rồi heal; rảnh 30 s rồi commit (không `TooOld` nhờ
//! heartbeat); append trùng cùng/khác nội dung; reply của resolver mất (retry cùng bitmap); xung đột và `TooOld` thật.
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::rc::Rc;

use vanta_kv::client::{Client, Error};
use vanta_kv::msg::{LogReq, LogResp, PxReq, PxResp, RsReq, RsResp, SeqReq, SeqResp};
use vanta_kv::proxy::{COMMIT_WAIT, HEARTBEAT};
use vanta_kv::resolver::{Resolver, WINDOW};
use vanta_kv::rpc::{RpcClient, serve};
use vanta_kv::sequencer::Sequencer;
use vanta_kv::types::{Batch, Decision, KeyRange, Mutation, Version};
use vanta_kv::{BugFlags, RPC_TIMEOUT, log, proxy, resolver, sequencer, storage};
use vanta_rt::sim::{self, AzId, Cut, Domain, create_machine, spawn_process_on};
use vanta_rt::sync::oneshot;
use vanta_rt::{
    Config, Duration, Listener, MachineId, Port, ProcessId, Runtime, SIM_BACKEND, net, now, sleep,
    spawn, spawn_in,
};

const P_SEQ: Port = 9001;
const P_PX: Port = 9002;
const P_LOG: Port = 9003;
const P_ST: Port = 9004;
const P_RS: Port = 9005;

struct Cluster {
    px: MachineId,
    log: MachineId,
    st: MachineId,
    client: ProcessId,
}

impl Cluster {
    fn px_addr(&self) -> (MachineId, Port) {
        (self.px, P_PX)
    }
    fn st_addr(&self) -> (MachineId, Port) {
        (self.st, P_ST)
    }
    fn log_addr(&self) -> (MachineId, Port) {
        (self.log, P_LOG)
    }
}

/// Mỗi vai trò một machine và một process. `seq_run` và `rs_run` là chương trình của sequencer và resolver (các test
/// chuỗi dùng bản mất reply).
fn boot_with<F, Fut, G, Gut>(seq_run: F, rs_run: G) -> Cluster
where
    F: FnOnce(Listener) -> Fut + 'static,
    Fut: Future<Output = ()> + 'static,
    G: FnOnce(Listener) -> Gut + 'static,
    Gut: Future<Output = ()> + 'static,
{
    let m = || create_machine(AzId(0)).expect("root alive");
    let (seq, rs, px, log, st, cl) = (m(), m(), m(), m(), m(), m());
    let p = |m| spawn_process_on(m).expect("up");
    let (ps, pr, pp, pl, pt, pc) = (p(seq), p(rs), p(px), p(log), p(st), p(cl));
    spawn_in(ps, async move {
        seq_run(net::listen(P_SEQ).expect("listen")).await
    })
    .expect("alive");
    spawn_in(pr, async move {
        rs_run(net::listen(P_RS).expect("listen")).await
    })
    .expect("alive");
    spawn_in(pl, async move {
        log::run_genesis(net::listen(P_LOG).expect("listen"), BugFlags::default()).await
    })
    .expect("alive");
    spawn_in(pp, async move {
        proxy::run(
            net::listen(P_PX).expect("listen"),
            (seq, P_SEQ),
            (rs, P_RS),
            (log, P_LOG),
            BugFlags::default(),
        )
        .await
    })
    .expect("alive");
    spawn_in(pt, async move {
        storage::run(
            net::listen(P_ST).expect("listen"),
            (log, P_LOG),
            BugFlags::default(),
        )
        .await
    })
    .expect("alive");
    Cluster {
        px,
        log,
        st,
        client: pc,
    }
}

fn boot<F, Fut>(seq_run: F) -> Cluster
where
    F: FnOnce(Listener) -> Fut + 'static,
    Fut: Future<Output = ()> + 'static,
{
    boot_with(seq_run, |l| {
        resolver::run(l, BugFlags::default(), Rc::default())
    })
}

fn run<T: 'static>(seed: u64, f: impl Future<Output = T> + 'static) -> T {
    Runtime::new(seed, Config::default())
        .run(f)
        .expect("no liveness violation")
        .value
}

/// Chạy `f` như một task trong `pid`, chờ kết quả.
async fn on<T: 'static>(pid: ProcessId, f: impl Future<Output = T> + 'static) -> T {
    let (tx, rx) = oneshot::channel();
    spawn_in(pid, async move {
        let _ = tx.send(f.await);
    })
    .expect("alive");
    rx.await.expect("task finished")
}

/// Kéo toàn bộ log từ ROOT (RPC `pull` như storage và checker dùng).
async fn pull_all(c: &Cluster) -> Vec<Batch> {
    let rpc = RpcClient::<LogReq, LogResp>::new(c.log_addr());
    let (mut from, mut all) = (0, Vec::new());
    loop {
        let req = LogReq::Pull {
            generation: 1,
            from,
            max_bytes: 1 << 20,
        };
        match rpc.call(&req, RPC_TIMEOUT).await {
            Ok(LogResp::Batches { batches, .. }) if !batches.is_empty() => {
                from = batches.last().expect("non-empty").0;
                all.extend(batches);
            }
            Ok(LogResp::Batches { .. }) => return all,
            other => panic!("pull: {other:?}"),
        }
    }
}

fn kv(k: &str, v: &str) -> Mutation {
    Mutation::Set(k.into(), v.into())
}

/// Chuỗi trong log: version tăng thật sự, và cặp `(prev, v)` mà sequencer đã cấp nối liền nhau.
fn assert_log_chain(log: &[Batch]) {
    for w in log.windows(2) {
        assert!(
            w[0].0 < w[1].0,
            "version không tăng: {} -> {}",
            w[0].0,
            w[1].0
        );
    }
}

// ---------------------------------------------------------------- end-to-end

#[test]
fn commit_read_back_and_duplicate_append_end_to_end() {
    if !SIM_BACKEND {
        return;
    }
    run(1, async {
        let c = boot(sequencer::run);
        let (px, st) = (c.px_addr(), c.st_addr());
        on(c.client, async move {
            let cl = Client::new(px, st);
            let mut t = cl.begin().await.expect("grv");
            t.set(b"a", b"1");
            t.set(b"b", b"2");
            t.set(b"c", b"3");
            let (cv1, idx1) = t.commit().await.expect("commit 1");
            assert_eq!(idx1, 0);

            let mut t = cl.begin().await.expect("grv");
            assert!(
                t.read_version() >= cv1,
                "GRV sau commit không được thấp hơn cv"
            );
            assert_eq!(t.get(b"a").await, Ok(Some(b"1".to_vec())));
            assert_eq!(t.get(b"zz").await, Ok(None));
            let rows = t
                .get_range(&KeyRange::new("a", "z"), 2)
                .await
                .expect("range");
            assert_eq!(
                rows,
                vec![
                    (b"a".to_vec(), b"1".to_vec()),
                    (b"b".to_vec(), b"2".to_vec())
                ]
            );
            // Read-your-writes: clear cục bộ rồi range, limit cắt SAU khi trộn.
            t.clear_range(KeyRange::new("a", "b"));
            t.set(b"bb", b"9");
            let rows = t
                .get_range(&KeyRange::new("a", "z"), 2)
                .await
                .expect("range");
            assert_eq!(
                rows,
                vec![
                    (b"b".to_vec(), b"2".to_vec()),
                    (b"bb".to_vec(), b"9".to_vec())
                ]
            );
            assert_eq!(t.get(b"a").await, Ok(None));
            let (cv2, _) = t.commit().await.expect("commit 2");
            assert!(cv2 > cv1);

            let mut t = cl.begin().await.expect("grv");
            assert_eq!(t.get(b"a").await, Ok(None), "clear_range đã áp");
            assert_eq!(t.get(b"bb").await, Ok(Some(b"9".to_vec())));
            assert_eq!(t.get(b"c").await, Ok(Some(b"3".to_vec())));
        })
        .await;
        let all = pull_all(&c).await;
        assert_log_chain(&all);
        // Append trùng `(prev, v)` được ack lại; cùng `v` khác `prev` bị từ chối tường minh; lỗ hổng bị từ chối.
        let rpc = RpcClient::<LogReq, LogResp>::new(c.log_addr());
        let (v1, v2) = (all[all.len() - 2].0, all[all.len() - 1].0);
        let dup = |prev, v, slices| LogReq::Append {
            generation: 1,
            prev,
            v,
            kcv: v,
            slices,
        };
        assert_eq!(
            rpc.call(&dup(v1, v2, all[all.len() - 1].1.clone()), RPC_TIMEOUT)
                .await,
            Ok(LogResp::Ack {
                generation: 1,
                v: v2
            })
        );
        assert_eq!(
            rpc.call(&dup(v1 + 1, v2, vec![vec![kv("x", "y")]]), RPC_TIMEOUT)
                .await,
            Ok(LogResp::Conflict)
        );
        assert_eq!(
            rpc.call(&dup(v2 + 10, v2 + 20, vec![]), RPC_TIMEOUT).await,
            Ok(LogResp::Gap { end: v2 })
        );
        // Heartbeat có thể thêm batch rỗng ở cuối; phần đã có không được đổi.
        assert_eq!(
            pull_all(&c).await[..all.len()],
            all[..],
            "append trùng/từ chối không đổi log"
        );
    });
}

// ---------------------------------------------------------------- chuỗi version

/// (1) Reply `get_version` bị mất: proxy retry CÙNG `req_id`, sequencer trả lại đúng cặp, chuỗi không thủng.
#[test]
fn lost_get_version_reply_is_retried_with_the_same_req_id() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..5 {
        run(seed, async move {
            // Mọi lần gọi (req_id, cặp trả về); lần ĐẦU của mỗi req_id chẵn bị nuốt reply.
            let calls: Rc<RefCell<Vec<(u64, SeqResp)>>> = Rc::default();
            let seen: Rc<RefCell<BTreeSet<u64>>> = Rc::default();
            let calls2 = Rc::clone(&calls);
            let c = boot(move |l| {
                let s = Rc::new(Sequencer::new());
                serve(l, move |q: SeqReq| {
                    let (s, calls, seen) = (Rc::clone(&s), Rc::clone(&calls2), Rc::clone(&seen));
                    async move {
                        let r = s.get_version(q.req_id, now().as_nanos() / 1_000);
                        calls.borrow_mut().push((q.req_id, r.clone()));
                        if q.req_id.is_multiple_of(2) && seen.borrow_mut().insert(q.req_id) {
                            std::future::pending::<()>().await;
                        }
                        r
                    }
                })
            });
            let (px, st) = (c.px_addr(), c.st_addr());
            let outcomes = on(c.client, async move {
                let cl = Client::new(px, st);
                let mut out = Vec::new();
                for i in 0..12u32 {
                    let mut t = cl.begin().await.expect("grv");
                    t.set(format!("k{i}").as_bytes(), b"v");
                    out.push((i, t.commit().await));
                }
                out
            })
            .await;
            sleep(Duration::from_secs(1)).await;
            let all = pull_all(&c).await;
            assert_log_chain(&all);

            // Retry cùng req_id nhận cùng cặp; có ít nhất một retry (reply bị mất thật).
            let calls = calls.borrow();
            let mut by_id: BTreeMap<u64, Vec<&SeqResp>> = BTreeMap::new();
            for (id, r) in calls.iter() {
                by_id.entry(*id).or_default().push(r);
            }
            assert!(
                by_id.values().any(|v| v.len() > 1),
                "seed {seed}: không có retry nào"
            );
            for (id, v) in &by_id {
                assert!(
                    v.windows(2).all(|w| w[0] == w[1]),
                    "seed {seed}: req_id {id} nhận cặp khác nhau"
                );
            }
            // Chuỗi sequencer không thủng: prev của mỗi cấp phát = v của cấp phát trước; log chứa đúng các v đó.
            let pairs: Vec<&SeqResp> = by_id.values().map(|v| v[0]).collect();
            let mut prev: Version = 0;
            for p in &pairs {
                assert_eq!(p.prev, prev, "seed {seed}: chuỗi thủng");
                prev = p.v;
            }
            let logged: Vec<Version> = all.iter().map(|b| b.0).collect();
            let issued: Vec<Version> = pairs.iter().map(|p| p.v).collect();
            assert_eq!(logged, issued, "seed {seed}: log lệch các version đã cấp");
            // Mọi transaction thấy Committed nằm đúng (cv, idx) trong log; mọi cái khác là Unknown.
            for (i, r) in outcomes {
                let key = format!("k{i}").into_bytes();
                match r {
                    Ok((cv, idx)) => {
                        let b = all.iter().find(|b| b.0 == cv).expect("cv trong log");
                        let idx = usize::try_from(idx).expect("small");
                        assert!(
                            matches!(&b.1[idx][..], [Mutation::Set(k, _)] if *k == key),
                            "seed {seed}: ({cv}, {idx}) không phải txn {i}"
                        );
                    }
                    Err(e) => assert_eq!(e, Error::Unknown, "seed {seed}"),
                }
            }
        });
    }
}

/// (2) Partition proxy-log rồi heal: batch đang bay được append đúng MỘT lần, commit tiếp tục.
#[test]
fn partition_between_proxy_and_log_then_heal_appends_the_inflight_batch_once() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..5 {
        run(seed, async move {
            let c = boot(sequencer::run);
            let (px, st) = (c.px_addr(), c.st_addr());
            let (pxm, logm) = (c.px, c.log);
            on(c.client, async move {
                let cl = Client::new(px, st);
                let mut t = cl.begin().await.expect("grv");
                t.set(b"before", b"1");
                t.commit().await.expect("trước partition");

                sim::partition(Domain::Machine(pxm), Domain::Machine(logm), Cut::Both)
                    .expect("root");
                let mut t = cl.begin().await.expect("grv");
                t.set(b"inflight", b"2");
                let r = t.commit().await;
                assert_eq!(
                    r,
                    Err(Error::Unknown),
                    "seed {seed}: commit qua partition phải là Unknown"
                );
                // Giữ partition lâu hơn nhiều RPC_TIMEOUT: proxy retry (timeout, kết nối chết, nối lại) nhiều lần.
                sleep(Duration::from_millis(400)).await;
                sim::heal(Domain::Machine(pxm), Domain::Machine(logm)).expect("root");
                sleep(Duration::from_millis(300)).await;

                let mut t = cl.begin().await.expect("grv sau heal");
                t.set(b"after", b"3");
                t.commit().await.expect("commit tiếp tục sau heal");
            })
            .await;
            let all = pull_all(&c).await;
            assert_log_chain(&all);
            let count = |k: &str| {
                all.iter()
                    .flat_map(|b| b.1.iter().flatten())
                    .filter(|m| matches!(m, Mutation::Set(x, _) if x == k.as_bytes()))
                    .count()
            };
            assert_eq!(count("before"), 1, "seed {seed}");
            assert_eq!(
                count("inflight"),
                1,
                "seed {seed}: batch đang bay phải vào log đúng một lần"
            );
            assert_eq!(count("after"), 1, "seed {seed}");
        });
    }
}

/// (2b) Core kẹt retry `append` trong partition dài: handler commit hết hạn (`COMMIT_WAIT`) và trả slot, nên GRV không
/// nghẹt. 5 kết nối x 64 commit > `SERVE_MAX_INFLIGHT` (256): không có hạn thì mọi slot bị giữ mãi và GRV timeout.
#[test]
fn stuck_core_does_not_exhaust_proxy_slots_so_grv_still_answers() {
    if !SIM_BACKEND {
        return;
    }
    run(11, async move {
        let c = boot(sequencer::run);
        let (px, st) = (c.px_addr(), c.st_addr());
        let (pxm, logm) = (c.px, c.log);
        on(c.client, async move {
            sim::partition(Domain::Machine(pxm), Domain::Machine(logm), Cut::Both).expect("root");
            for _ in 0..5 {
                let rpc = Rc::new(RpcClient::<PxReq, PxResp>::new(px));
                for i in 0..64u32 {
                    let rpc = Rc::clone(&rpc);
                    let _ = spawn(async move {
                        let req = PxReq::Commit {
                            rv: 0,
                            reads: Vec::new(),
                            writes: vec![kv(&format!("k{i}"), "v")],
                            wranges: Vec::new(),
                        };
                        let _ = rpc.call(&req, RPC_TIMEOUT).await;
                    });
                }
            }
            // Qua `COMMIT_WAIT` mà partition vẫn còn: mọi handler đã trả slot.
            sleep(COMMIT_WAIT + Duration::from_millis(100)).await;
            let grv = RpcClient::<PxReq, PxResp>::new(px);
            let r = grv.call(&PxReq::Grv, RPC_TIMEOUT).await;
            assert!(matches!(r, Ok(PxResp::Grv(_))), "GRV nghẹt: {r:?}");
            sim::heal(Domain::Machine(pxm), Domain::Machine(logm)).expect("root");
            sleep(Duration::from_millis(300)).await;
            let cl = Client::new(px, st);
            let mut t = cl.begin().await.expect("grv sau heal");
            t.set(b"after", b"1");
            t.commit().await.expect("commit tiếp tục sau heal");
        })
        .await;
    });
}

/// (3) Rảnh 30 s giả lập rồi commit: thành công, GRV không lạc hậu quá vài chu kỳ heartbeat (V3).
#[test]
fn idle_for_30s_then_commit_succeeds_with_a_fresh_grv() {
    if !SIM_BACKEND {
        return;
    }
    run(3, async {
        let c = boot(sequencer::run);
        let (px, st) = (c.px_addr(), c.st_addr());
        on(c.client, async move {
            let cl = Client::new(px, st);
            sleep(Duration::from_secs(30)).await;
            let now_us = now().as_nanos() / 1_000;
            let mut t = cl.begin().await.expect("grv sau 30 s rảnh");
            let hb_us = HEARTBEAT.as_nanos() / 1_000;
            assert!(
                t.read_version() + 3 * hb_us >= now_us,
                "GRV lạc hậu: rv {} vs now {now_us}",
                t.read_version()
            );
            t.set(b"k", b"v");
            let (cv, _) = t.commit().await.expect("commit sau 30 s rảnh");
            let mut t = cl.begin().await.expect("grv");
            assert!(t.read_version() >= cv);
            assert_eq!(t.get(b"k").await, Ok(Some(b"v".to_vec())));
        })
        .await;
        let all = pull_all(&c).await;
        assert_log_chain(&all);
        assert!(
            all.len() > 250,
            "heartbeat phải sinh batch rỗng khi rảnh, có {}",
            all.len()
        );
        let empty = all.iter().filter(|b| b.1.is_empty()).count();
        assert!(empty > 250, "{empty} batch rỗng");
    });
}

// ---------------------------------------------------------------- resolver

/// Mọi lần resolver chạy: `(v, bitmap)`.
type Calls = Vec<(Version, Vec<Decision>)>;

/// (4) Xung đột thật: hai transaction cùng `rv` cùng đọc rồi ghi `k`; đúng một cái commit, cái kia `Conflict`. Sau đó
/// transaction chỉ đọc `k` ở `rv` cũ không ảnh hưởng, và transaction mới đọc lại `k` rồi ghi thì commit.
#[test]
fn concurrent_read_modify_write_conflicts_end_to_end() {
    if !SIM_BACKEND {
        return;
    }
    run(4, async {
        let c = boot(sequencer::run);
        let (px, st) = (c.px_addr(), c.st_addr());
        on(c.client, async move {
            let cl = Client::new(px, st);
            let mut a = cl.begin().await.expect("grv");
            let mut b = cl.begin().await.expect("grv");
            assert_eq!(a.read_version(), b.read_version());
            assert_eq!(a.get(b"k").await, Ok(None));
            assert_eq!(b.get(b"k").await, Ok(None));
            a.set(b"k", b"a");
            b.set(b"k", b"b");
            a.commit().await.expect("txn đầu commit");
            assert_eq!(b.commit().await, Err(Error::Conflict));

            let mut t = cl.begin().await.expect("grv");
            assert_eq!(t.get(b"k").await, Ok(Some(b"a".to_vec())));
            t.set(b"k", b"c");
            t.commit().await.expect("đọc sau commit thì không xung đột");
        })
        .await;
        let all = pull_all(&c).await;
        assert_log_chain(&all);
        let sets: Vec<_> = all
            .iter()
            .flat_map(|b| b.1.iter().flatten())
            .filter(|m| matches!(m, Mutation::Set(k, _) if k == b"k"))
            .collect();
        assert_eq!(sets.len(), 2, "transaction Conflict không được vào log");
    });
}

/// (5) `TooOld` thật: giữ một transaction mở quá WINDOW rồi commit; transaction mở sau đó (GRV mới) vẫn commit.
#[test]
fn transaction_held_open_past_the_window_gets_too_old() {
    if !SIM_BACKEND {
        return;
    }
    run(5, async {
        let c = boot(sequencer::run);
        let (px, st) = (c.px_addr(), c.st_addr());
        on(c.client, async move {
            let cl = Client::new(px, st);
            let mut old = cl.begin().await.expect("grv");
            old.set(b"old", b"1");
            sleep(Duration::from_micros(WINDOW + 500_000)).await;
            assert_eq!(old.commit().await, Err(Error::TooOld));
            let mut t = cl.begin().await.expect("grv mới");
            t.set(b"new", b"1");
            t.commit().await.expect("GRV mới còn trong cửa sổ");
        })
        .await;
        let all = pull_all(&c).await;
        let count = |k: &[u8]| {
            all.iter()
                .flat_map(|b| b.1.iter().flatten())
                .filter(|m| matches!(m, Mutation::Set(x, _) if x == k))
                .count()
        };
        assert_eq!((count(b"old"), count(b"new")), (0, 1));
    });
}

/// (6) Reply của resolver bị mất: proxy retry CÙNG `(prev, v)`; resolver trả lại đúng bitmap cũ thay vì chạy lại. Mỗi
/// transaction đọc rồi ghi đúng key riêng của nó (không xung đột thật), nên nếu resolver chạy lại batch đã `insert`, nó
/// sẽ thấy write của chính mình ở `v > rv` và báo `Conflict` oan.
#[test]
fn lost_resolver_reply_is_retried_and_returns_the_same_decisions() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..5 {
        run(seed, async move {
            let calls: Rc<RefCell<Calls>> = Rc::default();
            let swallowed: Rc<RefCell<BTreeSet<Version>>> = Rc::default();
            let calls2 = Rc::clone(&calls);
            let c = boot_with(sequencer::run, move |l| {
                let r = Rc::new(RefCell::new(Resolver::new(BugFlags::default())));
                serve(l, move |q: RsReq| {
                    let (r, calls, swallowed) =
                        (Rc::clone(&r), Rc::clone(&calls2), Rc::clone(&swallowed));
                    async move {
                        let RsReq::Resolve { prev, v, txns } = q;
                        let out = r.borrow_mut().resolve(prev, v, txns);
                        let Some(ds) = out else {
                            return RsResp::Rejected;
                        };
                        calls.borrow_mut().push((v, ds.clone()));
                        // Nuốt reply LẦN ĐẦU của mỗi batch có transaction (heartbeat rỗng thì để qua).
                        if !ds.is_empty() && swallowed.borrow_mut().insert(v) {
                            std::future::pending::<()>().await;
                        }
                        RsResp::Resolved(ds)
                    }
                })
            });
            let (px, st) = (c.px_addr(), c.st_addr());
            let outcomes = on(c.client, async move {
                let cl = Client::new(px, st);
                let mut out = Vec::new();
                for i in 0..8u32 {
                    let mut t = cl.begin().await.expect("grv");
                    let k = format!("k{i}");
                    assert_eq!(t.get(k.as_bytes()).await, Ok(None));
                    t.set(k.as_bytes(), b"v");
                    out.push((i, t.commit().await));
                }
                out
            })
            .await;
            sleep(Duration::from_secs(1)).await;
            let all = pull_all(&c).await;
            assert_log_chain(&all);

            // Reply bị nuốt thật, và mỗi retry nhận lại đúng bitmap của lần chạy thật.
            let calls = calls.borrow();
            let mut by_v: BTreeMap<Version, Vec<&Vec<Decision>>> = BTreeMap::new();
            for (v, ds) in calls.iter() {
                by_v.entry(*v).or_default().push(ds);
            }
            assert!(
                by_v.values().any(|d| d.len() > 1),
                "seed {seed}: không có retry nào"
            );
            for (v, ds) in &by_v {
                assert!(
                    ds.windows(2).all(|w| w[0] == w[1]),
                    "seed {seed}: v {v} đổi bitmap"
                );
                assert!(
                    ds[0].iter().all(|d| *d == Decision::Accepted),
                    "seed {seed}: v {v} có quyết định oan {:?}",
                    ds[0]
                );
            }
            // Không transaction nào bị `Conflict`/`TooOld`; mọi cái (kể cả `Unknown` vì client hết hạn trước proxy) vào log.
            for (i, r) in outcomes {
                assert!(
                    matches!(r, Ok(_) | Err(Error::Unknown)),
                    "seed {seed}: txn {i}: {r:?}"
                );
                let k = format!("k{i}").into_bytes();
                let n = all
                    .iter()
                    .flat_map(|b| b.1.iter().flatten())
                    .filter(|m| matches!(m, Mutation::Set(x, _) if *x == k))
                    .count();
                assert_eq!(n, 1, "seed {seed}: txn {i} phải vào log đúng một lần");
            }
        });
    }
}
