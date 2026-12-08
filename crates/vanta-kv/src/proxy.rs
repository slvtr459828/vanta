//! Commit proxy kiêm GRV (ADR-0015 V1-V3). Một process, một bản, không crash ở M1.
//!
//! Một task `core` làm mọi thứ theo chuỗi:
//! 1. gom batch: job đầu tiên mở một cửa sổ `BATCH_WINDOW`; thêm job tới hết cửa sổ hoặc `MAX_BATCH`/`MAX_BATCH_BYTES`.
//!    Rảnh `HEARTBEAT` mà không có job nào thì phát batch RỖNG (V3: giữ `committed_version` sát đồng hồ);
//! 2. `get_version(req_id)` tới sequencer, retry mãi CÙNG `req_id` (sequencer trả lại đúng `(prev, v)`);
//! 3. `resolve(prev, v, txns)` tới resolver, retry mãi CÙNG batch (resolver trả lại đúng kết quả cũ cho retry); chỉ
//!    transaction được chấp nhận vào `slices`, batch abort hết vẫn đi tiếp như batch rỗng để chuỗi không thủng;
//! 4. `append(prev, v, slices)` tới log, retry mãi CÙNG batch tới khi log ack (V1: version đã cấp không bao giờ bỏ);
//! 5. đặt `committed_version = v`, rồi mới trả cho từng client: `(cv, idx)` với `idx` = vị trí trong `slices` (V4),
//!    hoặc `Conflict`/`TooOld` của resolver.
//!
//! Tối đa một batch đang bay (V2): `core` không bắt đầu batch kế khi batch này chưa được log ack. Job đến trong lúc
//! đó xếp trong mpsc có giới hạn. GRV trả `committed_version` ngay, không qua `core`.
use std::cell::Cell;
use std::rc::Rc;

use vanta_rt::sync::{Either, mpsc, oneshot, select2};
use vanta_rt::{Addr, Duration, Listener, sleep, spawn};

use crate::msg::{LogReq, LogResp, PxReq, PxResp, RsReq, RsResp, SeqReq, SeqResp};
use crate::rpc::{RpcClient, serve};
use crate::types::{ConflictTxn, Decision, Gen, KeyRange, Mutation, TxnSlice, Version, key_after};
use crate::{BugFlags, RPC_TIMEOUT};

/// Cửa sổ gom batch sau job đầu tiên: đủ ngắn để không thêm độ trễ đáng kể, đủ dài để các client đến cùng lúc chung batch.
pub const BATCH_WINDOW: Duration = Duration::from_micros(500);
/// Message `Resolve` mang write range suy ra từ `Set(k)` là `[k, k\0)`, cỡ ~2x mutation, nên
/// `MAX_BATCH x MAX_TXN_BYTES x 2` phải dưới trần frame 4 MiB; nâng một trong hai phải tính lại (assert bên dưới).
pub const MAX_BATCH: usize = 64;
const _: () = assert!(
    MAX_BATCH * crate::client::MAX_TXN_BYTES * 2 < vanta_io::frame::FRAME_MAX_LEN as usize,
    "Resolve vượt trần frame"
);
pub const MAX_BATCH_BYTES: usize = 512 * 1024;
/// Rảnh quá chu kỳ này thì phát batch rỗng. Phải ≪ cửa sổ `too_old` của resolver (`resolver::WINDOW`, 5 s).
pub const HEARTBEAT: Duration = Duration::from_millis(100);
/// K6 (đột biến): độ trễ cập nhật của cache GRV. Phải dưới nhịp nghỉ tối thiểu của client (10 ms) để cùng một client không tự
/// bắt gặp, và đủ dài để client khác (vừa hết nghỉ) bắt đầu giữa ack và lúc cache cập nhật.
pub const K6_LAG: Duration = Duration::from_millis(3);
const QUEUE: usize = 256;
/// Hạn handler `commit` chờ `core`. Client ghi `Unknown` sau `RPC_TIMEOUT` rồi không còn ai đọc reply, nên giữ slot
/// `SERVE_MAX_INFLIGHT` lâu hơn là vô ích; để `core` kẹt retry `append` (partition) không chiếm hết slot rồi nghẹt cả GRV.
/// Phải lớn hơn `RPC_TIMEOUT`: handler bắt đầu sau khi client bắt đầu `call`, nên hết hạn ở handler thì client đã hết hạn.
pub const COMMIT_WAIT: Duration = Duration::from_nanos(2 * RPC_TIMEOUT.as_nanos());
const _: () = assert!(COMMIT_WAIT.as_nanos() > RPC_TIMEOUT.as_nanos());

struct Job {
    rv: Version,
    reads: Vec<KeyRange>,
    writes: TxnSlice,
    wranges: Vec<KeyRange>,
    reply: oneshot::Sender<PxResp>,
}

/// Write conflict range của một transaction: `Set(k)` = `[k, k\0)`, `ClearRange(r)` = `r`, cộng range tường minh.
fn write_ranges(writes: &TxnSlice, wranges: Vec<KeyRange>) -> Vec<KeyRange> {
    let mut out: Vec<KeyRange> = writes
        .iter()
        .map(|m| match m {
            Mutation::Set(k, _) => KeyRange::new(k.clone(), key_after(k)),
            Mutation::ClearRange(r) => r.clone(),
        })
        .collect();
    out.extend(wranges);
    out
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis((1u64 << attempt.min(5)).min(20))
}

fn job_bytes(w: &TxnSlice) -> usize {
    w.iter().map(Mutation::wire_len).sum()
}

async fn get_version(seq: &RpcClient<SeqReq, SeqResp>, req_id: u64) -> (Version, Version) {
    let req = SeqReq { req_id };
    let mut attempt = 0;
    loop {
        match seq.call(&req, RPC_TIMEOUT).await {
            Ok(r) => return (r.prev, r.v),
            Err(_) => {
                sleep(backoff(attempt)).await;
                attempt += 1;
            }
        }
    }
}

/// Retry mãi cùng `req` tới khi resolver trả quyết định cho từng transaction. Resolver từ chối batch (không nối đúng
/// chuỗi, trái nội dung đã nhận) là bug giao thức: panic cho seed fail.
async fn resolve(resolver: &RpcClient<RsReq, RsResp>, req: &RsReq) -> Vec<Decision> {
    let mut attempt = 0;
    loop {
        match resolver.call(req, RPC_TIMEOUT).await {
            Ok(RsResp::Resolved(ds)) => return ds,
            Ok(RsResp::Rejected) => panic!("proxy: resolver từ chối batch {req:?}"),
            Err(_) => {
                sleep(backoff(attempt)).await;
                attempt += 1;
            }
        }
    }
}

/// Gen duy nhất của M1: chưa có recovery, nên chưa có thế hệ nào khác. Phase 03 thay bằng gen của `CoreState`.
pub(crate) const GEN: Gen = 1;

/// M1 chưa có recovery: batch đã gửi là cuối cùng, nên `kcv = v` (storage được áp mọi batch đã tới log). Phase 03 thay
/// bằng KCV thật (batch `v` mang KCV `< v`) kèm batch đẩy KCV.
fn append_req(prev: Version, v: Version, slices: Vec<TxnSlice>) -> LogReq {
    LogReq::Append {
        generation: GEN,
        prev,
        v,
        kcv: v,
        slices,
    }
}

/// Retry mãi cùng `req` tới khi log ack. Log từ chối (lỗ hổng, trái nội dung) là bug giao thức: panic cho seed fail.
async fn append(log: &RpcClient<LogReq, LogResp>, req: &LogReq) {
    let mut attempt = 0;
    loop {
        match log.call(req, RPC_TIMEOUT).await {
            Ok(LogResp::Ack { .. }) => return,
            Ok(other) => panic!("proxy: log từ chối append ({other:?}) cho {req:?}"),
            Err(_) => {
                sleep(backoff(attempt)).await;
                attempt += 1;
            }
        }
    }
}

/// K5 (đột biến): MỘT lần gửi, lỗi/timeout thì bỏ nội dung batch. Chuỗi version vẫn phải liền (V1) nên batch bị bỏ được
/// thay bằng batch rỗng cùng `(prev, v)`; `Conflict` nghĩa là lần gửi đầu thật ra đã tới log (mất reply), giữ nguyên.
async fn append_lossy(
    log: &RpcClient<LogReq, LogResp>,
    prev: Version,
    v: Version,
    slices: Vec<TxnSlice>,
) {
    match log.call(&append_req(prev, v, slices), RPC_TIMEOUT).await {
        Ok(LogResp::Ack { .. }) => return,
        Ok(other) => panic!("proxy: log từ chối append ({other:?}) cho v={v}"),
        Err(_) => {}
    }
    let mut attempt = 0;
    loop {
        let empty = append_req(prev, v, Vec::new());
        match log.call(&empty, RPC_TIMEOUT).await {
            Ok(LogResp::Ack { .. } | LogResp::Conflict) => return,
            Ok(other) => panic!("proxy: log từ chối append ({other:?}) cho v={v}"),
            Err(_) => {
                sleep(backoff(attempt)).await;
                attempt += 1;
            }
        }
    }
}

async fn core(
    mut rx: mpsc::Receiver<Job>,
    seq: Addr,
    resolver: Addr,
    log: Addr,
    committed: Rc<Cell<Version>>,
    bugs: BugFlags,
) {
    let seq = RpcClient::<SeqReq, SeqResp>::new(seq);
    let resolver = RpcClient::<RsReq, RsResp>::new(resolver);
    let log = RpcClient::<LogReq, LogResp>::new(log);
    let mut req_id = 0u64;
    loop {
        let mut jobs: Vec<Job> = Vec::new();
        match select2(Box::pin(rx.recv()), Box::pin(sleep(HEARTBEAT))).await {
            Either::Left(Some(j)) => jobs.push(j),
            Either::Left(None) => return,
            Either::Right(()) => {}
        }
        if !jobs.is_empty() {
            let mut bytes = job_bytes(&jobs[0].writes);
            let mut window = Box::pin(sleep(BATCH_WINDOW));
            while jobs.len() < MAX_BATCH && bytes < MAX_BATCH_BYTES {
                match select2(Box::pin(rx.recv()), &mut window).await {
                    Either::Left(Some(j)) => {
                        bytes += job_bytes(&j.writes);
                        jobs.push(j);
                    }
                    _ => break,
                }
            }
        }
        req_id += 1;
        let (prev, v) = get_version(&seq, req_id).await;
        let mut txns = Vec::with_capacity(jobs.len());
        let mut pending = Vec::with_capacity(jobs.len());
        for j in jobs {
            txns.push(ConflictTxn {
                rv: j.rv,
                reads: j.reads,
                writes: write_ranges(&j.writes, j.wranges),
            });
            pending.push((j.writes, j.reply));
        }
        // `no_resolver` (đột biến): bỏ qua resolver, mọi transaction được chấp nhận.
        let decisions = if bugs.no_resolver {
            vec![Decision::Accepted; txns.len()]
        } else {
            resolve(&resolver, &RsReq::Resolve { prev, v, txns }).await
        };
        assert_eq!(
            decisions.len(),
            pending.len(),
            "resolver trả sai số quyết định"
        );
        let mut slices: Vec<TxnSlice> = Vec::new();
        let mut replies = Vec::with_capacity(pending.len());
        for ((writes, reply), d) in pending.into_iter().zip(decisions) {
            let resp = match d {
                Decision::Accepted => {
                    let idx = u32::try_from(slices.len()).expect("batch <= MAX_BATCH");
                    slices.push(writes);
                    PxResp::Committed { cv: v, idx }
                }
                Decision::Conflict => PxResp::Conflict,
                Decision::TooOld => PxResp::TooOld,
            };
            replies.push((reply, resp));
        }
        let ack = |replies: Vec<(oneshot::Sender<PxResp>, PxResp)>| {
            if bugs.k6 {
                let c = Rc::clone(&committed);
                let _ = spawn(async move {
                    sleep(K6_LAG).await;
                    c.set(c.get().max(v));
                });
            } else {
                committed.set(v);
            }
            for (reply, resp) in replies {
                // `Err`: handler đã chết (kết nối đứt); transaction vẫn đã commit, client thấy `Unknown`.
                let _ = reply.send(resp);
            }
        };
        if bugs.k5 {
            ack(replies);
            append_lossy(&log, prev, v, slices).await;
        } else {
            append(&log, &append_req(prev, v, slices)).await;
            ack(replies);
        }
    }
}

/// Phục vụ GRV và commit trên `listener`; `seq`, `resolver` và `log` là địa chỉ của sequencer, resolver và log.
pub async fn run(listener: Listener, seq: Addr, resolver: Addr, log: Addr, bugs: BugFlags) {
    let committed = Rc::new(Cell::new(0));
    let (tx, rx) = mpsc::channel::<Job>(QUEUE);
    let _ = spawn(core(rx, seq, resolver, log, Rc::clone(&committed), bugs));
    serve(listener, move |q: PxReq| {
        let (tx, committed) = (tx.clone(), Rc::clone(&committed));
        async move {
            match q {
                PxReq::Grv => PxResp::Grv(committed.get()),
                PxReq::Commit {
                    rv,
                    reads,
                    writes,
                    wranges,
                } => {
                    let (otx, orx) = oneshot::channel();
                    let job = Job {
                        rv,
                        reads,
                        writes,
                        wranges,
                        reply: otx,
                    };
                    // Hết hạn thì trả một reply bỏ đi: client đã timeout (`COMMIT_WAIT > RPC_TIMEOUT`) nên `RpcClient` loại
                    // reply muộn theo `corr_id`, không bao giờ khớp một `call` đang chờ. Job đã vào hàng đợi vẫn được `core`
                    // xử lý (có thể đã commit): client thấy `Unknown`, như khi handler chết cùng kết nối.
                    let wait = async {
                        // `core` sống cùng process với handler này: kênh chỉ đóng khi process chết, lúc đó không ai đọc reply.
                        if tx.send(job).await.is_err() {
                            std::future::pending::<()>().await;
                        }
                        match orx.await {
                            Ok(r) => r,
                            Err(_) => std::future::pending().await,
                        }
                    };
                    match select2(Box::pin(wait), Box::pin(sleep(COMMIT_WAIT))).await {
                        Either::Left(r) => r,
                        Either::Right(()) => PxResp::Grv(0),
                    }
                }
            }
        }
    })
    .await;
}
