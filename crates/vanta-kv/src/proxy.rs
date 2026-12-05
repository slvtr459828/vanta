//! Commit proxy kiêm GRV (ADR-0015 V1-V3). Một process, một bản, không crash ở M1. Phase 03a chưa có resolver: mọi
//! transaction được coi là không xung đột (phase 04 chèn resolver giữa `get_version` và `append`).
//!
//! Một task `core` làm mọi thứ theo chuỗi:
//! 1. gom batch: job đầu tiên mở một cửa sổ `BATCH_WINDOW`; thêm job tới hết cửa sổ hoặc `MAX_BATCH`/`MAX_BATCH_BYTES`.
//!    Rảnh `HEARTBEAT` mà không có job nào thì phát batch RỖNG (V3: giữ `committed_version` sát đồng hồ);
//! 2. `get_version(req_id)` tới sequencer, retry mãi CÙNG `req_id` (sequencer trả lại đúng `(prev, v)`);
//! 3. `append(prev, v, slices)` tới log, retry mãi CÙNG batch tới khi log ack (V1: version đã cấp không bao giờ bỏ);
//! 4. đặt `committed_version = v`, rồi mới trả `(cv, idx)` cho từng client (`idx` = vị trí trong batch, V4).
//!
//! Tối đa một batch đang bay (V2): `core` không bắt đầu batch kế khi batch này chưa được log ack. Job đến trong lúc
//! đó xếp trong mpsc có giới hạn. GRV trả `committed_version` ngay, không qua `core`.
use std::cell::Cell;
use std::rc::Rc;

use vanta_rt::sync::{Either, mpsc, oneshot, select2};
use vanta_rt::{Addr, Duration, Listener, sleep, spawn};

use crate::msg::{LogReq, LogResp, PxReq, PxResp, SeqReq, SeqResp};
use crate::rpc::{RpcClient, serve};
use crate::types::{Mutation, TxnSlice, Version};
use crate::{BugFlags, RPC_TIMEOUT};

/// Cửa sổ gom batch sau job đầu tiên: đủ ngắn để không thêm độ trễ đáng kể, đủ dài để các client đến cùng lúc chung batch.
pub const BATCH_WINDOW: Duration = Duration::from_micros(500);
pub const MAX_BATCH: usize = 64;
pub const MAX_BATCH_BYTES: usize = 512 * 1024;
/// Rảnh quá chu kỳ này thì phát batch rỗng. Phải ≪ cửa sổ `too_old` của resolver (phase 04, 5 s).
pub const HEARTBEAT: Duration = Duration::from_millis(100);
const QUEUE: usize = 256;

struct Job {
    writes: TxnSlice,
    reply: oneshot::Sender<PxResp>,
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

/// Retry mãi cùng `req` tới khi log ack. Log từ chối (lỗ hổng, trái nội dung) là bug giao thức: panic cho seed fail.
async fn append(log: &RpcClient<LogReq, LogResp>, req: &LogReq) {
    let mut attempt = 0;
    loop {
        match log.call(req, RPC_TIMEOUT).await {
            Ok(LogResp::Appended) => return,
            Ok(other) => panic!("proxy: log từ chối append ({other:?}) cho {req:?}"),
            Err(_) => {
                sleep(backoff(attempt)).await;
                attempt += 1;
            }
        }
    }
}

/// K5 (đột biến): MỘT lần gửi, lỗi/timeout thì bỏ nội dung batch. Chuỗi version vẫn phải liền (V1) nên batch bị bỏ được
/// thay bằng batch rỗng cùng `(prev, v)`; `AppendDiverged` nghĩa là lần gửi đầu thật ra đã tới log (mất reply), giữ nguyên.
async fn append_lossy(
    log: &RpcClient<LogReq, LogResp>,
    prev: Version,
    v: Version,
    slices: Vec<TxnSlice>,
) {
    match log
        .call(&LogReq::Append { prev, v, slices }, RPC_TIMEOUT)
        .await
    {
        Ok(LogResp::Appended) => return,
        Ok(other) => panic!("proxy: log từ chối append ({other:?}) cho v={v}"),
        Err(_) => {}
    }
    let mut attempt = 0;
    loop {
        let empty = LogReq::Append {
            prev,
            v,
            slices: Vec::new(),
        };
        match log.call(&empty, RPC_TIMEOUT).await {
            Ok(LogResp::Appended | LogResp::AppendDiverged) => return,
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
    log: Addr,
    committed: Rc<Cell<Version>>,
    bugs: BugFlags,
) {
    let seq = RpcClient::<SeqReq, SeqResp>::new(seq);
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
        let (slices, replies): (Vec<TxnSlice>, Vec<_>) =
            jobs.into_iter().map(|j| (j.writes, j.reply)).unzip();
        let ack = |replies: Vec<oneshot::Sender<PxResp>>| {
            committed.set(v);
            for (idx, reply) in replies.into_iter().enumerate() {
                let idx = u32::try_from(idx).expect("batch <= MAX_BATCH");
                // `Err`: handler đã chết (kết nối đứt); transaction vẫn đã commit, client thấy `Unknown`.
                let _ = reply.send(PxResp::Committed { cv: v, idx });
            }
        };
        if bugs.k5 {
            ack(replies);
            append_lossy(&log, prev, v, slices).await;
        } else {
            append(&log, &LogReq::Append { prev, v, slices }).await;
            ack(replies);
        }
    }
}

/// Phục vụ GRV và commit trên `listener`; `seq` và `log` là địa chỉ của sequencer và log.
pub async fn run(listener: Listener, seq: Addr, log: Addr, bugs: BugFlags) {
    let committed = Rc::new(Cell::new(0));
    let (tx, rx) = mpsc::channel::<Job>(QUEUE);
    let _ = spawn(core(rx, seq, log, Rc::clone(&committed), bugs));
    serve(listener, move |q: PxReq| {
        let (tx, committed) = (tx.clone(), Rc::clone(&committed));
        async move {
            match q {
                PxReq::Grv => PxResp::Grv(committed.get()),
                PxReq::Commit { writes, .. } => {
                    let (otx, orx) = oneshot::channel();
                    let job = Job { writes, reply: otx };
                    // `core` sống cùng process với handler này: kênh chỉ đóng khi process chết, lúc đó không ai đọc reply.
                    if tx.send(job).await.is_err() {
                        std::future::pending::<()>().await;
                    }
                    match orx.await {
                        Ok(r) => r,
                        Err(_) => std::future::pending().await,
                    }
                }
            }
        }
    })
    .await;
}
