//! Commit proxy kiêm GRV (ADR-0015 V1-V3, ADR-0017 R1/R4). Một process, một bản, một gen (`Params::gen`); `core` chỉ
//! chạy sau `PxReq::Open` của master (R3 bước 8): trước đó request xếp hàng, hết `COMMIT_WAIT` thì client thấy lỗi.
//!
//! Một task `core` làm mọi thứ theo chuỗi:
//! 1. gom batch: request đầu tiên (commit hoặc GRV) mở một cửa sổ `BATCH_WINDOW`; thêm request tới hết cửa sổ hoặc
//!    `MAX_BATCH`/`MAX_BATCH_BYTES`. Rảnh quá hạn mà không có request nào thì phát batch RỖNG: sau `KCV_PUSH` nếu còn `rv`
//!    đã trả mà `kcv` đã gửi chưa tới (đẩy KCV), không thì sau `HEARTBEAT`;
//! 2. `get_version(req_id)` tới sequencer, retry mãi CÙNG `req_id` (sequencer trả lại đúng `(prev, v)`);
//! 3. `resolve(prev, v, txns)` tới resolver, retry mãi CÙNG batch (resolver trả lại đúng kết quả cũ cho retry); chỉ
//!    transaction được chấp nhận vào `slices`, batch abort hết vẫn đi tiếp như batch rỗng để chuỗi không thủng;
//! 4. `append(gen, prev, v, kcv = prev, slices)` tới CẢ BA log song song, retry mãi CÙNG batch từng log tới khi log đó ack
//!    (V1: version đã cấp không bao giờ bỏ). Mỗi batch chờ 3/3 trước batch kế nên `prev` luôn là batch đã 3/3: `kcv = prev`;
//! 5. đủ 3/3 thì đặt `committed_version = v`, rồi trả: commit `(cv, idx)` với `idx` = vị trí trong `slices` (V4) hoặc
//!    `Conflict`/`TooOld` của resolver; GRV `rv = v`.
//!
//! GRV đi qua `core` như một commit không ghi (R4): một proxy gen cũ không trả được `rv` vì append của nó bị log từ chối.
//! Request đến sau khi batch đã gửi chờ batch kế. Batch `v` mang `kcv = prev < v` nên storage chưa tới `rv = v`: sau
//! batch GRV, nếu trong `KCV_PUSH` không có batch kế thì proxy phát batch rỗng `kcv = v` (đính chính R4, plan M2a).
//!
//! Tối đa một batch đang bay (V2). Request đến trong lúc đó xếp trong mpsc có giới hạn.
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::task::Poll;

use vanta_rt::sync::{Either, join, mpsc, oneshot, select2};
use vanta_rt::{Addr, Duration, Instant, Listener, now, sleep, spawn};

use crate::fd::{T_FD, ctl_of};
use crate::msg::{CtlReq, CtlResp, LogReq, LogResp, PxReq, PxResp, RsReq, RsResp, SeqReq, SeqResp};
use crate::rpc::{RpcClient, serve};
use crate::types::{ConflictTxn, Decision, Gen, KeyRange, Mutation, TxnSlice, Version, key_after};
use crate::{BugFlags, RPC_TIMEOUT};

/// Cửa sổ gom batch sau request đầu tiên: đủ ngắn để không thêm độ trễ đáng kể, đủ dài để các client đến cùng lúc chung batch.
pub const BATCH_WINDOW: Duration = Duration::from_micros(500);
/// Message `Resolve` mang write range suy ra từ `Set(k)` là `[k, k\0)`, cỡ ~2x mutation, nên
/// `MAX_BATCH x MAX_TXN_BYTES x 2` phải dưới trần frame 4 MiB; nâng một trong hai phải tính lại (assert bên dưới).
pub const MAX_BATCH: usize = 64;
const _: () = assert!(
    MAX_BATCH * crate::client::MAX_TXN_BYTES * 2 < vanta_io::frame::FRAME_MAX_LEN as usize,
    "Resolve vượt trần frame"
);
pub const MAX_BATCH_BYTES: usize = 512 * 1024;
/// Rảnh quá chu kỳ này thì phát batch rỗng. Phải ≪ cửa sổ `too_old` của resolver (`resolver::WINDOW`, 5 s). Còn giữ lại
/// vì log chỉ giao tới KCV: commit đã 3/3 mà không có GRV nào theo sau thì chính nhịp này đẩy KCV (barrier của harness).
pub const HEARTBEAT: Duration = Duration::from_millis(100);
/// Δ của đẩy KCV: batch GRV đã 3/3 mà trong chừng này không có batch kế thì phát batch rỗng mang `kcv = v`. Đo ở phase 00:
/// 1 ms. Phải ≪ `storage::FUTURE_WAIT` (50 ms): một đọc ở `rv` chờ tối đa Δ + một vòng append (vài ms) + một vòng pull.
pub const KCV_PUSH: Duration = Duration::from_millis(1);
/// K6 (đột biến): độ trễ cập nhật của cache GRV. Phải dưới nhịp nghỉ tối thiểu của client (10 ms) để cùng một client không tự
/// bắt gặp, và đủ dài để client khác (vừa hết nghỉ) bắt đầu giữa ack và lúc cache cập nhật.
pub const K6_LAG: Duration = Duration::from_millis(3);
const QUEUE: usize = 256;
/// Hạn handler chờ `core`. Client ghi `Unknown` sau `RPC_TIMEOUT` rồi không còn ai đọc reply, nên giữ slot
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

enum Req {
    Commit(Job),
    Grv(oneshot::Sender<PxResp>),
}

/// Lý do `core` dừng: phản hồi nằm ngoài giao thức giữa proxy và một vai trò phía sau. Proxy gen cũ (log từ chối vì
/// `Locked`/`WrongGen`) thoát bằng đúng lỗi này sau recovery (chuyện thường, worker nuốt); phản hồi khác là bug giao thức.
#[derive(Debug)]
pub enum ProxyError {
    /// Resolver từ chối batch (không nối đúng chuỗi, trái nội dung đã nhận).
    ResolverRejected(Box<RsReq>),
    /// Log `idx` trả phản hồi khác `Ack` cho append: `Gap` (log mất batch đã 3/3: không còn batch nào để gửi lại, vì batch
    /// kế chỉ đi sau 3/3), `Conflict`, `Locked`, `WrongGen`...
    Log { idx: usize, resp: Box<LogResp> },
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

/// Retry mãi cùng `req` tới khi resolver trả quyết định cho từng transaction.
async fn resolve(
    resolver: &RpcClient<RsReq, RsResp>,
    req: &RsReq,
) -> Result<Vec<Decision>, ProxyError> {
    let mut attempt = 0;
    loop {
        match resolver.call(req, RPC_TIMEOUT).await {
            Ok(RsResp::Resolved(ds)) => return Ok(ds),
            Ok(RsResp::Rejected) => {
                return Err(ProxyError::ResolverRejected(Box::new(req.clone())));
            }
            Err(_) => {
                sleep(backoff(attempt)).await;
                attempt += 1;
            }
        }
    }
}

/// Tham số dựng proxy (từ `CoreState` của gen). `open = false`: chờ `PxReq::Open` trước khi chạy `core`.
#[derive(Clone, Copy, Debug)]
pub struct Params {
    pub generation: Gen,
    pub seq: Addr,
    pub resolver: Addr,
    pub logs: [Addr; 3],
    pub open: bool,
}

/// `kcv = prev`: mỗi batch chờ 3/3 trước batch kế, nên `prev` là version mới nhất đã đủ 3/3 lúc gửi (luôn `< v`).
fn append_req(generation: Gen, prev: Version, v: Version, slices: Vec<TxnSlice>) -> LogReq {
    LogReq::Append {
        generation,
        prev,
        v,
        kcv: prev,
        slices,
    }
}

fn log_err(idx: usize, resp: LogResp) -> ProxyError {
    ProxyError::Log {
        idx,
        resp: Box::new(resp),
    }
}

/// Nơi báo `LogStuck` (ADR-0017 R5): cổng điều khiển của master cùng gen (cùng máy và cổng sequencer, `ctl_of`) và ba log.
struct Stuck {
    master: Addr,
    generation: Gen,
    logs: [Addr; 3],
}

impl Stuck {
    /// Báo log `idx` không ack trong `T_FD`. Gửi nền, không chờ: lỗi (master chết, bị cắt) thì lần retry sau báo lại.
    fn report(&self, idx: usize) {
        let q = CtlReq::LogStuck {
            generation: self.generation,
            log: self.logs[idx],
        };
        let master = self.master;
        let _ = spawn(async move {
            let rpc = RpcClient::<CtlReq, CtlResp>::new(master);
            let _ = rpc.call(&q, T_FD).await;
        });
    }
}

/// Retry mãi cùng `req` tới khi log `idx` ack (ack lại khi retry sau mất reply là việc của log). Log im quá `T_FD` thì báo
/// `LogStuck` cho master (lặp lại mỗi `T_FD` chừng nào còn im: một lần báo có thể rơi vào chỗ bị cắt).
async fn append_one(
    log: &RpcClient<LogReq, LogResp>,
    idx: usize,
    req: &LogReq,
    stuck: &Stuck,
) -> Result<(), ProxyError> {
    let mut attempt = 0;
    let t0 = now();
    let mut reported: Option<Instant> = None;
    loop {
        match log.call(req, RPC_TIMEOUT).await {
            Ok(LogResp::Ack { .. }) => return Ok(()),
            Ok(resp) => return Err(log_err(idx, resp)),
            Err(_) => {
                let t = now();
                if t - t0 >= T_FD && reported.is_none_or(|r| t - r >= T_FD) {
                    stuck.report(idx);
                    reported = Some(t);
                }
                sleep(backoff(attempt)).await;
                attempt += 1;
            }
        }
    }
}

/// Append `req` tới cả ba log song song; xong khi 3/3 ack. `on_need` chạy đúng một lần, ngay khi đủ `need` ack (`need = 3`
/// là đường đúng; D13 hạ xuống 2 để ack client sớm nhưng vẫn chờ log thứ ba trước batch kế).
async fn append3(
    logs: &[RpcClient<LogReq, LogResp>; 3],
    req: &LogReq,
    stuck: &Stuck,
    need: usize,
    mut on_need: impl FnMut(),
) -> Result<(), ProxyError> {
    let mut futs = [0, 1, 2].map(|i| Some(Box::pin(append_one(&logs[i], i, req, stuck))));
    let (mut acked, mut fired) = (0, false);
    std::future::poll_fn(|cx| {
        for slot in &mut futs {
            let Some(f) = slot.as_mut() else { continue };
            match f.as_mut().poll(cx) {
                Poll::Ready(Ok(())) => {
                    *slot = None;
                    acked += 1;
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => {}
            }
        }
        if !fired && acked >= need {
            fired = true;
            on_need();
        }
        if acked == 3 {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    })
    .await
}

/// K5 (đột biến): MỘT lần gửi tới mỗi log, lỗi/timeout thì log đó mất nội dung batch. Chuỗi version vẫn phải liền (V1) nên
/// batch bị bỏ được thay bằng batch rỗng cùng `(prev, v)`; `Conflict` nghĩa là lần gửi đầu thật ra đã tới log (mất reply),
/// giữ nguyên. Ba log độc lập nhau: một log mất nội dung không kéo hai log kia.
async fn append_lossy_one(
    log: &RpcClient<LogReq, LogResp>,
    idx: usize,
    generation: Gen,
    prev: Version,
    v: Version,
    slices: Vec<TxnSlice>,
) -> Result<(), ProxyError> {
    match log
        .call(&append_req(generation, prev, v, slices), RPC_TIMEOUT)
        .await
    {
        Ok(LogResp::Ack { .. }) => return Ok(()),
        Ok(resp) => return Err(log_err(idx, resp)),
        Err(_) => {}
    }
    let mut attempt = 0;
    loop {
        let empty = append_req(generation, prev, v, Vec::new());
        match log.call(&empty, RPC_TIMEOUT).await {
            Ok(LogResp::Ack { .. } | LogResp::Conflict) => return Ok(()),
            Ok(resp) => return Err(log_err(idx, resp)),
            Err(_) => {
                sleep(backoff(attempt)).await;
                attempt += 1;
            }
        }
    }
}

async fn append_lossy(
    logs: &[RpcClient<LogReq, LogResp>; 3],
    generation: Gen,
    prev: Version,
    v: Version,
    slices: &[TxnSlice],
) -> Result<(), ProxyError> {
    let one = |i: usize| {
        Box::pin(append_lossy_one(
            &logs[i],
            i,
            generation,
            prev,
            v,
            slices.to_vec(),
        ))
    };
    let ((a, b), c) = join(join(one(0), one(1)), one(2)).await;
    a.and(b).and(c)
}

/// Xếp `r` vào batch đang gom; trả số byte ghi của nó (0 cho GRV).
fn take(r: Req, commits: &mut Vec<Job>, grvs: &mut Vec<oneshot::Sender<PxResp>>) -> usize {
    match r {
        Req::Commit(j) => {
            let b = job_bytes(&j.writes);
            commits.push(j);
            b
        }
        Req::Grv(tx) => {
            grvs.push(tx);
            0
        }
    }
}

async fn core(
    mut rx: mpsc::Receiver<Req>,
    p: Params,
    open: Option<oneshot::Receiver<()>>,
    committed: Rc<Cell<Version>>,
    bugs: BugFlags,
) -> Result<(), ProxyError> {
    let Params {
        generation,
        seq,
        resolver,
        logs,
        ..
    } = p;
    if let Some(open) = open
        && open.await.is_err()
    {
        // `run` đã thoát (kênh mở bị bỏ): không còn ai chờ.
        return Ok(());
    }
    let stuck = Stuck {
        master: ctl_of(seq),
        generation,
        logs,
    };
    let seq = RpcClient::<SeqReq, SeqResp>::new(seq);
    let resolver = RpcClient::<RsReq, RsResp>::new(resolver);
    let logs = logs.map(RpcClient::<LogReq, LogResp>::new);
    let mut req_id = 0u64;
    // `rv` lớn nhất đã trả cho client và `kcv` của batch đã gửi gần nhất: `max_rv > kcv_sent` nghĩa là còn một `rv` mà
    // storage chưa thể tới (batch `v` chỉ mang `kcv < v`) nên phải đẩy KCV. Batch đẩy mang `kcv = v >= max_rv` nên không
    // kích đẩy tiếp.
    let (mut max_rv, mut kcv_sent) = (0, 0);
    loop {
        let mut commits: Vec<Job> = Vec::new();
        let mut grvs: Vec<oneshot::Sender<PxResp>> = Vec::new();
        let idle = if max_rv > kcv_sent {
            KCV_PUSH
        } else {
            HEARTBEAT
        };
        match select2(Box::pin(rx.recv()), Box::pin(sleep(idle))).await {
            Either::Left(Some(first)) => {
                let mut bytes = take(first, &mut commits, &mut grvs);
                let mut window = Box::pin(sleep(BATCH_WINDOW));
                while commits.len() < MAX_BATCH && bytes < MAX_BATCH_BYTES {
                    match select2(Box::pin(rx.recv()), &mut window).await {
                        Either::Left(Some(r)) => bytes += take(r, &mut commits, &mut grvs),
                        _ => break,
                    }
                }
            }
            Either::Left(None) => return Ok(()),
            Either::Right(()) => {}
        }
        req_id += 1;
        let (prev, v) = get_version(&seq, req_id).await;
        let mut txns = Vec::with_capacity(commits.len());
        let mut pending = Vec::with_capacity(commits.len());
        for j in commits {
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
            resolve(&resolver, &RsReq::Resolve { prev, v, txns }).await?
        };
        assert_eq!(
            decisions.len(),
            pending.len(),
            "resolver trả sai số quyết định"
        );
        let mut slices: Vec<TxnSlice> = Vec::new();
        let mut replies = Vec::with_capacity(pending.len() + grvs.len());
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
        // GRV của batch này: `rv = v` (mọi commit đã ack trước khi GRV tới có version `< v`, đã 3/3).
        // K6/D12 trả GRV từ cache (`committed`, tức `v` của batch đã ack) nên batch nào cũng có thể mang một `rv` mà storage
        // phải tới: đẩy KCV cho cả hai, không thì cụm đột biến kẹt `FutureVersion` thay vì lộ đúng lỗi của nó.
        if !grvs.is_empty() || bugs.k6 || bugs.d12 {
            max_rv = v;
            replies.extend(grvs.into_iter().map(|tx| (tx, PxResp::Grv(v))));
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
        kcv_sent = prev;
        if bugs.k5 {
            ack(replies);
            append_lossy(&logs, generation, prev, v, &slices).await?;
        } else {
            let req = append_req(generation, prev, v, slices);
            let mut replies = Some(replies);
            let need = if bugs.d13 { 2 } else { 3 };
            append3(&logs, &req, &stuck, need, || {
                if let Some(r) = replies.take() {
                    ack(r);
                }
            })
            .await?;
        }
    }
}

/// Gửi `req` vào `core` rồi chờ reply. Hết `COMMIT_WAIT` thì trả một reply bỏ đi: client đã timeout (`COMMIT_WAIT >
/// RPC_TIMEOUT`) nên `RpcClient` loại reply muộn theo `corr_id`, không bao giờ khớp một `call` đang chờ. Request đã vào hàng
/// đợi vẫn được `core` xử lý (có thể đã commit): client thấy `Unknown`, như khi handler chết cùng kết nối.
async fn submit(tx: &mpsc::Sender<Req>, req: Req, orx: oneshot::Receiver<PxResp>) -> PxResp {
    let wait = async {
        // `core` sống cùng task với `serve`: kênh chỉ đóng khi `run` đã thoát (proxy chết), lúc đó không ai đọc reply.
        if tx.send(req).await.is_err() {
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

/// Phục vụ GRV và commit trên `listener`; `p` mang gen và địa chỉ của sequencer, resolver và ba log. Trả
/// `Err` khi `core` dừng vì một phản hồi ngoài giao thức (xem `ProxyError`); lúc đó proxy không phục vụ nữa.
pub async fn run(listener: Listener, p: Params, bugs: BugFlags) -> Result<(), ProxyError> {
    let committed = Rc::new(Cell::new(0));
    let (tx, rx) = mpsc::channel::<Req>(QUEUE);
    let (open_tx, open_rx) = oneshot::channel();
    let open_tx = Rc::new(RefCell::new(Some(open_tx)));
    let serving = serve(listener, {
        let committed = Rc::clone(&committed);
        move |q: PxReq| {
            let (tx, committed) = (tx.clone(), Rc::clone(&committed));
            let open_tx = Rc::clone(&open_tx);
            async move {
                match q {
                    PxReq::Open => {
                        if let Some(o) = open_tx.borrow_mut().take() {
                            let _ = o.send(());
                        }
                        PxResp::Opened
                    }
                    // K6 (đột biến): GRV từ cache cập nhật trễ. D12 (đột biến): GRV từ cache, không qua append.
                    PxReq::Grv if bugs.k6 || bugs.d12 => PxResp::Grv(committed.get()),
                    PxReq::Grv => {
                        let (otx, orx) = oneshot::channel();
                        submit(&tx, Req::Grv(otx), orx).await
                    }
                    // NỢ (ADR-0018, mục Nợ): không kiểm trần key/value ở đây; batch có key > `MAX_KEY` hoặc value > `MAX_VALUE`
                    // làm storage panic mỗi lần flush/restart. Chỉ client kiểm. Xoá khi proxy trả lỗi có kiểu cho batch vượt
                    // trần (M4) hoặc khi có client không đi qua `vanta_kv::client`.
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
                        submit(&tx, Req::Commit(job), orx).await
                    }
                }
            }
        }
    });
    let core = core(rx, p, (!p.open).then_some(open_rx), committed, bugs);
    match select2(Box::pin(core), Box::pin(serving)).await {
        Either::Left(r) => r,
        Either::Right(()) => Ok(()),
    }
}
