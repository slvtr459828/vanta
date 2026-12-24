//! Log server bền (ADR-0017 R1/R3 bước 2-4, `docs/m2a-messages.md`, `docs/api-stubs/m2-log-server.md`).
//!
//! - **Segment theo gen**, không bao giờ cắt hay ghi lại tại chỗ. Mỗi segment có `{prev_gen, prefix_rv}`: tiền tố là
//!   segment `prev_gen` đọc tới `prefix_rv`, đệ quy tới gen gốc (chuỗi nhiều tầng g -> g+1 -> g+2).
//! - **Một writer task sở hữu file** (`writer.rs`): `Append`, `Lock`, `InitSegment`, `Copy`, `Retire` đi qua hàng đợi nên
//!   tuần tự với nhau. Append gom nhóm, ghi một lần, `sync`, kiểm `gen >= locked_gen` NGAY TRƯỚC khi ack.
//! - **`recover()` không cắt** (`recover.rs`): gặp byte sai ở bất kỳ đâu thì đặt cờ nghi ngờ, dừng chuỗi tại đó, không
//!   xoá gì. Sync mọi thứ vừa đọc trước khi trả lời ai.
//! - **Chỉ mục offset theo `v`** trong RAM (`Seg::ents`): `Pull`/`Fetch` đọc đúng đoạn cần, không quét lại file.
//! - **Giao cho storage** (`Pull`): chỉ phần `<= max KCV` đã nhận của chính segment; tiền tố `<= prefix_rv` chỉ giao sau
//!   `Append` đầu của segment (lúc đó KCV khởi đầu của proxy gen mới `>= RV` cho biết bước 6 của recovery đã xong).
//!   Trước đó segment có lịch sử (`prev_gen != 0` hoặc đã nhận `Copy`) trả `NotYet`.
//! - Trễ theo byte: `Pull`/`Fetch`/`Copy` chờ `bytes / THROUGHPUT` ở handler, sau khi writer đã trả lời (không chặn writer).
mod format;
mod recover;
mod writer;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use vanta_rt::sync::{Either, Notify, mpsc, oneshot, select2};
use vanta_rt::{Duration, File, IoBuf, IoError, Listener, crash_self, sleep, spawn};

use crate::BugFlags;
use crate::msg::{LogReq, LogResp};
use crate::rpc::serve;
use crate::types::{Batch, Gen, Version};
use format::decode_rec;
use writer::Cmd;

/// Thời gian tối đa một `pull` chờ batch mới. Nhỏ hơn timeout RPC (`crate::RPC_TIMEOUT`) để reply rỗng về kịp.
pub const PULL_WAIT: Duration = Duration::from_millis(50);

/// Băng thông giả lập của đĩa/mạng cho trễ theo byte (byte/giây). Đo ở phase 00 (`plans/261208-m2a-...`): chép một log
/// cỡ M2a mất cỡ chục ms, đủ để partition và crash chen vào giữa lúc chép.
pub const THROUGHPUT: u64 = 128 << 20;
/// Dưới ngưỡng này không chờ: một batch thường không thêm timer vào đường commit.
const DELAY_MIN_BYTES: u64 = 4096;
/// Một `Fetch` trả tối đa chừng này byte (luôn ít nhất một batch).
const FETCH_CHUNK: usize = 256 << 10;

/// Chỉ mục một record: `file` là chỉ số trong `Seg::files`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Ent {
    pub v: Version,
    pub prev: Version,
    pub file: u32,
    pub off: u64,
    pub len: u32,
}

pub(crate) struct SegFile {
    pub inc: u64,
    pub file: Rc<File>,
    /// Số record hợp lệ của chuỗi nằm trong file này (đưa vào bảng niêm phong của header kế tiếp).
    pub n: u64,
}

pub(crate) struct Seg {
    pub prev_gen: Gen,
    pub prefix_rv: Version,
    pub files: Vec<SegFile>,
    pub ents: Vec<Ent>,
    /// Chỉ mục file đang ghi và offset ghi kế tiếp; `None` = incarnation này chưa tạo file cho gen này (tạo lười).
    pub cur: Option<(u32, u64)>,
    /// Đã có record do `Append` (không tính `Copy`).
    pub started: bool,
    pub has_copy: bool,
    pub kcv_max: Version,
    /// Cờ nghi ngờ của chính segment (byte sai khi quét, header sai, thiếu file/record của chuỗi), lưu bền trong header.
    pub own_susp: bool,
}

impl Seg {
    pub fn end(&self) -> Version {
        self.ents.last().map_or(self.prefix_rv, |e| e.v)
    }

    /// Segment có lịch sử mà storage không được thấy trước `Append` đầu.
    pub fn has_history(&self) -> bool {
        self.prev_gen != 0 || self.has_copy
    }
}

pub(crate) struct State {
    /// Incarnation của process này: lớn hơn mọi `inc` có trên đĩa lúc boot.
    pub inc: u64,
    pub locked_gen: Gen,
    pub segs: BTreeMap<Gen, Seg>,
}

impl State {
    /// Gen mới nhất log biết (segment hoặc khoá).
    pub fn latest(&self) -> Gen {
        self.segs
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
            .max(self.locked_gen)
    }

    /// Chuỗi tiền tố của `gen` còn nguyên: mọi segment tồn tại và `end >= prefix_rv` của tầng trên nó.
    fn prefix_intact(&self, seg: &Seg) -> bool {
        if seg.prev_gen == 0 {
            return true;
        }
        match self.segs.get(&seg.prev_gen) {
            Some(p) => p.end() >= seg.prefix_rv && self.prefix_intact(p),
            None => false,
        }
    }

    /// Mốc đọc được liền mạch của `gen` qua cả chuỗi tiền tố (0 khi thiếu một segment trong chuỗi). Nhỏ hơn `Seg::end()`
    /// khi một tầng tiền tố mất đuôi: `Fetch` dừng ở lỗ, nên đây mới là `end` mà log giao được.
    pub fn readable_end(&self, generation: Gen) -> Version {
        parts(self, generation, Version::MAX, &mut Vec::new()).unwrap_or(0)
    }

    /// Log nghi ngờ segment `gen`: chính nó có byte sai, hoặc tiền tố của nó bị mất dữ liệu.
    pub fn suspicious(&self, generation: Gen) -> bool {
        self.segs
            .get(&generation)
            .is_none_or(|s| s.own_susp || !self.prefix_intact(s))
    }
}

pub(crate) struct Shared {
    pub st: RefCell<State>,
    pub grew: Notify,
    pub bugs: BugFlags,
    pub tx: mpsc::Sender<Cmd>,
}

/// Phục vụ log trên `listener` cho tới khi process chết. Recovery chạy trước khi nhận kết nối.
pub async fn run(listener: Listener, bugs: BugFlags) {
    run_inner(listener, bugs, false).await;
}

/// Như `run`, nhưng đĩa chưa có segment nào thì tạo segment gen 1 gốc (`prev_gen = 0`) trước khi nhận kết nối.
/// Dùng cho đường commit M1 (một log, chưa có master): phase 05a thay bằng `InitSegment` của master, bỏ hàm này.
pub async fn run_genesis(listener: Listener, bugs: BugFlags) {
    run_inner(listener, bugs, true).await;
}

/// Đĩa của máy hiện tại còn segment `generation` đọc được không (`recover` không cắt, không xoá). Oracle "kẹt hợp lệ" của
/// harness: chạy trong một process tạm trên máy của log, không phải trong chính log.
pub async fn readable_on_disk(generation: Gen) -> vanta_rt::IoResult<bool> {
    let st = recover::recover(BugFlags::default()).await?;
    Ok(st.segs.contains_key(&generation))
}

async fn run_inner(listener: Listener, bugs: BugFlags, genesis: bool) {
    let (tx, rx) = mpsc::channel(256);
    let Ok(st) = recover::recover(bugs).await else {
        // Process chết giữa recovery: không có gì để phục vụ.
        return std::future::pending().await;
    };
    let sh = Rc::new(Shared {
        st: RefCell::new(st),
        grew: Notify::new(),
        bugs,
        tx,
    });
    if genesis && sh.st.borrow().segs.is_empty() {
        match writer::init_segment(&sh, 1, 0, 0).await {
            Ok(LogResp::Ok) => {}
            Ok(_) => return std::future::pending().await,
            Err(e) => {
                writer::io_failed(e).await;
                return std::future::pending().await;
            }
        }
    }
    let _ = spawn(writer::run(Rc::clone(&sh), rx));
    serve(listener, move |q: LogReq| {
        let sh = Rc::clone(&sh);
        async move { handle(sh, q).await }
    })
    .await;
}

async fn via_writer(sh: &Shared, make: impl FnOnce(oneshot::Sender<LogResp>) -> Cmd) -> LogResp {
    let (tx, rx) = oneshot::channel();
    if sh.tx.send(make(tx)).await.is_err() {
        std::future::pending::<()>().await;
    }
    match rx.await {
        Ok(r) => r,
        // Writer chết cùng process: không ai còn nghe câu trả lời này.
        Err(_) => std::future::pending().await,
    }
}

async fn delay(bytes: usize) {
    let b = bytes as u64;
    if b >= DELAY_MIN_BYTES {
        sleep(Duration::from_nanos(
            b.saturating_mul(1_000_000_000) / THROUGHPUT,
        ))
        .await;
    }
}

async fn handle(sh: Rc<Shared>, q: LogReq) -> LogResp {
    match q {
        LogReq::Append {
            generation,
            prev,
            v,
            kcv,
            slices,
        } => {
            via_writer(&sh, |tx| Cmd::Append {
                generation,
                prev,
                v,
                kcv,
                slices,
                tx,
            })
            .await
        }
        LogReq::Pull {
            generation,
            from,
            max_bytes,
        } => {
            pull(
                &sh,
                generation,
                from,
                usize::try_from(max_bytes).unwrap_or(usize::MAX),
            )
            .await
        }
        // D4 (đột biến, nửa thứ nhất): khoá xử lý ngay tại handler, không xếp sau nhóm Append đang bay.
        LogReq::Lock { generation, of_gen } if sh.bugs.d4 => {
            match writer::lock(&sh, generation, of_gen) {
                Ok(r) => r,
                Err(e) => {
                    writer::io_failed(e).await;
                    std::future::pending().await
                }
            }
        }
        LogReq::Lock { generation, of_gen } => {
            via_writer(&sh, |tx| Cmd::Lock {
                generation,
                of_gen,
                tx,
            })
            .await
        }
        LogReq::Fetch { of_gen, from, to } => fetch(&sh, of_gen, from, to).await,
        LogReq::InitSegment {
            generation,
            prev_gen,
            prefix_rv,
        } => {
            via_writer(&sh, |tx| Cmd::Init {
                generation,
                prev_gen,
                prefix_rv,
                tx,
            })
            .await
        }
        LogReq::Retire { generation } => via_writer(&sh, |tx| Cmd::Retire { generation, tx }).await,
        LogReq::Copy {
            generation,
            from,
            chunk,
            last,
        } => {
            let bytes: usize = chunk.iter().map(crate::types::batch_wire_len).sum();
            let r = via_writer(&sh, |tx| Cmd::Copy {
                generation,
                from,
                chunk,
                last,
                tx,
            })
            .await;
            delay(bytes).await;
            r
        }
    }
}

// ---------------------------------------------------------------- đọc: Pull / Fetch

/// Một đoạn record liền nhau trong một file: đọc bằng một `read_at`.
struct Run {
    key: (Gen, u32),
    file: Rc<File>,
    off: u64,
    /// Offset ngay sau record cuối của đoạn (để nối record kế tiếp nếu liền).
    next: u64,
    /// Độ dài từng record trong đoạn, theo thứ tự.
    lens: Vec<u32>,
}

struct Plan {
    runs: Vec<Run>,
    last_version: Version,
}

/// Các đoạn `(gen, upto)` cần đọc để dựng tầng của `gen`: chuỗi tiền tố trước (mỗi tầng giới hạn `<= prefix_rv` của tầng
/// trên nó), rồi phần riêng của segment tới `upto`. `Err` khi thiếu một segment trong chuỗi; `Ok(reach)` là mốc liền mạch
/// đọc được (`< upto` khi một tầng mất đuôi).
fn parts(
    st: &State,
    generation: Gen,
    upto: Version,
    out: &mut Vec<(Gen, Version)>,
) -> Result<Version, ()> {
    let seg = st.segs.get(&generation).ok_or(())?;
    if seg.prev_gen != 0 {
        let b = seg.prefix_rv.min(upto);
        let reach = parts(st, seg.prev_gen, b, out)?;
        if reach < b {
            // Tầng tiền tố mất đuôi (log nghi ngờ sau xé/lật bit): không đọc nối qua lỗ hổng.
            return Ok(reach);
        }
    }
    let reach = upto.min(seg.end());
    out.push((generation, reach));
    Ok(reach)
}

/// Dựng kế hoạch đọc `(from, upto]` của tầng `gen`, tối đa khoảng `max_bytes` (luôn ít nhất một record nếu có).
fn plan(
    st: &State,
    generation: Gen,
    from: Version,
    upto: Version,
    max_bytes: usize,
) -> Result<(Vec<Run>, Version), ()> {
    let mut ps = Vec::new();
    let reach = parts(st, generation, upto, &mut ps)?;
    let mut runs: Vec<Run> = Vec::new();
    let (mut size, mut count) = (0usize, 0usize);
    'all: for (g, hi_v) in ps {
        let seg = &st.segs[&g];
        let lo = seg.ents.partition_point(|e| e.v <= from);
        let hi = seg.ents.partition_point(|e| e.v <= hi_v);
        for e in seg.ents.get(lo..hi).unwrap_or(&[]) {
            if count > 0 && size + e.len as usize > max_bytes {
                break 'all;
            }
            size += e.len as usize;
            count += 1;
            match runs.last_mut() {
                Some(r) if r.key == (g, e.file) && r.next == e.off => {
                    r.next += u64::from(e.len);
                    r.lens.push(e.len);
                }
                _ => runs.push(Run {
                    key: (g, e.file),
                    file: Rc::clone(&seg.files[e.file as usize].file),
                    off: e.off,
                    next: e.off + u64::from(e.len),
                    lens: vec![e.len],
                }),
            }
        }
    }
    Ok((runs, reach))
}

async fn read_runs(runs: Vec<Run>) -> Vec<Batch> {
    let mut out = Vec::new();
    for r in runs {
        let total: usize = r.lens.iter().map(|l| *l as usize).sum();
        let (res, buf) = r.file.read_at(IoBuf::zeroed(total), r.off).await;
        match res {
            Ok(n) if n == total => {}
            // Process đang chết: không bao giờ trả lời.
            Err(IoError::Dead) => std::future::pending().await,
            // Đọc lỗi hay ngắn: đĩa đổi dưới chân. Không trả batch thiếu; lần khởi động sau quét lại và đặt cờ nghi ngờ.
            _ => match crash_self("log đọc lại record đã lập chỉ mục bị lỗi").await {},
        }
        let mut at = 0;
        for l in r.lens {
            let Some(batch) = decode_rec(&buf[at..at + l as usize]) else {
                match crash_self("log đọc lại record đã lập chỉ mục bị hỏng").await {}
            };
            out.push(batch);
            at += l as usize;
        }
    }
    out
}

fn wire_bytes(bs: &[Batch]) -> usize {
    bs.iter().map(crate::types::batch_wire_len).sum()
}

/// Kế hoạch của một `Pull`: `Err(resp)` là câu trả lời ngay (`NotYet`, `WrongGen`).
fn pull_plan(
    st: &State,
    d6: bool,
    generation: Gen,
    from: Version,
    max_bytes: usize,
) -> Result<Plan, LogResp> {
    let wrong = || LogResp::WrongGen {
        generation: st.latest(),
    };
    let seg = st.segs.get(&generation).ok_or_else(wrong)?;
    if !seg.started && seg.has_history() {
        return Err(LogResp::NotYet);
    }
    // Phần riêng của segment: chỉ `<= max KCV` đã nhận. Tiền tố `<= prefix_rv` chỉ sau `Append` đầu.
    let limit = if d6 {
        // D6 (đột biến): giao cả phần chưa chắc chắn (`> KCV`).
        seg.end()
    } else if seg.started {
        seg.kcv_max.max(seg.prefix_rv)
    } else {
        seg.kcv_max
    };
    let (runs, reach) = plan(st, generation, from, limit, max_bytes).map_err(|()| wrong())?;
    Ok(Plan {
        runs,
        last_version: reach.min(seg.end()).min(limit),
    })
}

async fn pull(sh: &Shared, generation: Gen, from: Version, max_bytes: usize) -> LogResp {
    let mut timer = Box::pin(sleep(PULL_WAIT));
    loop {
        // Dựng kế hoạch rồi đăng ký chờ trong cùng một lượt poll: không có task nào chen vào giữa nên không mất đánh thức.
        let p = match pull_plan(&sh.st.borrow(), sh.bugs.d6, generation, from, max_bytes) {
            Ok(p) => p,
            Err(r) => return r,
        };
        if !p.runs.is_empty() {
            let batches = read_runs(p.runs).await;
            delay(wire_bytes(&batches)).await;
            return LogResp::Batches {
                generation,
                last_version: p.last_version,
                batches,
            };
        }
        if let Either::Right(()) = select2(Box::pin(sh.grew.notified()), &mut timer).await {
            return LogResp::Batches {
                generation,
                last_version: p.last_version,
                batches: Vec::new(),
            };
        }
    }
}

async fn fetch(sh: &Shared, of_gen: Gen, from: Version, to: Version) -> LogResp {
    let (runs, end) = {
        let st = sh.st.borrow();
        let Some(seg) = st.segs.get(&of_gen) else {
            return LogResp::WrongGen {
                generation: st.latest(),
            };
        };
        let end = seg.end();
        match plan(&st, of_gen, from, to.min(end), FETCH_CHUNK) {
            Ok((r, _)) => (r, end),
            Err(()) => {
                return LogResp::WrongGen {
                    generation: st.latest(),
                };
            }
        }
    };
    let batches = read_runs(runs).await;
    delay(wire_bytes(&batches)).await;
    LogResp::Batches {
        generation: of_gen,
        last_version: end,
        batches,
    }
}
