//! Message của đường transaction M1 (ADR-0015, ADR-0013 D2). Mỗi RPC có một cặp request/response kiểu domain, tự
//! `encode`/`decode` (không DTO); `kind: u16` ở header frame chọn biến thể. Bảng kind (không trùng nhau giữa các cặp
//! để một frame lạc sang nhầm cặp cho `BadKind`, không ra message giả):
//!
//! | RPC | request | response |
//! |---|---|---|
//! | sequencer `get_version` | 1 | 2 |
//! | log `append` / `pull` | 10 / 11 | 12 ack, 13 gap, 14 conflict, 15 batches |
//! | log `lock` / `fetch` / `init_segment` / `retire` / `copy` | 50 / 51 / 52 / 53 / 54 | 55 locked, 56 wrong_gen, 57 locked_ok, 58 not_yet, 59 ok, 60 ok_end |
//! | storage `get` / `get_range` | 20 / 21 | 22 value, 23 range, 24 future_version |
//! | proxy `grv` / `commit` / `open` | 30 / 31 / 38 | 32 grv, 33 committed, 34 conflict, 35 too_old, 39 opened |
//! | resolver `resolve` | 40 | 41 resolved, 42 rejected |
//! | coordinator `read` / `write` / `peek` | 70 / 71 / 72 | 73 value (read, peek), 74 ok, 75 rejected, 76 corrupt |
//! | worker `recruit` | 80 | 81 recruited |
//!
//! Mọi danh sách khai báo số phần tử và được so với số byte còn lại TRƯỚC khi cấp phát (`get_list`). Golden fixture ở
//! `tests` khoá từng byte; đổi byte của message đã có = tăng `FORMAT_EPOCH` + sửa bảng.
use vanta_io::codec::{DecodeError, Reader, Writer};

use vanta_rt::Addr;

use crate::core_state::{get_addr, put_addr};
use crate::rpc::Message;
use crate::types::{
    Batch, ConflictTxn, Decision, Gen, Key, KeyRange, Mutation, TxnSlice, Value, Version,
};

type R<'a> = Reader<'a>;
type D<T> = Result<T, DecodeError>;

fn put_len(w: &mut Writer, n: usize) {
    w.u32(u32::try_from(n).expect("list fits u32"));
}

/// Danh sách `[n: u32][phần tử]*`. `min` = số byte tối thiểu của một phần tử; `n * min` phải vừa số byte còn lại, nên
/// kẻ tấn công không chọn được kích thước cấp phát.
fn get_list<T>(r: &mut R<'_>, min: usize, mut f: impl FnMut(&mut R<'_>) -> D<T>) -> D<Vec<T>> {
    let n = usize::try_from(r.u32()?).map_err(|_| DecodeError::Truncated)?;
    if n.checked_mul(min).is_none_or(|need| need > r.remaining()) {
        return Err(DecodeError::Truncated);
    }
    let mut v = Vec::with_capacity(n);
    for _ in 0..n {
        v.push(f(r)?);
    }
    Ok(v)
}

fn put_range(w: &mut Writer, k: &KeyRange) {
    w.bytes(&k.begin).bytes(&k.end);
}
fn get_range(r: &mut R<'_>) -> D<KeyRange> {
    Ok(KeyRange {
        begin: r.bytes()?.to_vec(),
        end: r.bytes()?.to_vec(),
    })
}

fn put_mutation(w: &mut Writer, m: &Mutation) {
    match m {
        Mutation::Set(k, v) => {
            w.u8(0).bytes(k).bytes(v);
        }
        Mutation::ClearRange(k) => {
            w.u8(1);
            put_range(w, k);
        }
    }
}
fn get_mutation(r: &mut R<'_>) -> D<Mutation> {
    match r.u8()? {
        0 => Ok(Mutation::Set(r.bytes()?.to_vec(), r.bytes()?.to_vec())),
        1 => Ok(Mutation::ClearRange(get_range(r)?)),
        t => Err(DecodeError::BadTag(t)),
    }
}

fn put_slice(w: &mut Writer, s: &TxnSlice) {
    put_len(w, s.len());
    s.iter().for_each(|m| put_mutation(w, m));
}
fn get_slice(r: &mut R<'_>) -> D<TxnSlice> {
    get_list(r, 9, get_mutation)
}

pub(crate) fn put_slices(w: &mut Writer, s: &[TxnSlice]) {
    put_len(w, s.len());
    s.iter().for_each(|x| put_slice(w, x));
}
pub(crate) fn get_slices(r: &mut R<'_>) -> D<Vec<TxnSlice>> {
    get_list(r, 4, get_slice)
}

fn put_ranges(w: &mut Writer, v: &[KeyRange]) {
    put_len(w, v.len());
    v.iter().for_each(|k| put_range(w, k));
}
fn get_ranges(r: &mut R<'_>) -> D<Vec<KeyRange>> {
    get_list(r, 8, get_range)
}

// ---------------------------------------------------------------- sequencer

/// `get_version(req_id)`: idempotent, retry cùng `req_id` nhận lại đúng `(prev, v)` (ADR-0015 V1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeqReq {
    pub req_id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeqResp {
    pub prev: Version,
    pub v: Version,
}

impl Message for SeqReq {
    fn kind(&self) -> u16 {
        1
    }
    fn encode(&self, w: &mut Writer) {
        w.u64(self.req_id);
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            1 => Ok(SeqReq { req_id: r.u64()? }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

impl Message for SeqResp {
    fn kind(&self) -> u16 {
        2
    }
    fn encode(&self, w: &mut Writer) {
        w.u64(self.prev).u64(self.v);
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            2 => Ok(SeqResp {
                prev: r.u64()?,
                v: r.u64()?,
            }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

// ---------------------------------------------------------------- log

/// Request của log server bền (ADR-0017 R1/R3, `docs/m2a-messages.md`). Mọi message mang `gen` (hoặc `of_gen`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogReq {
    /// Nối batch `(gen, prev, v)`. `kcv` là KCV của proxy lúc gửi. Retry cùng danh tính là hợp lệ (ack lại, không ghi).
    Append {
        generation: Gen,
        prev: Version,
        v: Version,
        kcv: Version,
        slices: Vec<TxnSlice>,
    },
    /// Các batch có version > `from` mà log được phép giao, nguyên vẹn, tối đa khoảng `max_bytes` (luôn ít nhất một
    /// batch nếu có). Không có gì mới thì server chờ (long-poll) rồi trả rỗng kèm `last_version`.
    Pull {
        generation: Gen,
        from: Version,
        max_bytes: u32,
    },
    /// Master khoá: từ giờ `Append` gen `< gen` bị từ chối. Trả `end` và cờ nghi ngờ của segment `of_gen`.
    Lock { generation: Gen, of_gen: Gen },
    /// Đọc `(from, to]` của segment `of_gen` trên log đã khoá, không qua giới hạn KCV, chỉ `<= end`.
    Fetch {
        of_gen: Gen,
        from: Version,
        to: Version,
    },
    /// Tạo segment gen mới: tiền tố là segment `prev_gen` đọc tới `prefix_rv` (`prev_gen = 0`: không tiền tố).
    InitSegment {
        generation: Gen,
        prev_gen: Gen,
        prefix_rv: Version,
    },
    /// Xoá segment gen `< gen` không còn là tiền tố (bắc cầu) của segment gen `>= gen`.
    Retire { generation: Gen },
    /// Chép lịch sử vào segment `gen`: `chunk` là các batch liền nhau, batch đầu có `prev == from`. `last` đánh dấu chunk
    /// cuối: trả `OkEnd{end}` sau khi đã sync.
    Copy {
        generation: Gen,
        from: Version,
        chunk: Vec<Batch>,
        last: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogResp {
    Ack {
        generation: Gen,
        v: Version,
    },
    /// `prev` vượt `end` của segment: lỗ hổng trong chuỗi, từ chối; bên gửi gửi lại từ `end`.
    Gap {
        end: Version,
    },
    /// Batch trái với log (cùng `v` khác `prev`, `prev < end` mà không phải batch đã có): bug giao thức, không im lặng.
    Conflict,
    Batches {
        generation: Gen,
        last_version: Version,
        batches: Vec<Batch>,
    },
    /// Segment đã bị khoá bởi gen `> gen` của request.
    Locked {
        locked_gen: Gen,
    },
    /// Log không giữ segment của request; `gen` là gen mới nhất log biết.
    WrongGen {
        generation: Gen,
    },
    LockedOk {
        end: Version,
        suspicious: bool,
    },
    /// Segment gen mới chưa nhận `Append` đầu: chưa giao gì (tiền tố `<= RV` chỉ giao sau đó).
    NotYet,
    Ok,
    OkEnd {
        end: Version,
    },
}

fn put_batches(w: &mut Writer, batches: &[Batch]) {
    put_len(w, batches.len());
    for (v, slices) in batches {
        w.u64(*v);
        put_slices(w, slices);
    }
}
fn get_batches(r: &mut R<'_>) -> D<Vec<Batch>> {
    get_list(r, 12, |r| Ok((r.u64()?, get_slices(r)?)))
}

fn get_bool(r: &mut R<'_>) -> D<bool> {
    match r.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        t => Err(DecodeError::BadTag(t)),
    }
}

impl Message for LogReq {
    fn kind(&self) -> u16 {
        match self {
            LogReq::Append { .. } => 10,
            LogReq::Pull { .. } => 11,
            LogReq::Lock { .. } => 50,
            LogReq::Fetch { .. } => 51,
            LogReq::InitSegment { .. } => 52,
            LogReq::Retire { .. } => 53,
            LogReq::Copy { .. } => 54,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            LogReq::Append {
                generation,
                prev,
                v,
                kcv,
                slices,
            } => {
                w.u64(*generation).u64(*prev).u64(*v).u64(*kcv);
                put_slices(w, slices);
            }
            LogReq::Pull {
                generation,
                from,
                max_bytes,
            } => {
                w.u64(*generation).u64(*from).u32(*max_bytes);
            }
            LogReq::Lock { generation, of_gen } => {
                w.u64(*generation).u64(*of_gen);
            }
            LogReq::Fetch { of_gen, from, to } => {
                w.u64(*of_gen).u64(*from).u64(*to);
            }
            LogReq::InitSegment {
                generation,
                prev_gen,
                prefix_rv,
            } => {
                w.u64(*generation).u64(*prev_gen).u64(*prefix_rv);
            }
            LogReq::Retire { generation } => {
                w.u64(*generation);
            }
            LogReq::Copy {
                generation,
                from,
                chunk,
                last,
            } => {
                w.u64(*generation).u64(*from).u8(u8::from(*last));
                put_batches(w, chunk);
            }
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            10 => Ok(LogReq::Append {
                generation: r.u64()?,
                prev: r.u64()?,
                v: r.u64()?,
                kcv: r.u64()?,
                slices: get_slices(r)?,
            }),
            11 => Ok(LogReq::Pull {
                generation: r.u64()?,
                from: r.u64()?,
                max_bytes: r.u32()?,
            }),
            50 => Ok(LogReq::Lock {
                generation: r.u64()?,
                of_gen: r.u64()?,
            }),
            51 => Ok(LogReq::Fetch {
                of_gen: r.u64()?,
                from: r.u64()?,
                to: r.u64()?,
            }),
            52 => Ok(LogReq::InitSegment {
                generation: r.u64()?,
                prev_gen: r.u64()?,
                prefix_rv: r.u64()?,
            }),
            53 => Ok(LogReq::Retire {
                generation: r.u64()?,
            }),
            54 => Ok(LogReq::Copy {
                generation: r.u64()?,
                from: r.u64()?,
                last: get_bool(r)?,
                chunk: get_batches(r)?,
            }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

impl Message for LogResp {
    fn kind(&self) -> u16 {
        match self {
            LogResp::Ack { .. } => 12,
            LogResp::Gap { .. } => 13,
            LogResp::Conflict => 14,
            LogResp::Batches { .. } => 15,
            LogResp::Locked { .. } => 55,
            LogResp::WrongGen { .. } => 56,
            LogResp::LockedOk { .. } => 57,
            LogResp::NotYet => 58,
            LogResp::Ok => 59,
            LogResp::OkEnd { .. } => 60,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            LogResp::Conflict | LogResp::NotYet | LogResp::Ok => {}
            LogResp::Ack { generation, v } => {
                w.u64(*generation).u64(*v);
            }
            LogResp::Gap { end } | LogResp::OkEnd { end } => {
                w.u64(*end);
            }
            LogResp::Batches {
                generation,
                last_version,
                batches,
            } => {
                w.u64(*generation).u64(*last_version);
                put_batches(w, batches);
            }
            LogResp::Locked { locked_gen } => {
                w.u64(*locked_gen);
            }
            LogResp::WrongGen { generation } => {
                w.u64(*generation);
            }
            LogResp::LockedOk { end, suspicious } => {
                w.u64(*end).u8(u8::from(*suspicious));
            }
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            12 => Ok(LogResp::Ack {
                generation: r.u64()?,
                v: r.u64()?,
            }),
            13 => Ok(LogResp::Gap { end: r.u64()? }),
            14 => Ok(LogResp::Conflict),
            15 => Ok(LogResp::Batches {
                generation: r.u64()?,
                last_version: r.u64()?,
                batches: get_batches(r)?,
            }),
            55 => Ok(LogResp::Locked {
                locked_gen: r.u64()?,
            }),
            56 => Ok(LogResp::WrongGen {
                generation: r.u64()?,
            }),
            57 => Ok(LogResp::LockedOk {
                end: r.u64()?,
                suspicious: get_bool(r)?,
            }),
            58 => Ok(LogResp::NotYet),
            59 => Ok(LogResp::Ok),
            60 => Ok(LogResp::OkEnd { end: r.u64()? }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

// ---------------------------------------------------------------- storage

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StReq {
    Get {
        key: Key,
        rv: Version,
    },
    /// Tối đa `limit` cặp trong `range` theo thứ tự key tăng, tại `rv`.
    GetRange {
        range: KeyRange,
        rv: Version,
        limit: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StResp {
    Value(Option<Value>),
    Range(Vec<(Key, Value)>),
    /// Storage chưa áp tới `rv` sau một timeout (ADR-0015 V5): lỗi đọc, client abort transaction.
    FutureVersion,
}

impl Message for StReq {
    fn kind(&self) -> u16 {
        match self {
            StReq::Get { .. } => 20,
            StReq::GetRange { .. } => 21,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            StReq::Get { key, rv } => {
                w.bytes(key).u64(*rv);
            }
            StReq::GetRange { range, rv, limit } => {
                put_range(w, range);
                w.u64(*rv).u32(*limit);
            }
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            20 => Ok(StReq::Get {
                key: r.bytes()?.to_vec(),
                rv: r.u64()?,
            }),
            21 => Ok(StReq::GetRange {
                range: get_range(r)?,
                rv: r.u64()?,
                limit: r.u32()?,
            }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

impl Message for StResp {
    fn kind(&self) -> u16 {
        match self {
            StResp::Value(_) => 22,
            StResp::Range(_) => 23,
            StResp::FutureVersion => 24,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            StResp::Value(None) => {
                w.u8(0);
            }
            StResp::Value(Some(v)) => {
                w.u8(1).bytes(v);
            }
            StResp::Range(rows) => {
                put_len(w, rows.len());
                for (k, v) in rows {
                    w.bytes(k).bytes(v);
                }
            }
            StResp::FutureVersion => {}
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            22 => match r.u8()? {
                0 => Ok(StResp::Value(None)),
                1 => Ok(StResp::Value(Some(r.bytes()?.to_vec()))),
                t => Err(DecodeError::BadTag(t)),
            },
            23 => Ok(StResp::Range(get_list(r, 8, |r| {
                Ok((r.bytes()?.to_vec(), r.bytes()?.to_vec()))
            })?)),
            24 => Ok(StResp::FutureVersion),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

// ---------------------------------------------------------------- proxy

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PxReq {
    Grv,
    /// Master báo "mở" (R3 bước 8): từ đây proxy mới chạy `core`. Idempotent.
    Open,
    /// `reads` và `wranges` là conflict range tường minh (đi tới resolver); `writes` theo thứ tự ghi.
    Commit {
        rv: Version,
        reads: Vec<KeyRange>,
        writes: TxnSlice,
        wranges: Vec<KeyRange>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PxResp {
    Grv(Version),
    Committed {
        cv: Version,
        idx: u32,
    },
    /// Decision của resolver: transaction không vào log (V5: chắc chắn chưa commit).
    Conflict,
    TooOld,
    Opened,
}

impl Message for PxReq {
    fn kind(&self) -> u16 {
        match self {
            PxReq::Grv => 30,
            PxReq::Commit { .. } => 31,
            PxReq::Open => 38,
        }
    }
    fn encode(&self, w: &mut Writer) {
        if let PxReq::Commit {
            rv,
            reads,
            writes,
            wranges,
        } = self
        {
            w.u64(*rv);
            put_ranges(w, reads);
            put_slice(w, writes);
            put_ranges(w, wranges);
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            30 => Ok(PxReq::Grv),
            38 => Ok(PxReq::Open),
            31 => Ok(PxReq::Commit {
                rv: r.u64()?,
                reads: get_ranges(r)?,
                writes: get_slice(r)?,
                wranges: get_ranges(r)?,
            }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

impl Message for PxResp {
    fn kind(&self) -> u16 {
        match self {
            PxResp::Grv(_) => 32,
            PxResp::Committed { .. } => 33,
            PxResp::Conflict => 34,
            PxResp::TooOld => 35,
            PxResp::Opened => 39,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            PxResp::Grv(v) => {
                w.u64(*v);
            }
            PxResp::Committed { cv, idx } => {
                w.u64(*cv).u32(*idx);
            }
            PxResp::Conflict | PxResp::TooOld | PxResp::Opened => {}
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            32 => Ok(PxResp::Grv(r.u64()?)),
            33 => Ok(PxResp::Committed {
                cv: r.u64()?,
                idx: r.u32()?,
            }),
            34 => Ok(PxResp::Conflict),
            35 => Ok(PxResp::TooOld),
            39 => Ok(PxResp::Opened),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

// ---------------------------------------------------------------- resolver

fn put_conflict_txn(w: &mut Writer, t: &ConflictTxn) {
    w.u64(t.rv);
    put_ranges(w, &t.reads);
    put_ranges(w, &t.writes);
}
fn get_conflict_txn(r: &mut R<'_>) -> D<ConflictTxn> {
    Ok(ConflictTxn {
        rv: r.u64()?,
        reads: get_ranges(r)?,
        writes: get_ranges(r)?,
    })
}

fn put_verdict(w: &mut Writer, v: Decision) {
    w.u8(match v {
        Decision::Accepted => 0,
        Decision::Conflict => 1,
        Decision::TooOld => 2,
    });
}
fn get_verdict(r: &mut R<'_>) -> D<Decision> {
    match r.u8()? {
        0 => Ok(Decision::Accepted),
        1 => Ok(Decision::Conflict),
        2 => Ok(Decision::TooOld),
        t => Err(DecodeError::BadTag(t)),
    }
}

/// Batch `v` sau `prev` cho resolver. Retry cùng `(prev, v, txns)` là hợp lệ: resolver trả lại đúng kết quả cũ.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RsReq {
    Resolve {
        prev: Version,
        v: Version,
        txns: Vec<ConflictTxn>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RsResp {
    /// Một decision mỗi transaction, theo thứ tự `idx` của request.
    Resolved(Vec<Decision>),
    /// Batch trái với chuỗi của resolver (cùng `v` khác nội dung, `v` cũ hơn kết quả đang giữ, `prev` không khớp):
    /// bug giao thức, không im lặng.
    Rejected,
}

impl Message for RsReq {
    fn kind(&self) -> u16 {
        40
    }
    fn encode(&self, w: &mut Writer) {
        let RsReq::Resolve { prev, v, txns } = self;
        w.u64(*prev).u64(*v);
        put_len(w, txns.len());
        txns.iter().for_each(|t| put_conflict_txn(w, t));
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            40 => Ok(RsReq::Resolve {
                prev: r.u64()?,
                v: r.u64()?,
                txns: get_list(r, 16, get_conflict_txn)?,
            }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

impl Message for RsResp {
    fn kind(&self) -> u16 {
        match self {
            RsResp::Resolved(_) => 41,
            RsResp::Rejected => 42,
        }
    }
    fn encode(&self, w: &mut Writer) {
        if let RsResp::Resolved(vs) = self {
            put_len(w, vs.len());
            vs.iter().for_each(|v| put_verdict(w, *v));
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            41 => Ok(RsResp::Resolved(get_list(r, 1, get_verdict)?)),
            42 => Ok(RsResp::Rejected),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

// ---------------------------------------------------------------- coordinator

/// Gen của quorum register (ADR-0017). Kiểu dùng chung với `coord::Gen`.
type CGen = u64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoordReq {
    Read {
        g: CGen,
    },
    /// `value` không quá `coord::MAX_VALUE`; decode từ chối lớn hơn (một slot đĩa chứa vừa).
    Write {
        g: CGen,
        value: Vec<u8>,
    },
    Peek,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoordResp {
    /// Đáp `Read` và `Peek`: `value_gen = 0` + `value` rỗng khi chưa có giá trị.
    Value {
        value_gen: CGen,
        value: Vec<u8>,
    },
    Ok,
    Rejected {
        promised_gen: CGen,
    },
    Corrupt,
}

impl Message for CoordReq {
    fn kind(&self) -> u16 {
        match self {
            CoordReq::Read { .. } => 70,
            CoordReq::Write { .. } => 71,
            CoordReq::Peek => 72,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            CoordReq::Read { g } => {
                w.u64(*g);
            }
            CoordReq::Write { g, value } => {
                w.u64(*g).bytes(value);
            }
            CoordReq::Peek => {}
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            70 => Ok(CoordReq::Read { g: r.u64()? }),
            71 => Ok(CoordReq::Write {
                g: r.u64()?,
                value: get_value(r)?,
            }),
            72 => Ok(CoordReq::Peek),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

fn get_value(r: &mut R<'_>) -> D<Vec<u8>> {
    let b = r.bytes()?;
    if b.len() > crate::coord::MAX_VALUE {
        return Err(DecodeError::Truncated);
    }
    Ok(b.to_vec())
}

impl Message for CoordResp {
    fn kind(&self) -> u16 {
        match self {
            CoordResp::Value { .. } => 73,
            CoordResp::Ok => 74,
            CoordResp::Rejected { .. } => 75,
            CoordResp::Corrupt => 76,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            CoordResp::Value { value_gen, value } => {
                w.u64(*value_gen).bytes(value);
            }
            CoordResp::Rejected { promised_gen } => {
                w.u64(*promised_gen);
            }
            CoordResp::Ok | CoordResp::Corrupt => {}
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            73 => Ok(CoordResp::Value {
                value_gen: r.u64()?,
                value: get_value(r)?,
            }),
            74 => Ok(CoordResp::Ok),
            75 => Ok(CoordResp::Rejected {
                promised_gen: r.u64()?,
            }),
            76 => Ok(CoordResp::Corrupt),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

// ---------------------------------------------------------------- worker

/// Vai trò một worker dựng được. `u8` trên dây.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Role {
    /// Master kiêm sequencer của gen.
    Master = 0,
    Proxy = 1,
    Resolver = 2,
    Log = 3,
    Storage = 4,
}

impl Role {
    pub const ALL: [Role; 5] = [
        Role::Master,
        Role::Proxy,
        Role::Resolver,
        Role::Log,
        Role::Storage,
    ];

    fn from_u8(t: u8) -> D<Role> {
        Role::ALL
            .get(usize::from(t))
            .copied()
            .ok_or(DecodeError::BadTag(t))
    }
}

/// `Recruit`: dựng `role` của `generation` thành một process riêng. `arg` và `addrs` là tham số theo vai trò (xem
/// `worker.rs`); worker chỉ chuyển tiếp, không hiểu.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkerReq {
    Recruit {
        role: Role,
        generation: Gen,
        arg: u64,
        addrs: Vec<Addr>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkerResp {
    Recruited { addr: Addr },
}

impl Message for WorkerReq {
    fn kind(&self) -> u16 {
        80
    }
    fn encode(&self, w: &mut Writer) {
        let WorkerReq::Recruit {
            role,
            generation,
            arg,
            addrs,
        } = self;
        w.u8(*role as u8).u64(*generation).u64(*arg);
        put_len(w, addrs.len());
        addrs.iter().for_each(|a| put_addr(w, *a));
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            80 => Ok(WorkerReq::Recruit {
                role: Role::from_u8(r.u8()?)?,
                generation: r.u64()?,
                arg: r.u64()?,
                addrs: get_list(r, 6, get_addr)?,
            }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

impl Message for WorkerResp {
    fn kind(&self) -> u16 {
        81
    }
    fn encode(&self, w: &mut Writer) {
        let WorkerResp::Recruited { addr } = self;
        put_addr(w, *addr);
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            81 => Ok(WorkerResp::Recruited { addr: get_addr(r)? }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

/// Kênh điều khiển (phase 06a, ADR-0017 R5): `Hb` là nhịp tim master↔role và master→candidate (`step` = bước recovery
/// đang chạy, 0 khi đã `Opened`); `LogStuck` là proxy báo một log không ack trong `T_fd`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CtlReq {
    Hb { generation: Gen, step: u8 },
    LogStuck { generation: Gen, log: Addr },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CtlResp {
    HbAck {
        generation: Gen,
    },
    Ok,
    /// Bên nhận đã thuộc gen khác (cao hơn).
    WrongGen {
        generation: Gen,
    },
}

impl Message for CtlReq {
    fn kind(&self) -> u16 {
        match self {
            CtlReq::Hb { .. } => 90,
            CtlReq::LogStuck { .. } => 92,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            CtlReq::Hb { generation, step } => {
                w.u64(*generation).u8(*step);
            }
            CtlReq::LogStuck { generation, log } => {
                w.u64(*generation);
                put_addr(w, *log);
            }
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            90 => Ok(CtlReq::Hb {
                generation: r.u64()?,
                step: r.u8()?,
            }),
            92 => Ok(CtlReq::LogStuck {
                generation: r.u64()?,
                log: get_addr(r)?,
            }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

impl Message for CtlResp {
    fn kind(&self) -> u16 {
        match self {
            CtlResp::HbAck { .. } => 91,
            CtlResp::Ok => 93,
            CtlResp::WrongGen { .. } => 56,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            CtlResp::HbAck { generation } | CtlResp::WrongGen { generation } => {
                w.u64(*generation);
            }
            CtlResp::Ok => {}
        }
    }
    fn decode(kind: u16, r: &mut R<'_>) -> D<Self> {
        match kind {
            91 => Ok(CtlResp::HbAck {
                generation: r.u64()?,
            }),
            93 => Ok(CtlResp::Ok),
            56 => Ok(CtlResp::WrongGen {
                generation: r.u64()?,
            }),
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

/// Mọi kind của từng cặp, cho `codec-fuzz-kv` (gọi decoder của MỌI kind, kể cả kind lạ).
pub const SEQ_REQ_KINDS: &[u16] = &[1];
pub const SEQ_RESP_KINDS: &[u16] = &[2];
pub const LOG_REQ_KINDS: &[u16] = &[10, 11, 50, 51, 52, 53, 54];
pub const LOG_RESP_KINDS: &[u16] = &[12, 13, 14, 15, 55, 56, 57, 58, 59, 60];
pub const ST_REQ_KINDS: &[u16] = &[20, 21];
pub const ST_RESP_KINDS: &[u16] = &[22, 23, 24];
pub const PX_REQ_KINDS: &[u16] = &[30, 31, 38];
pub const PX_RESP_KINDS: &[u16] = &[32, 33, 34, 35, 39];
pub const RS_REQ_KINDS: &[u16] = &[40];
pub const RS_RESP_KINDS: &[u16] = &[41, 42];
pub const COORD_REQ_KINDS: &[u16] = &[70, 71, 72];
pub const COORD_RESP_KINDS: &[u16] = &[73, 74, 75, 76];
pub const WORKER_REQ_KINDS: &[u16] = &[80];
pub const WORKER_RESP_KINDS: &[u16] = &[81];
pub const CTL_REQ_KINDS: &[u16] = &[90, 92];
pub const CTL_RESP_KINDS: &[u16] = &[91, 93, 56];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::{decode_message, encode_message};
    use vanta_io::frame::decode_frame;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
            .collect()
    }

    fn set(k: &str, v: &str) -> Mutation {
        Mutation::Set(k.into(), v.into())
    }
    fn range(a: &str, b: &str) -> KeyRange {
        KeyRange::new(a, b)
    }

    /// Ghi nhận lệch (không panic giữa chừng) để một lần chạy in đủ hex mới của mọi dòng.
    fn pin<M: Message + PartialEq + std::fmt::Debug>(
        bad: &mut Vec<String>,
        name: &str,
        m: M,
        want: &str,
    ) {
        let got = hex(&encode_message(&m, 0x0102_0304_0506_0708));
        if got != want {
            bad.push(format!("{name} => {got}"));
            return;
        }
        let bytes = unhex(want);
        let f = decode_frame(&bytes).expect("decode golden frame");
        assert_eq!(decode_message::<M>(&f), Ok(m), "{name}: roundtrip");
    }

    /// Golden fixture của MỌI message: hex frame đầy đủ (len, crc32c, epoch, kind, corr_id, payload). Test đỏ in hex
    /// mới; chép vào bảng CÓ CHỦ Ý và tăng `FORMAT_EPOCH` (không có công cụ `--update`).
    #[test]
    fn golden_fixture_pins_every_byte() {
        let mut bad = Vec::new();
        let b = &mut bad;
        pin(
            b,
            "seq-req",
            SeqReq { req_id: 7 },
            "18000000af2d718d0200010008070605040302010700000000000000",
        );
        pin(
            b,
            "seq-resp",
            SeqResp { prev: 5, v: 9 },
            "200000002f5683f802000200080706050403020105000000000000000900000000000000",
        );
        let slices = vec![
            vec![set("a", "1"), Mutation::ClearRange(range("b", "d"))],
            vec![],
        ];
        pin(
            b,
            "log-append",
            LogReq::Append {
                generation: 2,
                prev: 5,
                v: 9,
                kcv: 4,
                slices: slices.clone(),
            },
            "52000000e8adf5ee02000a000807060504030201020000000000000005000000000000000900000000000000040000000000000002000000020000000001000000610100000031010100000062010000006400000000",
        );
        pin(
            b,
            "log-pull",
            LogReq::Pull {
                generation: 2,
                from: 3,
                max_bytes: 4096,
            },
            "2400000017676a0002000b0008070605040302010200000000000000030000000000000000100000",
        );
        pin(
            b,
            "log-lock",
            LogReq::Lock {
                generation: 3,
                of_gen: 2,
            },
            "20000000bd95b13002003200080706050403020103000000000000000200000000000000",
        );
        pin(
            b,
            "log-fetch",
            LogReq::Fetch {
                of_gen: 2,
                from: 3,
                to: 9,
            },
            "28000000bcbd69a0020033000807060504030201020000000000000003000000000000000900000000000000",
        );
        pin(
            b,
            "log-init-segment",
            LogReq::InitSegment {
                generation: 3,
                prev_gen: 2,
                prefix_rv: 9,
            },
            "280000000ab70995020034000807060504030201030000000000000002000000000000000900000000000000",
        );
        pin(
            b,
            "log-retire",
            LogReq::Retire { generation: 3 },
            "180000004fb6948f0200350008070605040302010300000000000000",
        );
        pin(
            b,
            "log-copy",
            LogReq::Copy {
                generation: 3,
                from: 5,
                chunk: vec![(9, slices.clone()), (10, vec![])],
                last: true,
            },
            "5b00000097f387d80200360008070605040302010300000000000000050000000000000001020000000900000000000000020000000200000000010000006101000000310101000000620100000064000000000a0000000000000000000000",
        );
        pin(
            b,
            "log-ack",
            LogResp::Ack {
                generation: 2,
                v: 9,
            },
            "200000009cd400a802000c00080706050403020102000000000000000900000000000000",
        );
        pin(
            b,
            "log-gap",
            LogResp::Gap { end: 4 },
            "1800000032b3d91002000d0008070605040302010400000000000000",
        );
        pin(
            b,
            "log-conflict",
            LogResp::Conflict,
            "1000000099b2a51502000e000807060504030201",
        );
        pin(
            b,
            "log-batches",
            LogResp::Batches {
                generation: 2,
                last_version: 9,
                batches: vec![(9, slices.clone()), (10, vec![])],
            },
            "5a0000002295659102000f00080706050403020102000000000000000900000000000000020000000900000000000000020000000200000000010000006101000000310101000000620100000064000000000a0000000000000000000000",
        );
        pin(
            b,
            "log-locked",
            LogResp::Locked { locked_gen: 4 },
            "180000001db71f6b0200370008070605040302010400000000000000",
        );
        pin(
            b,
            "log-wrong-generation",
            LogResp::WrongGen { generation: 5 },
            "18000000b3d574750200380008070605040302010500000000000000",
        );
        pin(
            b,
            "log-locked-ok",
            LogResp::LockedOk {
                end: 9,
                suspicious: true,
            },
            "19000000f959a1de020039000807060504030201090000000000000001",
        );
        pin(
            b,
            "log-not-yet",
            LogResp::NotYet,
            "10000000cbcbfaa502003a000807060504030201",
        );
        pin(
            b,
            "log-ok",
            LogResp::Ok,
            "100000006eb0ac6e02003b000807060504030201",
        );
        pin(
            b,
            "log-ok-end",
            LogResp::OkEnd { end: 9 },
            "18000000a85bf62b02003c0008070605040302010900000000000000",
        );
        pin(
            b,
            "st-get",
            StReq::Get {
                key: b"k".to_vec(),
                rv: 8,
            },
            "1d00000069db468b020014000807060504030201010000006b0800000000000000",
        );
        pin(
            b,
            "st-get-range",
            StReq::GetRange {
                range: range("a", "z"),
                rv: 8,
                limit: 3,
            },
            "2600000024a54c4c0200150008070605040302010100000061010000007a080000000000000003000000",
        );
        pin(
            b,
            "st-value-none",
            StResp::Value(None),
            "110000009d09dc4902001600080706050403020100",
        );
        pin(
            b,
            "st-value-some",
            StResp::Value(Some(b"v".to_vec())),
            "160000003deb16f9020016000807060504030201010100000076",
        );
        pin(
            b,
            "st-range",
            StResp::Range(vec![
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), vec![]),
            ]),
            "27000000d3cc63de0200170008070605040302010200000001000000610100000031010000006200000000",
        );
        pin(
            b,
            "st-future",
            StResp::FutureVersion,
            "10000000b9903d28020018000807060504030201",
        );
        pin(
            b,
            "px-grv",
            PxReq::Grv,
            "100000008564109802001e000807060504030201",
        );
        pin(
            b,
            "px-commit",
            PxReq::Commit {
                rv: 8,
                reads: vec![range("a", "c")],
                writes: vec![set("a", "1"), Mutation::ClearRange(range("b", "d"))],
                wranges: vec![range("x", "y")],
            },
            "4e00000002969bdd02001f0008070605040302010800000000000000010000000100000061010000006302000000000100000061010000003101010000006201000000640100000001000000780100000079",
        );
        pin(
            b,
            "px-grv-ok",
            PxResp::Grv(8),
            "18000000cb1db6d20200200008070605040302010800000000000000",
        );
        pin(
            b,
            "px-committed",
            PxResp::Committed { cv: 9, idx: 2 },
            "1c000000fa73c264020021000807060504030201090000000000000002000000",
        );
        pin(
            b,
            "px-conflict",
            PxResp::Conflict,
            "10000000d9f6956e020022000807060504030201",
        );
        pin(
            b,
            "px-too-old",
            PxResp::TooOld,
            "100000007c8dc3a5020023000807060504030201",
        );
        pin(
            b,
            "px-open",
            PxReq::Open,
            "100000005e83f84d020026000807060504030201",
        );
        pin(
            b,
            "px-opened",
            PxResp::Opened,
            "10000000fbf8ae86020027000807060504030201",
        );
        pin(
            b,
            "worker-recruit",
            WorkerReq::Recruit {
                role: Role::Log,
                generation: 5,
                arg: 9,
                addrs: vec![(vanta_rt::MachineId(3), 10_042)],
            },
            "2b00000042abb787020050000807060504030201030500000000000000090000000000000001000000030000003a27",
        );
        pin(
            b,
            "worker-recruited",
            WorkerResp::Recruited {
                addr: (vanta_rt::MachineId(3), 10_042),
            },
            "16000000b3f2bece020051000807060504030201030000003a27",
        );
        pin(
            b,
            "ctl-hb",
            CtlReq::Hb {
                generation: 5,
                step: 4,
            },
            "19000000f00b31e302005a000807060504030201050000000000000004",
        );
        pin(
            b,
            "ctl-hb-ack",
            CtlResp::HbAck { generation: 5 },
            "180000008cf1775802005b0008070605040302010500000000000000",
        );
        pin(
            b,
            "ctl-log-stuck",
            CtlReq::LogStuck {
                generation: 5,
                log: (vanta_rt::MachineId(3), 10_042),
            },
            "1e0000006077c77c02005c0008070605040302010500000000000000030000003a27",
        );
        pin(
            b,
            "ctl-ok",
            CtlResp::Ok,
            "10000000092b09fd02005d000807060504030201",
        );
        pin(
            b,
            "ctl-wrong-gen",
            CtlResp::WrongGen { generation: 6 },
            "18000000da5230ae0200380008070605040302010600000000000000",
        );
        pin(
            b,
            "rs-resolve",
            RsReq::Resolve {
                prev: 5,
                v: 9,
                txns: vec![
                    ConflictTxn {
                        rv: 4,
                        reads: vec![range("a", "c")],
                        writes: vec![range("x", "y")],
                    },
                    ConflictTxn {
                        rv: 6,
                        reads: vec![],
                        writes: vec![],
                    },
                ],
            },
            "58000000488def49020028000807060504030201050000000000000009000000000000000200000004000000000000000100000001000000610100000063010000000100000078010000007906000000000000000000000000000000",
        );
        pin(
            b,
            "rs-resolved",
            RsResp::Resolved(vec![
                Decision::Accepted,
                Decision::Conflict,
                Decision::TooOld,
            ]),
            "17000000acbc069902002900080706050403020103000000000102",
        );
        pin(
            b,
            "rs-rejected",
            RsResp::Rejected,
            "10000000d71d4f2802002a000807060504030201",
        );
        pin(
            b,
            "coord-read",
            CoordReq::Read { g: 7 },
            "18000000ad321a750200460008070605040302010700000000000000",
        );
        pin(
            b,
            "coord-write",
            CoordReq::Write {
                g: 7,
                value: b"v".to_vec(),
            },
            "1d0000009b5a7b5302004700080706050403020107000000000000000100000076",
        );
        pin(
            b,
            "coord-peek",
            CoordReq::Peek,
            "1000000037f38798020048000807060504030201",
        );
        pin(
            b,
            "coord-value",
            CoordResp::Value {
                value_gen: 5,
                value: b"xy".to_vec(),
            },
            "1e00000048aefb6b0200490008070605040302010500000000000000020000007879",
        );
        pin(
            b,
            "coord-value-empty",
            CoordResp::Value {
                value_gen: 0,
                value: vec![],
            },
            "1c000000a4b3126e020049000807060504030201000000000000000000000000",
        );
        pin(
            b,
            "coord-ok",
            CoordResp::Ok,
            "100000008c72c70b02004a000807060504030201",
        );
        pin(
            b,
            "coord-rejected",
            CoordResp::Rejected { promised_gen: 9 },
            "180000008b55c1cd02004b0008070605040302010900000000000000",
        );
        pin(
            b,
            "coord-corrupt",
            CoordResp::Corrupt,
            "10000000b086eabb02004c000807060504030201",
        );
        assert!(
            bad.is_empty(),
            "golden đổi/chưa có: nếu cố ý, tăng FORMAT_EPOCH và chép vào bảng:\n{}",
            bad.join("\n")
        );
    }

    /// Mọi tiền tố cắt cụt của payload hợp lệ cho `Err`, không panic, và danh sách khai báo dối không cấp phát lớn.
    #[test]
    fn truncation_and_lying_lengths_are_errors() {
        let big = PxReq::Commit {
            rv: 1,
            reads: vec![range("a", "b")],
            writes: vec![set("k", "v"), Mutation::ClearRange(range("a", "c"))],
            wranges: vec![],
        };
        let mut w = Writer::new();
        big.encode(&mut w);
        let b = w.finish();
        for cut in 0..b.len() {
            assert!(
                PxReq::decode(31, &mut Reader::new(&b[..cut])).is_err(),
                "cut {cut}"
            );
        }
        let rs = RsReq::Resolve {
            prev: 1,
            v: 2,
            txns: vec![ConflictTxn {
                rv: 1,
                reads: vec![range("a", "b")],
                writes: vec![range("c", "d")],
            }],
        };
        let mut w = Writer::new();
        rs.encode(&mut w);
        let b = w.finish();
        for cut in 0..b.len() {
            assert!(
                RsReq::decode(40, &mut Reader::new(&b[..cut])).is_err(),
                "rs cut {cut}"
            );
        }
        assert_eq!(
            RsResp::decode(41, &mut Reader::new(&[1, 0, 0, 0, 3])),
            Err(DecodeError::BadTag(3))
        );
        // `n = u32::MAX` phần tử nhưng không có byte nào theo sau.
        let lie = [0xFF, 0xFF, 0xFF, 0xFF];
        assert_eq!(
            LogResp::decode(15, &mut Reader::new(&[&[0u8; 8][..], &lie].concat())),
            Err(DecodeError::Truncated)
        );
        assert_eq!(
            get_slices(&mut Reader::new(&lie)),
            Err(DecodeError::Truncated)
        );
        assert_eq!(
            get_mutation(&mut Reader::new(&[9])),
            Err(DecodeError::BadTag(9))
        );
        assert_eq!(
            StResp::decode(22, &mut Reader::new(&[2])),
            Err(DecodeError::BadTag(2))
        );
    }

    #[test]
    fn coord_value_over_max_is_rejected() {
        let mut w = Writer::new();
        CoordReq::Write {
            g: 1,
            value: vec![0; crate::coord::MAX_VALUE + 1],
        }
        .encode(&mut w);
        let b = w.finish();
        assert!(CoordReq::decode(71, &mut Reader::new(&b)).is_err());
    }

    #[test]
    fn foreign_kind_is_rejected() {
        assert_eq!(
            SeqReq::decode(2, &mut Reader::new(&[0; 8])),
            Err(DecodeError::BadKind(2))
        );
        assert_eq!(
            PxResp::decode(31, &mut Reader::new(&[])),
            Err(DecodeError::BadKind(31))
        );
    }
}
