//! Message của đường transaction M1 (ADR-0015, ADR-0013 D2). Mỗi RPC có một cặp request/response kiểu domain, tự
//! `encode`/`decode` (không DTO); `kind: u16` ở header frame chọn biến thể. Bảng kind (không trùng nhau giữa các cặp
//! để một frame lạc sang nhầm cặp cho `BadKind`, không ra message giả):
//!
//! | RPC | request | response |
//! |---|---|---|
//! | sequencer `get_version` | 1 | 2 |
//! | log `append` / `pull` | 10 / 11 | 12 ack, 13 gap, 14 conflict, 15 batches |
//! | log `lock` / `fetch` / `init_segment` / `retire` / `copy` | 50 / 51 / 52 / 53 / 54 | 55 locked, 56 wrong_gen, 57 locked_ok, 58 not_yet, 59 ok, 60 ok_end |
//! | storage `get` / `get_range` | 20 / 21 | 22 value, 23 range, 24 future_version, 26 too_old |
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
    /// `rv` thấp hơn điểm bền `D` của storage (đã nhường chỗ cho engine): lỗi đọc, client abort transaction như `TooOld` của
    /// resolver. `D <= applied - WINDOW` nên `rv` này đã quá cửa sổ. Thêm ở CUỐI enum: không đổi byte của message cũ.
    TooOld,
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
            StResp::TooOld => 26,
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
            StResp::FutureVersion | StResp::TooOld => {}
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
            26 => Ok(StResp::TooOld),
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
/// đang chạy, 0 khi đã `Opened`; `progress` = số batch recovery đã chép); `LogStuck` là proxy báo một log không ack trong `T_fd`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CtlReq {
    Hb {
        generation: Gen,
        step: u8,
        progress: u64,
    },
    LogStuck {
        generation: Gen,
        log: Addr,
    },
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
            CtlReq::Hb {
                generation,
                step,
                progress,
            } => {
                w.u64(*generation).u8(*step).u64(*progress);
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
                progress: r.u64()?,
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
pub const ST_RESP_KINDS: &[u16] = &[22, 23, 24, 26];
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
mod tests;
