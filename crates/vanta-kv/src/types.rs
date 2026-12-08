//! Kiểu domain của tầng KV (plan M1 phase 03a). Key và value là byte mờ (ADR-0014 T1: tầng KV không hiểu cấu trúc key).
//! Không có logic nghiệp vụ ở đây: chỉ hình dạng dữ liệu dùng chung cho message, log, storage, client.

pub type Key = Vec<u8>;
pub type Value = Vec<u8>;
/// 1 version = 1 µs giả lập (ADR-0015 V1). 0 là "trước mọi commit": log và storage khởi đầu ở 0.
pub type Version = u64;
/// Thế hệ của cụm: tăng một mỗi lần recovery, bắt đầu từ 1 (`docs/m2a-messages.md`); 0 = "không có" (không tiền tố).
pub type Gen = u64;

/// Key hệ thống (marker, metadata) nằm dưới tiền tố này, trên mọi key của workload/tenant (ADR-0014 T1).
pub const SYSTEM_PREFIX: &[u8] = b"\xff";

/// Khoảng nửa mở `[begin, end)`. `begin >= end` là khoảng rỗng (hợp lệ, không chứa key nào).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct KeyRange {
    pub begin: Key,
    pub end: Key,
}

impl KeyRange {
    pub fn new(begin: impl Into<Key>, end: impl Into<Key>) -> Self {
        KeyRange {
            begin: begin.into(),
            end: end.into(),
        }
    }

    /// `[k, k\0)`: đúng một key.
    pub fn point(k: &[u8]) -> Self {
        KeyRange {
            begin: k.to_vec(),
            end: key_after(k),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.begin >= self.end
    }

    pub fn contains(&self, k: &[u8]) -> bool {
        self.begin.as_slice() <= k && k < self.end.as_slice()
    }

    pub fn wire_len(&self) -> usize {
        8 + self.begin.len() + self.end.len()
    }
}

/// Key nhỏ nhất lớn hơn `k`: `k` nối `\0`.
pub fn key_after(k: &[u8]) -> Key {
    let mut v = Vec::with_capacity(k.len() + 1);
    v.extend_from_slice(k);
    v.push(0);
    v
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mutation {
    Set(Key, Value),
    ClearRange(KeyRange),
}

impl Mutation {
    /// Số byte xấp xỉ trên dây (chặn kích thước, không phải độ dài chính xác).
    pub fn wire_len(&self) -> usize {
        match self {
            Mutation::Set(k, v) => 9 + k.len() + v.len(),
            Mutation::ClearRange(r) => 1 + r.wire_len(),
        }
    }
}

/// Mutation của MỘT transaction được chấp nhận, theo thứ tự ghi (ADR-0015 V4).
pub type TxnSlice = Vec<Mutation>;

/// Một batch trong log: version + các transaction được chấp nhận theo thứ tự `idx` (ADR-0014 L1, ADR-0015 V4).
pub type Batch = (Version, Vec<TxnSlice>);

pub fn slice_wire_len(s: &TxnSlice) -> usize {
    4 + s.iter().map(Mutation::wire_len).sum::<usize>()
}

pub fn batch_wire_len(b: &Batch) -> usize {
    12 + b.1.iter().map(slice_wire_len).sum::<usize>()
}

/// Phần của một transaction mà resolver cần (ADR-0015 V4): không có value, chỉ range. `writes` là write conflict range
/// đã suy ra từ write set (`Set(k)` = `[k, k\0)`, `ClearRange(r)` = `r`) cộng `wranges` tường minh.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConflictTxn {
    pub rv: Version,
    pub reads: Vec<KeyRange>,
    pub writes: Vec<KeyRange>,
}

/// Quyết định của resolver cho một transaction trong batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Accepted,
    /// Một write ở version `> rv` (hoặc của transaction đứng trước trong cùng batch) giao read range.
    Conflict,
    /// `rv` nằm ngoài cửa sổ của resolver.
    TooOld,
}
