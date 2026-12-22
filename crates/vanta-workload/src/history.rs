//! History của workload transaction M1 (plan M1 phase 03a): mỗi transaction một bản ghi gồm khoảng thời gian
//! `[invoke, response]`, read version, các thao tác THEO THỨ TỰ CHƯƠNG TRÌNH (kèm kết quả đọc được) và outcome.
//!
//! Hai quy tắc làm checker (witness, phase sau) tin được history:
//! - `invoke` được ghi TRƯỚC khi gửi RPC đầu tiên của transaction, nên khoảng `[invoke, response]` luôn bao khoảng
//!   thật; transaction mà client bị giết giữa chừng giữ `response = None` và outcome `Unknown` (không bao giờ bị bỏ);
//! - mọi mốc thời gian lấy từ `now()` của sim (giờ toàn cục: M1 không ai đặt offset đồng hồ).
use std::cell::{Cell, RefCell};

use vanta_kv::types::{Batch, KeyRange, Mutation, Value, Version};
use vanta_rt::now;
use vanta_sim::{HistHasher, HistoryHash};

/// Một thao tác của transaction, theo thứ tự chương trình. Kết quả đọc nằm trong chính op.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Get {
        key: Vec<u8>,
        value: Option<Value>,
    },
    /// `range` là range đã gửi (có thể rỗng), `limit` của lời gọi, `rows` kết quả theo thứ tự khoá.
    Range {
        range: KeyRange,
        limit: usize,
        rows: Vec<(Vec<u8>, Value)>,
    },
    Set {
        key: Vec<u8>,
        value: Value,
    },
    Clear(KeyRange),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Đã commit tại `(cv, idx)`.
    Committed(Version, u32),
    /// Chắc chắn KHÔNG commit (lỗi trước khi gửi, hoặc proxy từ chối tường minh). Lý do để báo lỗi.
    Aborted(&'static str),
    /// Chỉ đọc: không commit, mọi đọc nhất quán tại `rv`.
    ReadOnly,
    /// Không biết (mất kết nối sau khi gửi commit, hoặc client bị giết trước khi xong).
    Unknown,
}

#[derive(Clone, Debug)]
pub struct Txn {
    pub id: u64,
    pub client: u8,
    /// ns, ghi trước RPC đầu tiên.
    pub invoke: u64,
    pub response: Option<u64>,
    pub rv: Option<Version>,
    pub ops: Vec<Op>,
    pub outcome: Outcome,
}

/// Sổ ghi history, dùng chung bởi các client trong một seed (đơn luồng: `RefCell`).
#[derive(Default)]
pub struct Recorder {
    txns: RefCell<Vec<Txn>>,
    next_id: Cell<u64>,
    /// `corrupt_reached_client` (M3a phase 04b): số transaction bị `Reset` vì value nhận được mở không ra, và mô tả lần đầu. Không vào digest.
    corrupt: RefCell<(u64, Option<String>)>,
}

impl Recorder {
    /// Mở một transaction MỚI; gọi trước khi gửi bất kỳ RPC nào của nó. Trả `(id, chỉ số)`.
    pub fn invoke(&self, client: u8) -> (u64, usize) {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let mut t = self.txns.borrow_mut();
        t.push(Txn {
            id,
            client,
            invoke: now().as_nanos(),
            response: None,
            rv: None,
            ops: Vec::new(),
            outcome: Outcome::Unknown,
        });
        (id, t.len() - 1)
    }
    pub fn set_rv(&self, idx: usize, rv: Version) {
        self.txns.borrow_mut()[idx].rv = Some(rv);
    }
    pub fn op(&self, idx: usize, op: Op) {
        self.txns.borrow_mut()[idx].ops.push(op);
    }
    pub fn finish(&self, idx: usize, outcome: Outcome) {
        let mut t = self.txns.borrow_mut();
        t[idx].response = Some(now().as_nanos());
        t[idx].outcome = outcome;
    }
    /// Ghi một vi phạm `corrupt_reached_client` (người gọi tự kết thúc transaction).
    pub fn corrupt(&self, what: String) {
        let mut c = self.corrupt.borrow_mut();
        c.0 += 1;
        c.1.get_or_insert(what);
    }
    pub fn corrupt_seen(&self) -> (u64, Option<String>) {
        self.corrupt.borrow().clone()
    }
    pub fn snapshot(&self) -> Vec<Txn> {
        self.txns.borrow().clone()
    }
}

fn feed_range(r: &KeyRange, h: &mut HistHasher) {
    h.write_bytes(&r.begin);
    h.write_bytes(&r.end);
}

fn feed_op(op: &Op, h: &mut HistHasher) {
    match op {
        Op::Get { key, value } => {
            h.write_u64(1);
            h.write_bytes(key);
            match value {
                None => h.write_u64(0),
                Some(v) => {
                    h.write_u64(1);
                    h.write_bytes(v);
                }
            }
        }
        Op::Range { range, limit, rows } => {
            h.write_u64(2);
            feed_range(range, h);
            h.write_u64(*limit as u64);
            h.write_u64(rows.len() as u64);
            for (k, v) in rows {
                h.write_bytes(k);
                h.write_bytes(v);
            }
        }
        Op::Set { key, value } => {
            h.write_u64(3);
            h.write_bytes(key);
            h.write_bytes(value);
        }
        Op::Clear(r) => {
            h.write_u64(4);
            feed_range(r, h);
        }
    }
}

impl HistoryHash for Txn {
    fn feed(&self, h: &mut HistHasher) {
        h.write_u64(self.id);
        h.write_u64(u64::from(self.client));
        h.write_u64(self.invoke);
        self.response.feed(h);
        self.rv.feed(h);
        h.write_u64(self.ops.len() as u64);
        for op in &self.ops {
            feed_op(op, h);
        }
        match &self.outcome {
            Outcome::Committed(cv, idx) => {
                h.write_u64(1);
                h.write_u64(*cv);
                h.write_u64(u64::from(*idx));
            }
            Outcome::Aborted(why) => {
                h.write_u64(2);
                h.write_bytes(why.as_bytes());
            }
            Outcome::ReadOnly => h.write_u64(3),
            Outcome::Unknown => h.write_u64(4),
        }
    }
}

/// Băm log đã kéo về (version, từng slice, từng mutation).
pub fn feed_log(log: &[Batch], h: &mut HistHasher) {
    h.write_u64(log.len() as u64);
    for (v, slices) in log {
        h.write_u64(*v);
        h.write_u64(slices.len() as u64);
        for s in slices {
            h.write_u64(s.len() as u64);
            for m in s {
                match m {
                    Mutation::Set(k, val) => {
                        h.write_u64(1);
                        h.write_bytes(k);
                        h.write_bytes(val);
                    }
                    Mutation::ClearRange(r) => {
                        h.write_u64(2);
                        feed_range(r, h);
                    }
                }
            }
        }
    }
}
