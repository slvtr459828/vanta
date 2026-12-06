//! Log (ADR-0014 L1, ADR-0015 V1/V2): chuỗi `(version, [TxnSlice])` trong RAM, không bao giờ cắt ở M1, nhiều bên
//! đọc kéo bằng cùng một RPC `pull` (storage; checker ở phase 03b).
//!
//! - `append(prev, v, slices)`: `prev == last_version` thì nhận. `v` đã có và cùng nội dung (cùng `prev`) thì ack lại
//!   (retry hợp lệ của proxy). Khác nội dung, hoặc `v`/`prev` không khớp chuỗi, là `AppendDiverged` (bug, không im
//!   lặng). `prev > last_version` là lỗ hổng: `AppendGap`, từ chối.
//! - `pull(from)`: các batch có version > `from`, luôn NGUYÊN VẸN (ít nhất một batch dù vượt trần kích thước); không
//!   có gì mới thì chờ `PULL_WAIT` (long-poll, không busy poll) rồi trả rỗng kèm `last_version`.
use std::cell::RefCell;
use std::rc::Rc;

use vanta_rt::sync::{Either, Notify, select2};
use vanta_rt::{Duration, Listener, sleep};

use crate::BugFlags;
use crate::msg::{LogReq, LogResp};
use crate::rpc::serve;
use crate::types::{Batch, TxnSlice, Version, batch_wire_len};

/// Thời gian tối đa một `pull` chờ batch mới. Nhỏ hơn timeout RPC (`crate::RPC_TIMEOUT`) để reply rỗng về kịp.
pub const PULL_WAIT: Duration = Duration::from_millis(50);

#[derive(Default)]
pub struct Log {
    batches: RefCell<Vec<Batch>>,
    grew: Notify,
    bugs: BugFlags,
}

impl Log {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_bugs(bugs: BugFlags) -> Self {
        Log {
            bugs,
            ..Self::default()
        }
    }

    pub fn last_version(&self) -> Version {
        self.batches.borrow().last().map_or(0, |b| b.0)
    }

    pub fn append(&self, prev: Version, v: Version, slices: Vec<TxnSlice>) -> LogResp {
        let mut bs = self.batches.borrow_mut();
        let last = bs.last().map_or(0, |b| b.0);
        // K8 (đột biến): không kiểm `prev`, không khử trùng: mọi append nằm ở cuối.
        if self.bugs.k8 {
            bs.push((v, slices));
            drop(bs);
            self.grew.notify_waiters();
            return LogResp::Appended;
        }
        if prev == last {
            if v <= prev {
                return LogResp::AppendDiverged;
            }
            bs.push((v, slices));
            drop(bs);
            self.grew.notify_waiters();
            return LogResp::Appended;
        }
        if prev > last {
            return LogResp::AppendGap { last };
        }
        // prev < last: chỉ hợp lệ nếu là retry của đúng batch `v` đã có, với đúng `prev` của nó.
        match bs.binary_search_by_key(&v, |b| b.0) {
            Ok(i) => {
                let stored_prev = if i == 0 { 0 } else { bs[i - 1].0 };
                if stored_prev == prev && bs[i].1 == slices {
                    LogResp::Appended
                } else {
                    LogResp::AppendDiverged
                }
            }
            Err(_) => LogResp::AppendDiverged,
        }
    }

    /// Batch có version > `from`, tới khi vượt `max_bytes` (luôn ít nhất một nếu có). Rỗng nếu không có gì mới.
    pub fn pull_now(&self, from: Version, max_bytes: usize) -> Vec<Batch> {
        let bs = self.batches.borrow();
        let start = bs.partition_point(|b| b.0 <= from);
        let mut out = Vec::new();
        let mut size = 0;
        for b in &bs[start..] {
            if !out.is_empty() && size + batch_wire_len(b) > max_bytes {
                break;
            }
            size += batch_wire_len(b);
            out.push(b.clone());
        }
        out
    }

    pub async fn pull(&self, from: Version, max_bytes: usize) -> LogResp {
        let mut timer = Box::pin(sleep(PULL_WAIT));
        loop {
            let batches = self.pull_now(from, max_bytes);
            if !batches.is_empty() {
                return LogResp::Batches {
                    last_version: self.last_version(),
                    batches,
                };
            }
            // Kiểm rồi đăng ký chờ trong cùng một lượt poll: không có task nào chen vào giữa nên không mất đánh thức.
            if let Either::Right(()) = select2(Box::pin(self.grew.notified()), &mut timer).await {
                return LogResp::Batches {
                    last_version: self.last_version(),
                    batches: Vec::new(),
                };
            }
        }
    }
}

/// Phục vụ `append` và `pull` trên `listener` cho tới khi process chết.
pub async fn run(listener: Listener, bugs: BugFlags) {
    let log = Rc::new(Log::with_bugs(bugs));
    serve(listener, move |q: LogReq| {
        let log = Rc::clone(&log);
        async move {
            match q {
                LogReq::Append { prev, v, slices } => log.append(prev, v, slices),
                LogReq::Pull { from, max_bytes } => {
                    log.pull(from, usize::try_from(max_bytes).unwrap_or(usize::MAX))
                        .await
                }
            }
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Mutation;

    fn slice(k: &str) -> Vec<TxnSlice> {
        vec![vec![Mutation::Set(k.into(), k.into())]]
    }

    #[test]
    fn appends_in_chain_and_rejects_holes() {
        let l = Log::new();
        assert_eq!(l.append(0, 5, slice("a")), LogResp::Appended);
        assert_eq!(l.append(5, 9, vec![]), LogResp::Appended);
        assert_eq!(l.append(12, 15, slice("x")), LogResp::AppendGap { last: 9 });
        assert_eq!(l.last_version(), 9);
        assert_eq!(l.append(9, 9, vec![]), LogResp::AppendDiverged, "v <= prev");
    }

    #[test]
    fn duplicate_append_is_acked_if_identical_and_an_error_otherwise() {
        let l = Log::new();
        assert_eq!(l.append(0, 5, slice("a")), LogResp::Appended);
        assert_eq!(l.append(5, 9, slice("b")), LogResp::Appended);
        assert_eq!(l.append(9, 12, vec![]), LogResp::Appended);
        // trùng cùng nội dung: ack, không thêm gì (cả batch cũ lẫn batch cuối)
        assert_eq!(l.append(5, 9, slice("b")), LogResp::Appended);
        assert_eq!(l.append(9, 12, vec![]), LogResp::Appended);
        assert_eq!(l.append(0, 5, slice("a")), LogResp::Appended);
        assert_eq!(l.pull_now(0, usize::MAX).len(), 3);
        // trùng khác nội dung, khác prev, v lạ nằm giữa: lỗi tường minh
        assert_eq!(l.append(5, 9, slice("c")), LogResp::AppendDiverged);
        assert_eq!(l.append(0, 9, slice("b")), LogResp::AppendDiverged);
        assert_eq!(l.append(2, 7, vec![]), LogResp::AppendDiverged);
        assert_eq!(l.pull_now(0, usize::MAX).len(), 3);
    }

    #[test]
    fn k8_keeps_a_late_duplicate_at_the_tail_where_the_correct_log_acks_it_in_place() {
        let build = |bugs| {
            let l = Log::with_bugs(bugs);
            assert_eq!(l.append(0, 5, slice("a")), LogResp::Appended);
            assert_eq!(l.append(5, 9, slice("b")), LogResp::Appended);
            // retry trùng của batch 5 tới muộn, sau khi batch 9 đã vào
            assert_eq!(l.append(0, 5, slice("a")), LogResp::Appended);
            l.pull_now(0, usize::MAX)
                .iter()
                .map(|b| b.0)
                .collect::<Vec<_>>()
        };
        assert_eq!(build(BugFlags::default()), [5, 9]);
        let k8 = BugFlags {
            k8: true,
            ..BugFlags::default()
        };
        assert_eq!(build(k8), [5, 9, 5]);
    }

    #[test]
    fn pull_returns_whole_batches_and_at_least_one() {
        let l = Log::new();
        for (p, v) in [(0, 1), (1, 2), (2, 3)] {
            assert_eq!(l.append(p, v, slice("kkkk")), LogResp::Appended);
        }
        assert_eq!(l.pull_now(0, 0).len(), 1, "vượt trần vẫn trả một batch");
        let one = batch_wire_len(&(1, slice("kkkk")));
        assert_eq!(l.pull_now(0, 2 * one).len(), 2);
        assert_eq!(l.pull_now(2, usize::MAX).len(), 1);
        assert_eq!(l.pull_now(3, usize::MAX).len(), 0);
        assert_eq!(l.pull_now(1, usize::MAX)[0].0, 2, "version > from");
    }
}
