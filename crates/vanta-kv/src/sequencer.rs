//! Sequencer: cấp chuỗi version `(prev, v)` (ADR-0015 V1). Một process, một bản, không crash ở M1.
//!
//! `v = max(prev + 1, now_µs)` theo đồng hồ của chính nó: thứ tự chỉ do sequencer quyết (đơn điệu nhờ `max`), đồng
//! hồ chỉ chọn độ lớn của `v`. `get_version(req_id)` nhớ cấp phát gần nhất và trả lại đúng cặp đó cho `req_id` trùng:
//! đó là retry của một lần hỏi mà reply bị mất. Chỉ cần nhớ MỘT cấp phát vì proxy chỉ có một batch đang bay (V2) và
//! chỉ hỏi `req_id` mới sau khi batch trước đã được log ack.
//!
//! `req_id` của proxy tăng đơn điệu, nên `req_id` NHỎ hơn của `memo` là byte cũ tới trễ (lần gọi đó đã timeout và
//! proxy đã đi tiếp qua kết nối khác). Không cấp phát cho nó: cấp thêm sẽ đẩy `last` đi mà không ai append, và lần
//! append kế tiếp thủng chuỗi (`AppendGap`). Trả lại cặp của `memo`; không ai còn chờ reply đó. Giả định này đứng
//! được vì proxy không crash ở M1; proxy khởi động lại với `req_id` từ đầu thì phải xét lại.
use std::cell::Cell;
use std::rc::Rc;

use vanta_rt::{Listener, now};

use crate::msg::{SeqReq, SeqResp};
use crate::rpc::serve;
use crate::types::Version;

#[derive(Default)]
pub struct Sequencer {
    last: Cell<Version>,
    /// `(req_id, prev, v)` của lần cấp phát gần nhất.
    memo: Cell<Option<(u64, Version, Version)>>,
}

impl Sequencer {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sequencer của gen mới: chuỗi version tiếp ngay sau RV (batch đầu có `prev = rv`, R3 bước 7).
    pub fn from(rv: Version) -> Self {
        Sequencer {
            last: Cell::new(rv),
            memo: Cell::new(None),
        }
    }

    /// `now_us`: giờ cục bộ của sequencer, µs. Hàm thuần theo trạng thái nên test được không cần runtime.
    pub fn get_version(&self, req_id: u64, now_us: u64) -> SeqResp {
        if let Some((id, prev, v)) = self.memo.get()
            && id >= req_id
        {
            return SeqResp { prev, v };
        }
        let prev = self.last.get();
        let v = (prev + 1).max(now_us);
        self.last.set(v);
        self.memo.set(Some((req_id, prev, v)));
        SeqResp { prev, v }
    }
}

/// Phục vụ `get_version` trên `listener` cho tới khi process chết.
pub async fn run(listener: Listener) {
    serve_seq(listener, Sequencer::new()).await;
}

/// Như `run`, với trạng thái cho trước (`Sequencer::from(rv)` ở master).
pub async fn serve_seq(listener: Listener, seq: Sequencer) {
    let seq = Rc::new(seq);
    serve(listener, move |q: SeqReq| {
        let seq = Rc::clone(&seq);
        async move { seq.get_version(q.req_id, now().as_nanos() / 1_000) }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chain_is_gapless_and_monotonic_even_when_the_clock_goes_back() {
        let s = Sequencer::new();
        let a = s.get_version(1, 1_000);
        assert_eq!((a.prev, a.v), (0, 1_000));
        // Đồng hồ lùi (lệch/trôi): version vẫn tăng đúng 1.
        let b = s.get_version(2, 10);
        assert_eq!((b.prev, b.v), (1_000, 1_001));
        let c = s.get_version(3, 5_000);
        assert_eq!((c.prev, c.v), (1_001, 5_000));
    }

    #[test]
    fn retry_with_the_same_req_id_gets_the_same_pair() {
        let s = Sequencer::new();
        let a = s.get_version(7, 100);
        assert_eq!(s.get_version(7, 999), a);
        assert_eq!(s.get_version(7, 5_000), a);
        let b = s.get_version(8, 200);
        assert_eq!(b.prev, a.v);
    }

    #[test]
    fn stale_req_id_arriving_late_does_not_allocate() {
        let s = Sequencer::new();
        let a = s.get_version(1, 100);
        let b = s.get_version(2, 200);
        assert_eq!(b.prev, a.v);
        // Byte cũ của req 1 tới sau khi req 2 đã được cấp: không được đẩy chuỗi đi.
        let _ = s.get_version(1, 300);
        let c = s.get_version(3, 400);
        assert_eq!(c.prev, b.v);
    }
}
