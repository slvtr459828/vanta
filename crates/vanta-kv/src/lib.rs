//! Đường transaction KV của M1 (ADR-0015): sequencer, commit proxy, resolver, log, storage và client. Mỗi vai trò là
//! một process sim, giao tiếp qua RPC (`rpc`). Crate domain lớp 2: chỉ phụ thuộc `vanta-io`, `vanta-rt`.
#![forbid(unsafe_code)]

pub mod client;
pub mod log;
pub mod msg;
pub mod proxy;
pub mod resolver;
pub mod rpc;
pub mod sequencer;
pub mod storage;
pub mod types;

use vanta_rt::Duration;
use vanta_rt::exec::Sleep;

/// Cờ đột biến (CỐ Ý sai) cho fixture của checker (plan M1 phase 03b): truyền lúc dựng vai trò, mặc định tắt, không
/// `cfg` và không tham số kiểu. Mỗi cờ phá đúng một bất biến của ADR-0015 để chứng minh checker bắt được nó.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BugFlags {
    /// Storage trả đọc khi `applied < rv` thay vì chờ (phá V5: đọc tại `rv` phải thấy mọi commit `<= rv`).
    pub k4: bool,
    /// Proxy ack client ngay khi gửi `append`; append lỗi/timeout thì bỏ nội dung batch (phá V1/V2: ack trước khi
    /// log bền).
    pub k5: bool,
    /// Resolver bỏ kiểm read range (K1, phase 04): chỉ còn `TooOld`, mọi transaction khác được chấp nhận.
    pub k1: bool,
    /// Client mở sai biên read range của `get_range` bị `limit` cắt: `[begin, key_cuối)` thay vì `[begin, key_cuối\0)`
    /// (K3, phase 04), nên ghi đè đúng key cuối không bị coi là xung đột (phantom/lost update).
    pub k3: bool,
    /// Proxy bỏ qua resolver, chấp nhận mọi transaction (phase 04): không có serializability cho transaction đọc-ghi.
    pub no_resolver: bool,
}

/// Timeout của mọi `call` RPC trong M1. Lớn hơn `BACKOFF_CAP + CONNECT_TIMEOUT` (70 ms, `rpc` assert) và nhỏ hơn partition
/// dài nhất của swarm (`vanta-sim/src/swarm.rs`: một partition dài `[w/200, w/20 + w/5]`, `w` = 10 s, tức 50 ms..2,5 s)
/// để đường timeout/retry bị chạm, không bị che bởi một timeout dài hơn mọi partition.
pub const RPC_TIMEOUT: Duration = Duration::from_millis(120);

/// Thời gian xử lý của một bước ở điểm crash có nhãn. Process bị kill chỉ được tính vào một nhãn khi nó đang treo đúng ở
/// điểm đó, nên điểm treo 1 ns gần như không bao giờ trúng; một bước xử lý cỡ chục micro giây (mô hình thời gian CPU
/// giữa hai bước chuyển trạng thái) thì trúng được ở tỷ lệ nhỏ nhưng đo được.
const STEP: Duration = Duration::from_micros(200);

/// Điểm crash có nhãn (red-team mục 13): `track_caller` không đi qua `.await`, nên mỗi vai trò đặt tường minh một
/// điểm treo `STEP` trước và sau mỗi bước chuyển trạng thái; crash rơi vào đó được đếm theo dòng gọi.
#[track_caller]
pub(crate) fn crash_point() -> Sleep {
    vanta_rt::sleep(STEP)
}
