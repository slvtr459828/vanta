//! Đường transaction KV của M1 (ADR-0015): sequencer, commit proxy, resolver, log, storage và client. Mỗi vai trò là
//! một process sim, giao tiếp qua RPC (`rpc`). Crate domain lớp 2: chỉ phụ thuộc `vanta-io`, `vanta-rt`.
#![forbid(unsafe_code)]

pub mod client;
pub mod log;
pub mod msg;
pub mod proxy;
pub mod rpc;
pub mod sequencer;
pub mod storage;
pub mod types;

use vanta_rt::Duration;
use vanta_rt::exec::Sleep;

/// Timeout của mọi `call` RPC trong M1. Lớn hơn `BACKOFF_CAP + CONNECT_TIMEOUT` (70 ms, `rpc` assert) và nhỏ hơn partition
/// dài nhất của swarm (`vanta-sim/src/swarm.rs`: một partition dài `[w/200, w/20 + w/5]`, `w` = 10 s, tức 50 ms..2,5 s)
/// để đường timeout/retry bị chạm, không bị che bởi một timeout dài hơn mọi partition.
pub const RPC_TIMEOUT: Duration = Duration::from_millis(120);

/// Điểm crash có nhãn (red-team mục 13): `track_caller` không đi qua `.await`, nên mỗi vai trò đặt tường minh một
/// điểm treo 1 ns trước và sau mỗi bước chuyển trạng thái; crash rơi vào đó được đếm theo dòng gọi.
#[track_caller]
pub(crate) fn crash_point() -> Sleep {
    vanta_rt::sleep(Duration::from_nanos(1))
}
