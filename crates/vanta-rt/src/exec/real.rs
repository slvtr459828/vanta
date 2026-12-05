//! Keo giữa vòng lặp `Runtime::run` (không-sim) và reactor của `vanta-rt-real`.
//! Timer vẫn nằm trong `timers` của executor (cùng cấu trúc với sim); đồng hồ là `CLOCK_MONOTONIC` tính từ lúc
//! `run()` bắt đầu. Reactor chỉ lo I/O và ngủ: executor đỗ bằng `park(thời gian tới timer kế)`.
use super::{Executor, LivenessKind, Timer};
use crate::time::Instant;

impl Executor {
    /// Một nhịp trước mỗi lần chọn task: cập nhật `now`, nộp SQE/lấy CQE (đánh thức task), kích hoạt timer đến hạn.
    pub(super) fn real_turn(&self, base_ns: u64) {
        let now = Instant::from_nanos(vanta_rt_real::mono_ns().saturating_sub(base_ns));
        self.st.borrow_mut().now = now;
        vanta_rt_real::turn();
        loop {
            let fired = {
                let mut st = self.st.borrow_mut();
                match st.timers.first_key_value() {
                    Some((k, _)) if k.0 <= now => st.timers.pop_first(),
                    _ => None,
                }
            };
            let Some((_, Timer::Task(task))) = fired else {
                break;
            };
            self.wake_internal(task);
        }
    }

    /// Hết task sẵn sàng: đỗ tới CQE hoặc timer kế tiếp. `Err(Deadlock)` nếu không gì có thể đánh thức.
    pub(super) fn real_park(&self) -> Result<(), LivenessKind> {
        let (next, now) = {
            let st = self.st.borrow();
            (st.timers.first_key_value().map(|(k, _)| k.0), st.now)
        };
        let timeout = next.map(|t| t.duration_since(now).as_nanos());
        if vanta_rt_real::park(timeout) {
            Ok(())
        } else {
            Err(LivenessKind::Deadlock)
        }
    }
}
