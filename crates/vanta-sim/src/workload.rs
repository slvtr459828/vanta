//! `Workload`: hợp đồng giữa một kịch bản thử nghiệm và harness. Ba bước, harness lo vòng đời:
//!
//! 1. `run(ctx)` (trong task ROOT của `Runtime`): dựng topology (machine, process, task), gọi `ctx.fault_phase(..)`
//!    để chạy giai đoạn LỖI (swarm bật fault, `Driver` crash/partition theo lịch, workload tự phục hồi trong
//!    `on_event`), rồi `ctx.heal_phase(..)` cho giai đoạn HEAL (không còn fault, mọi thứ phải xong trong ngân sách
//!    `T`; quá hạn => `None` => workload ghi vào history, `check` trả `Verdict::LivenessViolation`). Trả `History`.
//! 2. `check(&history)` (thuần, ngoài executor): kiểm bất biến an toàn (và liveness từ history). Phase 07: checker
//!    brute-force linearizability của một register, checker "ack => còn sau crash" của DurableLog.
//! 3. `run_seed` băm history + verdict vào digest cuối.
//!
//! `T = liveness_k * HEAL_BASE`; `HEAL_BASE` hiệu chỉnh từ lần chạy KHÔNG lỗi: `vsim run --faults off` in `heal` lớn
//! nhất quan sát được (thời gian ảo), đặt `HEAL_BASE` ~ số đó rồi nhân k (mặc định 10) cho phần dư.
use std::cell::Cell;
use std::future::Future;
use std::rc::Rc;

use vanta_rt::sim::{Driver, FaultConfig, FaultEvent, Targets, set_faults};
use vanta_rt::sync::{Either, select2};
use vanta_rt::{Duration, now, sleep};

use crate::hist::HistoryHash;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    /// Bất biến an toàn bị phá (thông điệp do checker viết, tất định).
    SafetyViolation(String),
    /// Không đạt tiến triển: ngân sách poll/thời gian ảo, kẹt, hoặc quá hạn ở giai đoạn heal.
    LivenessViolation(String),
}

impl Verdict {
    pub fn is_pass(&self) -> bool {
        matches!(self, Verdict::Pass)
    }
    pub fn kind(&self) -> &'static str {
        match self {
            Verdict::Pass => "pass",
            Verdict::SafetyViolation(_) => "safety",
            Verdict::LivenessViolation(_) => "liveness",
        }
    }
    pub fn message(&self) -> &str {
        match self {
            Verdict::Pass => "",
            Verdict::SafetyViolation(m) | Verdict::LivenessViolation(m) => m,
        }
    }
    pub(crate) fn tag(&self) -> u64 {
        match self {
            Verdict::Pass => 0,
            Verdict::SafetyViolation(_) => 1,
            Verdict::LivenessViolation(_) => 2,
        }
    }
}

pub trait Workload: 'static {
    type History: HistoryHash + 'static;
    /// Tên trong registry và CLI (`vsim run --workload NAME`).
    const NAME: &'static str;
    /// Độ dài giai đoạn lỗi (thời gian ảo). Swarm lấy nó làm thang cho chu kỳ của driver.
    const FAULT_WINDOW: Duration;
    /// Thời gian heal điển hình khi KHÔNG có lỗi (xem đầu tệp).
    const HEAL_BASE: Duration;
    /// Tiền tố tên file mà fault đĩa M3a (LSE, write chuyển hướng, đĩa đầy) áp lên; rỗng = không áp (mặc định: digest
    /// của workload cũ không đổi). Khác rỗng thì `run_seed` gọi `swarm::with_disk_faults` trên cấu hình đã rút.
    const DISK_FAULT_PREFIX: &'static str = "";
    /// Đĩa đầy dày và dài hơn (`swarm::with_disk_faults`, `dense_full`) cho workload mà file có fault chỉ được ghi theo nhịp thưa
    /// (storage trên engine: một `commit` mỗi nhịp flush). Mặc định `false`: lịch của `btree-engine` không đổi.
    const DISK_FULL_DENSE: bool = false;
    /// Bật nhóm swarm pause (`swarm::with_pause`) mặc định; `--disable-fault pause` tắt lại. Mặc định `false`.
    const PAUSE: bool = false;

    fn run(ctx: Ctx) -> impl Future<Output = Self::History> + 'static;
    fn check(history: &Self::History) -> Verdict;
    /// Số đếm của một seed (tên, giá trị) để `vsim run` cộng qua các seed và in; không vào digest. Mặc định không có.
    /// Chỉ là số đo (coverage của nhánh khó chạm, tỷ lệ abort): không phải bất biến, không đổi verdict.
    fn stats(_history: &Self::History) -> Vec<(&'static str, u64)> {
        Vec::new()
    }
}

/// Lịch MỘT fault tường minh của cổng thời gian (06b): không fault ngẫu nhiên, đúng một lần tiêm giữa cửa sổ fault. Workload nào
/// không hỗ trợ thì bỏ qua (`Ctx::one_fault` chỉ là con số/cờ như `preload_bytes`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OneFault {
    /// Crash process master của `CoreState` đã chốt.
    Master,
    /// Crash process của một log của `CoreState` đã chốt.
    Log,
    /// Mất cả AZ đang chứa master (bật lại sau khi gen mới mở).
    Az,
}

impl OneFault {
    pub fn parse(s: &str) -> Option<OneFault> {
        match s {
            "master" => Some(OneFault::Master),
            "log" => Some(OneFault::Log),
            "az" => Some(OneFault::Az),
            _ => None,
        }
    }
}

/// Ngữ cảnh một seed, đưa cho `Workload::run`. Clone rẻ (số + một `Rc`).
#[derive(Clone)]
pub struct Ctx {
    pub seed: u64,
    /// Cấu hình fault của seed (swarm, hoặc `none()` khi `--faults off`). `fault_phase` mới là chỗ bật nó.
    pub faults: FaultConfig,
    /// `--disable-fault process_crash`. `faults` chỉ phản ánh núm của driver/sim đã về 0; workload tự gây crash process (vd
    /// nhắm vào giữa commit) phải đọc cờ này mới biết có bị tắt không. Một `bool` nằm trong chỗ đệm của `Ctx`: kích thước
    /// future của mọi workload (và baseline alloc) không đổi.
    pub no_process_crash: bool,
    pub fault_window: Duration,
    /// `T`: ngân sách giai đoạn heal.
    pub heal_budget: Duration,
    /// `--preload-bytes`: dung lượng nạp trước, 0 = không.
    pub preload_bytes: u64,
    /// `--one-fault`: thay lịch fault ngẫu nhiên bằng đúng một lần tiêm (cổng thời gian 06b). `faults` khi đó là `none()`.
    pub one_fault: Option<OneFault>,
    pub(crate) heal_took: Rc<Cell<Option<u64>>>,
}

impl Ctx {
    /// Giai đoạn lỗi: bật fault của seed, chạy `Driver` trên `targets` trong `fault_window`, gọi `on_event` cho
    /// từng fault (workload phục hồi ở đó: `restart_machine`, `restart`, chạy lại task), rồi dừng xếp lịch mới,
    /// chờ các partition đang mở tự heal (vẫn gọi `on_event`) và tắt fault ngẫu nhiên. Trở về với mọi partition
    /// do driver tạo đã heal và không còn fault ngẫu nhiên; process vừa crash là việc `on_event` đã restart.
    /// Task của workload chạy song song trong lúc này (spawn chúng TRƯỚC khi gọi).
    pub async fn fault_phase(&self, targets: Targets, mut on_event: impl FnMut(FaultEvent)) {
        let _ = set_faults(self.faults);
        let mut driver = Driver::new(self.faults, targets);
        let end = now() + self.fault_window;
        loop {
            let left = end.duration_since(now());
            match select2(Box::pin(driver.next()), Box::pin(sleep(left))).await {
                Either::Left(Ok(ev)) => on_event(ev),
                Either::Left(Err(_)) => return, // ROOT không bao giờ Dead; chỉ để thoát an toàn
                Either::Right(()) => break,
            }
        }
        driver.stop_scheduling();
        while driver.pending_heals() > 0 {
            match driver.next().await {
                Ok(ev) => on_event(ev),
                Err(_) => break,
            }
        }
        let _ = set_faults(FaultConfig::none());
    }

    /// Giai đoạn heal: chờ `fut` tối đa `heal_budget` thời gian ảo. `None` = quá hạn (liveness). Ghi lại thời gian
    /// đã chờ vào `SeedReport::heal_ns` (lần gọi cuối thắng).
    pub async fn heal_phase<F: Future + Unpin>(&self, fut: F) -> Option<F::Output> {
        let start = now();
        let r = select2(fut, Box::pin(sleep(self.heal_budget))).await;
        self.heal_took
            .set(Some(now().duration_since(start).as_nanos()));
        match r {
            Either::Left(v) => Some(v),
            Either::Right(()) => None,
        }
    }
}
