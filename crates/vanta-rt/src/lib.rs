//! Facade runtime: executor + bề mặt API I/O hẹp, hai backend chọn bằng `cfg(vanta_sim)` (ADR-0002).
//! `cfg(vanta_sim)` chỉ được xuất hiện trong `vanta-rt` và `vanta-rt-real` (CI grep).
// `deny` thay vì `forbid`: forbid không cho `allow` ở `exec::raw`. CI đảm bảo chỉ có đúng một dòng allow như vậy.
#![deny(unsafe_code)]
// Ngoại lệ DUY NHẤT cho `clippy::disallowed_macros`: cho `thread_local!` ở `exec/raw.rs` (clippy chỉ nhận allow ở gốc
// crate cho macro dạng item). CI ép: đây là dòng allow duy nhất trong crate lõi, `clippy.toml` chỉ cấm đúng
// `std::thread_local`, và `thread_local!` chỉ được xuất hiện đúng một lần, trong `exec/raw.rs`.
#![allow(
    clippy::disallowed_macros,
    reason = "TLS của exec::raw; CI ép bù, xem scripts/check-structure.sh"
)]

mod ctx;
pub mod det;
mod digest;
pub mod exec;
mod rng;
mod simtypes;
pub mod sync;
pub mod time;

#[cfg(vanta_sim)]
pub mod sim;
#[cfg(not(vanta_sim))]
#[path = "sim_stub.rs"]
pub mod sim;

/// `true` khi build với `--cfg vanta_sim`. Harness kiểm trước khi chạy (bản thường: `sim::*` là stub panic).
pub const SIM_BACKEND: bool = cfg!(vanta_sim);

pub use ctx::{BuggifySite, CrashSite, Draw, Stream};
pub use digest::Fx64;
pub use exec::{
    Config, Dead, LivenessKind, LivenessViolation, Outcome, ProcState, ProcessId, Runtime,
    SEED_EPOCH, SchedMode, Source, Stats, TaskId, check_alive, current_process, in_executor, kill,
    now, process_alive, restart, sleep, spawn, spawn_in, spawn_process, tag_name,
    with_buggify_site, with_rng, yield_now,
};
pub use simtypes::{
    DISK_SYNC_LAT, DISK_WRITE_LAT, FaultCounts, SWARM_ZOMBIE_DELAY_MAX, TAIL_MAX_FACTOR,
    ZOMBIE_LANDING_MAX,
};
pub use time::{Clock, Duration, Instant};
pub use vanta_io::{Addr, IoBuf, IoError, IoResult, MachineId, Port};

impl From<Dead> for IoError {
    fn from(_: Dead) -> Self {
        IoError::Dead
    }
}

/// Điểm `buggify!()` ở `(file, line, col)`; dùng qua macro. Sim: xem `sim::faults::buggify_at`. Không-sim: hằng `false`
/// (không rút gì, không trạng thái), để mã nghiệp vụ đặt `buggify!()` tự do mà không tốn gì ở bản thật.
#[cfg(vanta_sim)]
#[doc(hidden)]
pub fn buggify_at(file: &'static str, line: u32, col: u32) -> bool {
    sim::faults::buggify_at(file, line, col)
}
#[cfg(not(vanta_sim))]
#[doc(hidden)]
#[inline(always)]
pub const fn buggify_at(_file: &'static str, _line: u32, _col: u32) -> bool {
    false
}

/// `buggify!()`: `true` khi fault được bật cho điểm này, lúc này (dùng để cố ý làm việc xấu: bỏ qua một bước,
/// trả lỗi, chia nhỏ ghi...). Trạng thái bật/tắt nằm trong ctx của executor, khoá `(file, line, column)` của
/// chính lời gọi; không static. Bản không-sim luôn `false`. Ngữ nghĩa: `docs/fault-model.md`.
#[macro_export]
macro_rules! buggify {
    () => {
        $crate::buggify_at(::core::file!(), ::core::line!(), ::core::column!())
    };
}

/// Backend đang hiệu lực: sim khi có `--cfg vanta_sim`, ngược lại backend thật.
#[cfg(vanta_sim)]
pub use crate::sim as backend;
#[cfg(not(vanta_sim))]
pub use vanta_rt_real as backend;

// Bề mặt I/O: cùng tên, cùng chữ ký ở cả hai backend (hợp đồng: docs/disk-contract.md, docs/net-contract.md).
pub use backend::{Conn, File, Listener, disk, net};

/// Process hiện tại tự crash vì lỗi không phục hồi được (ví dụ `File::sync` lỗi: `docs/disk-contract.md`).
/// Dùng: `crash_self(e).await` (không bao giờ trả về).
/// - Real: `abort()` ngay lần poll đầu (không unwind, không chạy Drop), đúng nghĩa crash process.
/// - Sim: `kill` process của task gọi rồi treo vĩnh viễn; executor drop task khi poll trả về. Không làm được `-> !`
///   thật vì kill process tự thân bị hoãn tới hết lượt poll. Gọi từ ROOT thì panic (ROOT không kill được).
pub async fn crash_self(why: impl std::fmt::Display) -> std::convert::Infallible {
    #[cfg(not(vanta_sim))]
    {
        backend::crash_self(&why.to_string())
    }
    #[cfg(vanta_sim)]
    {
        let _ = &why;
        let _ = kill(current_process().0);
        std::future::pending().await
    }
}
