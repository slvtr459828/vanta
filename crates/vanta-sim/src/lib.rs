//! Harness tất định (phase 06): seed -> swarm, trait `Workload`, `run_seed`, digest, coverage. Crate lõi: không
//! thread, không đồng hồ, không env. Vòng lặp nhiều seed, thread, watchdog, CLI nằm ở `vanta-sim-run` (miễn trừ);
//! crate đó chỉ được truyền SỐ (seed, cờ) vào đây, không bao giờ sinh dữ liệu cho sim.
#![forbid(unsafe_code)]

mod hist;
mod run;
pub mod swarm;
mod workload;

pub use hist::{HistHasher, HistoryHash};
pub use run::{Entry, Opts, SeedReport, run_seed};
pub use workload::{Ctx, OneFault, Verdict, Workload};
