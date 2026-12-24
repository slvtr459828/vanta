//! Bản không-sim của `vanta_rt::sim`: chỉ để crate lõi (`vanta-sim`, `vanta-workload`, không được chứa `cfg(vanta_sim)`)
//! vẫn biên dịch ở bản thường. Mọi hàm điều khiển đều panic: harness đọc `vanta_rt::SIM_BACKEND` trước khi chạy.
//! Hàm mới trong `sim/mod.rs` mà workload dùng thì thêm một stub cùng chữ ký ở đây (CI build thường sẽ đỏ nếu quên).
use vanta_io::MachineId;

use crate::exec::{Dead, ProcessId};
pub use crate::simtypes::{
    AzId, BadReason, BadSector, Cut, DEFAULT_LINK, DiskFullSpan, Domain, FAULT_KINDS, FaultConfig,
    FaultCounts, FaultEvent, FaultKind, Link, PPM, Targets,
};

fn needs_sim() -> ! {
    panic!("vanta_rt::sim cần --cfg vanta_sim (RUSTFLAGS=\"--cfg vanta_sim\")")
}

pub fn create_az() -> Result<AzId, Dead> {
    needs_sim()
}
pub fn create_machine(_az: AzId) -> Result<MachineId, Dead> {
    needs_sim()
}
pub fn spawn_process_on(_machine: MachineId) -> Result<ProcessId, Dead> {
    needs_sim()
}
pub fn crash_process(_pid: ProcessId) -> Result<(), Dead> {
    needs_sim()
}
pub fn pause_process(_pid: ProcessId) -> Result<(), Dead> {
    needs_sim()
}
pub fn resume_process(_pid: ProcessId) -> Result<(), Dead> {
    needs_sim()
}
pub fn crash_machine(_m: MachineId) -> Result<(), Dead> {
    needs_sim()
}
pub fn lose_az(_az: AzId) -> Result<(), Dead> {
    needs_sim()
}
pub fn restart_machine(_m: MachineId) -> Result<(), Dead> {
    needs_sim()
}
pub fn partition(_a: Domain, _b: Domain, _cut: Cut) -> Result<(), Dead> {
    needs_sim()
}
pub fn heal(_a: Domain, _b: Domain) -> Result<(), Dead> {
    needs_sim()
}
pub fn set_link(_from: Domain, _to: Domain, _link: Link) -> Result<(), Dead> {
    needs_sim()
}
pub fn set_faults(_f: FaultConfig) -> Result<(), Dead> {
    needs_sim()
}
pub fn disk_flipped(_machine: MachineId, _path: &str) -> bool {
    needs_sim()
}
pub fn fault_counts() -> FaultCounts {
    needs_sim()
}
/// Sổ fault: bản không-sim luôn rỗng (không có đĩa sim nào để hỏng), nên oracle gọi vô hại ở build thường.
pub fn disk_bad_sectors(_machine: MachineId, _path: &str) -> Vec<BadSector> {
    Vec::new()
}
pub fn disk_full_log(_machine: MachineId) -> Vec<DiskFullSpan> {
    Vec::new()
}
pub fn disk_damaged(_machine: MachineId, _path: &str, _a: u64, _b: u64) -> bool {
    false
}

/// Xem `sim::faults::Driver`.
pub struct Driver;

impl Driver {
    pub fn new(_f: FaultConfig, _t: Targets) -> Self {
        needs_sim()
    }
    pub fn stop_scheduling(&mut self) {
        needs_sim()
    }
    pub fn pending_heals(&self) -> usize {
        needs_sim()
    }
    #[allow(clippy::unused_async, reason = "cùng chữ ký async với bản sim")]
    pub async fn next(&mut self) -> Result<FaultEvent, Dead> {
        needs_sim()
    }
}
