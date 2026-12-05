//! Binary dò cho `scripts/check-symbols.sh`: build với `--cfg vanta_sim`, rồi kiểm import libc.
//! Chạy THẬT một seed của workload khói qua `run_seed` (executor + backend sim + fault + swarm + digest + checker)
//! để symbol check phủ đúng ngăn xếp mà `vsim` chạy. Phải chạm vào mọi crate lõi để chúng được link vào binary.
//! (`vsim` thì không qua symbol check: nó dùng thread/process/đồng hồ, xem `crates/vanta-sim-run`.)
use vanta_rt::det::DetMap;
use vanta_sim::Opts;

fn main() -> std::process::ExitCode {
    let mut m: DetMap<u32, u32> = DetMap::new();
    m.insert(1, 2);
    let entry = &vanta_workload::WORKLOADS[0]; // phần tử 0 = `smoke`
    let r = (entry.run)(u64::from(m.len() == 1), &Opts::default());
    std::process::ExitCode::from(u8::from(!r.verdict.is_pass()))
}
