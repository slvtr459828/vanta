//! `vsim`: harness chạy theo seed (phase 06). Miễn trừ rào chắn core (dùng thread, process, đồng hồ, /proc).
//!
//! QUY ƯỚC CỨNG: crate này KHÔNG được sinh bất kỳ dữ liệu nào đưa vào sim. Thứ duy nhất đi vào `Entry::run` là
//! `(seed, &Opts)` với seed lấy từ dải do dòng lệnh đưa vào và `Opts` từ cờ dòng lệnh. Đồng hồ (`Instant`) chỉ nằm
//! ở `runner.rs` (watchdog + đo ms/seed), không bao giờ chảy ngược vào sim. `scripts/check-sim-run.sh` grep:
//! không rand/time/env ngoài chỗ được phép.
//!
//! Lệnh: xem `usage()`.
mod alloc_count;
mod allocs;
mod args;
mod determinism;
mod golden;
mod report;
mod runner;

use std::process::ExitCode;

use args::Flags;

fn usage() -> &'static str {
    "vsim: harness mô phỏng tất định (build với RUSTFLAGS=\"--cfg vanta_sim\")

  vsim run --workload W --seeds A..B [-j N] [--faults on|off] [--watchdog SECS] [--liveness-k K] [--preload-bytes B]
           [--one-fault master|log|az]
           [--min-fault-hits N] [--min-crash-sites N]
           [--disable-fault KIND[,KIND...]] [--with-pause]
      Mỗi seed chạy trên một thread MỚI, thread thoát khi xong seed (tối đa N thread cùng lúc). In tóm tắt +
      báo cáo coverage. Thoát 1 nếu có seed fail/panic/quá watchdog hoặc coverage dưới ngưỡng.
      --disable-fault: ablation, ép các loại fault (tên như cột coverage: machine_crash, partition_sym, ...) về 0
      sau khi swarm rút cấu hình; bật thì repro phải dùng cùng cờ.
      --with-pause: bật nhóm swarm pause process (tắt mặc định: `swarm` không bật nó; `kv-*` bật sẵn). Đổi lịch của seed, nên `repro` phải
      cùng cờ; `--disable-fault pause` tắt lại. Workload không có đích process cho `Driver` thì pause tự xếp lịch (kv-*: `pauser`).
      --one-fault: cổng thời gian (06b), thay fault ngẫu nhiên bằng đúng một lần tiêm giữa cửa sổ fault; in p50/p99/max
      của `gate_ns` và từng bước (seed không xong tính là ∞), thoát 1 nếu p99 của `gate_ns` >= 5 s. Dùng kèm --preload-bytes.
  vsim repro --workload W --seed S [--faults on|off] [--liveness-k K] [--preload-bytes B] [--one-fault K] [--disable-fault KINDS] [--with-pause] [--trace]
      Chạy lại một seed: cùng verdict + digest 100% (phải cùng --faults/--liveness-k với lần chạy gốc).
  vsim determinism --workload W --seeds A..B [-j N] [--other-binary PATH]
      Chạy dải seed, rồi chạy lại ở PROCESS MỚI (env sạch + nhiễu, -j khác, ASLR) và so digest từng seed.
      --other-binary: process thứ hai là binary khác (debug vs release).
  vsim golden [--update [--force]] [--file PATH]
      Kiểm (hoặc ghi) golden digest: 20 seed cố định mỗi workload. Đỏ nếu digest đổi mà SEED_EPOCH không tăng.
  vsim allocs [--update] [--file PATH] [-j N]
      Kiểm (hoặc ghi) baseline alloc: số alloc/byte của 20 seed cố định mỗi workload golden, tolerance 0 (tăng hay
      giảm đều đỏ). Tự kiểm -j1 vs -jN. Chỉ chạy ở build release (golden/allocs.txt).
  vsim digests --workload W --seeds A..B [-j N]
      In `D <seed> <kind> 0x<digest>` mỗi seed (dùng bởi `determinism` và `scripts/arch-digests.sh`: so digest chéo
      kiến trúc).
  vsim workloads
      Liệt kê workload.

Dải seed: A..B (B không gồm) hoặc một số N. Mã thoát: 0 ok, 1 fail, 2 dùng sai."
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = argv.first().map(String::as_str) else {
        println!("{}", usage());
        return ExitCode::from(2);
    };
    if matches!(cmd, "-h" | "--help" | "help") {
        println!("{}", usage());
        return ExitCode::SUCCESS;
    }
    let flags = match Flags::parse(&argv[1..]) {
        Ok(f) => f,
        Err(e) => return die(&e),
    };
    if cmd == "workloads" {
        for e in &vanta_workload::WORKLOADS {
            println!("{}{}", e.name, if e.golden { "" } else { "  (fixture)" });
        }
        return ExitCode::SUCCESS;
    }
    if !vanta_rt::SIM_BACKEND {
        eprintln!(
            "vsim: binary này build KHÔNG có --cfg vanta_sim; build lại: RUSTFLAGS=\"--cfg vanta_sim\" cargo build -p vanta-sim-run"
        );
        return ExitCode::from(2);
    }
    let r = match cmd {
        "run" => runner::cmd_run(&flags),
        "repro" => runner::cmd_repro(&flags),
        "determinism" => determinism::cmd_determinism(&flags),
        "digests" => determinism::cmd_digests(&flags),
        "golden" => golden::cmd_golden(&flags),
        "allocs" => allocs::cmd_allocs(&flags),
        _ => Err(format!("lệnh lạ: {cmd}")),
    };
    match r {
        Ok(code) => ExitCode::from(code),
        Err(e) => die(&e),
    }
}

fn die(msg: &str) -> ExitCode {
    eprintln!("vsim: {msg}\n\n{}", usage());
    ExitCode::from(2)
}
