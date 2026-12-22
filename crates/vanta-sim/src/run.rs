//! `run_seed`: một seed = một `Runtime` (thread gọi) + một `Workload`. Trả mọi thứ harness cần để báo cáo,
//! kể cả khi liveness lỗi. Không rút, không đọc thứ gì ngoài `(seed, opts)`.
use vanta_rt::sim::{FaultConfig, FaultCounts, FaultKind};
use vanta_rt::{BuggifySite, Config, CrashSite, Duration, Fx64, LivenessKind, Runtime, SchedMode};

use crate::hist::{HistHasher, HistoryHash};
use crate::swarm;
use crate::workload::{Ctx, OneFault, Verdict, Workload};

/// Tuỳ chọn một seed. Chỉ là số/cờ: cùng `(workload, seed, opts)` => cùng `SeedReport` (verdict, digest).
/// `repro` PHẢI dùng cùng `opts` với lần chạy gốc.
#[derive(Clone, Debug)]
pub struct Opts {
    /// `false` = `FaultConfig::none()` (lần chạy không lỗi, dùng để hiệu chỉnh `HEAL_BASE`).
    pub faults: bool,
    /// Ablation: ép các loại fault này về 0 sau khi swarm rút cấu hình (`swarm::disable`). Rỗng = không đổi gì.
    pub disable: Vec<FaultKind>,
    /// Bật nhóm swarm pause (`swarm::with_pause`, tắt mặc định; workload có `Workload::PAUSE` bật sẵn) trước `disable`. Đổi lịch của seed nên `repro` phải cùng cờ.
    pub pause: bool,
    /// Ghi trace sự kiện vào `SeedReport::trace`. Không đổi digest.
    pub trace: bool,
    /// `T = liveness_k * W::HEAL_BASE`.
    pub liveness_k: u64,
    /// Dung lượng nạp trước (byte) cho workload có hỗ trợ; 0 = không nạp.
    pub preload_bytes: u64,
    /// Cổng thời gian: đúng một fault tường minh, không fault ngẫu nhiên (ghi đè `faults`).
    pub one_fault: Option<OneFault>,
    pub poll_budget: u64,
    pub time_budget: Duration,
}

impl Default for Opts {
    fn default() -> Self {
        Opts {
            faults: true,
            disable: Vec::new(),
            pause: false,
            trace: false,
            liveness_k: 10,
            preload_bytes: 0,
            one_fault: None,
            poll_budget: 2_000_000,
            time_budget: Duration::from_secs(60),
        }
    }
}

#[derive(Debug)]
pub struct SeedReport {
    pub seed: u64,
    pub workload: &'static str,
    pub verdict: Verdict,
    /// Digest cuối: executor (lập lịch, mọi lần rút RNG, payload, sự kiện fault) + hash history + verdict.
    pub digest: u64,
    pub polls: u64,
    pub sim_end_ns: u64,
    pub sched: SchedMode,
    pub faults: FaultConfig,
    pub fault_counts: FaultCounts,
    pub buggify: Vec<(CrashSite, BuggifySite)>,
    /// Điểm await có task bị kill đang treo ở đó, kèm số lần (xem `Runtime::crash_sites`).
    pub crash_sites: Vec<(CrashSite, u64)>,
    pub crash_untracked: u64,
    /// Thời gian ảo giai đoạn heal đã chờ (None nếu workload không gọi `heal_phase`).
    pub heal_ns: Option<u64>,
    /// Trace `[tag, a, b]` nếu `Opts::trace`.
    pub trace: Vec<[u64; 3]>,
    /// `Workload::stats` của history (rỗng nếu seed không chạy xong).
    pub stats: Vec<(&'static str, u64)>,
}

pub fn run_seed<W: Workload>(seed: u64, opts: &Opts) -> SeedReport {
    if !vanta_rt::SIM_BACKEND {
        panic!("run_seed cần build --cfg vanta_sim (RUSTFLAGS=\"--cfg vanta_sim\")");
    }
    let plan = swarm::plan(seed, W::FAULT_WINDOW);
    let faults = if opts.faults && opts.one_fault.is_none() {
        let mut f = plan.faults;
        if !W::DISK_FAULT_PREFIX.is_empty() {
            swarm::with_disk_faults(
                &mut f,
                seed,
                W::FAULT_WINDOW,
                W::DISK_FAULT_PREFIX,
                W::DISK_FULL_DENSE,
            );
        }
        if opts.pause || W::PAUSE {
            swarm::with_pause(&mut f, seed, W::FAULT_WINDOW);
        }
        swarm::disable(&mut f, &opts.disable);
        f
    } else {
        FaultConfig::none()
    };
    let cfg = Config {
        poll_budget: opts.poll_budget,
        time_budget: opts.time_budget,
        trace: opts.trace,
        ..Config::default() // sched = None => SchedMode::from_seed(seed) = plan.sched
    };
    let rt = Runtime::new(seed, cfg);
    let ctx = Ctx {
        seed,
        faults,
        no_process_crash: opts.disable.contains(&FaultKind::ProcessCrash),
        fault_window: W::FAULT_WINDOW,
        heal_budget: Duration::from_nanos(W::HEAL_BASE.as_nanos().saturating_mul(opts.liveness_k)),
        preload_bytes: opts.preload_bytes,
        one_fault: opts.one_fault,
        heal_took: Default::default(),
    };
    let heal_took = ctx.heal_took.clone();
    let res = rt.run(W::run(ctx));

    let mut fold = Fx64::default();
    let (verdict, polls, end_ns, stats) = match res {
        Ok(out) => {
            let verdict = W::check(&out.value);
            let stats = W::stats(&out.value);
            let mut h = HistHasher::new();
            out.value.feed(&mut h);
            fold.write_u64(out.digest);
            fold.write_u64(h.finish());
            (verdict, out.polls, out.end.as_nanos(), stats)
        }
        Err(lv) => {
            let why = match lv.kind {
                LivenessKind::PollBudget => "poll budget exceeded",
                LivenessKind::TimeBudget => "simulated time budget exceeded",
                LivenessKind::Deadlock => "deadlock (nothing runnable, no timers)",
            };
            fold.write_u64(rt.digest());
            fold.write_u64(0xDEAD);
            let v = Verdict::LivenessViolation(format!(
                "{why} (polls={}, sim_now={}ns)",
                lv.polls,
                lv.now.as_nanos()
            ));
            (v, lv.polls, lv.now.as_nanos(), Vec::new())
        }
    };
    fold.write_u64(verdict.tag());
    fold.write_bytes(verdict.message().as_bytes());

    let (crash_sites, crash_untracked) = rt.crash_sites();
    SeedReport {
        seed,
        workload: W::NAME,
        digest: fold.finish(),
        polls,
        sim_end_ns: end_ns,
        sched: rt.sched_mode(),
        faults,
        fault_counts: rt.fault_counts(),
        buggify: rt.buggify_sites(),
        crash_sites,
        crash_untracked,
        heal_ns: heal_took.get(),
        trace: rt.take_trace(),
        stats,
        verdict,
    }
}

/// Dòng registry: tên + hàm chạy một seed. Workload đăng ký bằng `Entry::of::<W>()`; registry là mảng `static` các
/// `Entry` (con trỏ hàm, không trạng thái) ở crate chứa workload (`vanta-workload`).
#[derive(Clone, Copy)]
pub struct Entry {
    pub name: &'static str,
    pub run: fn(u64, &Opts) -> SeedReport,
    /// Có nằm trong golden digest không (fixture kiểm thử harness thì không).
    pub golden: bool,
}

impl Entry {
    pub const fn of<W: Workload>(golden: bool) -> Entry {
        Entry {
            name: W::NAME,
            run: run_seed::<W>,
            golden,
        }
    }
}
