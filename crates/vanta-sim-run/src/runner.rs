//! Vòng chạy nhiều seed: MỖI SEED MỘT THREAD MỚI, thread thoát khi xong seed (cô lập TLS/allocator/state giữa
//! các seed; plan.md Validation Log). Tối đa `jobs` thread cùng lúc. Đây là chỗ DUY NHẤT dùng đồng hồ.
//!
//! Watchdog: một seed chạy quá `--watchdog` giây (wall-clock) bị coi là liveness fail. Không giết được thread, nên
//! ta chỉ BỎ RƠI nó: in seed, giải phóng slot, đếm vào `timeouts`; thread bỏ rơi chạy tiếp tới khi tự hết ngân sách
//! poll (hoặc mãi mãi nếu kẹt thật), kết quả muộn bị bỏ. Process thoát bằng `exit` nên không chờ chúng. Hệ quả: một
//! seed kẹt thật ăn một core tới hết lần chạy; sửa bằng cách chạy lại seed đó với `repro` dưới debugger.
use std::collections::BTreeMap;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use vanta_sim::{Entry, Opts, SeedReport};

use crate::alloc_count;
use crate::args::Flags;
use crate::report::{Agg, cpu_seconds, print_run};

const STACK: usize = 8 << 20;

pub enum Kind {
    Report(Box<SeedReport>),
    Panic(String),
    /// Quá watchdog (wall-clock) — thread bị bỏ rơi.
    Timeout,
}

pub struct SeedOutcome {
    pub seed: u64,
    pub kind: Kind,
    /// Wall-clock của riêng seed (đo trong thread).
    pub wall: Duration,
    /// Số alloc / byte yêu cầu của riêng `run(seed)` (0 nếu panic/timeout). Xem `alloc_count`.
    pub allocs: u64,
    pub bytes: u64,
}

/// Chạy `seeds`, gọi `on_result` cho từng kết quả theo thứ tự hoàn tất. Trả số seed bị bỏ rơi.
pub fn run_seeds(
    entry: &Entry,
    seeds: Range<u64>,
    opts: &Opts,
    jobs: usize,
    watchdog: Duration,
    mut on_result: impl FnMut(SeedOutcome),
) -> usize {
    let (tx, rx) = mpsc::channel::<SeedOutcome>();
    let mut inflight: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut next = seeds.start;
    let mut abandoned = 0;
    loop {
        while inflight.len() < jobs && next < seeds.end {
            let (tx, seed, opts, run) = (tx.clone(), next, opts.clone(), entry.run);
            let spawned = thread::Builder::new()
                .name(format!("seed-{seed}"))
                .stack_size(STACK)
                .spawn(move || {
                    let t0 = Instant::now();
                    let caught = catch_unwind(AssertUnwindSafe(|| {
                        alloc_count::reset();
                        let r = run(seed, &opts);
                        (r, alloc_count::read())
                    }));
                    let (kind, (allocs, bytes)) = match caught {
                        Ok((r, n)) => (Kind::Report(Box::new(r)), n),
                        Err(p) => (Kind::Panic(panic_msg(&*p)), (0, 0)),
                    };
                    let _ = tx.send(SeedOutcome {
                        seed,
                        kind,
                        wall: t0.elapsed(),
                        allocs,
                        bytes,
                    });
                });
            if let Err(e) = spawned {
                on_result(SeedOutcome {
                    seed,
                    kind: Kind::Panic(format!("không tạo được thread: {e}")),
                    wall: Duration::ZERO,
                    allocs: 0,
                    bytes: 0,
                });
            } else {
                inflight.insert(seed, Instant::now());
            }
            next += 1;
        }
        if inflight.is_empty() {
            break;
        }
        if let Ok(o) = rx.recv_timeout(Duration::from_millis(20))
            && inflight.remove(&o.seed).is_some()
        {
            on_result(o); // kết quả của seed đã bị bỏ rơi thì rơi vào nhánh không-có-trong-inflight và bị bỏ
        }
        let now = Instant::now();
        let late: Vec<u64> = inflight
            .iter()
            .filter(|(_, t)| now.duration_since(**t) > watchdog)
            .map(|(s, _)| *s)
            .collect();
        for seed in late {
            inflight.remove(&seed);
            abandoned += 1;
            eprintln!(
                "WATCHDOG seed={seed}: quá {}s wall-clock, bỏ rơi thread (liveness fail)",
                watchdog.as_secs_f64()
            );
            on_result(SeedOutcome {
                seed,
                kind: Kind::Timeout,
                wall: watchdog,
                allocs: 0,
                bytes: 0,
            });
        }
    }
    abandoned
}

fn panic_msg(p: &(dyn std::any::Any + Send)) -> String {
    p.downcast_ref::<&str>()
        .map(|s| (*s).to_string())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "panic không rõ".into())
}

pub fn watchdog(flags: &Flags) -> Result<Duration, String> {
    Ok(Duration::from_secs_f64(
        flags.num::<f64>("--watchdog")?.unwrap_or(30.0),
    ))
}

pub fn cmd_run(flags: &Flags) -> Result<u8, String> {
    let entry = flags.entry()?;
    let seeds = flags.seeds()?;
    let opts = flags.opts()?;
    let (jobs, wd) = (flags.jobs()?, watchdog(flags)?);
    let n = seeds.end - seeds.start;
    let mut agg = Agg::default();
    let (cpu0, t0) = (cpu_seconds(), Instant::now());
    let abandoned = run_seeds(entry, seeds.clone(), &opts, jobs, wd, |o| agg.add(&o));
    let (wall, cpu) = (t0.elapsed(), cpu_seconds() - cpu0);
    let gate = crate::report::Gate {
        min_fault_hits: flags.num("--min-fault-hits")?,
        min_crash_sites: flags.num("--min-crash-sites")?,
    };
    let ok = print_run(entry.name, &seeds, n, &opts, jobs, wall, cpu, &agg, &gate);
    if abandoned > 0 {
        eprintln!("{abandoned} thread bị bỏ rơi do watchdog; thoát bằng exit không join");
    }
    let code = u8::from(!ok);
    // Thoát cứng: thread bị bỏ rơi có thể còn chạy.
    std::process::exit(i32::from(code));
}

pub fn cmd_repro(flags: &Flags) -> Result<u8, String> {
    let entry = flags.entry()?;
    let seed: u64 = flags.need("--seed")?;
    let opts = flags.opts()?;
    let run = entry.run;
    // Thread mới như `run` (cùng điều kiện cô lập).
    let r = thread::Builder::new()
        .stack_size(STACK)
        .spawn(move || run(seed, &opts))
        .map_err(|e| e.to_string())?
        .join()
        .map_err(|p| format!("panic: {}", panic_msg(&*p)))?;
    println!(
        "RESULT workload={} seed={} verdict={} digest=0x{:016x}",
        r.workload,
        r.seed,
        r.verdict.kind(),
        r.digest
    );
    if !r.verdict.message().is_empty() {
        println!("message: {}", r.verdict.message());
    }
    println!(
        "polls={} sim_end={}ns sched={:?} heal_ns={:?}",
        r.polls, r.sim_end_ns, r.sched, r.heal_ns
    );
    println!("faults: {:?}", r.faults);
    let hits: Vec<String> = r
        .fault_counts
        .iter()
        .filter(|(_, n)| *n > 0)
        .map(|(k, n)| format!("{}={n}", k.name()))
        .collect();
    println!("fault hits: {}", hits.join(" "));
    for (i, [tag, a, b]) in r.trace.iter().enumerate() {
        println!(
            "{i:>7} {:<14} {a:#018x} {b:#018x}",
            vanta_rt::tag_name(*tag)
        );
    }
    Ok(u8::from(!r.verdict.is_pass()))
}

#[cfg(test)]
mod tests {
    use vanta_sim::{Ctx, Verdict, Workload};

    use super::*;

    /// Workload cố ý quay mãi (không đẩy thời gian ảo, không xong): chỉ watchdog wall-clock bắt được trước khi
    /// ngân sách poll (đặt rất lớn) cạn.
    struct Spin;
    impl Workload for Spin {
        type History = ();
        const NAME: &'static str = "spin";
        const FAULT_WINDOW: vanta_rt::Duration = vanta_rt::Duration::from_millis(1);
        const HEAL_BASE: vanta_rt::Duration = vanta_rt::Duration::from_millis(1);
        async fn run(_: Ctx) {
            loop {
                vanta_rt::yield_now().await;
            }
        }
        fn check(_: &()) -> Verdict {
            Verdict::Pass
        }
    }

    #[test]
    fn watchdog_flags_a_spinning_workload() {
        if !vanta_rt::SIM_BACKEND {
            return;
        }
        let opts = Opts {
            poll_budget: 4_000_000_000, // không bao giờ cạn trong test
            ..Opts::default()
        };
        let mut got = Vec::new();
        let t0 = Instant::now();
        let abandoned = run_seeds(
            &Entry::of::<Spin>(false),
            7..9,
            &opts,
            2,
            Duration::from_millis(200),
            |o| got.push((o.seed, matches!(o.kind, Kind::Timeout))),
        );
        got.sort_unstable();
        assert_eq!(got, [(7, true), (8, true)]);
        assert_eq!(abandoned, 2);
        assert!(t0.elapsed() < Duration::from_secs(5));
    }

    fn boom(_: u64, _: &Opts) -> SeedReport {
        panic!("boom");
    }

    #[test]
    fn panic_in_a_seed_is_reported_not_fatal() {
        let e = Entry {
            name: "boom",
            run: boom,
            golden: false,
        };
        let mut got = Vec::new();
        run_seeds(
            &e,
            0..3,
            &Opts::default(),
            2,
            Duration::from_secs(10),
            |o| {
                got.push(matches!(&o.kind, Kind::Panic(m) if m == "boom"));
            },
        );
        assert_eq!(got, [true; 3]);
    }
}
