//! Kiểm harness phase 06 trên workload khói. Chỉ có nghĩa ở build `--cfg vanta_sim` (CI chạy ở target dir sim);
//! ở build thường mỗi test tự bỏ qua vì `run_seed` cần backend sim.
use vanta_rt::SIM_BACKEND;
use vanta_rt::sim::FaultKind;
use vanta_sim::{Opts, SeedReport, Verdict};
use vanta_workload::find;

fn run(name: &str, seed: u64, opts: &Opts) -> SeedReport {
    (find(name).expect("registered").run)(seed, opts)
}

#[test]
fn repro_gives_identical_verdict_and_digest_for_passing_and_failing_seeds() {
    if !SIM_BACKEND {
        return;
    }
    let opts = Opts::default();
    let (mut pass, mut fail) = (0, 0);
    for seed in 0..120 {
        let a = run("smoke-bug", seed, &opts);
        let b = run("smoke-bug", seed, &opts);
        assert_eq!(a.verdict, b.verdict, "seed {seed}");
        assert_eq!(a.digest, b.digest, "seed {seed}");
        assert_eq!((a.polls, a.sim_end_ns), (b.polls, b.sim_end_ns));
        match a.verdict {
            Verdict::Pass => pass += 1,
            Verdict::SafetyViolation(_) => fail += 1,
            Verdict::LivenessViolation(m) => panic!("seed {seed}: liveness: {m}"),
        }
    }
    assert!(
        pass > 10 && fail > 10,
        "cần cả seed pass lẫn fail: {pass}/{fail}"
    );
}

#[test]
fn smoke_is_clean_with_faults_on_and_off() {
    if !SIM_BACKEND {
        return;
    }
    for faults in [true, false] {
        let opts = Opts {
            faults,
            ..Opts::default()
        };
        for seed in 0..300 {
            let r = run("smoke", seed, &opts);
            assert_eq!(r.verdict, Verdict::Pass, "seed {seed} faults={faults}");
        }
    }
}

/// `HEAL_BASE` hiệu chỉnh từ lần chạy không lỗi: heal quan sát được không vượt nó (rồi ×k cho phần dư).
#[test]
fn heal_base_is_calibrated_from_no_fault_runs() {
    if !SIM_BACKEND {
        return;
    }
    let opts = Opts {
        faults: false,
        ..Opts::default()
    };
    let max = (0..300)
        .map(|s| run("smoke", s, &opts).heal_ns.expect("heal phase ran"))
        .max()
        .expect("seeds");
    let base = <vanta_workload::smoke::Smoke<false> as vanta_sim::Workload>::HEAL_BASE.as_nanos();
    assert!(
        max <= base,
        "heal lớn nhất {max}ns > HEAL_BASE {base}ns: hiệu chỉnh lại"
    );
    assert!(
        max * 4 >= base,
        "HEAL_BASE {base}ns quá rộng so với {max}ns: hiệu chỉnh lại"
    );
}

#[test]
fn trace_is_off_by_default_and_never_changes_the_digest() {
    if !SIM_BACKEND {
        return;
    }
    for seed in [1, 5, 77] {
        let plain = run("smoke", seed, &Opts::default());
        let traced = run(
            "smoke",
            seed,
            &Opts {
                trace: true,
                ..Opts::default()
            },
        );
        assert!(plain.trace.is_empty());
        assert!(traced.trace.len() > 100);
        assert_eq!(plain.digest, traced.digest, "seed {seed}");
    }
}

/// Swarm đủ đa dạng để MỌI loại fault chạm được, và mỗi điểm crash/buggify được ghi nhận.
#[test]
fn every_fault_kind_is_reachable_through_swarm() {
    if !SIM_BACKEND {
        return;
    }
    let mut total = [0u64; vanta_rt::sim::FAULT_KINDS];
    let (mut buggify_sites, mut crash_sites) = (0, std::collections::BTreeSet::new());
    for seed in 0..600 {
        let r = run("smoke", seed, &Opts::default());
        for (k, n) in r.fault_counts.iter() {
            total[k as usize] += n;
        }
        buggify_sites += r.buggify.iter().filter(|(_, s)| s.fired > 0).count();
        crash_sites.extend(r.crash_sites.iter().map(|(s, _)| *s));
    }
    for k in FaultKind::ALL {
        // smoke không có topology AZ: mất AZ và partition AZ chỉ chạm được ở workload kv (`scripts/ci.sh` kiểm ở đó).
        // Fault đĩa của M3a chỉ có với file trong `disk_fault_prefix`, workload này không bật (test ở `vanta-rt/tests/disk_faults.rs`).
        if matches!(
            k,
            FaultKind::AzLoss
                | FaultKind::AzPartition
                | FaultKind::Lse
                | FaultKind::MisdirectedWrite
                | FaultKind::DiskFull
                | FaultKind::Pause
        ) {
            continue;
        }
        assert!(
            total[k as usize] >= 10,
            "{}: {} lần/600 seed",
            k.name(),
            total[k as usize]
        );
    }
    assert!(buggify_sites > 0);
    assert!(
        crash_sites.len() >= 6,
        "chỉ {} điểm await có crash",
        crash_sites.len()
    );
}

#[test]
fn faults_off_runs_inject_nothing() {
    if !SIM_BACKEND {
        return;
    }
    let r = run(
        "smoke",
        3,
        &Opts {
            faults: false,
            ..Opts::default()
        },
    );
    assert!(r.fault_counts.iter().all(|(_, n)| n == 0));
    assert!(r.crash_sites.is_empty() && r.crash_untracked == 0);
}
