//! Cùng seed => cùng chuỗi poll và digest (1000 seed x 2 lần chạy).
#![cfg(vanta_sim)]

mod common;

use std::collections::BTreeSet;

use common::{run_cfg, workload};
use vanta_rt::{Config, Runtime, SchedMode};

#[test]
fn same_seed_same_log_and_digest_over_1000_seeds() {
    let mut modes = BTreeSet::new();
    let mut digests = BTreeSet::new();
    for seed in 0..1000u64 {
        let a = run_cfg(seed, Config::default(), workload(seed));
        let b = run_cfg(seed, Config::default(), workload(seed));
        assert_eq!(a.value, b.value, "seed {seed}: log lệch");
        assert_eq!(a.digest, b.digest, "seed {seed}: digest lệch");
        assert_eq!(a.polls, b.polls);
        assert_eq!(a.end, b.end);
        modes.insert(format!(
            "{:?}",
            Runtime::new(seed, Config::default()).sched_mode()
        ));
        digests.insert(a.digest);
    }
    assert_eq!(
        modes.len(),
        3,
        "cả Random/Fifo/Lifo phải xuất hiện: {modes:?}"
    );
    assert!(
        digests.len() > 900,
        "digest phải phân biệt seed: {}",
        digests.len()
    );
}

#[test]
fn modes_differ_but_each_is_deterministic() {
    let run = |m: SchedMode| {
        let cfg = Config {
            sched: Some(m),
            ..Config::default()
        };
        let a = run_cfg(5, cfg.clone(), workload(5));
        let b = run_cfg(5, cfg, workload(5));
        assert_eq!((a.digest, &a.value), (b.digest, &b.value));
        a.digest
    };
    let (r, f, l) = (
        run(SchedMode::Random),
        run(SchedMode::Fifo),
        run(SchedMode::Lifo),
    );
    assert!(r != f && f != l && r != l);
}

#[test]
fn liveness_violations_carry_the_seed() {
    use vanta_rt::{Duration, LivenessKind};
    let cfg = Config {
        poll_budget: 1000,
        ..Config::default()
    };
    let e = Runtime::new(42, cfg)
        .run(async {
            loop {
                vanta_rt::yield_now().await;
            }
        })
        .unwrap_err();
    assert_eq!((e.seed, e.kind), (42, LivenessKind::PollBudget));

    let cfg = Config {
        time_budget: Duration::from_secs(10),
        ..Config::default()
    };
    let e = Runtime::new(43, cfg)
        .run(async {
            loop {
                vanta_rt::sleep(Duration::from_secs(1)).await;
            }
        })
        .unwrap_err();
    assert_eq!((e.seed, e.kind), (43, LivenessKind::TimeBudget));

    let e = Runtime::new(44, Config::default())
        .run(std::future::pending::<()>())
        .unwrap_err();
    assert_eq!((e.seed, e.kind), (44, LivenessKind::Deadlock));
}
