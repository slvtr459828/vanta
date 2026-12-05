//! Kiểm DurableLog: bản đúng sạch, mỗi bug bị bắt ở seed đầu đã đo, repro khớp digest. Chỉ có nghĩa ở build
//! `--cfg vanta_sim` (CI chạy ở target dir sim); ở build thường mỗi test tự bỏ qua. Số đo đầy đủ: docs/bug-catalog.md.
use vanta_rt::SIM_BACKEND;
use vanta_sim::{Opts, SeedReport, Verdict};
use vanta_workload::find;

fn run(name: &str, seed: u64) -> SeedReport {
    (find(name).expect("registered").run)(seed, &Opts::default())
}

#[test]
fn correct_durablelog_is_clean() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..500 {
        assert_eq!(
            run("durablelog", seed).verdict,
            Verdict::Pass,
            "seed {seed}"
        );
    }
}

/// (workload, seed đầu tiên fail đo ở 10^4 seed; C1 ở 10^5). Nếu bug thôi bị bắt ở seed đó thì test đỏ: thay đổi
/// sim/fault/workload đã làm đổi tần suất bắt và cần đo lại.
const BUGS: [(&str, u64); 8] = [
    ("durablelog-b1", 5),
    ("durablelog-b2", 22),
    ("durablelog-b3", 54),
    ("durablelog-b4", 426),
    ("durablelog-b5", 3),
    ("durablelog-b10", 5),
    ("durablelog-b11", 316),
    ("durablelog-c1", 4187),
];

#[test]
fn each_bug_is_caught_and_repro_is_identical() {
    if !SIM_BACKEND {
        return;
    }
    for (name, first) in BUGS {
        let a = run(name, first);
        let b = run(name, first);
        assert!(
            matches!(a.verdict, Verdict::SafetyViolation(_)),
            "{name} seed {first}: {:?}",
            a.verdict
        );
        assert_eq!(a.verdict, b.verdict, "{name}");
        assert_eq!(a.digest, b.digest, "{name}");
    }
}
