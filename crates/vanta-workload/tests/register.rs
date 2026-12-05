//! Kiểm PrimaryBackupRegister: bản đúng sạch, mỗi bug bị bắt trong dải seed nhỏ, repro khớp digest. Chỉ có nghĩa ở build
//! `--cfg vanta_sim` (CI chạy ở target dir sim); ở build thường mỗi test tự bỏ qua. Số đo đầy đủ: docs/bug-catalog.md.
use vanta_rt::SIM_BACKEND;
use vanta_sim::{Opts, SeedReport, Verdict};
use vanta_workload::find;

fn run(name: &str, seed: u64) -> SeedReport {
    (find(name).expect("registered").run)(seed, &Opts::default())
}

#[test]
fn correct_register_is_clean() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..300 {
        assert_eq!(run("register", seed).verdict, Verdict::Pass, "seed {seed}");
    }
}

/// (workload, seed đầu tiên fail đo ở 10^4 seed, loại verdict). Dải kiểm = seed đầu + 1: nếu bug thôi bị bắt ở seed đó
/// thì test đỏ, nghĩa là thay đổi sim/fault/workload đã làm đổi tần suất bắt và cần đo lại.
const BUGS: [(&str, u64, bool); 5] = [
    ("register-b6", 27, true),
    ("register-b7", 32, true),
    ("register-b8", 0, false),
    ("register-b9", 794, true),
    ("register-c2", 7186, true),
];

#[test]
fn each_bug_is_caught_and_repro_is_identical() {
    if !SIM_BACKEND {
        return;
    }
    for (name, first, safety) in BUGS {
        let a = run(name, first);
        let b = run(name, first);
        match (&a.verdict, safety) {
            (Verdict::SafetyViolation(_), true) | (Verdict::LivenessViolation(_), false) => {}
            (v, _) => panic!("{name} seed {first}: verdict {v:?}"),
        }
        assert_eq!(a.verdict, b.verdict, "{name}");
        assert_eq!(a.digest, b.digest, "{name}");
    }
}
