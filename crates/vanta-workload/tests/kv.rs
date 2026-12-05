//! Kiểm `kv-random` (M1 phase 03b): bản đúng sạch, mỗi fixture đột biến bị witness bắt ở seed đầu đã đo, repro khớp
//! digest. Chỉ có nghĩa ở build `--cfg vanta_sim` (CI chạy ở target dir sim); ở build thường mỗi test tự bỏ qua.
//! Số đo đầy đủ: docs/bug-catalog.md mục "Đường transaction M1".
use vanta_rt::SIM_BACKEND;
use vanta_sim::{Opts, SeedReport, Verdict};
use vanta_workload::find;

fn run(name: &str, seed: u64) -> SeedReport {
    (find(name).expect("registered").run)(seed, &Opts::default())
}

#[test]
fn correct_kv_random_is_clean() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..50 {
        assert_eq!(run("kv-random", seed).verdict, Verdict::Pass, "seed {seed}");
    }
}

/// (workload, seed fail thấp nhất đo ở 10^4 seed). Nếu fixture thôi bị bắt ở seed đó thì test đỏ: một thay đổi sim, fault,
/// workload hay checker đã đổi tần suất bắt và cần đo lại.
const BUGS: [(&str, u64); 5] = [
    ("kv-noresolver", 0),
    ("kv-k1", 0),
    ("kv-k3", 0),
    ("kv-k4", 0),
    ("kv-k5", 1),
];

#[test]
fn each_mutant_is_caught_by_the_witness_and_repro_is_identical() {
    if !SIM_BACKEND {
        return;
    }
    for (name, first) in BUGS {
        let a = run(name, first);
        let b = run(name, first);
        assert!(
            matches!(a.verdict, Verdict::SafetyViolation(_)),
            "{name} seed {first}: verdict {:?}",
            a.verdict
        );
        assert_eq!(a.verdict, b.verdict, "{name}");
        assert_eq!(a.digest, b.digest, "{name}");
        // `first` là seed fail THẤP NHẤT: mọi seed nhỏ hơn phải Pass, không thì bảng đã cũ (seed fail sớm hơn chưa được ghi).
        for seed in 0..first {
            assert_eq!(
                run(name, seed).verdict,
                Verdict::Pass,
                "{name} seed {seed} < {first}"
            );
        }
    }
}
