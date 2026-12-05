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

/// Bản đúng của workload gate sạch ở các seed đầu (10^4 seed nằm ở `scripts/ci.sh`).
#[test]
fn correct_gate_workloads_are_clean() {
    if !SIM_BACKEND {
        return;
    }
    for name in ["kv-bank", "kv-write-skew", "kv-register"] {
        for seed in 0..30 {
            assert_eq!(run(name, seed).verdict, Verdict::Pass, "{name} seed {seed}");
        }
    }
}

/// Tổng một số đếm `Workload::stats` của `name` qua các seed `0..n`.
fn total(name: &str, n: u64, stat: &str) -> u64 {
    (0..n)
        .flat_map(|s| run(name, s).stats)
        .filter(|(k, _)| *k == stat)
        .map(|(_, v)| v)
        .sum()
}

/// Review phase 04: `kv-random` không chạm `expire` và `TooOld`. `kv-bank` phải chạm cả hai (K7 của phase 06b cần): churn làm
/// step map vượt `EXPIRE_MIN`, transaction "ngủ" lâu hơn `WINDOW` nhận `TooOld`.
#[test]
fn kv_bank_reaches_resolver_expire_and_too_old() {
    if !SIM_BACKEND {
        return;
    }
    for stat in ["resolver_expires", "aborted_too_old"] {
        assert!(total("kv-bank", 20, stat) > 0, "kv-bank không chạm {stat}");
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
