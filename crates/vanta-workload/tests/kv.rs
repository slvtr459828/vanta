//! Kiểm `kv-random` (M1 phase 03b): bản đúng sạch, mỗi fixture đột biến bị witness bắt ở seed đầu đã đo, repro khớp
//! digest. Chỉ có nghĩa ở build `--cfg vanta_sim` (CI chạy ở target dir sim); ở build thường mỗi test tự bỏ qua.
//! Số đo đầy đủ: docs/bug-catalog.md mục "Đường transaction M1".
use std::panic::{AssertUnwindSafe, catch_unwind};

use vanta_rt::SIM_BACKEND;
use vanta_sim::{Opts, SeedReport, Verdict};
use vanta_workload::find;

fn run(name: &str, seed: u64) -> SeedReport {
    (find(name).expect("registered").run)(seed, &Opts::default())
}

/// Như `run` nhưng panic của một seed (K8: storage từ chối batch trùng) thành `Err(thông điệp)` thay vì kéo test chết.
fn try_run(name: &str, seed: u64) -> Result<SeedReport, String> {
    catch_unwind(AssertUnwindSafe(|| run(name, seed))).map_err(|p| {
        p.downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default()
    })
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

/// Tổng một số đếm `Workload::stats` của `name` qua các seed `from..to`.
fn total(name: &str, from: u64, to: u64, stat: &str) -> u64 {
    (from..to)
        .flat_map(|s| run(name, s).stats)
        .filter(|(k, _)| *k == stat)
        .map(|(_, v)| v)
        .sum()
}

/// Review phase 04: `kv-random` không chạm `expire` và `TooOld`. `kv-bank` phải chạm cả hai (K7 của phase 06b cần): churn làm
/// step map vượt `EXPIRE_MIN`, transaction "ngủ" lâu hơn `WINDOW` nhận `TooOld`. Từ 05a, kick recovery cắt ngang phần lớn
/// transaction ngủ (gen đổi thì commit nhận lỗi khác `TooOld`): ~2% seed chạm `TooOld`, nên đo ở dải seed 80..100 (đã đo có
/// chạm; đổi sim/fault/harness thì có thể phải chọn lại dải).
#[test]
fn kv_bank_reaches_resolver_expire_and_too_old() {
    if !SIM_BACKEND {
        return;
    }
    for stat in ["resolver_expires", "aborted_too_old"] {
        assert!(
            total("kv-bank", 80, 100, stat) > 0,
            "kv-bank không chạm {stat}"
        );
    }
}

/// K7 (resolver không trả `TooOld`) vắng khỏi bảng: phase 05a tạm bỏ kiểm tuổi của `too_old` ở witness (recovery làm tuổi
/// của read version không còn đo được như M1), nên 300 seed không bắt được K7. Phase 05b siết lại checker và đưa K7 về.
/// Số đo của 05a (300 seed, harness có recovery); số 10^4 seed của M1 ở docs/bug-catalog.md là trước recovery.
/// (workload, seed fail thấp nhất). Nếu fixture thôi bị bắt ở seed đó thì test đỏ: một thay đổi sim, fault,
/// workload hay checker đã đổi tần suất bắt và cần đo lại.
const BUGS: [(&str, u64); 10] = [
    ("kv-noresolver", 0),
    ("kv-k1", 0),
    ("kv-k2", 0),
    ("kv-k3", 4),
    ("kv-k4", 0),
    ("kv-k5", 1),
    ("kv-k6", 0),
    ("kv-k9", 27),
    ("kv-k10", 0),
    ("kv-c1", 17),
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

/// K8 lộ qua hai đường: storage từ chối batch trùng ở cuối log (panic, ~3% seed sau 05a) hoặc witness thấy log không tăng nghiêm
/// ngặt (~2%). Cả hai đều là fail: seed 0 và 1 panic, seed 78 là seed safety đầu tiên.
#[test]
fn k8_is_caught_by_the_storage_assert_or_the_witness() {
    if !SIM_BACKEND {
        return;
    }
    let msg = try_run("kv-k8", 1).expect_err("seed 1 panics");
    assert!(msg.contains("không lớn hơn applied"), "{msg}");
    assert_eq!(try_run("kv-k8", 1).expect_err("repro"), msg);
    let (a, b) = (run("kv-k8", 78), run("kv-k8", 78));
    assert!(
        a.verdict.message().contains("not strictly increasing"),
        "{:?}",
        a.verdict
    );
    assert_eq!((a.verdict, a.digest), (b.verdict, b.digest));
}
