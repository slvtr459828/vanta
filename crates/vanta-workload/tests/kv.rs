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

/// Seed đỏ của soak 10^6 ở `--liveness-k 3` như CI. Vòng 1 (run 48284058429, liveness): barrier kéo log của gen đã bị thay, kicker
/// không dựng lại log của core ghi dở. Vòng 2 (run 48340571392, panic): kicker dựng lại log đã bị gen sau thay trên cùng máy,
/// hai process ghi chung đĩa (`Gap` lệch của proxy, `record độ dài khác chỉ mục`); kv-random 227 là hồi quy của lần sửa đầu.
#[test]
fn soak_liveness_regressions_pass() {
    if !SIM_BACKEND {
        return;
    }
    let opts = Opts {
        liveness_k: 3,
        ..Opts::default()
    };
    for (name, seed) in [
        ("kv-random", 73099),
        ("kv-random", 227),
        ("kv-bank", 335326),
        ("kv-bank", 234349),
        ("kv-write-skew", 757114),
        ("kv-register", 152704),
        ("kv-random", 304243),
        ("kv-register", 252345),
        ("kv-write-skew", 158470),
        ("kv-bank", 319975),
        ("kv-random", 483563),
        ("kv-write-skew", 527766),
        // Phase 06a, soak 10^4: master thua cùng gen từng đè `Opened` của master thắng trong `Probe`.
        ("kv-random", 9687),
        ("kv-write-skew", 9699),
        ("kv-register", 9699),
        ("kv-register", 9700),
        ("kv-register", 2846),
        // Cổng 10^6 của 06a (run 48724470076): `Ok` của `write(6)` tới master muộn hơn `write(7)` và đè `confirmed` về gen 6.
        ("kv-write-skew", 429393),
        // Cổng 10^6 của 06b (run 48955817583): log đã trả lời `Lock` rồi mất dữ liệu (bit rot sau crash máy) làm `InitSegment` trả
        // `WrongGen` / donor hết lịch sử tới `RV` (panic của master); log bị master zombie thay trên cùng máy làm `InitSegment` chờ mãi.
        ("kv-bank", 865727),
        ("kv-register", 859558),
        ("kv-register", 359701),
        // Cùng run: nhãn "master chết ở bước k" đặt trong cửa sổ fault nổ giữa heal, sau lúc backoff của candidate đã dài.
        ("kv-bank", 860802),
    ] {
        let r = (find(name).expect("registered").run)(seed, &opts);
        assert_eq!(r.verdict, Verdict::Pass, "{name} seed {seed}");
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
/// transaction ngủ (gen đổi thì commit nhận lỗi khác `TooOld`): một phần nhỏ seed chạm `TooOld`, nên đo ở dải seed 80..100 (đã đo có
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

/// (workload, seed fail thấp nhất). Nếu fixture thôi bị bắt ở seed đó thì test đỏ: một thay đổi sim, fault,
/// workload hay checker đã đổi tần suất bắt và cần đo lại.
const BUGS: [(&str, u64); 10] = [
    ("kv-noresolver", 0),
    ("kv-k1", 0),
    ("kv-k2", 9),
    ("kv-k3", 24),
    ("kv-k4", 0),
    ("kv-k5", 1),
    ("kv-k6", 0),
    ("kv-k9", 0),
    ("kv-k10", 1),
    ("kv-c1", 12),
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

/// Như `run` nhưng panic của một seed (D7/D9: master assert khi log trả `WrongGen`) thành `Err(thông điệp)`.
fn try_run(name: &str, seed: u64) -> Result<SeedReport, String> {
    catch_unwind(AssertUnwindSafe(|| run(name, seed))).map_err(|p| {
        p.downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default()
    })
}

/// Fixture M2a (phase 05b) và K7 (về bảng sau khi checker đo lại tuổi `too_old` theo `WINDOW`): (workload, seed fail thấp
/// nhất ở dải đã đo). K7 p thấp (2/10^4) nên bảng này KHÔNG quét các seed nhỏ hơn như `BUGS`; test chỉ khẳng định seed đó đỏ
/// (verdict hoặc panic) và repro cho đúng kết quả cũ. D5/D8/D10/D11 chạy lịch chaos tường minh (`kv_sched`).
const M2A_BUGS: [(&str, u64); 12] = [
    // K7 (kv-bank, p ~ 7/10^4): seed đỏ thấp nhất của 10^4 seed GitHub (run 51127839526), repro cùng digest ở local.
    ("kv-k7", 906),
    // Seed bên dưới đo lại sau khi `kv-random` thêm transaction ghi lạnh, scan lạnh và đọc cũ (`SEED_EPOCH` 20), 300 seed đầu mỗi mutant;
    // đo lại ở phase 04b (value tự mô tả đổi digest): chỉ `kv-d16` đổi (0 -> 16).
    ("kv-d5", 4),
    ("kv-d6", 4),
    ("kv-d7", 1),
    ("kv-d8", 1),
    ("kv-d9", 4),
    ("kv-d10", 205),
    ("kv-d11", 27),
    ("kv-d12", 0),
    ("kv-d13", 37),
    ("kv-d14", 2),
    ("kv-d16", 16),
];

#[test]
fn m2a_mutants_fail_at_their_first_seed_and_repro_is_identical() {
    if !SIM_BACKEND {
        return;
    }
    for (name, seed) in M2A_BUGS {
        let a = try_run(name, seed);
        let b = try_run(name, seed);
        match (&a, &b) {
            (Ok(x), Ok(y)) => {
                assert!(!x.verdict.is_pass(), "{name} seed {seed} qua");
                assert_eq!((&x.verdict, x.digest), (&y.verdict, y.digest), "{name}");
            }
            (Err(x), Err(y)) => assert_eq!(x, y, "{name}"),
            _ => panic!("{name} seed {seed}: hai lần chạy khác loại kết quả"),
        }
    }
}

/// Mutant S của storage trên engine (M3a phase 04a): seed fail thấp nhất ở dải đã đo, 300 seed đầu (`docs/bug-catalog.md`). Như `M2A_BUGS`,
/// bảng KHÔNG quét các seed nhỏ hơn. S3 cần restart sau flush có batch KẾ `D` mang một ghi lạnh, S4 và S6 cần đọc ở `rv` cũ hơn `D`:
/// `kv-random` có transaction ghi lạnh, scan lạnh và đọc cũ cho các điều kiện đó.
const S_BUGS: [(&str, u64); 7] = [
    ("kv-s1", 45),
    ("kv-s2", 11),
    ("kv-s3", 63),
    ("kv-s4", 8),
    ("kv-s5", 1),
    ("kv-s6", 132),
    // Mutant engine E1 trên đường storage (phase 04b, `corrupt_reached_client`): seed đỏ thấp nhất đo được ở dải 0..2000.
    ("kv-e1", 519),
];

#[test]
fn storage_mutants_fail_at_their_first_seed_and_repro_is_identical() {
    if !SIM_BACKEND {
        return;
    }
    for (name, seed) in S_BUGS {
        let a = run(name, seed);
        let b = run(name, seed);
        assert!(
            matches!(a.verdict, Verdict::SafetyViolation(_)),
            "{name} seed {seed}: verdict {:?}",
            a.verdict
        );
        assert_eq!((&a.verdict, a.digest), (&b.verdict, b.digest), "{name}");
    }
}

/// Mỗi lịch tường minh có workload đối chứng (cùng lịch, KHÔNG đột biến) phải sạch: bản đúng chịu được chính lịch đó.
#[test]
fn explicit_schedules_are_clean_on_the_correct_system() {
    if !SIM_BACKEND {
        return;
    }
    for name in ["kv-d5-ctl", "kv-d8-ctl", "kv-d10-ctl", "kv-d11-ctl"] {
        for seed in 0..20 {
            assert_eq!(run(name, seed).verdict, Verdict::Pass, "{name} seed {seed}");
        }
    }
}

/// Lịch `StaleCommit` phải thực sự chạm nhánh `too_old` theo thế hệ của witness: bản đúng từ chối commit thô bằng `TooOld`.
#[test]
fn stale_commit_schedule_reaches_the_generation_too_old_path() {
    if !SIM_BACKEND {
        return;
    }
    // 60 seed: ở `SEED_EPOCH` 20 dải 0..30 không còn seed nào chạm (hai hit nằm ở 30..60).
    assert!(total("kv-d11-ctl", 0, 60, "aborted_too_old") > 0);
}

/// E1 (engine bỏ kiểm crc khi đọc page) chỉ lộ nếu byte rác tới client: phép kiểm value tự mô tả phải là thứ bắt nó, không phải witness
/// (value rác không còn là chữ số hay marker hợp lệ nhưng witness chỉ so với history; vi phạm phải mang đúng tên).
#[test]
fn e1_is_caught_by_corrupt_reached_client() {
    if !SIM_BACKEND {
        return;
    }
    let r = run("kv-e1", 519);
    assert!(
        matches!(&r.verdict, Verdict::SafetyViolation(m) if m.starts_with("corrupt_reached_client")),
        "{:?}",
        r.verdict
    );
}
