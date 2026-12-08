//! Kiểm `coord-register` (M2a phase 04, gate A2): bản đúng sạch, mỗi đột biến D1/D2/D3 bị oracle bắt ở seed đầu đã đo,
//! repro khớp digest. Chỉ có nghĩa ở build `--cfg vanta_sim` (CI chạy ở target dir sim); ở build thường mỗi test tự bỏ
//! qua. Số đo đầy đủ: docs/bug-catalog.md mục M2a.
use vanta_rt::SIM_BACKEND;
use vanta_sim::{Opts, SeedReport, Verdict};
use vanta_workload::find;

fn run(name: &str, seed: u64) -> SeedReport {
    (find(name).expect("registered").run)(seed, &Opts::default())
}

#[test]
fn correct_coord_register_is_clean() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..20 {
        assert_eq!(
            run("coord-register", seed).verdict,
            Verdict::Pass,
            "seed {seed}"
        );
    }
}

/// (workload, seed fail THẤP NHẤT đo ở 10^4 seed). Thôi bị bắt ở seed đó, hoặc có seed nhỏ hơn cũng fail, thì một thay đổi
/// sim, fault, workload hay oracle đã đổi tần suất bắt và cần đo lại.
const BUGS: [(&str, u64, &str); 3] = [
    ("coord-register-d1", 0, "(b1)"),
    ("coord-register-d2", 7, "(c)"),
    ("coord-register-d3", 187, "never bit-flipped"),
];

#[test]
fn each_mutant_is_caught_and_repro_is_identical() {
    if !SIM_BACKEND {
        return;
    }
    for (name, first, why) in BUGS {
        let a = run(name, first);
        let b = run(name, first);
        assert!(
            matches!(&a.verdict, Verdict::SafetyViolation(m) if m.contains(why)),
            "{name} seed {first}: verdict {:?}",
            a.verdict
        );
        assert_eq!(a.verdict, b.verdict, "{name}");
        assert_eq!(a.digest, b.digest, "{name}");
        // Quét các seed nhỏ hơn chỉ khi rẻ (build debug chậm ~0,5 s/seed): `first` lớn thì `vsim run --seeds 0..first` ở bước
        // đo của docs/bug-catalog.md là chứng cứ chính.
        for seed in 0..first.min(10) {
            assert_eq!(
                run(name, seed).verdict,
                Verdict::Pass,
                "{name} seed {seed} < {first}"
            );
        }
    }
}

/// Coverage của nhánh khó chạm: trong 24 seed phải có coordinator vào `Corrupt` (nhờ `inject`) và có value chosen; không
/// thì D2/D3 và (c) không có gì để bắt.
#[test]
fn corrupt_boots_and_chosen_values_are_reached() {
    if !SIM_BACKEND {
        return;
    }
    let total = |stat: &str| -> u64 {
        (0..24)
            .flat_map(|s| run("coord-register", s).stats)
            .filter(|(k, _)| *k == stat)
            .map(|(_, v)| v)
            .sum()
    };
    assert!(total("boots_corrupt") > 0, "không seed nào chạm Corrupt");
    assert!(total("chosen") > 0, "không có value nào chosen");
}
