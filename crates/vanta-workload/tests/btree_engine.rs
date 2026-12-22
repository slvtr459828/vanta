//! Seed ghim của `btree-engine` (bản đúng). Chỉ có nghĩa ở build `--cfg vanta_sim`; ở build thường test tự bỏ qua.
use vanta_rt::SIM_BACKEND;
use vanta_rt::sim::FaultKind;
use vanta_sim::{Opts, Verdict};
use vanta_workload::find;

/// Seed từng đỏ vì oracle `open` coi slot meta đang giữ `D` là slot "không mất": write meta của commit `D+2` (cùng slot) bị
/// chuyển hướng, `D+1` bị engine tái dùng page nên mất cây, `open` lùi 2 commit mà sổ fault chỉ báo hỏng ở page meta của slot giữ `D`.
#[test]
fn retreat_two_commits_after_misdirected_meta_is_accepted() {
    if !SIM_BACKEND {
        return;
    }
    for seed in [13315, 65864] {
        let r = (find("btree-engine").expect("registered").run)(
            seed,
            &Opts {
                liveness_k: 3,
                ..Opts::default()
            },
        );
        assert_eq!(r.verdict, Verdict::Pass, "seed {seed}");
    }
}

/// Seed 463775 từng đỏ vì oracle ghi đè `states[2]` khi phát lại `D=2`: lần phát đầu bị crash, `open` lùi về `D=1` (LSE ở page
/// của cây `D=2`), writer phát lại `D=2` với batch khác, crash máy xé ghi đè page đó (giữ sector cũ) nên `open` sau thấy lại
/// chính lần phát đầu (meta slot cũ + cây nguyên vẹn). Snapshot hợp lệ phải khớp MỘT lần phát của `D`.
#[test]
fn reissued_d_may_come_back_as_first_issue() {
    if !SIM_BACKEND {
        return;
    }
    let r = (find("btree-engine").expect("registered").run)(
        463775,
        &Opts {
            liveness_k: 3,
            ..Opts::default()
        },
    );
    assert_eq!(r.verdict, Verdict::Pass);
}

/// E14 (`open` bỏ quiesce) chỉ lộ khi có process crash: mọi nguồn "việc của incarnation chết hoàn tất sau restart" (write đáp
/// muộn kể cả không có `zombie_ppm`, `sync` lỗi muộn `discard` write mà `open` đã đọc thấy) đều cần một process chết còn I/O đang
/// bay; crash máy làm I/O đang bay biến mất. `--disable-fault process_crash` tắt cả crash của driver lẫn crasher của workload.
#[test]
fn e14_is_exposed_only_by_process_crash() {
    if !SIM_BACKEND {
        return;
    }
    let run = |seed, disable: Vec<FaultKind>| {
        let opts = Opts {
            disable,
            ..Opts::default()
        };
        (find("btree-engine-e14").expect("registered").run)(seed, &opts).verdict
    };
    for seed in [70, 129, 140, 169] {
        assert!(
            matches!(run(seed, vec![]), Verdict::SafetyViolation(_)),
            "seed {seed}: E14 phải đỏ"
        );
        assert_eq!(
            run(seed, vec![FaultKind::ProcessCrash]),
            Verdict::Pass,
            "seed {seed}: tắt process_crash thì E14 không còn lộ"
        );
    }
}
