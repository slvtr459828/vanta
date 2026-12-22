//! Seed ghim của `btree-engine` (bản đúng). Chỉ có nghĩa ở build `--cfg vanta_sim`; ở build thường test tự bỏ qua.
use vanta_rt::SIM_BACKEND;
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
        let r = (find("btree-engine").expect("registered").run)(seed, &Opts { liveness_k: 3, ..Opts::default() });
        assert_eq!(r.verdict, Verdict::Pass, "seed {seed}");
    }
}
