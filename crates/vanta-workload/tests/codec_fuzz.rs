//! Kiểm `codec-fuzz`: sạch trên dải seed nhỏ và tất định (cùng seed, cùng digest). Chỉ có nghĩa ở build `--cfg vanta_sim`;
//! ở build thường test tự bỏ qua. 10^4 seed chạy ở `scripts/ci.sh`.
use vanta_rt::SIM_BACKEND;
use vanta_sim::{Opts, Verdict};
use vanta_workload::find;

#[test]
fn codec_fuzz_is_clean_and_deterministic() {
    if !SIM_BACKEND {
        return;
    }
    let run = find("codec-fuzz").expect("registered").run;
    for seed in 0..300 {
        let (a, b) = (run(seed, &Opts::default()), run(seed, &Opts::default()));
        assert_eq!(a.verdict, Verdict::Pass, "seed {seed}");
        assert_eq!(a.digest, b.digest, "seed {seed}");
    }
}
