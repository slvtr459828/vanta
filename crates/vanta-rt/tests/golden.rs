//! Golden digest: khoá cách lập lịch + tiêu thụ RNG. Test này đỏ nghĩa là seed cũ không còn cùng lịch sử:
//! nếu thay đổi là cố ý, tăng `SEED_EPOCH` rồi cập nhật bảng dưới. Mỗi `#[test]` chạy trên một thread mới của
//! test harness, nên hằng số ở đây cũng là chứng cứ "thread mới == thread đã chạy seed khác".
#![cfg(vanta_sim)]

mod common;

use common::{run_cfg, workload};
use vanta_rt::{Config, SEED_EPOCH};

const GOLDEN: [(u64, u64); 3] = [
    (1, 0x40c127e5297adef7),
    (2, 0x0efe70f72c082d79),
    (3, 0x6d14c23456aff617),
];

#[test]
fn golden_digests() {
    assert_eq!(SEED_EPOCH, 16, "đổi SEED_EPOCH => cập nhật GOLDEN");
    for (seed, want) in GOLDEN {
        let got = run_cfg(seed, Config::default(), workload(seed)).digest;
        assert_eq!(got, want, "seed {seed}: 0x{got:016x}");
    }
    // chạy lại theo thứ tự khác trên cùng thread: vẫn đúng các giá trị đó
    for (seed, want) in GOLDEN.iter().rev() {
        assert_eq!(
            run_cfg(*seed, Config::default(), workload(*seed)).digest,
            *want
        );
    }
}
