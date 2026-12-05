//! Bản không-sim: `buggify!()` luôn `false`, không cần executor (hằng, không trạng thái).
#![cfg(not(vanta_sim))]

#[test]
fn buggify_is_constant_false_outside_sim() {
    for _ in 0..100 {
        assert!(!vanta_rt::buggify!());
    }
}
