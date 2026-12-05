//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::float_arithmetic`.
pub fn f() -> bool {
    let x = 1.5;
    let y = x + 2.0;
    y > 0.0
}
