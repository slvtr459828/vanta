//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::float_cmp`.
pub fn f(a: f32, b: f32) -> bool {
    a == b
}
