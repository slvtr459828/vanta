//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::disallowed_types`.
pub fn f(x: f64) -> f64 {
    x
}
