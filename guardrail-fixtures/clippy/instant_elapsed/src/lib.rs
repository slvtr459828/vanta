//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::disallowed_methods`.
pub fn f(i: std::time::Instant) -> std::time::Duration {
    i.elapsed()
}
