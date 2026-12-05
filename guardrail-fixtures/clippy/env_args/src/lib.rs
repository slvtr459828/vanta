//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::disallowed_methods`.
pub fn f() -> usize {
    std::env::args().count()
}
