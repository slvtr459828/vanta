//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::disallowed_methods`.
pub fn f() {
    std::process::exit(0)
}
