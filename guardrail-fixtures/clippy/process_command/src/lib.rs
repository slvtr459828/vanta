//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::disallowed_methods`.
pub fn f() {
    let _ = std::process::Command::new("x");
}
