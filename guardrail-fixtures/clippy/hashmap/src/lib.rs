//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::disallowed_types`.
pub fn f() -> std::collections::HashMap<u8, u8> {
    Default::default()
}
