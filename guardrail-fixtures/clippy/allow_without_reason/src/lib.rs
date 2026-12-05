//! Fixture: vi phạm đúng một luật, mong đợi lint `clippy::allow_attributes_without_reason`.
#[allow(dead_code)]
fn unused() {}
