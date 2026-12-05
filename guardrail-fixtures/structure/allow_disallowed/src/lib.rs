#![forbid(unsafe_code)]
#[allow(clippy::disallowed_methods, reason = "x")]
pub fn f() { let _ = std::time::Instant::now(); }
