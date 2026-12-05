#![forbid(unsafe_code)]
// Dạng cfg lồng: `[^)]*` dừng ở `)` của `not(test)` và để lọt (review 2026-12-05).
#[cfg(all(not(test), target_arch = "x86_64"))]
pub fn f() {}
