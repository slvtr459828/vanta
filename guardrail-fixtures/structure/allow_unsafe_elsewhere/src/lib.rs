#![deny(unsafe_code)]
#[allow(unsafe_code, reason = "x")]
pub fn f(p: *const u8) -> u8 { unsafe { *p } }
