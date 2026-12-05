#[allow(unsafe_code, reason = "x")]
pub fn f(p: *const u8) -> u8 { unsafe { *p } }
#[allow(unsafe_code, reason = "x")]
pub fn g(p: *const u8) -> u8 { unsafe { *p } }
