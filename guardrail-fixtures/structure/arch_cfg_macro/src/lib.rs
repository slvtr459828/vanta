#![forbid(unsafe_code)]
pub fn f() -> bool {
    cfg!(target_endian = "little")
}
