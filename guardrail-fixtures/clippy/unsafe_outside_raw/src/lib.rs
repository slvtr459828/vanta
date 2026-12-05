//! Fixture: vi phạm đúng một luật, mong đợi lint `unsafe_code`.
pub fn f(p: *const u8) -> u8 {
    unsafe { *p }
}
