#![forbid(unsafe_code)]
#[cfg(target_arch = "x86_64")]
pub use core::arch::x86_64::_mm_crc32_u64;
