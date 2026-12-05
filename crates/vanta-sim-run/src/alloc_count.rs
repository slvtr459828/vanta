//! Bộ đếm cấp phát theo thread cho `vsim allocs` (ADR-0013 D1). `vsim` chạy mỗi seed một thread và sim đơn luồng,
//! nên số alloc/byte của `run(seed)` là tất định. Chỉ đếm `alloc`, `alloc_zeroed`, `realloc` (không đếm dealloc).
//! `const` init: không cấp phát, không đăng ký destructor => allocator không đệ quy. `try_with`: không panic khi
//! thread đang huỷ TLS.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
    static BYTES: Cell<u64> = const { Cell::new(0) };
}

fn bump(bytes: usize) {
    let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
    let _ = BYTES.try_with(|c| c.set(c.get() + bytes as u64));
}

pub struct Counting;

// SAFETY: chuyển thẳng sang `System` với cùng tham số; phần đếm chỉ chạm hai `Cell` TLS const, không cấp phát.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        bump(l.size());
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        bump(l.size());
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        bump(new);
        unsafe { System.realloc(p, l, new) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

pub fn reset() {
    let _ = ALLOCS.try_with(|c| c.set(0));
    let _ = BYTES.try_with(|c| c.set(0));
}

/// `(số lần cấp phát, số byte yêu cầu)` của thread hiện tại kể từ `reset()`.
pub fn read() -> (u64, u64) {
    (
        ALLOCS.try_with(Cell::get).unwrap_or(0),
        BYTES.try_with(Cell::get).unwrap_or(0),
    )
}
