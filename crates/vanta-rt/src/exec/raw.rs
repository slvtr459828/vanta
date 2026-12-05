//! Module duy nhất chứa `unsafe` và `thread_local!` của vanta-rt (hai ngoại lệ đã audit, xem `docs/guardrails.md`),
//! cùng bộ đếm id executor toàn cục (một `AtomicU64`).
//!
//! Hai thứ ở đây:
//! 1. `CURRENT`: con trỏ thô tới `Executor` đang chạy trên thread này. Đặt khi vào `run()`/`kill()`/`drop`,
//!    trả về giá trị cũ bằng guard `Entered` kể cả khi panic. Đây là con trỏ thread-local DUY NHẤT của crate.
//! 2. Waker: vtable `RawWaker` viết tay. `Waker` là `Send + Sync` theo kiểu, nhưng đánh thức từ thread khác
//!    executor (hoặc ngoài `run`) là lỗi tất định => `assert!` cứng, cả trong release.
//!
//! Dữ liệu waker là `Arc<WakerData>` (id executor + TaskId). Không có con trỏ tới task hay executor trong waker,
//! nên waker cũ (task đã chết, slot đã dùng lại với generation mới) chỉ có thể bị `Executor::wake` từ chối.
use std::cell::Cell;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{RawWaker, RawWakerVTable, Waker};

use super::{Executor, TaskId};

// `thread_local!` bị cấm trong crate lõi; đây là chỗ duy nhất. Clippy bỏ qua `allow` đặt trên module/item chứa
// lời gọi macro (đã thử), nên ngoại lệ phải nằm ở gốc crate (`lib.rs`); `scripts/check-structure.sh` bù bằng
// cách cấm `thread_local!` ở mọi nơi khác trong vanta-rt và ép đúng một lời gọi ở đây.
thread_local! {
    /// Executor đang chạy trên thread này (null nếu không có).
    static CURRENT: Cell<*const Executor> = const { Cell::new(std::ptr::null()) };
}

/// Bộ đếm id executor TOÀN CỤC (mọi thread). Chỉ để so danh tính waker; không đi vào digest. Phải toàn cục: `vsim`
/// chạy một thread mỗi seed, bộ đếm theo thread cho hai executor ở hai thread cùng id, và waker gửi sang thread kia
/// sẽ đánh thức nhầm executor đó thay vì dính `assert!` cứng ở `wake_data`. `Relaxed` đủ: chỉ cần duy nhất, không
/// cần thứ tự với bất kỳ dữ liệu nào khác (giá trị id phụ thuộc lịch thread nhưng không ai quan sát nó).
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

pub(super) fn next_exec_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

/// Guard: khôi phục `CURRENT` cũ khi drop (kể cả khi unwind).
pub(super) struct Entered<'a> {
    prev: *const Executor,
    _exec: PhantomData<&'a Executor>,
}

pub(super) fn enter(exec: &Executor) -> Entered<'_> {
    Entered {
        prev: CURRENT.replace(exec),
        _exec: PhantomData,
    }
}

impl Drop for Entered<'_> {
    fn drop(&mut self) {
        CURRENT.set(self.prev);
    }
}

/// Chạy `f` với executor hiện tại, hoặc `None` nếu thread này không ở trong `run()`.
pub(super) fn with_current<R>(f: impl FnOnce(&Executor) -> R) -> Option<R> {
    let p = CURRENT.get();
    if p.is_null() {
        return None;
    }
    // SAFETY: `p` được đặt bởi `enter(&Executor)`, guard `Entered<'a>` giữ borrow của executor và chỉ trả
    // `CURRENT` về giá trị cũ khi drop. `Executor` nằm trong `Box` của `Runtime`, không bao giờ bị move hay
    // mượn `&mut`, nên mọi tham chiếu `&Executor` tạo ra ở đây còn hợp lệ suốt `f`.
    Some(f(unsafe { &*p }))
}

pub(super) fn is_set() -> bool {
    !CURRENT.get().is_null()
}

struct WakerData {
    exec_id: u64,
    task: TaskId,
}

static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop_waker);

pub(super) fn make_waker(exec_id: u64, task: TaskId) -> Waker {
    let p = Arc::into_raw(Arc::new(WakerData { exec_id, task }));
    // SAFETY: vtable đúng hợp đồng `RawWaker` (clone tăng strong count, drop giảm); `WakerData` là dữ liệu
    // thuần `Send + Sync` nên clone/drop từ thread nào cũng đúng; wake thì được kiểm bằng `wake_data`.
    unsafe { Waker::from_raw(RawWaker::new(p.cast(), &VTABLE)) }
}

unsafe fn clone(p: *const ()) -> RawWaker {
    // SAFETY: `p` là `Arc<WakerData>` đang sống (do `make_waker`/`clone` tạo).
    unsafe { Arc::increment_strong_count(p.cast::<WakerData>()) };
    RawWaker::new(p, &VTABLE)
}

unsafe fn wake(p: *const ()) {
    // SAFETY: nhận quyền sở hữu một strong count; `arc` được drop cuối hàm, kể cả khi `wake_data` panic.
    let arc = unsafe { Arc::from_raw(p.cast::<WakerData>()) };
    wake_data(&arc);
}

unsafe fn wake_by_ref(p: *const ()) {
    // SAFETY: `p` còn sống suốt lời gọi (người gọi giữ `&Waker`).
    wake_data(unsafe { &*p.cast::<WakerData>() });
}

unsafe fn drop_waker(p: *const ()) {
    // SAFETY: trả lại đúng một strong count.
    drop(unsafe { Arc::from_raw(p.cast::<WakerData>()) });
}

fn wake_data(d: &WakerData) {
    let ok = with_current(|e| {
        if e.id != d.exec_id {
            return false;
        }
        e.wake(d.task);
        true
    });
    // Cứng, cả trong release: wake từ thread khác / ngoài `run()` / từ executor khác là bất tất định.
    assert!(
        ok == Some(true),
        "vanta-rt: waker woken outside the thread/run of its executor (cross-thread wake breaks determinism)"
    );
}
