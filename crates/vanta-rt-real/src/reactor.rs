//! Reactor io_uring: một ring mỗi thread, không phụ thuộc `vanta-rt`. Chỉ lưu `std::task::Waker`.
//!
//! Giao thức cancel (điểm an toàn bộ nhớ duy nhất của backend này):
//! - Mỗi op chiếm một `Slot` từ lúc nộp tới lúc CQE của nó về. Slot SỞ HỮU `IoBuf`, fd (`Rc`) và sockaddr mà
//!   kernel đang trỏ tới. Con trỏ trong SQE trỏ vào heap của những thứ đó, và chúng không bị thả trước CQE.
//! - Drop future khi op còn bay: đánh dấu `abandoned`, nộp `IORING_OP_ASYNC_CANCEL`, GIỮ slot. Khi CQE của op gốc
//!   về (đã huỷ `-ECANCELED`, hoặc hoàn tất thật vì thua cuộc đua) slot mới được giải phóng, kéo theo buffer và fd.
//!   Một `accept` thua cuộc đua trả về fd mới: đóng nó, không rò. Cùng luật khi CQE đã về mà future bị drop trước
//!   lần poll kế, và cho slot còn sót lúc drop reactor: tất cả qua `Reactor::discard`.
//! - Drop reactor (thread thoát): huỷ mọi op còn bay rồi chờ đủ CQE, vì kernel không được ghi vào buffer đã thả.
use std::cell::RefCell;
use std::os::fd::{FromRawFd, OwnedFd};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use io_uring::{IoUring, opcode, squeue, types};
use vanta_io::{IoBuf, IoError};

const RING_ENTRIES: u32 = 256;
/// `user_data` của CQE cho chính lệnh cancel: bỏ qua.
const CANCEL_UD: u64 = u64::MAX;

/// Những thứ kernel đang tham chiếu trong lúc op bay. Thả đúng lúc slot được giải phóng.
#[derive(Default)]
pub(crate) struct Keep {
    pub buf: Option<IoBuf>,
    pub _fd: Option<Rc<dyn std::any::Any>>,
    pub addr: Option<Box<libc::sockaddr_in>>,
    /// op `accept`: nếu hoàn tất khi đã bị bỏ, fd trả về phải đóng.
    pub accept: bool,
}

struct Slot {
    res: Option<i32>,
    waker: Option<Waker>,
    abandoned: bool,
    keep: Keep,
}

pub(crate) struct Reactor {
    ring: IoUring,
    slots: Vec<Option<Slot>>,
    free: Vec<usize>,
    /// Số slot đã nộp mà CQE chưa về.
    unreaped: usize,
    /// Số slot đang chiếm (kể cả đã xong chưa ai lấy, và abandoned).
    live: usize,
}

thread_local! {
    static REACTOR: RefCell<Option<Reactor>> = const { RefCell::new(None) };
}

fn with<R>(f: impl FnOnce(&mut Reactor) -> R) -> R {
    REACTOR.with(|r| {
        let mut r = r.borrow_mut();
        let r = r.get_or_insert_with(|| Reactor::new().expect("io_uring_setup failed"));
        f(r)
    })
}

/// Chạy `f` nếu reactor đã khởi tạo; không thì thôi (không tạo ring chỉ để poll).
fn with_if_init(f: impl FnOnce(&mut Reactor)) {
    REACTOR.with(|r| {
        if let Some(r) = r.borrow_mut().as_mut() {
            f(r);
        }
    });
}

fn wake_all(ws: Vec<Waker>) {
    for w in ws {
        w.wake();
    }
}

impl Reactor {
    fn new() -> std::io::Result<Self> {
        Ok(Reactor {
            ring: IoUring::new(RING_ENTRIES)?,
            slots: Vec::new(),
            free: Vec::new(),
            unreaped: 0,
            live: 0,
        })
    }

    fn push(&mut self, entry: &squeue::Entry) {
        loop {
            // SAFETY: mọi con trỏ trong entry trỏ vào heap thuộc `Keep` của slot tương ứng (giữ tới CQE), hoặc
            // (cancel) không trỏ gì.
            if unsafe { self.ring.submission().push(entry) }.is_ok() {
                return;
            }
            self.enter(0, None); // SQ đầy: đẩy bớt cho kernel rồi thử lại
        }
    }

    /// `io_uring_enter`: nộp mọi SQE và (nếu `want > 0`) chờ tối đa `timeout_ns` cho `want` CQE.
    fn enter(&mut self, want: usize, timeout_ns: Option<u64>) {
        loop {
            let sub = self.ring.submitter();
            let r = match timeout_ns {
                Some(ns) => {
                    let ts = types::Timespec::new()
                        .sec(ns / 1_000_000_000)
                        .nsec((ns % 1_000_000_000) as u32);
                    sub.submit_with_args(want, &types::SubmitArgs::new().timespec(&ts))
                }
                None => sub.submit_and_wait(want),
            };
            match r {
                Ok(_) => return,
                Err(e) => match e.raw_os_error() {
                    Some(libc::ETIME) => return,
                    Some(libc::EINTR) => {}
                    // CQ tràn: kernel chờ ta lấy CQE. Lấy rồi thử lại.
                    Some(libc::EBUSY | libc::EAGAIN) => wake_all(self.reap()),
                    _ => panic!("io_uring_enter: {e}"),
                },
            }
        }
    }

    /// Lấy mọi CQE đang có. Trả các waker cần đánh thức (gọi SAU khi thả borrow reactor).
    fn reap(&mut self) -> Vec<Waker> {
        let mut wake = Vec::new();
        let mut done: Vec<(u64, i32)> = Vec::new();
        for cqe in self.ring.completion() {
            if cqe.user_data() != CANCEL_UD {
                done.push((cqe.user_data(), cqe.result()));
            }
        }
        for (ud, res) in done {
            let id = usize::try_from(ud).expect("slot id");
            let slot = self.slots[id].as_mut().expect("CQE for a free slot");
            slot.res = Some(res);
            self.unreaped -= 1;
            if slot.abandoned {
                self.discard(id);
            } else if let Some(w) = slot.waker.take() {
                wake.push(w);
            }
        }
        wake
    }

    fn release(&mut self, id: usize) -> Slot {
        let s = self.slots[id].take().expect("live slot");
        self.free.push(id);
        self.live -= 1;
        s
    }

    /// Giải phóng slot mà không ai nhận kết quả (future bị drop, hoặc reactor bị drop). Một `accept` đã hoàn tất
    /// (`res >= 0`) có fd mới chưa ai sở hữu: đóng nó ở đây, nếu không socket rò và peer không bao giờ thấy FIN.
    /// MỌI đường bỏ kết quả (`reap` của slot abandoned, `abandon` khi CQE đã về, `Drop for Reactor`) đi qua đây.
    fn discard(&mut self, id: usize) {
        let s = self.release(id);
        if let Some(res) = s.res
            && s.keep.accept
            && res >= 0
        {
            // SAFETY: fd mới do kernel trả cho accept, chưa ai sở hữu.
            drop(unsafe { OwnedFd::from_raw_fd(res) });
        }
    }

    fn submit(&mut self, keep: Keep, mk: impl FnOnce(&mut Keep) -> squeue::Entry) -> usize {
        let mut keep = keep;
        let entry = mk(&mut keep);
        let slot = Slot {
            res: None,
            waker: None,
            abandoned: false,
            keep,
        };
        let id = if let Some(id) = self.free.pop() {
            self.slots[id] = Some(slot);
            id
        } else {
            self.slots.push(Some(slot));
            self.slots.len() - 1
        };
        self.live += 1;
        self.unreaped += 1;
        self.push(&entry.user_data(id as u64));
        id
    }

    fn abandon(&mut self, id: usize) {
        let slot = self.slots[id].as_mut().expect("live slot");
        if slot.res.is_some() {
            self.discard(id);
        } else {
            slot.abandoned = true;
            slot.waker = None;
            self.push(
                &opcode::AsyncCancel::new(id as u64)
                    .build()
                    .user_data(CANCEL_UD),
            );
        }
    }
}

impl Drop for Reactor {
    fn drop(&mut self) {
        let ids: Vec<usize> = (0..self.slots.len())
            .filter(|&i| matches!(&self.slots[i], Some(s) if s.res.is_none() && !s.abandoned))
            .collect();
        for id in ids {
            self.abandon(id);
        }
        while self.unreaped > 0 {
            self.enter(1, None);
            drop(self.reap()); // đang thả: không ai để đánh thức
        }
        // Slot đã có kết quả mà chưa ai lấy (CQE về trước lần poll kế): cũng có thể là accept chứa fd.
        for id in 0..self.slots.len() {
            if self.slots[id].is_some() {
                self.discard(id);
            }
        }
    }
}

// ---------------------------------------------------------------- API cho phần còn lại của crate

/// Số slot đang chiếm (op đang bay, hoặc đã huỷ nhưng CQE chưa về, hoặc xong chưa ai lấy). 0 = sạch.
pub fn ops_live() -> usize {
    REACTOR.with(|r| r.borrow().as_ref().map_or(0, |r| r.live))
}

/// Nộp SQE đang chờ và lấy CQE đã có, không chặn. Executor gọi mỗi vòng lặp.
pub fn turn() {
    let mut ws = Vec::new();
    with_if_init(|r| {
        if !r.ring.submission().is_empty() {
            r.enter(0, None);
        }
        ws = r.reap();
    });
    wake_all(ws);
}

/// Đỗ tới khi có CQE hoặc `timeout_ns` trôi qua. `false` nếu không có gì có thể đánh thức (không op nào đang bay
/// và không có hạn): executor coi là kẹt.
pub fn park(timeout_ns: Option<u64>) -> bool {
    let mut ws = Vec::new();
    let mut can_wake = true;
    with(|r| {
        if r.unreaped == 0 && timeout_ns.is_none() {
            can_wake = false;
            return;
        }
        r.enter(1, timeout_ns); // chỉ có timer: ring rỗng, kernel ngủ tới hạn rồi trả ETIME
        ws = r.reap();
    });
    wake_all(ws);
    can_wake
}

/// Future của một op. Nộp ở lần poll đầu (như sim). Drop khi còn bay ⇒ giao thức cancel ở đầu file.
pub(crate) struct OpFut<F: FnOnce(&mut Keep) -> squeue::Entry + Unpin> {
    state: State<F>,
}

enum State<F> {
    Init(Keep, F),
    Live(usize),
    Done,
}

pub(crate) fn op<F: FnOnce(&mut Keep) -> squeue::Entry + Unpin>(keep: Keep, mk: F) -> OpFut<F> {
    OpFut {
        state: State::Init(keep, mk),
    }
}

impl<F: FnOnce(&mut Keep) -> squeue::Entry + Unpin> std::future::Future for OpFut<F> {
    /// `(res, keep)`: `res` âm là `-errno`. `keep.buf` trả lại buffer cho người gọi.
    type Output = (i32, Keep);

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        if matches!(this.state, State::Init(..)) {
            let State::Init(keep, mk) = std::mem::replace(&mut this.state, State::Done) else {
                unreachable!()
            };
            this.state = State::Live(with(|r| r.submit(keep, mk)));
        }
        let State::Live(id) = this.state else {
            panic!("OpFut polled after completion");
        };
        with(|r| {
            let slot = r.slots[id].as_mut().expect("live slot");
            match slot.res {
                Some(res) => {
                    let s = r.release(id);
                    this.state = State::Done;
                    Poll::Ready((res, s.keep))
                }
                None => {
                    if !slot.waker.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                        slot.waker = Some(cx.waker().clone());
                    }
                    Poll::Pending
                }
            }
        })
    }
}

impl<F: FnOnce(&mut Keep) -> squeue::Entry + Unpin> Drop for OpFut<F> {
    fn drop(&mut self) {
        if let State::Live(id) = self.state {
            // Thread-local có thể đã bị huỷ (thread thoát): reactor đã drain trong Drop của nó.
            let _ = REACTOR.try_with(|r| {
                if let Some(r) = r.borrow_mut().as_mut() {
                    r.abandon(id);
                }
            });
        }
    }
}

/// `-errno` hoặc kết quả không âm → `IoError`.
pub(crate) fn errno_to_err(errno: i32) -> IoError {
    match errno {
        libc::ENOENT => IoError::NotFound,
        libc::EEXIST => IoError::AlreadyExists,
        libc::ECONNRESET | libc::EPIPE | libc::ECONNABORTED => IoError::Reset,
        libc::ECONNREFUSED => IoError::Refused,
        libc::EADDRINUSE => IoError::AddrInUse,
        libc::ENOSPC => IoError::NoSpace,
        e => IoError::Io(e),
    }
}

pub(crate) fn cvt(res: i32) -> Result<usize, IoError> {
    usize::try_from(res).map_err(|_| errno_to_err(-res))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errno_mapping_keeps_eio_generic_and_types_enospc() {
        assert_eq!(errno_to_err(libc::ENOSPC), IoError::NoSpace);
        assert_eq!(errno_to_err(libc::EIO), IoError::Io(libc::EIO));
        assert_eq!(cvt(-libc::ENOSPC), Err(IoError::NoSpace));
    }
}
