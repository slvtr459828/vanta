//! Primitive đồng bộ tất định cho M1: `oneshot`, `mpsc` có giới hạn, `Notify`, `select2`, `join`.
//!
//! Mọi đánh thức đi qua `Waker::wake` => hàng đợi ready tất định của executor; không có thread, không có atomic
//! ngoài refcount của waker. Trạng thái dùng `Rc<RefCell<..>>` (executor đơn luồng); không giữ borrow qua
//! `wake()` hay qua `Drop` của giá trị người dùng.
//!
//! An toàn khi kill: task bị kill thì future (và các tay cầm kênh bên trong) bị drop; tay cầm tự gỡ waker/waiter
//! của mình. Hệ quả có chủ ý (kill model, phase-02): `Drop` chạy lúc `Dying` không đánh thức được ai, vì wake bị
//! từ chối. Trạng thái đóng của kênh vẫn được ghi lại, nên bên kia thấy `Closed`/`None`/`Err` ở lần poll kế tiếp,
//! nhưng một task đang ngủ ở process khác sẽ KHÔNG được đánh thức bởi việc process kia chết. Kênh chỉ dùng trong
//! một process; giữa các process dùng Net (phase 03).
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

fn wake_all(ws: impl IntoIterator<Item = Waker>) {
    for w in ws {
        w.wake();
    }
}

fn store_waker(slot: &mut Option<Waker>, w: &Waker) {
    match slot {
        Some(old) if old.will_wake(w) => {}
        _ => *slot = Some(w.clone()),
    }
}

// ---------------------------------------------------------------- oneshot

pub mod oneshot {
    use super::*;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct Closed;

    struct Inner<T> {
        value: Option<T>,
        waker: Option<Waker>,
        tx_gone: bool,
        rx_gone: bool,
    }

    pub struct Sender<T>(Rc<RefCell<Inner<T>>>);
    pub struct Receiver<T>(Rc<RefCell<Inner<T>>>);

    pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
        let i = Rc::new(RefCell::new(Inner {
            value: None,
            waker: None,
            tx_gone: false,
            rx_gone: false,
        }));
        (Sender(Rc::clone(&i)), Receiver(i))
    }

    impl<T> Sender<T> {
        /// `Err(v)` nếu receiver đã bị drop (kể cả do kill).
        pub fn send(self, v: T) -> Result<(), T> {
            let mut i = self.0.borrow_mut();
            if i.rx_gone {
                return Err(v);
            }
            i.value = Some(v);
            Ok(()) // `Drop` của `self` đánh thức receiver
        }
    }

    impl<T> Drop for Sender<T> {
        fn drop(&mut self) {
            let w = {
                let mut i = self.0.borrow_mut();
                i.tx_gone = true;
                i.waker.take()
            };
            wake_all(w);
        }
    }

    impl<T> Drop for Receiver<T> {
        fn drop(&mut self) {
            let v = {
                let mut i = self.0.borrow_mut();
                i.rx_gone = true;
                i.waker = None;
                i.value.take()
            };
            drop(v);
        }
    }

    impl<T> Future for Receiver<T> {
        type Output = Result<T, Closed>;
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let mut i = self.0.borrow_mut();
            if let Some(v) = i.value.take() {
                Poll::Ready(Ok(v))
            } else if i.tx_gone {
                Poll::Ready(Err(Closed))
            } else {
                store_waker(&mut i.waker, cx.waker());
                Poll::Pending
            }
        }
    }
}

// ---------------------------------------------------------------- mpsc

pub mod mpsc {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    pub struct SendError<T>(pub T);

    struct Chan<T> {
        queue: VecDeque<T>,
        cap: usize,
        rx_waker: Option<Waker>,
        /// Sender đang chờ chỗ, khoá theo số thứ tự đăng ký => thứ tự đánh thức tất định.
        tx_waiters: BTreeMap<u64, Waker>,
        next_waiter: u64,
        senders: usize,
        rx_alive: bool,
    }

    pub struct Sender<T>(Rc<RefCell<Chan<T>>>);
    pub struct Receiver<T>(Rc<RefCell<Chan<T>>>);

    pub fn channel<T>(cap: usize) -> (Sender<T>, Receiver<T>) {
        assert!(cap > 0, "mpsc capacity must be > 0");
        let c = Rc::new(RefCell::new(Chan {
            queue: VecDeque::new(),
            cap,
            rx_waker: None,
            tx_waiters: BTreeMap::new(),
            next_waiter: 0,
            senders: 1,
            rx_alive: true,
        }));
        (Sender(Rc::clone(&c)), Receiver(c))
    }

    impl<T> Sender<T> {
        /// Chờ tới khi có chỗ. `Err` nếu receiver đã bị drop.
        pub fn send(&self, v: T) -> SendFut<'_, T> {
            SendFut {
                chan: &self.0,
                value: Some(v),
                waiter: None,
            }
        }
    }

    impl<T> Clone for Sender<T> {
        fn clone(&self) -> Self {
            self.0.borrow_mut().senders += 1;
            Sender(Rc::clone(&self.0))
        }
    }

    impl<T> Drop for Sender<T> {
        fn drop(&mut self) {
            let w = {
                let mut c = self.0.borrow_mut();
                c.senders -= 1;
                if c.senders == 0 {
                    c.rx_waker.take()
                } else {
                    None
                }
            };
            wake_all(w);
        }
    }

    pub struct SendFut<'a, T> {
        chan: &'a Rc<RefCell<Chan<T>>>,
        value: Option<T>,
        waiter: Option<u64>,
    }

    // Không ghim cấu trúc nào: an toàn để `Unpin` bất kể `T`.
    impl<T> Unpin for SendFut<'_, T> {}

    impl<T> Future for SendFut<'_, T> {
        type Output = Result<(), SendError<T>>;
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let this = self.get_mut();
            let mut c = this.chan.borrow_mut();
            if !c.rx_alive {
                if let Some(id) = this.waiter.take() {
                    c.tx_waiters.remove(&id);
                }
                return Poll::Ready(Err(SendError(
                    this.value.take().expect("polled after completion"),
                )));
            }
            if c.queue.len() < c.cap {
                if let Some(id) = this.waiter.take() {
                    c.tx_waiters.remove(&id);
                }
                c.queue
                    .push_back(this.value.take().expect("polled after completion"));
                let w = c.rx_waker.take();
                drop(c);
                wake_all(w);
                return Poll::Ready(Ok(()));
            }
            let id = match this.waiter {
                Some(id) => id,
                None => {
                    let id = c.next_waiter;
                    c.next_waiter += 1;
                    this.waiter = Some(id);
                    id
                }
            };
            c.tx_waiters.insert(id, cx.waker().clone());
            Poll::Pending
        }
    }

    impl<T> Drop for SendFut<'_, T> {
        fn drop(&mut self) {
            if let Some(id) = self.waiter {
                self.chan.borrow_mut().tx_waiters.remove(&id);
            }
        }
    }

    impl<T> Receiver<T> {
        /// `None` khi hàng đợi rỗng và mọi sender đã drop.
        pub fn recv(&mut self) -> RecvFut<'_, T> {
            RecvFut { rx: self }
        }
    }

    impl<T> Drop for Receiver<T> {
        fn drop(&mut self) {
            let (queue, waiters) = {
                let mut c = self.0.borrow_mut();
                c.rx_alive = false;
                c.rx_waker = None;
                (
                    std::mem::take(&mut c.queue),
                    std::mem::take(&mut c.tx_waiters),
                )
            };
            drop(queue);
            wake_all(waiters.into_values());
        }
    }

    pub struct RecvFut<'a, T> {
        rx: &'a mut Receiver<T>,
    }

    impl<T> Future for RecvFut<'_, T> {
        type Output = Option<T>;
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            let mut c = self.rx.0.borrow_mut();
            if let Some(v) = c.queue.pop_front() {
                // Đánh thức MỌI sender đang chờ (theo thứ tự đăng ký); ai thấy đầy thì đăng ký lại.
                // Không bao giờ mất wake dù một waiter đã bị drop/kill.
                let waiters = std::mem::take(&mut c.tx_waiters);
                drop(c);
                wake_all(waiters.into_values());
                Poll::Ready(Some(v))
            } else if c.senders == 0 {
                Poll::Ready(None)
            } else {
                store_waker(&mut c.rx_waker, cx.waker());
                Poll::Pending
            }
        }
    }
}

// ---------------------------------------------------------------- Notify

struct NotifyInner {
    permit: bool,
    next: u64,
    waiting: BTreeMap<u64, Waker>,
    /// Waiter đã được báo nhưng chưa poll lại để nhận.
    notified: BTreeSet<u64>,
}

/// `notify_one` đánh thức waiter đăng ký sớm nhất (hoặc để lại một permit); `notify_waiters` đánh thức tất cả
/// waiter hiện có theo thứ tự đăng ký.
#[derive(Clone)]
pub struct Notify(Rc<RefCell<NotifyInner>>);

impl Default for Notify {
    fn default() -> Self {
        Self::new()
    }
}

impl Notify {
    pub fn new() -> Self {
        Notify(Rc::new(RefCell::new(NotifyInner {
            permit: false,
            next: 0,
            waiting: BTreeMap::new(),
            notified: BTreeSet::new(),
        })))
    }

    pub fn notified(&self) -> Notified {
        Notified {
            n: Rc::clone(&self.0),
            seq: None,
        }
    }

    pub fn notify_one(&self) {
        let w = {
            let mut i = self.0.borrow_mut();
            match i.waiting.pop_first() {
                Some((seq, w)) => {
                    i.notified.insert(seq);
                    Some(w)
                }
                None => {
                    i.permit = true;
                    None
                }
            }
        };
        wake_all(w);
    }

    pub fn notify_waiters(&self) {
        let ws = {
            let mut i = self.0.borrow_mut();
            let waiting = std::mem::take(&mut i.waiting);
            i.notified.extend(waiting.keys().copied());
            waiting
        };
        wake_all(ws.into_values());
    }
}

pub struct Notified {
    n: Rc<RefCell<NotifyInner>>,
    seq: Option<u64>,
}

impl Future for Notified {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        let mut i = this.n.borrow_mut();
        match this.seq {
            None if i.permit => {
                i.permit = false;
                Poll::Ready(())
            }
            None => {
                let seq = i.next;
                i.next += 1;
                i.waiting.insert(seq, cx.waker().clone());
                this.seq = Some(seq);
                Poll::Pending
            }
            Some(seq) => {
                if i.notified.remove(&seq) {
                    this.seq = None;
                    Poll::Ready(())
                } else {
                    i.waiting.insert(seq, cx.waker().clone());
                    Poll::Pending
                }
            }
        }
    }
}

impl Drop for Notified {
    fn drop(&mut self) {
        let Some(seq) = self.seq else { return };
        let was_notified = {
            let mut i = self.n.borrow_mut();
            i.waiting.remove(&seq);
            i.notified.remove(&seq)
        };
        // Đã nhận báo mà bị huỷ/kill trước khi dùng: chuyển cho waiter kế tiếp, không để mất.
        if was_notified {
            Notify(Rc::clone(&self.n)).notify_one();
        }
    }
}

// ---------------------------------------------------------------- select2 / join

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Either<A, B> {
    Left(A),
    Right(B),
}

/// Chờ future nào xong trước. Thiên vị: poll `a` trước `b`; khi cả hai cùng sẵn sàng thì `Left` thắng.
/// Future thua bị drop cùng `Select2`. Yêu cầu `Unpin` (dùng `Box::pin` / `std::pin::pin!`).
pub fn select2<A: Future + Unpin, B: Future + Unpin>(a: A, b: B) -> Select2<A, B> {
    Select2 { a, b }
}

pub struct Select2<A, B> {
    a: A,
    b: B,
}

impl<A: Future + Unpin, B: Future + Unpin> Future for Select2<A, B> {
    type Output = Either<A::Output, B::Output>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        if let Poll::Ready(v) = Pin::new(&mut this.a).poll(cx) {
            return Poll::Ready(Either::Left(v));
        }
        if let Poll::Ready(v) = Pin::new(&mut this.b).poll(cx) {
            return Poll::Ready(Either::Right(v));
        }
        Poll::Pending
    }
}

enum MaybeDone<F: Future> {
    Pending(F),
    Done(F::Output),
    Taken,
}

impl<F: Future + Unpin> MaybeDone<F> {
    /// True nếu đã xong.
    fn poll_done(&mut self, cx: &mut Context<'_>) -> bool {
        if let MaybeDone::Pending(f) = self {
            match Pin::new(f).poll(cx) {
                Poll::Ready(v) => *self = MaybeDone::Done(v),
                Poll::Pending => return false,
            }
        }
        true
    }
    fn take(&mut self) -> F::Output {
        match std::mem::replace(self, MaybeDone::Taken) {
            MaybeDone::Done(v) => v,
            _ => unreachable!("join: take before done"),
        }
    }
}

/// Chờ cả hai xong. Poll `a` rồi `b` mỗi lần, chỉ poll cái chưa xong. Yêu cầu `Unpin`.
pub fn join<A: Future + Unpin, B: Future + Unpin>(a: A, b: B) -> Join<A, B> {
    Join {
        a: MaybeDone::Pending(a),
        b: MaybeDone::Pending(b),
    }
}

pub struct Join<A: Future, B: Future> {
    a: MaybeDone<A>,
    b: MaybeDone<B>,
}

// Không ghim cấu trúc nào (A, B: Unpin được ép ở `join`); output chỉ bị move, không bao giờ bị ghim.
impl<A: Future, B: Future> Unpin for Join<A, B> {}

impl<A: Future + Unpin, B: Future + Unpin> Future for Join<A, B> {
    type Output = (A::Output, B::Output);
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let a = this.a.poll_done(cx);
        let b = this.b.poll_done(cx);
        if a && b {
            Poll::Ready((this.a.take(), this.b.take()))
        } else {
            Poll::Pending
        }
    }
}
