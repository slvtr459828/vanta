//! RPC framed trên `Net` (ADR-0011, ADR-0013 D1/D2, plan M1 phase 02). Hợp đồng ngắn: `docs/net-contract.md`, mục
//! "RPC".
//!
//! - **Message**: kiểu domain tự `encode`/`decode` (trait [`Message`]); `kind: u16` của frame chọn biến thể. Không DTO.
//! - **Client** ([`RpcClient`]): một kết nối mỗi cặp process, do một task quản lý giữ (kết nối, đọc, tái kết nối khi
//!   `Reset`/`Closed`/`Refused`). MỌI vòng retry `sleep(backoff)`: luỹ thừa có trần `BACKOFF_CAP`, jitter từ RNG app.
//!   Mỗi kết nối có reader (task quản lý) và writer (task riêng); `call` chỉ đẩy frame vào hàng đợi của writer.
//! - **Server** ([`serve`]): mỗi kết nối một reader + một writer; mỗi request một handler spawn riêng (không dispatch
//!   inline: dispatch inline cộng backpressure 64 KiB của Net làm hai bên cùng chờ tín dụng và kẹt). Trần
//!   `MAX_INFLIGHT` request đang bay mỗi kết nối và `SERVE_MAX_INFLIGHT` cho cả `serve` (handler của kết nối đã chết vẫn
//!   chạy, nên trần mỗi kết nối không chặn được tổng khi client tái kết nối liên tục).
//! - **Sống/chết của kết nối**: mỗi kết nối có một watchdog độc lập với mọi `call` (một `call` bị huỷ không để lại
//!   kết nối kẹt). Chết khi (a) một `send` kẹt quá `STALL`, hoặc (b) client đang nợ reply mà không nhận frame nào
//!   trong `STALL`. Giữa chừng, client im `PING_AFTER` thì gửi frame ping (kind `u16::MAX`, `corr_id` 0) và server
//!   trả lại ngay từ reader, nên một call chờ lâu (long-poll) không bị nhầm là kết nối chết. Một server bão hoà
//!   (reader chờ chỗ) không trả được ping: client coi nó chết sau `STALL`.
//! - **Outcome** ([`RpcError`]): timeout là "chưa biết". `NotSent` CHỈ khi chưa byte nào của request được giao cho
//!   `Conn::send` (nên thử lại luôn an toàn). Mọi trường hợp còn lại sau khi đã bắt đầu `send` là `Unknown`, kể cả
//!   timeout khi `send` còn đang chờ tín dụng. Ánh xạ sang outcome của client: ADR-0015 V5.
//! - **Thế hệ**: `corr_id` đơn điệu cho cả `RpcClient` (không reset khi tái kết nối); bảng `corr_id -> oneshot` gắn
//!   `generation` của kết nối. Reply muộn (đã timeout) và frame thế hệ cũ bị bỏ và đếm ([`RpcStats`]).
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::future::Future;
use std::marker::PhantomData;
use std::rc::Rc;

use vanta_io::codec::{DecodeError, Reader, Writer};
use vanta_io::frame::{Frame, FrameReader, encode_frame};
use vanta_rt::sync::{Either, Notify, mpsc, oneshot, select2};
use vanta_rt::{
    Addr, Conn, Duration, IoBuf, IoError, Listener, Stream, net, sleep, spawn, with_rng,
};

/// Số request đang bay tối đa mỗi kết nối (client: số `call` đang giữ chỗ; server: số handler đang chạy).
pub const MAX_INFLIGHT: usize = 64;
pub const BACKOFF_BASE: Duration = Duration::from_millis(1);
/// Trần backoff. Timeout của mọi `call` PHẢI lớn hơn `BACKOFF_CAP + CONNECT_TIMEOUT` (`call` assert): một chu kỳ
/// tái kết nối xấu nhất là một `connect` treo tới `CONNECT_TIMEOUT` rồi ngủ `BACKOFF_CAP`; ngắn hơn thì `call` có thể hết
/// hạn mà chưa thấy lần thử nào kết thúc.
pub const BACKOFF_CAP: Duration = Duration::from_millis(20);
/// Một lần `connect` quá lâu (peer mất điện, partition) bị bỏ rồi thử lại: connect tới đích im lặng không bao giờ xong.
pub const CONNECT_TIMEOUT: Duration = Duration::from_millis(50);
/// Trần handler đang chạy của cả một `serve`, mọi kết nối cộng lại.
pub const SERVE_MAX_INFLIGHT: usize = 256;
/// Nhịp watchdog, ngưỡng gửi ping, và ngưỡng coi kết nối chết (xem doc đầu file). Độc lập với timeout của `call`.
const WATCH_TICK: Duration = Duration::from_millis(25);
const PING_AFTER: Duration = Duration::from_millis(50);
const STALL: Duration = Duration::from_millis(200);
/// Kind dành riêng cho ping/pong mức transport; `Message::decode` không bao giờ thấy nó.
const KIND_PING: u16 = u16::MAX;

/// Message của một RPC: kiểu domain duy nhất, `kind` chọn biến thể trên dây.
pub trait Message: Sized {
    fn kind(&self) -> u16;
    /// Chỉ payload; header (len, crc, epoch, kind, corr_id) là việc của frame.
    fn encode(&self, w: &mut Writer);
    /// `kind` lạ => `Err(DecodeError::BadKind(kind))`. Không cần kiểm byte thừa: [`decode_message`] làm.
    /// Độ dài khai báo phải được so với `r.remaining()` trước khi cấp phát.
    fn decode(kind: u16, r: &mut Reader<'_>) -> Result<Self, DecodeError>;
}

/// Một frame hoàn chỉnh (header + payload) của `m`.
pub fn encode_message<M: Message>(m: &M, corr_id: u64) -> Vec<u8> {
    let mut w = Writer::new();
    m.encode(&mut w);
    encode_frame(m.kind(), corr_id, &w.finish())
}

/// Decode payload của `f` thành `M`; byte thừa là lỗi.
pub fn decode_message<M: Message>(f: &Frame<'_>) -> Result<M, DecodeError> {
    let mut r = Reader::new(f.payload);
    let m = M::decode(f.kind, &mut r)?;
    r.finish()?;
    Ok(m)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcError {
    /// Request có thể đã tới peer và đã có hiệu lực.
    Unknown,
    /// Chưa byte nào của request được giao cho `send`: chắc chắn không có hiệu lực.
    NotSent,
}

/// Bộ đếm quan sát của một `RpcClient` (test và coverage; không ảnh hưởng hành vi).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RpcStats {
    pub connect_attempts: u64,
    /// Số kết nối đã thiết lập = số thế hệ đã cấp.
    pub connections: u64,
    /// Frame mang `corr_id` của một request thuộc thế hệ khác với kết nối nhận nó: bị bỏ.
    pub stale_generation_frames: u64,
    /// Frame không khớp request nào đang chờ (thường là reply tới sau khi `call` đã timeout): bị bỏ.
    pub late_replies: u64,
}

// ---------------------------------------------------------------- phụ trợ

/// Cờ một lần + đánh thức: `fire` rồi mọi `wait` (cũ và mới) xong.
struct Latch {
    set: Cell<bool>,
    n: Notify,
}

impl Latch {
    fn new() -> Self {
        Latch {
            set: Cell::new(false),
            n: Notify::new(),
        }
    }
    fn fire(&self) {
        self.set.set(true);
        self.n.notify_waiters();
    }
    fn is_set(&self) -> bool {
        self.set.get()
    }
    async fn wait(&self) {
        while !self.set.get() {
            self.n.notified().await;
        }
    }
}

/// Semaphore đếm: trần số request đang bay.
struct Gate {
    used: Cell<usize>,
    max: usize,
    n: Notify,
}

struct Permit(Rc<Gate>);

impl Drop for Permit {
    fn drop(&mut self) {
        self.0.used.set(self.0.used.get() - 1);
        self.0.n.notify_one();
    }
}

impl Gate {
    fn new(max: usize) -> Rc<Self> {
        Rc::new(Gate {
            used: Cell::new(0),
            max,
            n: Notify::new(),
        })
    }
    async fn acquire(self: &Rc<Self>) -> Permit {
        loop {
            if self.used.get() < self.max {
                self.used.set(self.used.get() + 1);
                return Permit(Rc::clone(self));
            }
            self.n.notified().await;
        }
    }
}

/// Backoff luỹ thừa có trần, jitter đều trong `[d/2, d]` từ RNG app của process.
fn backoff(attempt: u32) -> Duration {
    let d = BACKOFF_BASE
        .as_nanos()
        .saturating_mul(1u64 << attempt.min(20))
        .min(BACKOFF_CAP.as_nanos());
    Duration::from_nanos(d / 2 + with_rng(Stream::App, |r| r.below(d / 2 + 1)))
}

/// Trạng thái gửi của một request. `started`: đã giao cho `Conn::send`; `abandoned`: bên gọi (hoặc kết nối chết) đã
/// quyết định "chưa gửi", writer phải bỏ qua. Cả hai chỉ đổi giữa các điểm await, nên không có đua.
#[derive(Default)]
struct Ticket {
    started: Cell<bool>,
    abandoned: Cell<bool>,
}

impl Ticket {
    /// Kết quả khi không có reply: `Unknown` nếu đã bắt đầu gửi, ngược lại `NotSent` (và writer sẽ bỏ frame này).
    fn settle(&self) -> RpcError {
        if self.started.get() {
            RpcError::Unknown
        } else {
            self.abandoned.set(true);
            RpcError::NotSent
        }
    }
}

struct Out {
    frame: Vec<u8>,
    ticket: Rc<Ticket>,
}

/// Dấu hiệu tiến triển của một kết nối, cho watchdog.
#[derive(Default)]
struct Progress {
    /// Writer đang trong `Conn::send` (kẹt chờ tín dụng nếu peer không đọc).
    sending: Cell<bool>,
    /// Số `send` đã xong.
    sent: Cell<u64>,
    /// Số frame hợp lệ đã nhận (kể cả ping/pong).
    received: Cell<u64>,
    /// Một `call` trên kết nối này đã hết hạn mà chưa có frame nào về kể từ lúc đó. Giữ "đang nợ reply" sau khi `call`
    /// bỏ cuộc: nếu không, `owed()` về `false` giữa hai `call` (timeout `call` < `STALL`) và watchdog không bao giờ thấy đủ
    /// `STALL` im lặng, nên kết nối tới máy đã mất điện (peer chết im lặng) sống mãi (06b, AZ loss).
    unanswered: Cell<bool>,
}

/// Writer của một kết nối (dùng chung client và server): lấy frame từ hàng đợi, `send` từng cái. Dừng khi hàng đợi
/// đóng, `send` lỗi, hoặc `dead` nổ; luôn làm nổ `dead` khi thoát để reader cùng chết.
async fn write_loop(
    conn: Rc<Conn>,
    mut rx: mpsc::Receiver<Out>,
    dead: Rc<Latch>,
    progress: Rc<Progress>,
) {
    loop {
        let job = match select2(Box::pin(rx.recv()), Box::pin(dead.wait())).await {
            Either::Left(Some(j)) => j,
            _ => break,
        };
        if job.ticket.abandoned.get() {
            continue;
        }
        job.ticket.started.set(true);
        progress.sending.set(true);
        let send = conn.send(IoBuf::from_slice(&job.frame));
        let done = select2(Box::pin(send), Box::pin(dead.wait())).await;
        progress.sending.set(false);
        match done {
            Either::Left((Ok(()), _)) => progress.sent.set(progress.sent.get() + 1),
            _ => break,
        }
    }
    dead.fire();
}

/// Watchdog của một kết nối, một task, độc lập với mọi `call`. Làm nổ `dead` khi một `send` kẹt `STALL`, hoặc khi
/// `owed()` (đang nợ reply) mà không nhận frame nào trong `STALL`; im `PING_AFTER` thì đẩy một ping (nếu có `ping`).
/// Thoát khi `dead` nổ. Server dùng `owed = || false`, không ping: chỉ phát hiện `send` kẹt.
async fn watchdog(
    p: Rc<Progress>,
    dead: Rc<Latch>,
    ping: Option<mpsc::Sender<Out>>,
    owed: impl Fn() -> bool,
) {
    let (mut sent, mut received) = (p.sent.get(), p.received.get());
    let (mut stuck_for, mut silent_for, mut pinged) = (Duration::ZERO, Duration::ZERO, false);
    loop {
        if let Either::Right(()) = select2(Box::pin(sleep(WATCH_TICK)), Box::pin(dead.wait())).await
        {
            return;
        }
        if p.sent.get() != sent || !p.sending.get() {
            sent = p.sent.get();
            stuck_for = Duration::ZERO;
        } else {
            stuck_for = stuck_for + WATCH_TICK;
        }
        if p.received.get() != received {
            p.unanswered.set(false);
        }
        if p.received.get() != received || !(owed() || p.unanswered.get()) {
            received = p.received.get();
            (silent_for, pinged) = (Duration::ZERO, false);
        } else {
            silent_for = silent_for + WATCH_TICK;
        }
        if stuck_for >= STALL || silent_for >= STALL {
            dead.fire();
            return;
        }
        // Writer đang kẹt `send` thì ping chỉ xếp hàng sau nó: vô ích, để (a) xử lý.
        if silent_for >= PING_AFTER && !pinged && !p.sending.get() {
            let Some(tx) = &ping else { continue };
            pinged = true;
            let out = Out {
                frame: encode_frame(KIND_PING, 0, &[]),
                ticket: Rc::default(),
            };
            let sent_ping = select2(Box::pin(tx.send(out)), Box::pin(sleep(STALL))).await;
            if !matches!(sent_ping, Either::Left(Ok(()))) {
                dead.fire();
                return;
            }
        }
    }
}

// ---------------------------------------------------------------- client

struct LiveConn {
    generation: u64,
    tx: mpsc::Sender<Out>,
    dead: Rc<Latch>,
    progress: Rc<Progress>,
}

struct Entry<R> {
    generation: u64,
    tx: oneshot::Sender<Result<R, RpcError>>,
    ticket: Rc<Ticket>,
}

struct Shared<R> {
    target: Addr,
    next_corr: Cell<u64>,
    next_generation: Cell<u64>,
    live: RefCell<Option<Rc<LiveConn>>>,
    /// Báo có kết nối mới (`call` đang chờ kết nối).
    up: Notify,
    pending: RefCell<BTreeMap<u64, Entry<R>>>,
    gate: Rc<Gate>,
    closed: Latch,
    stats: Cell<RpcStats>,
}

impl<R> Shared<R> {
    fn bump(&self, f: impl FnOnce(&mut RpcStats)) {
        let mut s = self.stats.get();
        f(&mut s);
        self.stats.set(s);
    }
}

/// Client tới một địa chỉ. `Q` là request, `R` là response. Không `Clone`: bọc `Rc` khi nhiều task dùng chung.
/// Drop làm task quản lý và kết nối dừng. Một call chờ lâu (long-poll) giữ một chỗ trong `MAX_INFLIGHT` suốt thời gian
/// chờ: phase 03a nên dùng một `RpcClient` riêng cho `pull`.
pub struct RpcClient<Q, R: 'static> {
    s: Rc<Shared<R>>,
    _q: PhantomData<fn(&Q)>,
}

impl<Q: Message, R: Message + 'static> RpcClient<Q, R> {
    /// Tạo client và spawn task quản lý kết nối vào process của task gọi (chết cùng process).
    pub fn new(target: Addr) -> Self {
        let s = Rc::new(Shared {
            target,
            next_corr: Cell::new(0),
            next_generation: Cell::new(0),
            live: RefCell::new(None),
            up: Notify::new(),
            pending: RefCell::new(BTreeMap::new()),
            gate: Gate::new(MAX_INFLIGHT),
            closed: Latch::new(),
            stats: Cell::new(RpcStats::default()),
        });
        // `Err(Dead)`: process đã chết, không có gì để quản lý.
        let _ = spawn(run_client(Rc::clone(&s)));
        RpcClient { s, _q: PhantomData }
    }

    pub fn stats(&self) -> RpcStats {
        self.s.stats.get()
    }

    /// Gửi `req`, chờ reply tối đa `timeout` (tính cả thời gian chờ chỗ, chờ kết nối và chờ tín dụng `send`).
    /// `timeout` phải lớn hơn `BACKOFF_CAP + CONNECT_TIMEOUT` (assert).
    /// `Err(NotSent)`: chưa byte nào được giao cho `send`. `Err(Unknown)`: mọi trường hợp còn lại.
    pub async fn call(&self, req: &Q, timeout: Duration) -> Result<R, RpcError> {
        assert!(
            timeout > BACKOFF_CAP + CONNECT_TIMEOUT,
            "RPC timeout phải lớn hơn BACKOFF_CAP + CONNECT_TIMEOUT (plan M1 phase 02)"
        );
        let s = &*self.s;
        let mut timer = Box::pin(sleep(timeout));

        let Either::Left(_permit) = select2(Box::pin(s.gate.acquire()), &mut timer).await else {
            return Err(RpcError::NotSent);
        };
        let conn = loop {
            let live = s.live.borrow().clone();
            if let Some(c) = live {
                break c;
            }
            if let Either::Right(()) = select2(s.up.notified(), &mut timer).await {
                return Err(RpcError::NotSent);
            }
        };

        let corr = s.next_corr.get();
        s.next_corr.set(corr + 1);
        let ticket = Rc::new(Ticket::default());
        let (otx, orx) = oneshot::channel();
        s.pending.borrow_mut().insert(
            corr,
            Entry {
                generation: conn.generation,
                tx: otx,
                ticket: Rc::clone(&ticket),
            },
        );
        let _guard = PendingGuard {
            s: &self.s,
            corr,
            ticket: &ticket,
        };

        let out = Out {
            frame: encode_message(req, corr),
            ticket: Rc::clone(&ticket),
        };
        // Chưa vào hàng đợi (hết hạn khi chờ chỗ, hoặc writer đã đóng) thì chưa gì được giao cho `send`.
        match select2(Box::pin(conn.tx.send(out)), &mut timer).await {
            Either::Left(Ok(())) => {}
            _ => return Err(RpcError::NotSent),
        }

        // Kết nối chết im lặng do watchdog lo (độc lập với `call`), không phải việc của timeout ở đây.
        match select2(orx, &mut timer).await {
            Either::Left(Ok(r)) => r,
            Either::Left(Err(_)) => Err(ticket.settle()),
            Either::Right(()) => {
                conn.progress.unanswered.set(true);
                Err(ticket.settle())
            }
        }
    }
}

impl<Q, R: 'static> Drop for RpcClient<Q, R> {
    fn drop(&mut self) {
        self.s.closed.fire();
        let live = self.s.live.borrow().clone();
        if let Some(c) = live {
            c.dead.fire();
        }
    }
}

/// Gỡ entry của một `call` khi nó kết thúc theo bất kỳ đường nào (kể cả bị huỷ): reply tới sau đó là reply muộn.
struct PendingGuard<'a, R> {
    s: &'a Shared<R>,
    corr: u64,
    ticket: &'a Ticket,
}

impl<R> Drop for PendingGuard<'_, R> {
    fn drop(&mut self) {
        self.s.pending.borrow_mut().remove(&self.corr);
        if !self.ticket.started.get() {
            self.ticket.abandoned.set(true);
        }
    }
}

/// Task quản lý: kết nối, chạy kết nối tới khi chết, backoff, lặp. Mọi vòng đều `sleep`.
async fn run_client<R: Message + 'static>(s: Rc<Shared<R>>) {
    let mut attempt = 0u32;
    while !s.closed.is_set() {
        s.bump(|t| t.connect_attempts += 1);
        let connect = select2(
            Box::pin(net::connect(s.target)),
            Box::pin(sleep(CONNECT_TIMEOUT)),
        )
        .await;
        if let Either::Left(Ok(conn)) = connect {
            // Backoff chỉ về 0 khi peer đã nói chuyện: peer nhận rồi đóng ngay không được kéo ta về nhịp 1 ms.
            if run_conn(&s, conn).await {
                attempt = 0;
            }
        }
        let pause = backoff(attempt);
        attempt = attempt.saturating_add(1);
        let _ = select2(Box::pin(sleep(pause)), Box::pin(s.closed.wait())).await;
    }
}

/// Một kết nối từ lúc lên tới lúc chết. Task này là reader; writer và watchdog là task riêng. `true` nếu peer đã gửi
/// ít nhất một frame hợp lệ.
async fn run_conn<R: Message + 'static>(s: &Rc<Shared<R>>, conn: Conn) -> bool {
    // `RpcClient` đã bị drop trong lúc `connect` còn bay: không dựng gì, `conn` rớt ở đây là đóng.
    if s.closed.is_set() {
        return false;
    }
    let generation = s.next_generation.get();
    s.next_generation.set(generation + 1);
    s.bump(|t| t.connections += 1);
    let conn = Rc::new(conn);
    let (tx, rx) = mpsc::channel::<Out>(MAX_INFLIGHT);
    let live = Rc::new(LiveConn {
        generation,
        tx,
        dead: Rc::new(Latch::new()),
        progress: Rc::default(),
    });
    // `Err(Dead)`: process chết; reader dưới đây cũng sẽ không chạy được nữa.
    let _ = spawn(write_loop(
        Rc::clone(&conn),
        rx,
        Rc::clone(&live.dead),
        Rc::clone(&live.progress),
    ));
    let owed = {
        let s = Rc::clone(s);
        move || {
            s.pending
                .borrow()
                .values()
                .any(|e| e.generation == generation)
        }
    };
    let _ = spawn(watchdog(
        Rc::clone(&live.progress),
        Rc::clone(&live.dead),
        Some(live.tx.clone()),
        owed,
    ));
    *s.live.borrow_mut() = Some(Rc::clone(&live));
    s.up.notify_waiters();

    read_loop(s, &conn, &live).await;

    live.dead.fire();
    s.live.borrow_mut().take();
    fail_gen(s, generation);
    live.progress.received.get() > 0
}

async fn read_loop<R: Message>(s: &Shared<R>, conn: &Conn, live: &LiveConn) {
    let mut fr = FrameReader::new();
    loop {
        let chunk = match select2(Box::pin(conn.recv()), Box::pin(live.dead.wait())).await {
            Either::Left(Ok(c)) => c,
            _ => return,
        };
        fr.push(&chunk);
        loop {
            match fr.pop() {
                Ok(None) => break,
                Ok(Some(f)) => {
                    if !dispatch(s, live, &f) {
                        return;
                    }
                }
                Err(_) => return,
            }
        }
    }
}

/// Giao một frame cho `call` đang chờ. `false` = frame hỏng giao thức: đóng kết nối.
fn dispatch<R: Message>(s: &Shared<R>, live: &LiveConn, f: &Frame<'_>) -> bool {
    live.progress.received.set(live.progress.received.get() + 1);
    if f.kind == KIND_PING {
        return true;
    }
    let entry = {
        let mut p = s.pending.borrow_mut();
        let Some(generation) = p.get(&f.corr_id).map(|e| e.generation) else {
            drop(p);
            s.bump(|t| t.late_replies += 1);
            return true;
        };
        if generation != live.generation {
            drop(p);
            s.bump(|t| t.stale_generation_frames += 1);
            return true;
        }
        p.remove(&f.corr_id).expect("entry just seen")
    };
    match decode_message::<R>(f) {
        Ok(r) => {
            // `Err`: `call` đã bị huỷ giữa chừng; reply bị bỏ.
            let _ = entry.tx.send(Ok(r));
            true
        }
        Err(_) => {
            let _ = entry.tx.send(Err(RpcError::Unknown));
            false
        }
    }
}

/// Kết nối `generation` đã chết: mọi `call` còn chờ trên nó nhận kết quả cuối (không bao giờ treo tới timeout).
fn fail_gen<R>(s: &Shared<R>, generation: u64) {
    let doomed: Vec<u64> = s
        .pending
        .borrow()
        .iter()
        .filter(|(_, e)| e.generation == generation)
        .map(|(k, _)| *k)
        .collect();
    for k in doomed {
        let e = s.pending.borrow_mut().remove(&k);
        if let Some(e) = e {
            let _ = e.tx.send(Err(e.ticket.settle()));
        }
    }
}

// ---------------------------------------------------------------- server

/// Phục vụ mọi kết nối tới `listener` cho tới khi process chết. Mỗi request chạy `handler` trong một task riêng.
pub async fn serve<Q, R, H, F>(listener: Listener, handler: H)
where
    Q: Message + 'static,
    R: Message + 'static,
    H: Fn(Q) -> F + 'static,
    F: Future<Output = R> + 'static,
{
    let handler = Rc::new(handler);
    let global = Gate::new(SERVE_MAX_INFLIGHT);
    loop {
        match listener.accept().await {
            Ok(conn) => {
                let _ = spawn(serve_conn(conn, Rc::clone(&handler), Rc::clone(&global)));
            }
            Err(IoError::Dead) => return,
            // Lỗi accept khác (real: hết fd...): không quay vòng không ngủ.
            Err(_) => sleep(backoff(u32::MAX)).await,
        }
    }
}

async fn serve_conn<Q, R, H, F>(conn: Conn, handler: Rc<H>, global: Rc<Gate>)
where
    Q: Message + 'static,
    R: Message + 'static,
    H: Fn(Q) -> F + 'static,
    F: Future<Output = R> + 'static,
{
    let conn = Rc::new(conn);
    let dead = Rc::new(Latch::new());
    let (tx, rx) = mpsc::channel::<Out>(MAX_INFLIGHT);
    let progress = Rc::new(Progress::default());
    let _ = spawn(write_loop(
        Rc::clone(&conn),
        rx,
        Rc::clone(&dead),
        Rc::clone(&progress),
    ));
    let _ = spawn(watchdog(
        Rc::clone(&progress),
        Rc::clone(&dead),
        None,
        || false,
    ));
    let gate = Gate::new(MAX_INFLIGHT);
    let mut fr = FrameReader::new();
    'conn: loop {
        let chunk = match select2(Box::pin(conn.recv()), Box::pin(dead.wait())).await {
            Either::Left(Ok(c)) => c,
            _ => break,
        };
        fr.push(&chunk);
        loop {
            let (corr, req) = match fr.pop() {
                Ok(None) => break,
                Ok(Some(f)) => {
                    progress.received.set(progress.received.get() + 1);
                    if f.kind == KIND_PING {
                        // Trả lời từ reader để long-poll của client không bị coi là chết; spawn để reader không
                        // chặn khi hàng đợi của writer đầy.
                        let (tx, dead) = (tx.clone(), Rc::clone(&dead));
                        let _ = spawn(async move {
                            let out = Out {
                                frame: encode_frame(KIND_PING, 0, &[]),
                                ticket: Rc::default(),
                            };
                            let _ = select2(Box::pin(tx.send(out)), Box::pin(dead.wait())).await;
                        });
                        continue;
                    }
                    match decode_message::<Q>(&f) {
                        Ok(q) => (f.corr_id, q),
                        Err(_) => break 'conn,
                    }
                }
                Err(_) => break 'conn,
            };
            let Either::Left(permit) =
                select2(Box::pin(gate.acquire()), Box::pin(dead.wait())).await
            else {
                break 'conn;
            };
            let Either::Left(global_permit) =
                select2(Box::pin(global.acquire()), Box::pin(dead.wait())).await
            else {
                break 'conn;
            };
            let (handler, tx) = (Rc::clone(&handler), tx.clone());
            let _ = spawn(async move {
                let resp = handler(req).await;
                let out = Out {
                    frame: encode_message(&resp, corr),
                    ticket: Rc::default(),
                };
                let _ = tx.send(out).await;
                drop((permit, global_permit));
            });
        }
    }
    dead.fire();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    struct M(u64);

    impl Message for M {
        fn kind(&self) -> u16 {
            1
        }
        fn encode(&self, w: &mut Writer) {
            w.u64(self.0);
        }
        fn decode(kind: u16, r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            if kind != 1 {
                return Err(DecodeError::BadKind(kind));
            }
            Ok(M(r.u64()?))
        }
    }

    fn shared() -> Shared<M> {
        Shared {
            target: (vanta_rt::MachineId(0), 1),
            next_corr: Cell::new(0),
            next_generation: Cell::new(0),
            live: RefCell::new(None),
            up: Notify::new(),
            pending: RefCell::new(BTreeMap::new()),
            gate: Gate::new(MAX_INFLIGHT),
            closed: Latch::new(),
            stats: Cell::new(RpcStats::default()),
        }
    }

    fn live(generation: u64) -> LiveConn {
        LiveConn {
            generation,
            tx: mpsc::channel(1).0,
            dead: Rc::new(Latch::new()),
            progress: Rc::default(),
        }
    }

    /// Frame mang `corr_id` của request thuộc thế hệ khác bị bỏ, đếm, và KHÔNG chạm entry của thế hệ kia.
    #[test]
    fn frame_of_another_generation_is_dropped_and_counted() {
        let s = shared();
        let (tx, _rx) = oneshot::channel();
        s.pending.borrow_mut().insert(
            5,
            Entry {
                generation: 0,
                tx,
                ticket: Rc::default(),
            },
        );
        let bytes = encode_message(&M(9), 5);
        let f = vanta_io::frame::decode_frame(&bytes).expect("valid");
        assert!(dispatch(&s, &live(1), &f));
        assert_eq!(s.stats.get().stale_generation_frames, 1);
        assert!(
            s.pending.borrow().contains_key(&5),
            "entry thế hệ 0 còn nguyên"
        );
        // Cùng frame trên đúng thế hệ thì khớp.
        assert!(dispatch(&s, &live(0), &f));
        assert!(s.pending.borrow().is_empty());
    }

    #[test]
    fn frame_without_a_waiting_call_is_a_late_reply() {
        let s = shared();
        let bytes = encode_message(&M(9), 77);
        let f = vanta_io::frame::decode_frame(&bytes).expect("valid");
        assert!(dispatch(&s, &live(0), &f));
        assert_eq!(s.stats.get().late_replies, 1);
    }

    #[test]
    fn undecodable_reply_closes_the_connection_and_fails_the_call() {
        let s = shared();
        let (tx, mut rx) = oneshot::channel();
        s.pending.borrow_mut().insert(
            3,
            Entry {
                generation: 0,
                tx,
                ticket: Rc::default(),
            },
        );
        // kind lạ, CRC đúng: decode của message báo lỗi.
        let bytes = vanta_io::frame::encode_frame(99, 3, &[0; 8]);
        let f = vanta_io::frame::decode_frame(&bytes).expect("valid frame");
        assert!(!dispatch(&s, &live(0), &f));
        let waker = std::task::Waker::noop();
        let got = std::pin::Pin::new(&mut rx).poll(&mut std::task::Context::from_waker(waker));
        assert!(matches!(
            got,
            std::task::Poll::Ready(Ok(Err(RpcError::Unknown)))
        ));
    }

    #[test]
    fn message_roundtrip_and_trailing_bytes() {
        let bytes = encode_message(&M(42), 7);
        let f = vanta_io::frame::decode_frame(&bytes).expect("valid");
        assert_eq!(decode_message::<M>(&f), Ok(M(42)));
        let bytes = vanta_io::frame::encode_frame(1, 7, &[0; 9]);
        let f = vanta_io::frame::decode_frame(&bytes).expect("valid");
        assert_eq!(decode_message::<M>(&f), Err(DecodeError::Trailing));
        let bytes = vanta_io::frame::encode_frame(1, 7, &[0; 7]);
        let f = vanta_io::frame::decode_frame(&bytes).expect("valid");
        assert_eq!(decode_message::<M>(&f), Err(DecodeError::Truncated));
    }
}
