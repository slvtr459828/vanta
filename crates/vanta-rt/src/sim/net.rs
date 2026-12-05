//! API mạng của sim: `Conn`, `Listener`, `net::{listen, connect}`. Hợp đồng: `docs/net-contract.md`.
//!
//! Mỗi kết nối là hai `Endpoint` (một mỗi đầu) trong `Net`. Mỗi chiều có thứ tự: thời điểm giao của tin sau không
//! bao giờ trước tin trước (`last_deliver`); hoà thời điểm thì timer `Backend` giao theo `seq` (FIFO).
//! Backpressure: `used` (byte đã gửi mà peer chưa `recv`) bị chặn bởi `SEND_BUF_BYTES`.
//! Ranh giới `recv` do fault `Rechunk` quyết định lúc gói tới nơi (`apply` -> `rechunk`): thứ tự byte luôn giữ.
//! Partition (tính lúc gói TỚI NƠI): gói bị giữ trong `Net::parked` theo từng endpoint gửi, giao theo thứ tự ngay
//! khi heal (`release_healed`); gói tới sau một gói đang bị giữ cũng bị giữ, để không vượt mặt nó.
use std::collections::{BTreeMap, VecDeque};
use std::future::{Future, poll_fn};
use std::panic::Location;
use std::task::{Context, Poll, Waker};

use vanta_io::{Addr, IoBuf, IoError, IoResult, MachineId, Port};

use super::FaultKind;
use super::faults;
use super::{
    Done, Event, Link, Op, OpFut, OpKind, TAG_CONNECT, TAG_NET_CTL, TAG_NET_RECV, TAG_NET_SEND,
    World, alive, draw_latency, noted,
};
use crate::Stream;
use crate::exec::{Executor, ProcessId, cur, try_cur};
use crate::time::Instant;

/// Buffer gửi mỗi chiều (byte đã gửi mà peer chưa đọc). Một tin lớn hơn vẫn được nhận khi buffer rỗng.
pub const SEND_BUF_BYTES: usize = 64 * 1024;

pub(crate) enum Payload {
    Data(IoBuf),
    /// Đóng đàng hoàng (kết nối sạch).
    Fin,
    /// Reset: process peer crash (machine còn sống), hoặc đóng khi còn dữ liệu chưa đọc.
    Rst,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Remote {
    Open,
    Fin,
    Reset,
}

struct Endpoint {
    machine: MachineId,
    owner: ProcessId,
    peer: u64,
    peer_machine: MachineId,
    recv_q: VecDeque<IoBuf>,
    recv_waker: Option<Waker>,
    remote: Remote,
    /// Byte phía này đã gửi mà peer chưa nhận (đang bay + nằm trong `recv_q` của peer).
    used: usize,
    send_wakers: Vec<Waker>,
    last_deliver: Instant,
}

/// Các gói của một endpoint gửi đang bị partition giữ, theo thứ tự gửi. Nằm ngoài `Endpoint` để sống sót khi
/// endpoint gửi đã đóng (FIN/RST gửi sau dữ liệu vẫn phải đi sau dữ liệu).
struct Parked {
    from_machine: MachineId,
    to_machine: MachineId,
    to_ep: u64,
    items: VecDeque<Payload>,
}

struct ListenerState {
    owner: ProcessId,
    queue: VecDeque<u64>,
    waker: Option<Waker>,
}

#[derive(Default)]
pub(crate) struct Net {
    eps: BTreeMap<u64, Endpoint>,
    next_ep: u64,
    listeners: BTreeMap<Addr, ListenerState>,
    parked: BTreeMap<u64, Parked>,
}

impl Net {
    /// Machine mất điện: mọi socket và listener của nó biến mất, KHÔNG báo ai; gói nó đã gửi mà đang bị giữ cũng
    /// mất theo. Trả số socket có peer vẫn sống (`up[machine]`) mà không biết gì: peer chết im lặng.
    pub(crate) fn drop_machine(&mut self, m: MachineId, up: &[bool]) -> usize {
        let silent = self
            .eps
            .values()
            .filter(|x| {
                x.machine == m && up[x.peer_machine.0 as usize] && self.eps.contains_key(&x.peer)
            })
            .count();
        self.eps.retain(|_, x| x.machine != m);
        self.listeners.retain(|a, _| a.0 != m);
        self.parked.retain(|_, q| q.from_machine != m);
        silent
    }

    fn new_endpoint(
        &mut self,
        machine: MachineId,
        owner: ProcessId,
        peer_machine: MachineId,
    ) -> u64 {
        self.next_ep += 1;
        self.eps.insert(
            self.next_ep,
            Endpoint {
                machine,
                owner,
                peer: 0,
                peer_machine,
                recv_q: VecDeque::new(),
                recv_waker: None,
                remote: Remote::Open,
                used: 0,
                send_wakers: Vec::new(),
                last_deliver: Instant::ZERO,
            },
        );
        self.next_ep
    }
}

fn store_waker(slot: &mut Option<Waker>, w: &Waker) {
    match slot {
        Some(old) if old.will_wake(w) => {}
        _ => *slot = Some(w.clone()),
    }
}

/// Phát một tin điều khiển/dữ liệu từ `x` tới peer: trễ theo link, không bao giờ trước tin trước đó của chiều này.
fn transmit(
    e: &Executor,
    link: &Link,
    tail_ppm: u32,
    x: &mut Endpoint,
    from_ep: u64,
    payload: Payload,
) {
    let now = e.now_global();
    let at = (now + draw_latency(e, link, tail_ppm)).max(x.last_deliver);
    x.last_deliver = at;
    e.schedule_backend(
        at - now,
        Event::Net {
            from_machine: x.machine,
            from_ep,
            to_machine: x.peer_machine,
            to_ep: x.peer,
            payload,
        },
    );
}

// ---------------------------------------------------------------- listen / accept

pub struct Listener {
    addr: Addr,
}

/// Lắng nghe `port` trên machine của process gọi. Đồng bộ.
pub fn listen(port: Port) -> IoResult<Listener> {
    cur(|e| {
        alive(e)?;
        let (pid, _) = e.caller();
        let addr = (e.process_machine(pid), port);
        let mut w = e.bk().borrow_mut();
        if w.net.listeners.contains_key(&addr) {
            return Err(IoError::AddrInUse);
        }
        w.net.listeners.insert(
            addr,
            ListenerState {
                owner: pid,
                queue: VecDeque::new(),
                waker: None,
            },
        );
        Ok(Listener { addr })
    })
}

impl Listener {
    #[track_caller]
    pub fn accept(&self) -> impl Future<Output = IoResult<Conn>> {
        let (addr, loc) = (self.addr, Location::caller());
        poll_fn(move |cx| noted(loc, poll_accept(addr, cx)))
    }
}

fn poll_accept(addr: Addr, cx: &mut Context<'_>) -> Poll<IoResult<Conn>> {
    cur(|e| {
        if let Err(err) = alive(e) {
            return Poll::Ready(Err(err));
        }
        let mut w = e.bk().borrow_mut();
        let Some(l) = w.net.listeners.get_mut(&addr) else {
            return Poll::Ready(Err(IoError::Closed));
        };
        match l.queue.pop_front() {
            Some(ep) => Poll::Ready(Ok(Conn { ep })),
            None => {
                store_waker(&mut l.waker, cx.waker());
                Poll::Pending
            }
        }
    })
}

impl Drop for Listener {
    fn drop(&mut self) {
        let addr = self.addr;
        try_cur(|e| {
            // Như `Conn::drop`: process đang chết (hoặc machine đã mất điện) thì để hook `on_process_killed` /
            // `crash_machine` dọn; Drop không được phát RST.
            if !e.alive(e.caller().0) {
                return;
            }
            let mut w = e.bk().borrow_mut();
            if let Some(l) = w.net.listeners.remove(&addr) {
                reset_queued(e, &mut w, l.queue);
            }
        });
    }
}

/// Endpoint đã tạo nhưng chưa ai `accept`: bị đóng kèm reset.
fn reset_queued(e: &Executor, w: &mut World, queue: VecDeque<u64>) {
    for id in queue {
        close_endpoint(e, w, id, true);
    }
}

/// Gỡ một endpoint và báo peer (`Rst` hoặc `Fin`). Không làm gì nếu nó đã biến mất.
fn close_endpoint(e: &Executor, w: &mut World, id: u64, rst: bool) {
    let Some(mut x) = w.net.eps.remove(&id) else {
        return;
    };
    let link = w.link(x.machine, x.peer_machine);
    let p = if rst || !x.recv_q.is_empty() {
        Payload::Rst // đóng khi còn dữ liệu chưa đọc => reset (như TCP)
    } else {
        Payload::Fin
    };
    e.event(TAG_NET_CTL, id, u64::from(matches!(p, Payload::Rst)));
    transmit(e, &link, w.faults.tail(), &mut x, id, p);
}

// ---------------------------------------------------------------- connect

pub struct Conn {
    ep: u64,
}

/// Kết nối tới `addr`. Đích mất điện: không bao giờ xong. Bị partition (một trong hai chiều): chờ tới heal
/// (caller dùng timeout).
/// Không ai listen: `Err(Refused)` sau một RTT.
#[track_caller]
pub fn connect(addr: Addr) -> impl Future<Output = IoResult<Conn>> {
    let loc = Location::caller();
    async move {
        let id = cur(|e| issue_connect(e, addr))?;
        match (OpFut { id, loc }).await {
            Done::Conn(r) => r.map(|ep| Conn { ep }),
            Done::Buf(..) => unreachable!("connect completed as buffer op"),
        }
    }
}

fn issue_connect(e: &Executor, addr: Addr) -> IoResult<u64> {
    alive(e)?;
    let (pid, _) = e.caller();
    let from = e.process_machine(pid);
    e.event(
        TAG_CONNECT,
        u64::from(from.0),
        u64::from(addr.0.0) << 16 | u64::from(addr.1),
    );
    let mut w = e.bk().borrow_mut();
    let delay = connect_delay(e, &w, from, addr.0);
    let id = w.insert_op(Op {
        kind: OpKind::Connect {
            from,
            owner: pid,
            addr,
        },
        buf: None,
        waker: None,
        abandoned: false,
        scheduled: delay.is_some(),
        done: None,
    });
    drop(w);
    if let Some(d) = delay {
        e.schedule_backend(d, Event::ConnectDone(id));
    }
    Ok(id)
}

/// Thời gian bắt tay tới `to`, hoặc `None` nếu chưa đi được (đích mất điện, hoặc một trong hai chiều bị
/// partition): khi đó op nằm chờ và `release_healed` hẹn lại sau heal. Đích không tồn tại: vẫn trả (sẽ bị Refused).
fn connect_delay(
    e: &Executor,
    w: &World,
    from: MachineId,
    to: MachineId,
) -> Option<crate::time::Duration> {
    let tail = w.faults.tail();
    if (to.0 as usize) >= w.machines.len() {
        return Some(draw_latency(e, &super::DEFAULT_LINK, tail));
    }
    let (fwd, back) = (w.link(from, to), w.link(to, from));
    if !w.machine_up(from) || !w.machine_up(to) || fwd.partitioned || back.partitioned {
        return None;
    }
    Some(draw_latency(e, &fwd, tail) + draw_latency(e, &back, tail))
}

/// Bắt tay xong (một RTT sau).
pub(crate) fn complete_connect(e: &Executor, id: u64) {
    let waker = {
        let mut w = e.bk().borrow_mut();
        let w = &mut *w;
        let op = w.ops.get_mut(&id).expect("scheduled op exists");
        let OpKind::Connect { from, owner, addr } = op.kind else {
            unreachable!("ConnectDone for a non-connect op")
        };
        if op.abandoned {
            // Client đã bỏ (kill/drop future) trước khi bắt tay xong: không có kết nối nào được tạo.
            w.ops.remove(&id);
            return;
        }
        if w.machine_up(addr.0)
            && (w.link(from, addr.0).partitioned || w.link(addr.0, from).partitioned)
        {
            // Partition bắt đầu giữa lúc bắt tay: SYN/SYN-ACK bị giữ, chờ heal.
            w.ops.get_mut(&id).expect("exists").scheduled = false;
            return;
        }
        let ok = w.machine_up(from) && w.machine_up(addr.0) && w.net.listeners.contains_key(&addr);
        let res = if ok {
            let l_owner = w.net.listeners[&addr].owner;
            let c = w.net.new_endpoint(from, owner, addr.0);
            let s = w.net.new_endpoint(addr.0, l_owner, from);
            w.net.eps.get_mut(&c).expect("just made").peer = s;
            w.net.eps.get_mut(&s).expect("just made").peer = c;
            let l = w.net.listeners.get_mut(&addr).expect("checked");
            l.queue.push_back(s);
            let lw = l.waker.take();
            Ok((c, lw))
        } else {
            Err(IoError::Refused)
        };
        let op = w.ops.get_mut(&id).expect("exists");
        let (r, lw) = match res {
            Ok((c, lw)) => (Ok(c), lw),
            Err(err) => (Err(err), None),
        };
        op.done = Some(Done::Conn(r));
        (op.waker.take(), lw)
    };
    for w in [waker.0, waker.1].into_iter().flatten() {
        w.wake();
    }
}

// ---------------------------------------------------------------- send / recv

impl Conn {
    /// Đưa `buf` vào buffer gửi (chờ nếu đầy: backpressure). `Ok` KHÔNG có nghĩa bên kia đã nhận. Hoàn tất ngay
    /// khi dữ liệu đã vào buffer gửi; sim không có trạng thái "đang bay" của `send`.
    #[track_caller]
    pub fn send(&self, buf: IoBuf) -> impl Future<Output = (IoResult<()>, IoBuf)> {
        let (ep, loc) = (self.ep, Location::caller());
        async move {
            let r = poll_fn(|cx| noted(loc, poll_send(ep, &buf, cx))).await;
            (r, buf)
        }
    }

    /// Nhận một khúc dữ liệu. Ranh giới khúc KHÔNG phải ranh giới tin gửi: sim chia/gộp khúc theo seed (fault `Rechunk`),
    /// TCP thật thì tuỳ ý. Framing là việc của tầng trên (`vanta_io::frame::FrameReader`).
    #[track_caller]
    pub fn recv(&self) -> impl Future<Output = IoResult<IoBuf>> {
        let (ep, loc) = (self.ep, Location::caller());
        poll_fn(move |cx| noted(loc, poll_recv(ep, cx)))
    }
}

fn poll_send(ep: u64, buf: &IoBuf, cx: &mut Context<'_>) -> Poll<IoResult<()>> {
    cur(|e| {
        if let Err(err) = alive(e) {
            return Poll::Ready(Err(err));
        }
        let mut w = e.bk().borrow_mut();
        let Some(me) = w.net.eps.get(&ep) else {
            return Poll::Ready(Err(IoError::Closed));
        };
        if me.remote == Remote::Reset {
            return Poll::Ready(Err(IoError::Reset));
        }
        let link = w.link(me.machine, me.peer_machine);
        let (tail, drop_ppm) = (w.faults.tail(), w.faults.conn_drop());
        let me = w.net.eps.get_mut(&ep).expect("checked");
        if me.used != 0 && me.used + buf.len() > SEND_BUF_BYTES {
            if !me.send_wakers.iter().any(|x| x.will_wake(cx.waker())) {
                me.send_wakers.push(cx.waker().clone());
            }
            return Poll::Pending;
        }
        if faults::roll(e, Stream::Net, drop_ppm) {
            let wakers = reset_connection(e, &mut w, &link, tail, ep);
            drop(w);
            wakers.into_iter().for_each(Waker::wake);
            return Poll::Ready(Err(IoError::Reset));
        }
        let me = w.net.eps.get_mut(&ep).expect("checked");
        me.used += buf.len();
        e.event_bytes(TAG_NET_SEND, ep, buf);
        transmit(e, &link, tail, me, ep, Payload::Data(buf.clone()));
        Poll::Ready(Ok(()))
    })
}

/// Hạ tầng làm rớt kết nối (fault `ConnDrop`): đầu này thấy `Reset` ngay, đầu kia nhận `Rst` một trễ link sau
/// (xếp sau dữ liệu đã gửi). Tin đang được gửi và byte chưa đọc ở đầu này mất. Trả waker cần đánh thức.
fn reset_connection(e: &Executor, w: &mut World, link: &Link, tail: u32, ep: u64) -> Vec<Waker> {
    let x = w.net.eps.get_mut(&ep).expect("sender endpoint exists");
    x.remote = Remote::Reset;
    x.recv_q.clear();
    let mut wakers: Vec<Waker> = x.recv_waker.take().into_iter().collect();
    wakers.append(&mut x.send_wakers);
    transmit(e, link, tail, x, ep, Payload::Rst);
    faults::fault(e, FaultKind::ConnDrop, ep, 0);
    wakers
}

fn poll_recv(ep: u64, cx: &mut Context<'_>) -> Poll<IoResult<IoBuf>> {
    cur(|e| {
        if let Err(err) = alive(e) {
            return Poll::Ready(Err(err));
        }
        let mut w = e.bk().borrow_mut();
        let Some(me) = w.net.eps.get_mut(&ep) else {
            return Poll::Ready(Err(IoError::Closed));
        };
        if me.remote == Remote::Reset {
            return Poll::Ready(Err(IoError::Reset));
        }
        if let Some(buf) = me.recv_q.pop_front() {
            let peer = me.peer;
            e.event_bytes(TAG_NET_RECV, ep, &buf);
            // Trả tín dụng cho bên gửi và đánh thức nó (nếu peer còn).
            let ws = w
                .net
                .eps
                .get_mut(&peer)
                .map(|p| {
                    p.used = p.used.saturating_sub(buf.len());
                    std::mem::take(&mut p.send_wakers)
                })
                .unwrap_or_default();
            drop(w);
            for x in ws {
                x.wake();
            }
            return Poll::Ready(Ok(buf));
        }
        if me.remote == Remote::Fin {
            return Poll::Ready(Err(IoError::Closed));
        }
        store_waker(&mut me.recv_waker, cx.waker());
        Poll::Pending
    })
}

impl Drop for Conn {
    fn drop(&mut self) {
        let ep = self.ep;
        try_cur(|e| {
            // Process đang chết: không gửi gì (hook `on_process_killed` lo reset). Đây chính là quy tắc
            // "Drop không có hiệu ứng ra ngoài khi Dying".
            if !e.alive(e.caller().0) {
                return;
            }
            close_endpoint(e, &mut e.bk().borrow_mut(), ep, false);
        });
    }
}

// ---------------------------------------------------------------- sự kiện

/// Một gói tới nơi. Đích mất điện: im lặng. Đường đang partition, hoặc đã có gói cùng endpoint gửi đang bị giữ:
/// giữ gói lại (theo thứ tự) tới `release_healed`.
pub(crate) fn deliver(
    e: &Executor,
    from_machine: MachineId,
    from_ep: u64,
    to_machine: MachineId,
    to_ep: u64,
    payload: Payload,
) {
    {
        let mut w = e.bk().borrow_mut();
        if !w.machine_up(to_machine) {
            return; // đích mất điện: im lặng, không tín dụng trả về
        }
        if w.net.parked.contains_key(&from_ep) || w.link(from_machine, to_machine).partitioned {
            w.net
                .parked
                .entry(from_ep)
                .or_insert_with(|| Parked {
                    from_machine,
                    to_machine,
                    to_ep,
                    items: VecDeque::new(),
                })
                .items
                .push_back(payload);
            faults::fault(e, FaultKind::PartitionBlocked, from_ep, to_ep);
            return;
        }
    }
    apply(e, from_ep, to_ep, payload);
}

/// Giao một gói vào endpoint đích (đã qua kiểm tra máy/partition).
fn apply(e: &Executor, from_ep: u64, to_ep: u64, payload: Payload) {
    let mut wake: Vec<Waker> = Vec::new();
    {
        let mut w = e.bk().borrow_mut();
        match payload {
            Payload::Data(buf) => {
                let ppm = w.faults.rechunk();
                match w.net.eps.get_mut(&to_ep) {
                    Some(t) => {
                        if faults::roll(e, Stream::Net, ppm) {
                            rechunk(e, t, buf, to_ep);
                        } else {
                            t.recv_q.push_back(buf);
                        }
                        wake.extend(t.recv_waker.take());
                    }
                    None => {
                        // Đầu kia đã đóng: bỏ gói, trả tín dụng để bên gửi không kẹt.
                        if let Some(x) = w.net.eps.get_mut(&from_ep) {
                            x.used = x.used.saturating_sub(buf.len());
                            wake.append(&mut x.send_wakers);
                        }
                    }
                }
            }
            Payload::Fin => {
                if let Some(t) = w.net.eps.get_mut(&to_ep) {
                    if t.remote == Remote::Open {
                        t.remote = Remote::Fin;
                    }
                    wake.extend(t.recv_waker.take());
                }
            }
            Payload::Rst => {
                if let Some(t) = w.net.eps.get_mut(&to_ep) {
                    t.remote = Remote::Reset;
                    t.recv_q.clear();
                    wake.extend(t.recv_waker.take());
                    wake.append(&mut t.send_wakers);
                }
            }
        }
    }
    for x in wake {
        x.wake();
    }
}

/// Fault `Rechunk`: đưa `buf` vào `recv_q` của `t` với ranh giới khác, GIỮ NGUYÊN thứ tự và nội dung byte (TCP không
/// bảo đảm ranh giới, `docs/net-contract.md` mục 5). Hai chế độ, chọn bằng một lần rút từ `Stream::Net`:
/// - gộp: nối mọi khúc đang chờ với `buf` thành một khúc (chỉ khi `recv_q` không rỗng);
/// - chia: cắt `buf` thành 2..=4 khúc có độ dài >= 1 ở các điểm ngẫu nhiên (cần `buf.len() >= 2`).
///
/// Không đổi được gì (gộp mà hàng đợi rỗng và `buf` 1 byte) thì đẩy nguyên và không đếm. Tín dụng gửi tính theo byte
/// (`used`), trả lại theo độ dài từng khúc lúc `recv`, nên tổng không đổi.
fn rechunk(e: &Executor, t: &mut Endpoint, buf: IoBuf, ep: u64) {
    let coalesce = e.with_rng(Stream::Net, |r| r.below(2)) == 1;
    if coalesce && !t.recv_q.is_empty() {
        let total = t.recv_q.iter().map(|b| b.len()).sum::<usize>() + buf.len();
        let mut merged = IoBuf::zeroed(total);
        let mut at = 0;
        for b in t.recv_q.drain(..).chain([buf]) {
            merged[at..at + b.len()].copy_from_slice(&b);
            at += b.len();
        }
        t.recv_q.push_back(merged);
        faults::fault(e, FaultKind::Rechunk, ep, 0);
        return;
    }
    let n = buf.len();
    if n < 2 {
        t.recv_q.push_back(buf);
        return;
    }
    let max_pieces = n.min(4) as u64;
    let pieces = 2 + e.with_rng(Stream::Net, |r| r.below(max_pieces - 1)) as usize;
    let mut at = 0;
    for left in (1..pieces).rev() {
        // Chừa >= 1 byte cho mỗi khúc còn lại.
        let room = (n - at - left) as u64;
        let take = 1 + e.with_rng(Stream::Net, |r| r.below(room)) as usize;
        t.recv_q.push_back(IoBuf::from_slice(&buf[at..at + take]));
        at += take;
    }
    t.recv_q.push_back(IoBuf::from_slice(&buf[at..]));
    faults::fault(e, FaultKind::Rechunk, ep, pieces as u64);
}

/// Heal: giao NGAY, theo thứ tự gửi, mọi gói đang bị giữ mà đường đã thông; hẹn lại các `connect` đang chờ mà
/// đường (cả hai chiều) và hai đầu đã thông. Gọi sau mỗi thay đổi bảng link. Giao ngay (không thêm trễ) là
/// cố ý: mọi gói bị giữ có thời điểm tới nằm trước lúc heal, nên giao ở lúc heal không bao giờ vượt mặt gói tới
/// sau heal (xem `docs/net-contract.md`).
pub(crate) fn release_healed(e: &Executor) {
    let ready: Vec<u64> = {
        let w = e.bk().borrow();
        w.net
            .parked
            .iter()
            .filter(|(_, q)| !w.link(q.from_machine, q.to_machine).partitioned)
            .map(|(k, _)| *k)
            .collect()
    };
    for from_ep in ready {
        let Some(q) = e.bk().borrow_mut().net.parked.remove(&from_ep) else {
            continue;
        };
        for payload in q.items {
            if !e.bk().borrow().machine_up(q.to_machine) {
                break; // đích đã mất điện trong lúc chờ: phần còn lại mất theo
            }
            apply(e, from_ep, q.to_ep, payload);
        }
    }
    let waiting: Vec<(u64, MachineId, MachineId)> = {
        let w = e.bk().borrow();
        w.ops
            .iter()
            .filter(|(_, op)| !op.scheduled && op.done.is_none())
            .filter_map(|(id, op)| match op.kind {
                OpKind::Connect { from, addr, .. } => Some((*id, from, addr.0)),
                OpKind::Disk { .. } => None,
            })
            .collect()
    };
    for (id, from, to) in waiting {
        let delay = connect_delay(e, &e.bk().borrow(), from, to);
        if let Some(d) = delay {
            e.bk()
                .borrow_mut()
                .ops
                .get_mut(&id)
                .expect("exists")
                .scheduled = true;
            e.schedule_backend(d, Event::ConnectDone(id));
        }
    }
}

/// Process bị kill. Machine còn sống: kernel đóng mọi socket của nó => peer nhận `Rst`. Machine đã mất điện:
/// không làm gì (không có kernel nào để gửi RST; `crash_machine` dọn im lặng).
pub(crate) fn on_process_killed(e: &Executor, pid: ProcessId) {
    let m = e.process_machine(pid);
    let mut w = e.bk().borrow_mut();
    if !w.machine_up(m) {
        return;
    }
    let ids: Vec<u64> = w
        .net
        .eps
        .iter()
        .filter(|(_, x)| x.owner == pid)
        .map(|(id, _)| *id)
        .collect();
    for id in ids {
        close_endpoint(e, &mut w, id, true);
    }
    let addrs: Vec<Addr> = w
        .net
        .listeners
        .iter()
        .filter(|(_, l)| l.owner == pid)
        .map(|(a, _)| *a)
        .collect();
    for a in addrs {
        if let Some(l) = w.net.listeners.remove(&a) {
            reset_queued(e, &mut w, l.queue);
        }
    }
}
