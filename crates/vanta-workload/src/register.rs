//! PrimaryBackupRegister: một register, hai node sao chép ĐỒNG BỘ (primary đẩy cả trạng thái sang backup qua Net),
//! client đọc/ghi với retry khi timeout. Checker: linearizability (`crate::linearizability`). Các biến thể có bug của
//! catalog (B6, B7, B8, B9, C2) là cùng mã với một tham số `BUG`; `register` (BUG = OK) là bản đúng.
//!
//! ## Thiết kế (bản đúng)
//! - **Hai node** A (id 0) và B (id 1), mỗi node một machine. Trạng thái = `(epoch, seq, value, last[client])`;
//!   `last[c]` là số hiệu op ghi mới nhất của client `c` đã áp (bảng khử trùng lặp, idempotence).
//! - **Epoch = view cố định**: primary của epoch `e` là node `e % 2`. Mỗi epoch đúng một primary, nên không bao giờ có hai
//!   primary cùng epoch. Genesis: epoch 0, A là primary, cả hai synced.
//! - **Sao chép = đẩy nguyên trạng thái** (`PUSH`), backup cài rồi `ACK(epoch, seq)`. Cài khi `e > epoch`, hoặc `e ==
//!   epoch` và (chưa synced, hoặc `seq >=` của mình); ngược lại `NACK(epoch của mình)`. Không có log, không có delta, không có
//!   snapshot riêng: một cơ chế duy nhất cho đồng bộ, hồi phục và heartbeat.
//! - **Primary** xử lý tuần tự (một task `core`): ghi thì áp cục bộ trước (bỏ qua nếu `k <= last[c]`: retry trùng), rồi
//!   `PUSH`; chỉ trả `OK` khi backup đã `ACK` đúng `(epoch, seq)`. **Đọc cũng đi qua một vòng `PUSH`** (fence): primary cũ
//!   bị cô lập không bao giờ trả lời được vì backup NACK epoch cũ. Hết `T_ACK` mà chưa ACK thì trả `NO_ACK`; client retry.
//!   Trạng thái đã áp mà push thất bại vẫn nằm lại ở primary, và đi theo push kế tiếp (op "không biết kết quả" có thể có hiệu
//!   lực: checker cho phép).
//! - **Failover**: backup đã synced mà `PROMOTE` không nghe push nào thì tự lên `epoch + 1` (trở thành primary, đẩy trạng
//!   thái sang node kia). Primary nhận `NACK(epoch lớn hơn)` thì xuống backup (trạng thái cục
//!   bộ giữ nguyên (nó là bản sao duy nhất còn lại nếu node kia crash) nhưng `seq = 0` để push của primary mới luôn cài
//!   được). Chỉ node mới restart (rỗng) là chưa synced và không được promote cho tới khi cài một push.
//! - **Không có chế độ suy giảm**: mọi ack đều cần cả hai node đã cài trạng thái. Hệ quả: mọi write đã ack nằm ở CẢ HAI node,
//!   nên promote không bao giờ mất write đã ack, và một node chết thì hệ thống ngừng ack tới khi nó về và nhận lại trạng
//!   thái (đúng, nhưng không sẵn sàng bằng một primary-backup có suy giảm; xem "Trade-off" trong báo cáo phase 07).
//! - **Không dùng đĩa**: trạng thái nằm trong bộ nhớ, và crash của workload chỉ nhắm node A (xem dưới). Lý do: dùng đĩa đúng
//!   phải chịu cả xé, bit flip, zombie write (việc của DurableLog), và crash cả hai node sẽ mất dữ liệu bất kể giao thức.
//! - **Chi phí phục vụ**: áp ghi (`APPLY`), cài trạng thái ở backup (`APPLY`, trước ACK), đọc (`READ`) mỗi cái là một
//!   `sleep` có nhãn: crash rơi vào đó là một điểm await riêng (gate coverage >= 10 điểm await có crash) và mở một cửa sổ
//!   thật (ghi đã áp mà chưa sang backup; backup đã cài mà chưa ACK).
//!
//! ## Fault
//! Partition: `Driver` của harness trên cặp (A, B). Crash (process hoặc machine, tức chết im lặng) **chỉ node A**: node B là
//! bản sao bền duy nhất (không đĩa) nên không bao giờ bị crash; nếu cả hai đều crash được thì mất trạng thái là chắc chắn và
//! không phải lỗi của giao thức. A crash rồi restart ngay (rỗng, chưa synced), B promote sau `PROMOTE`, đẩy trạng thái cho A.
//! Client chạy ở machine 0 (không crash, không partition theo cặp A-B), mỗi op có id `(client, k)` và retry cùng id.
//!
//! ## Bug (cùng mã, một tham số)
//! - **B6** (`register-b6`): primary không khử trùng lặp (mọi request ghi nhận được đều áp lại). Retry sau timeout, hoặc
//!   một request cũ bị trễ đuôi tới sau, áp ghi lần hai sau khi các ghi khác đã xong: giá trị 5, 7, 5 từ hai ghi.
//! - **B7** (`register-b7`): primary trả `OK` cho ghi TRƯỚC khi backup xác nhận (rồi mới đẩy). Mất write đã ack khi primary chết
//!   hoặc bị cô lập trước khi push tới nơi.
//! - **B8** (`register-b8`): backup chỉ phát hiện primary chết khi nhận `Reset`, không có timeout. Machine crash là chết im
//!   lặng (không RST): không ai promote, A về rỗng, sau heal không op nào xong: liveness.
//! - **B9** (`register-b9`): mọi node đã synced trả lời đọc từ trạng thái cục bộ, không qua fence. Partition một chiều A->B giữ
//!   push lại: A đã áp (chưa nhân bản) và trả giá trị mới, B bị cô lập vẫn giữ giá trị cũ rồi promote: đọc mới rồi đọc cũ.
//! - **C2** (`register-c2`): bug kết hợp, cần ĐỦ ba thứ: partition, crash primary, retry. Hai cơ chế thêm vào so với bản đúng:
//!   (1) *Sửa đúng* một nửa: primary mới (vừa promote) phải `PULL` trạng thái peer trước khi phục vụ hay đẩy gì (peer còn sống
//!   và đã synced thì nhận trạng thái + bảng khử trùng lặp của nó; peer vừa restart thì rỗng, không có gì để nhận).
//!   (2) *Bug*: sau `SUSPECT` lần `connect` sang backup thất bại liên tiếp, primary đánh dấu "nghi backup" và từ đó đẩy bản
//!   "gọn" (bảng khử trùng lặp = 0) cho tới khi incarnation này chết: backup cài giá trị nhưng bảng của nó bị xoá.
//!   Vì sao cần cả ba: không partition thì không có `SUSPECT` lần connect hỏng liên tiếp (B không bao giờ crash; trễ đuôi
//!   hiếm khi làm hỏng liên tiếp) nên bảng ở backup luôn đủ. Không crash A thì failover (do partition hay trễ đuôi) vẫn còn A
//!   sống để `PULL` lấy lại bảng đầy đủ. Không retry thì không ai gửi lại op đã áp, bảng khử trùng lặp không bao giờ được hỏi.
//!   Có đủ: partition kéo dài làm A nghi B; sau heal A đẩy bản gọn; A crash lúc một ghi đã cài ở B mà client chưa nhận ack;
//!   B promote, `PULL` thấy A rỗng, không có bảng; retry tới B áp lại ghi sau khi ghi khác đã xong (giá trị X, Y, X).
//!
//! Nợ của mô hình mạng (net-contract.md): giao thức dựa vào ranh giới tin gửi (mỗi `recv` một tin nguyên vẹn).
use std::cell::{Cell, RefCell};
use std::rc::Rc;

use vanta_rt::sim::{
    AzId, Driver, FaultEvent, Targets, create_machine, restart_machine, spawn_process_on,
};
use vanta_rt::sync::{Either, mpsc, oneshot, select2};
use vanta_rt::{
    Conn, Duration, Instant, IoError, MachineId, Port, ProcessId, Stream, net, now, sleep,
};
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, Workload};

use crate::wire::FrameConn;

use crate::linearizability::{Call, Op, Outcome, check_register};

pub const OK: u8 = 0;
pub const B6: u8 = 6;
pub const B7: u8 = 7;
pub const B8: u8 = 8;
pub const B9: u8 = 9;
pub const C2: u8 = 20;

const NC: usize = 3;
const OPS: u64 = 10;
const CLIENT_PORT: Port = 7100;
const PEER_PORT: Port = 7101;

const TICK: Duration = Duration::from_millis(1);
const PROMOTE: Duration = Duration::from_millis(5);
const T_ACK: Duration = Duration::from_millis(2);
const T_CONN: Duration = Duration::from_millis(2);
const ATTEMPT: Duration = Duration::from_millis(4);
const RETRY: Duration = Duration::from_millis(1);
/// Chi phí phục vụ (áp ghi, cài trạng thái, đọc): mỗi cái một điểm await có nhãn để crash rơi vào.
const APPLY: Duration = Duration::from_micros(100);
const READ: Duration = Duration::from_micros(50);
/// C2: số lần connect thất bại liên tiếp để primary nghi backup (partition kéo dài; trễ đuôi không đủ liên tiếp).
const SUSPECT: u8 = 3;

const REQ: u64 = 1;
const REPLY_OK: u64 = 2;
const NOT_PRIMARY: u64 = 3;
const NO_ACK: u64 = 4;
const PUSH: u64 = 5;
const ACK: u64 = 6;
const NACK: u64 = 7;
const PULL: u64 = 8;
const STATE: u64 = 9;

fn enc(w: &[u64]) -> Vec<u8> {
    w.iter().flat_map(|x| x.to_le_bytes()).collect()
}

fn dec(b: &[u8]) -> Vec<u64> {
    b.chunks_exact(8)
        .map(|c| u64::from_le_bytes(c.try_into().expect("chunk of 8")))
        .collect()
}

struct Node {
    id: u64,
    epoch: u64,
    synced: bool,
    seq: u64,
    value: u64,
    last: [u64; NC],
    /// C2: primary đã `PULL` xong trạng thái của peer trong epoch hiện tại; chưa xong thì không phục vụ request nào.
    merged: bool,
    /// Lần cuối nghe một push (backup) hoặc lên primary.
    heard: Instant,
}

impl Node {
    fn primary(&self) -> bool {
        self.synced && self.epoch % 2 == self.id
    }
}

type Shared = Rc<RefCell<Node>>;

struct Req {
    client: usize,
    k: u64,
    write: bool,
    value: u64,
}

enum Job {
    Req(Req, oneshot::Sender<Vec<u64>>),
    /// Nhịp heartbeat/failover, đi chung hàng đợi với request để core xử lý tuần tự.
    Tick,
}

// ---------------------------------------------------------------- node

/// Một kết nối client: mỗi kết nối một task (một task cho cả cổng kẹt khi một client chết im lặng).
async fn client_conn<const BUG: u8>(c: Conn, node: Shared, jobs: mpsc::Sender<Job>) {
    let mut c = FrameConn::new(c);
    while let Ok(m) = c.recv().await {
        let w = dec(&m);
        let &[REQ, client, k, write, value] = w.as_slice() else {
            return;
        };
        let Ok(client) = usize::try_from(client) else {
            return;
        };
        if client >= NC {
            return;
        }
        let req = Req {
            client,
            k,
            write: write == 1,
            value,
        };
        let reply = if BUG == B9 && !req.write {
            let n = node.borrow();
            if n.synced {
                vec![REPLY_OK, n.value]
            } else {
                vec![NOT_PRIMARY]
            }
        } else {
            let (tx, rx) = oneshot::channel();
            if jobs.send(Job::Req(req, tx)).await.is_err() {
                return;
            }
            let Ok(r) = rx.await else { return };
            r
        };
        if c.send(&enc(&reply)).await.is_err() {
            return;
        }
    }
}

/// Một kết nối từ primary: cài push, trả ACK/NACK.
async fn peer_conn<const BUG: u8>(c: Conn, node: Shared) {
    let mut c = FrameConn::new(c);
    loop {
        let m = match c.recv().await {
            Ok(m) => m,
            Err(e) => {
                // B8: chỉ phát hiện primary chết qua RST (process crash); chết im lặng thì không bao giờ.
                if BUG == B8 && e == IoError::Reset {
                    let mut n = node.borrow_mut();
                    if n.synced && !n.primary() {
                        n.epoch += 1;
                        n.heard = now();
                    }
                }
                return;
            }
        };
        let w = dec(&m);
        if w == [PULL] {
            let r = {
                let n = node.borrow();
                if n.synced {
                    vec![STATE, n.seq, n.value, n.last[0], n.last[1], n.last[2]]
                } else {
                    vec![STATE]
                }
            };
            if c.send(&enc(&r)).await.is_err() {
                return;
            }
            continue;
        }
        let &[PUSH, e, seq, value, l0, l1, l2] = w.as_slice() else {
            return;
        };
        let reply = {
            let mut n = node.borrow_mut();
            if e > n.epoch || (e == n.epoch && (!n.synced || seq >= n.seq)) {
                n.epoch = e;
                n.seq = seq;
                n.value = value;
                n.last = [l0, l1, l2];
                n.synced = true;
                n.heard = now();
                vec![ACK, e, seq]
            } else {
                vec![NACK, n.epoch]
            }
        };
        if reply[0] == ACK {
            // Chi phí cài trạng thái: crash rơi vào đây thì backup đã cài mà chưa ACK (primary không biết).
            sleep(APPLY).await;
        }
        if c.send(&enc(&reply)).await.is_err() {
            return;
        }
    }
}

struct Core<const BUG: u8> {
    node: Shared,
    peer: MachineId,
    conn: Option<FrameConn>,
    /// C2: số lần `connect` sang backup thất bại liên tiếp, và cờ "đã nghi backup" (bật khi đủ `SUSPECT` lần, không bao giờ
    /// tắt cho tới khi incarnation này chết).
    conn_fails: u8,
    slim: bool,
}

impl<const BUG: u8> Core<BUG> {
    /// Kết nối sang peer: dùng lại kết nối đang có, không thì `connect` có timeout.
    async fn take_conn(&mut self) -> Option<FrameConn> {
        if let Some(c) = self.conn.take() {
            return Some(c);
        }
        let r = select2(
            Box::pin(net::connect((self.peer, PEER_PORT))),
            Box::pin(sleep(T_CONN)),
        )
        .await;
        match r {
            Either::Left(Ok(c)) => {
                self.conn_fails = 0;
                Some(FrameConn::new(c))
            }
            _ => {
                self.conn_fails += 1;
                self.slim |= self.conn_fails >= SUSPECT;
                None
            }
        }
    }

    /// C2: primary mới (vừa promote) hỏi peer trạng thái của nó trước khi phục vụ. Peer còn sống và đã synced (bị cô lập,
    /// hay chỉ chậm) thì nhận trạng thái đó nếu nó không cũ hơn, kèm bảng khử trùng lặp. Peer vừa restart (chưa synced:
    /// mất sạch) thì không có gì để nhận. Peer không với tới thì chưa xong, tick sau thử lại. Nhận trạng thái nào đã áp
    /// nhiều op của client hơn (tổng bảng lớn hơn): ghi đã ack nằm ở cả hai node nên trạng thái nào cũng đủ, còn ghi chưa
    /// ack của peer được phép có hiệu lực.
    async fn pull(&mut self) {
        let Some(mut c) = self.take_conn().await else {
            return;
        };
        if c.send(&enc(&[PULL])).await.is_err() {
            return;
        }
        let r = select2(Box::pin(c.recv()), Box::pin(sleep(T_ACK))).await;
        let Either::Left(Ok(m)) = r else {
            return;
        };
        let w = dec(&m);
        let mut n = self.node.borrow_mut();
        if !n.primary() {
            return;
        }
        match w[..] {
            [STATE, seq, value, l0, l1, l2] if l0 + l1 + l2 > n.last.iter().sum::<u64>() => {
                n.seq = n.seq.max(seq);
                n.value = value;
                n.last = [l0, l1, l2];
            }
            [STATE, ..] => {}
            _ => return,
        }
        n.merged = true;
        drop(n);
        self.conn = Some(c);
    }

    /// Đẩy trạng thái hiện tại sang backup và chờ ACK đúng `(epoch, seq)`. `Ok(value)` = giá trị đã được nhân bản.
    async fn replicate(&mut self) -> Result<u64, ()> {
        let (e, seq, value, last) = {
            let n = self.node.borrow();
            if !n.primary() {
                return Err(());
            }
            // C2: sau khi đã nghi backup, push là bản "gọn" (không mang bảng khử trùng lặp).
            let last = if BUG == C2 && self.slim {
                [0; NC]
            } else {
                n.last
            };
            (n.epoch, n.seq, n.value, last)
        };
        let Some(mut c) = self.take_conn().await else {
            return Err(());
        };
        let mut push = vec![PUSH, e, seq, value];
        push.extend(last);
        if c.send(&enc(&push)).await.is_err() {
            return Err(());
        }
        let r = select2(Box::pin(c.recv()), Box::pin(sleep(T_ACK))).await;
        let Either::Left(Ok(m)) = r else {
            return Err(());
        };
        match dec(&m)[..] {
            [ACK, ae, aseq] if (ae, aseq) == (e, seq) => {
                let still = {
                    let n = self.node.borrow();
                    n.epoch == e && n.primary()
                };
                self.conn = Some(c);
                if still { Ok(value) } else { Err(()) }
            }
            [NACK, ne] => {
                let mut n = self.node.borrow_mut();
                if ne > n.epoch {
                    // Xuống backup. Giữ trạng thái (có thể là bản sao DUY NHẤT còn lại: node kia có thể crash), nhưng
                    // `seq = 0` để push của primary mới luôn cài được dù bản cục bộ có phần đã áp mà chưa ack.
                    n.epoch = ne;
                    n.seq = 0;
                }
                Err(())
            }
            _ => Err(()),
        }
    }

    async fn serve(&mut self, req: Req, reply: oneshot::Sender<Vec<u64>>) {
        if !self.node.borrow().primary() {
            let _ = reply.send(vec![NOT_PRIMARY]);
            return;
        }
        if BUG == C2 && !self.node.borrow().merged {
            let _ = reply.send(vec![NO_ACK]);
            return;
        }
        if req.write {
            {
                let mut n = self.node.borrow_mut();
                let dup = BUG != B6 && req.k <= n.last[req.client];
                if !dup {
                    n.value = req.value;
                    n.seq += 1;
                    n.last[req.client] = req.k;
                }
            }
            // Chi phí áp ghi vào bộ nhớ: crash rơi vào đây thì ghi đã áp ở primary mà chưa sang backup.
            sleep(APPLY).await;
            if BUG == B7 {
                // B7: ack TRƯỚC khi backup xác nhận.
                let _ = reply.send(vec![REPLY_OK, 0]);
                let _ = self.replicate().await;
                return;
            }
        } else {
            // Chi phí đọc trạng thái trước vòng fence.
            sleep(READ).await;
        }
        let r = match self.replicate().await {
            Ok(v) => vec![REPLY_OK, v],
            Err(()) => vec![NO_ACK],
        };
        let _ = reply.send(r);
    }

    async fn tick(&mut self) {
        let beat = {
            let mut n = self.node.borrow_mut();
            if !n.synced {
                false
            } else if n.primary() {
                true
            } else if BUG != B8 && now().duration_since(n.heard) > PROMOTE {
                n.epoch += 1; // chẵn/lẻ đổi: node này thành primary của epoch mới
                n.merged = false;
                n.heard = now();
                true
            } else {
                false
            }
        };
        if beat {
            if BUG == C2 && !self.node.borrow().merged {
                // Chưa nhận được trạng thái của peer thì chưa đẩy gì sang đó (đẩy sẽ ghi đè bản của peer).
                self.pull().await;
                if !self.node.borrow().merged {
                    return;
                }
            }
            let _ = self.replicate().await;
        }
    }
}

async fn node_main<const BUG: u8>(id: u64, peer: MachineId, genesis: bool) {
    let node: Shared = Rc::new(RefCell::new(Node {
        id,
        epoch: 0,
        synced: genesis,
        seq: 0,
        value: 0,
        last: [0; NC],
        merged: genesis && id == 0,
        heard: now(),
    }));
    let (jobs_tx, mut jobs_rx) = mpsc::channel::<Job>(64);
    let (Ok(clients), Ok(peers)) = (net::listen(CLIENT_PORT), net::listen(PEER_PORT)) else {
        return;
    };
    let ticks = jobs_tx.clone();
    let nd = Rc::clone(&node);
    let _ = vanta_rt::spawn(async move {
        while let Ok(c) = clients.accept().await {
            let _ = vanta_rt::spawn(client_conn::<BUG>(c, Rc::clone(&nd), jobs_tx.clone()));
        }
    });
    let nd = Rc::clone(&node);
    let _ = vanta_rt::spawn(async move {
        while let Ok(c) = peers.accept().await {
            let _ = vanta_rt::spawn(peer_conn::<BUG>(c, Rc::clone(&nd)));
        }
    });
    // Tối đa một tick chờ trong hàng đợi: core kẹt thì tick không dồn lại thành một loạt push chờ ACK.
    let tick_queued = Rc::new(Cell::new(false));
    let queued = Rc::clone(&tick_queued);
    let _ = vanta_rt::spawn(async move {
        loop {
            sleep(TICK).await;
            if !queued.replace(true) && ticks.send(Job::Tick).await.is_err() {
                return;
            }
        }
    });
    let mut core = Core::<BUG> {
        node,
        peer,
        conn: None,
        conn_fails: 0,
        slim: false,
    };
    while let Some(job) = jobs_rx.recv().await {
        match job {
            Job::Req(req, reply) => core.serve(req, reply).await,
            Job::Tick => {
                tick_queued.set(false);
                core.tick().await;
            }
        }
    }
}

fn start_node<const BUG: u8>(p: ProcessId, id: u64, peer: MachineId, genesis: bool) {
    vanta_rt::spawn_in(p, node_main::<BUG>(id, peer, genesis)).expect("process alive");
}

// ---------------------------------------------------------------- client

struct Rec {
    client: u64,
    k: u64,
    write: bool,
    /// Ghi: giá trị ghi. Đọc: giá trị nhận được (chỉ có nghĩa khi `response` là `Some`).
    value: u64,
    invoke: u64,
    response: Option<u64>,
    attempts: u64,
}

type Recs = Rc<RefCell<Vec<Rec>>>;

async fn attempt(node: MachineId, req: Vec<u8>) -> Option<Vec<u64>> {
    let mut c = FrameConn::new(net::connect((node, CLIENT_PORT)).await.ok()?);
    c.send(&req).await.ok()?;
    Some(dec(&c.recv().await.ok()?))
}

async fn client(
    id: usize,
    nodes: [MachineId; 2],
    recs: Recs,
    window: Duration,
    end: Instant,
    done: oneshot::Sender<()>,
) {
    let mut target = usize::from(vanta_rt::with_rng(Stream::App, |r| r.below(2)) == 1);
    for k in 1..=OPS {
        // Nghỉ giữa hai op để rải op khắp giai đoạn lỗi; hết giai đoạn lỗi thì chạy liền (heal chỉ đo retry).
        let think = vanta_rt::with_rng(Stream::App, |r| r.below(2 * window.as_nanos() / OPS));
        sleep(Duration::from_nanos(think).min(end.duration_since(now()))).await;
        let write = vanta_rt::with_rng(Stream::App, |r| r.below(2)) == 0;
        let cid = id as u64;
        let value = if write { ((cid + 1) << 32) | k } else { 0 };
        let idx = {
            let mut r = recs.borrow_mut();
            r.push(Rec {
                client: cid,
                k,
                write,
                value,
                invoke: now().as_nanos(),
                response: None,
                attempts: 0,
            });
            r.len() - 1
        };
        loop {
            recs.borrow_mut()[idx].attempts += 1;
            let req = enc(&[REQ, cid, k, u64::from(write), value]);
            let r = select2(
                Box::pin(attempt(nodes[target], req)),
                Box::pin(sleep(ATTEMPT)),
            )
            .await;
            if let Either::Left(Some(w)) = r
                && let [REPLY_OK, v] = w[..]
            {
                let mut r = recs.borrow_mut();
                r[idx].response = Some(now().as_nanos());
                if !write {
                    r[idx].value = v;
                }
                break;
            }
            target ^= 1;
            sleep(RETRY).await;
        }
    }
    let _ = done.send(());
}

// ---------------------------------------------------------------- workload

pub struct History {
    recs: Vec<Rec>,
    /// Mọi client xong trước hạn heal.
    healed: bool,
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        h.write_u64(self.recs.len() as u64);
        for r in &self.recs {
            h.write_u64(r.client);
            h.write_u64(r.k);
            r.write.feed(h);
            h.write_u64(r.value);
            h.write_u64(r.invoke);
            r.response.feed(h);
            h.write_u64(r.attempts);
        }
        self.healed.feed(h);
    }
}

/// Vòng crash chỉ nhắm A: `Driver` riêng, dừng đúng lúc hết giai đoạn lỗi.
async fn crash_loop(mut d: Driver, end: Instant, mut on_event: impl FnMut(FaultEvent)) {
    loop {
        let left = end.duration_since(now());
        match select2(Box::pin(d.next()), Box::pin(sleep(left))).await {
            Either::Left(Ok(ev)) => on_event(ev),
            _ => return,
        }
    }
}

pub struct Register<const BUG: u8>;

impl<const BUG: u8> Workload for Register<BUG> {
    type History = History;
    const NAME: &'static str = match BUG {
        OK => "register",
        B6 => "register-b6",
        B7 => "register-b7",
        B8 => "register-b8",
        B9 => "register-b9",
        C2 => "register-c2",
        _ => "register-?",
    };
    const FAULT_WINDOW: Duration = Duration::from_millis(200);
    // Hiệu chỉnh từ `vsim run --workload register --faults off --seeds 0..10000` (xem docs/bug-catalog.md).
    const HEAL_BASE: Duration = Duration::from_millis(10);

    async fn run(ctx: Ctx) -> History {
        let end = now() + ctx.fault_window;
        let a = create_machine(AzId(0)).expect("root alive");
        let b = create_machine(AzId(0)).expect("root alive");
        let pa = spawn_process_on(a).expect("up");
        let pb = spawn_process_on(b).expect("up");
        start_node::<BUG>(pa, 0, b, true);
        start_node::<BUG>(pb, 1, a, true);

        let recs: Recs = Rc::default();
        let mut dones = Vec::new();
        for id in 0..NC {
            let (tx, rx) = oneshot::channel();
            dones.push(rx);
            let cp = vanta_rt::spawn_process().expect("root alive");
            let r = Rc::clone(&recs);
            vanta_rt::spawn_in(cp, client(id, [a, b], r, ctx.fault_window, end, tx))
                .expect("client process alive");
        }

        // Crash (process và machine) chỉ node A; restart ngay, rỗng và chưa synced.
        let crash = Driver::new(
            ctx.faults,
            Targets {
                machines: vec![a],
                processes: vec![pa],
            },
        );
        let _ = vanta_rt::spawn(crash_loop(crash, end, move |ev| {
            match ev {
                FaultEvent::MachineCrash(_) => {
                    let _ = restart_machine(a);
                }
                FaultEvent::ProcessCrash(_) => {}
                _ => return,
            }
            let _ = vanta_rt::restart(pa);
            start_node::<BUG>(pa, 0, b, false);
        }));
        // Partition: Driver của harness trên cặp (A, B), không có crash.
        let mut part = ctx.clone();
        part.faults.crash_machine_every = Duration::ZERO;
        part.faults.crash_process_every = Duration::ZERO;
        part.fault_phase(
            Targets {
                machines: vec![a, b],
                processes: vec![],
            },
            |_| {},
        )
        .await;

        let all_done = Box::pin(async move {
            for rx in dones {
                let _ = rx.await;
            }
        });
        let healed = ctx.heal_phase(all_done).await.is_some();
        let recs = std::mem::take(&mut *recs.borrow_mut());
        History { recs, healed }
    }

    fn check(h: &History) -> Verdict {
        let ops: Vec<Op> = h
            .recs
            .iter()
            .filter(|r| r.write || r.response.is_some())
            .map(|r| Op {
                invoke: r.invoke,
                response: r.response,
                call: if r.write {
                    Call::Write(r.value)
                } else {
                    Call::Read(r.value)
                },
            })
            .collect();
        match check_register(0, &ops, 1 << 20) {
            Outcome::Linearizable => {}
            Outcome::NotLinearizable { deepest } => {
                return Verdict::SafetyViolation(format!(
                    "register history of {} ops is not linearizable (deepest prefix {deepest})",
                    ops.len()
                ));
            }
            Outcome::GaveUp => {
                return Verdict::SafetyViolation("linearizability checker gave up".into());
            }
        }
        if h.healed {
            Verdict::Pass
        } else {
            let pending = h.recs.iter().filter(|r| r.response.is_none()).count();
            Verdict::LivenessViolation(format!(
                "{pending} client op(s) unfinished within T after heal"
            ))
        }
    }
}
