//! Coordinator: quorum register theo generation (ADR-0016, `docs/m2a-messages.md` mục Coordinator).
//!
//! Mỗi coordinator giữ bền `(promised_gen, value_gen, value)` (một giá trị, ghi nguyên tử) và chỉ làm ba việc:
//! - `read(g)`: nhận khi `g > promised_gen`, nâng `promised_gen = g` bền rồi trả `(value_gen, value)` CŨ;
//! - `write(g, v)`: nhận khi `g >= promised_gen`, ghi bền nguyên tử `promised_gen = value_gen = g, value = v`;
//! - `peek()`: trả `(value_gen, value)` đang giữ, không nâng gì.
//!
//! Quyết định đa số nằm ở [`Client`]. Giá trị luôn được sync xuống đĩa TRƯỚC khi trả lời.
//!
//! # Layout đĩa (ADR-0016 C3, C4)
//! Một file `coord`, hai slot cố định `SLOT` byte (slot `inc & 1`), mỗi lần ghi đè slot KIA (slot của `incarnation`
//! mới = slot không chứa trạng thái hiện tại) rồi `sync`. `incarnation` tăng một mỗi lần ghi:
//! ```text
//! slot = [magic u32][len u32][incarnation u64][promised u64][value_gen u64][crc32c u32][đệm u32][value len byte][đệm 0]
//!        crc32c phủ 32 byte đầu và value. Ghi chỉ phần tròn sector (512 B) của slot.
//! ```
//! Slot chưa từng ghi là toàn số 0 (`Empty`); slot có byte khác 0 mà sai magic/crc là `Bad`. Lần khởi động đầu "định
//! dạng": ghi slot 0 `incarnation = 0` (một sector, nguyên tử nên không xé được) rồi `sync` TRƯỚC khi nhận kết nối.
//! Khi khởi động ([`classify`], hàm thuần, test không cần sim):
//! - cả hai `Valid`: trạng thái là slot có `incarnation` lớn nhất;
//! - một `Valid` (inc `m`), slot kia `Empty`/`Bad`: nhận slot `Valid` nếu `incarnation` đọc thô của slot kia liền kề
//!   (`m ± 1`, `Empty` đọc là 0), tức nó là lần ghi bị xé (hoặc cũ hơn) chứ không phải slot mất; ngược lại `Corrupt`;
//! - cả hai không `Valid`: `Corrupt`, trừ khi chưa từng ghi gì (slot 1 `Empty`, slot 0 `Empty` hoặc `Bad` với inc 0).
//!
//! `Corrupt` ⇒ từ chối mọi thao tác, KHÔNG reset về rỗng (reset là quên một lời hứa). Khôi phục là việc của M5.
//!
//! # Giới hạn đã biết của layout (xem báo cáo phase 04)
//! Slot mới nhất bị bit rot SAU khi đã trả lời, trong khi slot kia là lần ghi liền trước, không phân biệt được với lần
//! ghi bị xé chưa trả lời: coordinator lùi về trạng thái cũ. ADR-0016 C4 chỉ định nghĩa hai ca `Corrupt` ở trên.
//!
//! # Zombie write
//! Process chết giữa lúc ghi (crash process, đĩa nguyên): write đang bay vẫn đáp xuống, có thể SAU khi process mới đã
//! khởi động, ghi đè slot cùng `incarnation` mà process mới vừa ghi và trả lời. Khởi động lại do đó chờ
//! [`ZOMBIE_QUIESCE`] (lớn hơn mọi độ trễ sim của một write mồ côi) trước khi đọc đĩa, rồi đọc, `sync`, đọc lại tới khi hai
//! lần đọc bằng nhau (cái đọc được có thể chưa bền vững: sau crash process pending vẫn đọc thấy). Lần khởi động đầu
//! (chưa có file) không chờ.
use std::cell::RefCell;
use std::rc::Rc;

use vanta_io::crc32c::crc32c;
use vanta_rt::sync::{mpsc, oneshot};
use vanta_rt::{Addr, Duration, File, IoBuf, IoError, Port, crash_self, disk, net, sleep, spawn};

use crate::msg::{CoordReq, CoordResp};
use crate::rpc::{RpcClient, serve};
use crate::{BugFlags, RPC_TIMEOUT};

/// Thế hệ (ADR-0017): `u64`, gen 0 chưa dùng. `value_gen = 0` nghĩa là register chưa có giá trị.
pub type Gen = u64;

const FILE: &str = "coord";
const SECTOR: usize = 512;
/// Kích thước một slot (bốn sector).
pub const SLOT: usize = 2048;
const HDR: usize = 40;
/// Trần kích thước `value` (`CoreState` mờ với coordinator). Decode của `Write` từ chối lớn hơn.
pub const MAX_VALUE: usize = SLOT - HDR;
const MAGIC: u32 = 0xC00D_0001;
/// Chờ trước khi đọc đĩa lúc khởi động lại: write mồ côi của incarnation cũ trễ tối đa `zombie_delay_max` (30 ms ở
/// swarm) cộng trễ đuôi của đĩa (200 µs x 128 ≈ 26 ms); 60 ms phủ cả hai.
const ZOMBIE_QUIESCE: Duration = Duration::from_millis(60);
/// Số coordinator tĩnh (1 mỗi AZ) và đa số.
pub const N: usize = 3;
pub const MAJORITY: usize = N / 2 + 1;

// ---------------------------------------------------------------- layout (thuần)

/// Trạng thái bền của một coordinator.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct State {
    pub inc: u64,
    pub promised: Gen,
    pub value_gen: Gen,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Slot {
    /// Toàn số 0: chưa từng ghi.
    Empty,
    /// Có byte khác 0 nhưng sai magic/crc/độ dài. `raw_inc` là 8 byte đọc thô ở offset 8 (không tin được, chỉ để xét
    /// "liền kề").
    Bad {
        raw_inc: u64,
    },
    Valid(State),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Boot {
    /// Chưa từng có gì: cần định dạng.
    Fresh,
    Ready(State),
    /// Từ chối mọi thao tác (ADR-0016 C4).
    Corrupt,
}

/// Slot của `incarnation` `inc`. `single`: D3, ghi tại chỗ vào slot 0.
fn slot_of(inc: u64, single: bool) -> usize {
    if single { 0 } else { usize::from(inc & 1 == 1) }
}

/// Byte cần ghi cho `s` (tròn sector). `s.value` không quá `MAX_VALUE`.
pub fn encode_slot(s: &State) -> Vec<u8> {
    assert!(s.value.len() <= MAX_VALUE, "value vượt MAX_VALUE");
    let n = (HDR + s.value.len()).div_ceil(SECTOR) * SECTOR;
    let mut b = vec![0u8; n];
    b[0..4].copy_from_slice(&MAGIC.to_le_bytes());
    let len = u32::try_from(s.value.len()).expect("value nhỏ");
    b[4..8].copy_from_slice(&len.to_le_bytes());
    b[8..16].copy_from_slice(&s.inc.to_le_bytes());
    b[16..24].copy_from_slice(&s.promised.to_le_bytes());
    b[24..32].copy_from_slice(&s.value_gen.to_le_bytes());
    b[HDR..HDR + s.value.len()].copy_from_slice(&s.value);
    let crc = slot_crc(&b[..32], &s.value);
    b[32..36].copy_from_slice(&crc.to_le_bytes());
    b
}

fn slot_crc(hdr32: &[u8], value: &[u8]) -> u32 {
    crc32c(&[hdr32, value].concat())
}

fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().expect("8 byte"))
}

/// Phân loại một slot (`b.len() == SLOT`).
pub fn decode_slot(b: &[u8]) -> Slot {
    assert_eq!(b.len(), SLOT);
    if b.iter().all(|x| *x == 0) {
        return Slot::Empty;
    }
    let bad = Slot::Bad {
        raw_inc: u64_at(b, 8),
    };
    if u32::from_le_bytes(b[0..4].try_into().expect("4 byte")) != MAGIC {
        return bad;
    }
    let len = u32::from_le_bytes(b[4..8].try_into().expect("4 byte")) as usize;
    if len > MAX_VALUE {
        return bad;
    }
    let value = &b[HDR..HDR + len];
    if u32::from_le_bytes(b[32..36].try_into().expect("4 byte")) != slot_crc(&b[..32], value) {
        return bad;
    }
    Slot::Valid(State {
        inc: u64_at(b, 8),
        promised: u64_at(b, 16),
        value_gen: u64_at(b, 24),
        value: value.to_vec(),
    })
}

/// Trạng thái khi khởi động từ ảnh `2 * SLOT` byte của file (phần thiếu coi là 0). `single`: D3, chỉ có slot 0.
pub fn classify(image: &[u8], single: bool) -> Boot {
    assert_eq!(image.len(), 2 * SLOT);
    let s0 = decode_slot(&image[..SLOT]);
    if single {
        return match s0 {
            Slot::Empty => Boot::Fresh,
            Slot::Valid(s) => Boot::Ready(s),
            Slot::Bad { .. } => Boot::Corrupt,
        };
    }
    let s1 = decode_slot(&image[SLOT..]);
    match (s0, s1) {
        (Slot::Empty, Slot::Empty) => Boot::Fresh,
        (Slot::Valid(a), Slot::Valid(b)) => Boot::Ready(if a.inc > b.inc { a } else { b }),
        (Slot::Valid(x), other) | (other, Slot::Valid(x)) => {
            let raw = match other {
                Slot::Bad { raw_inc } => raw_inc,
                _ => 0,
            };
            // Slot kia liền kề (lần ghi bị xé hoặc cũ hơn), hoặc vừa định dạng (`inc 0`, slot kia chưa ghi).
            if raw.abs_diff(x.inc) == 1 || (x.inc == 0 && raw == 0) {
                Boot::Ready(x)
            } else {
                Boot::Corrupt
            }
        }
        // Định dạng bị hỏng khi chưa trả lời gì: không mất lời hứa nào.
        (Slot::Bad { raw_inc: 0 }, Slot::Empty) => Boot::Fresh,
        _ => Boot::Corrupt,
    }
}

// ---------------------------------------------------------------- quan sát (cho harness)

/// Sự kiện của server, đẩy vào một `Vec` dùng chung của harness theo đúng thứ tự thực thi (sim đơn luồng). Là sổ cái
/// chân lý của oracle: `Ack` được đẩy SAU `sync` và TRƯỚC khi gửi reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// Kết quả khởi động (kể cả khi bug D2 rồi reset).
    Boot {
        coord: u8,
        boot: BootKind,
    },
    /// Sắp ghi slot (chưa sync). Một `Writing` không có `Ack` sau nó = write đang bay (có thể bị xé khi mất điện).
    Writing {
        coord: u8,
    },
    Ack {
        coord: u8,
        op: Ack,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BootKind {
    Fresh,
    Ready,
    Corrupt,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ack {
    Read { g: Gen },
    Write { g: Gen, value: Vec<u8> },
    Peek,
}

pub type Events = Rc<RefCell<Vec<Event>>>;

// ---------------------------------------------------------------- server

struct Core {
    id: u8,
    file: File,
    st: RefCell<State>,
    /// `Corrupt` khi khởi động: từ chối mọi thứ.
    corrupt: bool,
    bugs: BugFlags,
    ev: Events,
}

async fn read_image(f: &File) -> Result<Vec<u8>, IoError> {
    let (r, buf) = f.read_at(IoBuf::zeroed(2 * SLOT), 0).await;
    r?;
    Ok(buf.to_vec())
}

/// `sync`; lỗi (không phải `Dead`) là lỗi chết: crash process (`docs/disk-contract.md`).
async fn sync_or_die(f: &File) -> Result<(), IoError> {
    f.sync().await
}

/// Đọc, `sync`, đọc lại tới khi hai lần giống nhau: thứ đã đọc nay bền vững (xem đầu file, mục Zombie write).
async fn durable_image(f: &File) -> Result<Vec<u8>, IoError> {
    loop {
        let a = read_image(f).await?;
        sync_or_die(f).await?;
        let b = read_image(f).await?;
        if a == b {
            return Ok(b);
        }
    }
}

async fn write_state(file: &File, s: &State, single: bool) -> Result<(), IoError> {
    let off = (slot_of(s.inc, single) * SLOT) as u64;
    let (r, _) = file.write_at(IoBuf::from_slice(&encode_slot(s)), off).await;
    r?;
    sync_or_die(file).await
}

async fn boot(id: u8, bugs: BugFlags, ev: Events) -> Result<Core, IoError> {
    let existed = disk::list()?.iter().any(|n| n == FILE);
    if existed {
        sleep(ZOMBIE_QUIESCE).await;
    }
    let file = disk::open(FILE, true)?;
    if !existed {
        disk::sync_dir()?;
    }
    let image = durable_image(&file).await?;
    let (kind, state) = match classify(&image, bugs.d3) {
        Boot::Ready(s) => (BootKind::Ready, Some(s)),
        Boot::Fresh => (BootKind::Fresh, None),
        Boot::Corrupt => (BootKind::Corrupt, None),
    };
    ev.borrow_mut().push(Event::Boot {
        coord: id,
        boot: kind,
    });
    let mut corrupt = false;
    let state = match (kind, state) {
        (BootKind::Ready, Some(s)) => s,
        // D2 (đột biến): coordinator hỏng reset về rỗng, xoá cả hai slot rồi phục vụ như mới.
        (BootKind::Corrupt, _) if bugs.d2 => {
            let (r, _) = file.write_at(IoBuf::zeroed(2 * SLOT), 0).await;
            r?;
            sync_or_die(&file).await?;
            format(&file, bugs.d3).await?
        }
        (BootKind::Corrupt, _) => {
            corrupt = true;
            State::default()
        }
        _ => format(&file, bugs.d3).await?,
    };
    Ok(Core {
        id,
        file,
        st: RefCell::new(state),
        corrupt,
        bugs,
        ev,
    })
}

/// Định dạng: slot 0 `incarnation = 0`, trạng thái rỗng, `sync` trước khi nhận kết nối.
async fn format(file: &File, single: bool) -> Result<State, IoError> {
    let s = State::default();
    write_state(file, &s, single).await?;
    Ok(s)
}

impl Core {
    fn push(&self, e: Event) {
        self.ev.borrow_mut().push(e);
    }

    /// Ghi `next` xuống slot của nó, `sync`, rồi mới đưa vào bộ nhớ và đẩy `Ack`.
    async fn commit(&self, next: State, op: Ack) -> Result<(), IoError> {
        self.push(Event::Writing { coord: self.id });
        write_state(&self.file, &next, self.bugs.d3).await?;
        *self.st.borrow_mut() = next;
        self.push(Event::Ack { coord: self.id, op });
        Ok(())
    }

    async fn handle(&self, q: CoordReq) -> CoordResp {
        if self.corrupt {
            return CoordResp::Corrupt;
        }
        let cur = self.st.borrow().clone();
        let value_of = |s: &State| CoordResp::Value {
            value_gen: s.value_gen,
            value: s.value.clone(),
        };
        let (next, op, resp) = match q {
            CoordReq::Peek => {
                self.push(Event::Ack {
                    coord: self.id,
                    op: Ack::Peek,
                });
                return value_of(&cur);
            }
            CoordReq::Read { g } => {
                if g <= cur.promised {
                    return CoordResp::Rejected {
                        promised_gen: cur.promised,
                    };
                }
                let next = State {
                    inc: cur.inc + 1,
                    promised: g,
                    ..cur.clone()
                };
                (next, Ack::Read { g }, value_of(&cur))
            }
            CoordReq::Write { g, value } => {
                // D1 (đột biến): so với `value_gen` thay vì `promised_gen` và không nâng `promised_gen`; write của master
                // zombie `g` nhỏ hơn `promised_gen` vẫn được nhận.
                let floor = if self.bugs.d1 {
                    cur.value_gen
                } else {
                    cur.promised
                };
                if g < floor {
                    return CoordResp::Rejected {
                        promised_gen: cur.promised,
                    };
                }
                let next = State {
                    inc: cur.inc + 1,
                    promised: if self.bugs.d1 { cur.promised } else { g },
                    value_gen: g,
                    value: value.clone(),
                };
                (next, Ack::Write { g, value }, CoordResp::Ok)
            }
        };
        match self.commit(next, op).await {
            Ok(()) => resp,
            Err(e) => die(e).await,
        }
    }
}

/// Lỗi I/O không phục hồi được (hoặc process đang chết): không bao giờ trả lời. `sync` lỗi buộc crash process.
async fn die(e: IoError) -> CoordResp {
    if e != IoError::Dead {
        let _ = crash_self(e).await;
    }
    std::future::pending().await
}

async fn worker(core: Rc<Core>, mut rx: mpsc::Receiver<(CoordReq, oneshot::Sender<CoordResp>)>) {
    while let Some((q, reply)) = rx.recv().await {
        let r = core.handle(q).await;
        let _ = reply.send(r);
    }
}

/// Khởi động coordinator `id` rồi phục vụ trên `port` cho tới khi process chết. Chỉ `listen` SAU khi trạng thái đã bền
/// và đã phân loại: trước đó client thấy `Refused` và thử lại. Mọi thao tác đi qua một task duy nhất nên ghi tuần tự.
pub async fn run(port: Port, id: u8, bugs: BugFlags, ev: Events) {
    let core = match boot(id, bugs, ev).await {
        Ok(c) => c,
        Err(e) => {
            // `sync`/đọc lỗi lúc khởi động cũng là lỗi chết: process còn sống mà không phục vụ thì không ai khởi động lại.
            die(e).await;
            return;
        }
    };
    let Ok(listener) = net::listen(port) else {
        return;
    };
    let (tx, rx) = mpsc::channel(64);
    if spawn(worker(Rc::new(core), rx)).is_err() {
        return;
    }
    serve(listener, move |q: CoordReq| {
        let tx = tx.clone();
        async move {
            let (rtx, rrx) = oneshot::channel();
            if tx.send((q, rtx)).await.is_err() {
                return std::future::pending().await;
            }
            match rrx.await {
                Ok(r) => r,
                Err(_) => std::future::pending().await,
            }
        }
    })
    .await;
}

// ---------------------------------------------------------------- client

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// Không đủ đa số nhận và có coordinator đã hứa `promised_gen` (lớn nhất thấy được) `>= g`: thử lại với `g` lớn hơn.
    /// Lùi (backoff) là việc của bên gọi (ADR-0017 R5), thư viện này không ngủ.
    Rejected { promised_gen: Gen },
    /// Không đủ đa số trả lời (timeout, mất kết nối, `Corrupt`) và không ai từ chối.
    Unavailable,
}

/// Kết quả `read`/`peek`: giá trị có `value_gen` lớn nhất trong số đa số trả lời. `(0, rỗng)` = chưa có giá trị.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reading {
    pub value_gen: Gen,
    pub value: Vec<u8>,
}

/// Client tới 3 coordinator. Phải dựng trong process của bên gọi (mỗi `RpcClient` spawn task quản lý kết nối).
pub struct Client {
    rpc: Vec<Rc<RpcClient<CoordReq, CoordResp>>>,
}

impl Client {
    pub fn new(addrs: [Addr; N]) -> Self {
        Client {
            rpc: addrs
                .into_iter()
                .map(|a| Rc::new(RpcClient::new(a)))
                .collect(),
        }
    }

    /// Gửi `req` tới cả ba song song; trả khi đủ đa số thành công, hoặc khi chắc chắn không thể đủ.
    async fn quorum(&self, req: CoordReq) -> Result<Vec<CoordResp>, Error> {
        let (tx, mut rx) = mpsc::channel(N);
        for rpc in &self.rpc {
            let (rpc, req, tx) = (Rc::clone(rpc), req.clone(), tx.clone());
            let _ = spawn(async move {
                let r = rpc.call(&req, RPC_TIMEOUT).await;
                let _ = tx.send(r).await;
            });
        }
        drop(tx);
        let (mut ok, mut failed, mut promised) = (Vec::new(), 0usize, None::<Gen>);
        while let Some(r) = rx.recv().await {
            match r {
                Ok(v @ (CoordResp::Value { .. } | CoordResp::Ok)) => ok.push(v),
                Ok(CoordResp::Rejected { promised_gen }) => {
                    promised = promised.max(Some(promised_gen));
                    failed += 1;
                }
                Ok(CoordResp::Corrupt) | Err(_) => failed += 1,
            }
            if ok.len() >= MAJORITY {
                return Ok(ok);
            }
            if failed > N - MAJORITY {
                break;
            }
        }
        Err(
            promised.map_or(Error::Unavailable, |promised_gen| Error::Rejected {
                promised_gen,
            }),
        )
    }

    fn best(replies: Vec<CoordResp>) -> Reading {
        replies
            .into_iter()
            .filter_map(|r| match r {
                CoordResp::Value { value_gen, value } => Some(Reading { value_gen, value }),
                _ => None,
            })
            .max_by_key(|r| r.value_gen)
            .unwrap_or(Reading {
                value_gen: 0,
                value: Vec::new(),
            })
    }

    /// Phase 1: `promised_gen = g` ở đa số, trả giá trị có `value_gen` lớn nhất.
    pub async fn read(&self, g: Gen) -> Result<Reading, Error> {
        self.quorum(CoordReq::Read { g }).await.map(Self::best)
    }

    /// Phase 2: ghi `(g, value)` ở đa số. `value` không quá `MAX_VALUE`.
    pub async fn write(&self, g: Gen, value: &[u8]) -> Result<(), Error> {
        assert!(value.len() <= MAX_VALUE, "value vượt MAX_VALUE");
        self.quorum(CoordReq::Write {
            g,
            value: value.to_vec(),
        })
        .await
        .map(|_| ())
    }

    /// Đọc không nâng gì; có thể cũ hoặc chưa chốt (chỉ để tìm địa chỉ).
    pub async fn peek(&self) -> Result<Reading, Error> {
        self.quorum(CoordReq::Peek).await.map(Self::best)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn st(inc: u64, p: Gen, vg: Gen, v: &[u8]) -> State {
        State {
            inc,
            promised: p,
            value_gen: vg,
            value: v.to_vec(),
        }
    }

    /// Ảnh sau khi `states` lần lượt được ghi (và sync) từ ảnh rỗng.
    fn image_after(states: &[State]) -> Vec<u8> {
        let mut img = vec![0u8; 2 * SLOT];
        for s in states {
            put(&mut img, s);
        }
        img
    }

    fn put(img: &mut [u8], s: &State) {
        let off = slot_of(s.inc, false) * SLOT;
        let b = encode_slot(s);
        img[off..off + b.len()].copy_from_slice(&b);
    }

    /// Chuỗi ghi: 0 (định dạng), rồi các trạng thái có value dài ngắn khác nhau (nhiều sector để xé được).
    fn chain() -> Vec<State> {
        let v = |n: usize, k: u8| vec![k; n];
        vec![
            st(0, 0, 0, b""),
            st(1, 1, 0, b""),
            st(2, 1, 1, &v(900, 1)),
            st(3, 2, 1, &v(900, 1)),
            st(4, 2, 2, &v(1500, 2)),
            st(5, 3, 2, &v(1500, 2)),
            st(6, 3, 3, &v(30, 3)),
        ]
    }

    #[test]
    fn slot_roundtrip_and_sizes() {
        for s in chain() {
            let b = encode_slot(&s);
            assert_eq!(b.len() % SECTOR, 0);
            let mut slot = vec![0u8; SLOT];
            slot[..b.len()].copy_from_slice(&b);
            assert_eq!(decode_slot(&slot), Slot::Valid(s));
        }
        assert_eq!(decode_slot(&[0u8; SLOT]), Slot::Empty);
        let max = st(9, 9, 9, &vec![7; MAX_VALUE]);
        assert_eq!(encode_slot(&max).len(), SLOT);
    }

    #[test]
    fn fresh_formatted_and_first_writes() {
        let z = vec![0u8; 2 * SLOT];
        assert_eq!(classify(&z, false), Boot::Fresh);
        let c = chain();
        assert_eq!(
            classify(&image_after(&c[..1]), false),
            Boot::Ready(c[0].clone())
        );
        assert_eq!(
            classify(&image_after(&c[..2]), false),
            Boot::Ready(c[1].clone())
        );
        assert_eq!(
            classify(&image_after(&c[..3]), false),
            Boot::Ready(c[2].clone())
        );
    }

    /// Mọi cách xé một lần ghi (mỗi sector của lần ghi mới sống hoặc mất độc lập) ở mọi vị trí trong chuỗi: luôn ra
    /// đúng trạng thái đã trả lời cuối cùng hoặc trạng thái đang ghi, không bao giờ `Corrupt`, không trạng thái khác.
    #[test]
    fn any_torn_write_gives_last_acked_or_the_inflight_state() {
        let c = chain();
        for k in 0..c.len() - 1 {
            let old = image_after(&c[..=k]);
            let next = &c[k + 1];
            let bytes = encode_slot(next);
            let sectors = bytes.len() / SECTOR;
            let off = slot_of(next.inc, false) * SLOT;
            for mask in 0u32..(1 << sectors) {
                let mut img = old.clone();
                for s in 0..sectors {
                    if mask >> s & 1 == 1 {
                        img[off + s * SECTOR..off + (s + 1) * SECTOR]
                            .copy_from_slice(&bytes[s * SECTOR..(s + 1) * SECTOR]);
                    }
                }
                match classify(&img, false) {
                    Boot::Ready(s) => assert!(
                        s == c[k] || s == *next,
                        "k={k} mask={mask:b}: ra trạng thái lạ inc {}",
                        s.inc
                    ),
                    other => panic!("k={k} mask={mask:b}: một lần xé cho {other:?}"),
                }
            }
        }
    }

    /// Hỏng slot KHÔNG phải slot mới nhất (cũ hơn, hoặc lần ghi đang bay): vẫn ra đúng trạng thái đã trả lời.
    #[test]
    fn damage_to_the_older_slot_keeps_the_acked_state() {
        let c = chain();
        for k in 1..c.len() {
            let cur = &c[k];
            let mut img = image_after(&c[..=k]);
            let other = slot_of(cur.inc + 1, false) * SLOT;
            for pat in [0x00u8, 0xFF, 0xA5] {
                let mut bad = img.clone();
                bad[other..other + SLOT].fill(pat);
                // Giữ `incarnation` thô liền kề như một slot bị rot ở chỗ khác (kịch bản one-fault).
                bad[other + 8..other + 16].copy_from_slice(&(cur.inc - 1).to_le_bytes());
                assert_eq!(
                    classify(&bad, false),
                    Boot::Ready(cur.clone()),
                    "k={k} pat={pat:#x}"
                );
            }
            // Slot kia lật một bit ở byte bất kỳ của phần đã ghi (rot của slot cũ).
            let old_len = encode_slot(&c[k - 1]).len();
            for byte in (0..old_len).step_by(37) {
                img[other + byte] ^= 0x10;
                if let Boot::Corrupt = classify(&img, false) {
                    // Chỉ được `Corrupt` khi incarnation thô của slot kia bị lật tới chỗ không liền kề.
                    assert!((8..16).contains(&byte), "k={k} byte={byte}");
                }
                img[other + byte] ^= 0x10;
            }
        }
    }

    /// Giới hạn đã biết của C4 (ghi lại, không phải mong muốn): bit rot ở slot MỚI NHẤT đã ack, slot kia là lần ghi liền
    /// trước, giống hệt một lần ghi bị xé chưa ack, nên coordinator lùi về trạng thái cũ thay vì `Corrupt`. Test này
    /// đổi chiều khi layout phân biệt được hai ca (ví dụ slot cũ mang thêm crc của slot mới).
    #[test]
    fn known_hole_rot_of_the_newest_acked_slot_reverts_silently() {
        let c = chain();
        let mut img = image_after(&c[..5]);
        let newest = slot_of(c[4].inc, false) * SLOT;
        img[newest + 100] ^= 0x01;
        assert_eq!(classify(&img, false), Boot::Ready(c[3].clone()));
    }

    /// Hai slot cùng hỏng ⇒ `Corrupt` (không reset về rỗng); riêng ca chưa từng ghi gì thì `Fresh`.
    #[test]
    fn both_slots_damaged_is_corrupt_never_empty() {
        let c = chain();
        let mut img = image_after(&c);
        for pat in [0x00u8, 0xFF, 0x5A] {
            img.fill(pat);
            let want = if pat == 0 { Boot::Fresh } else { Boot::Corrupt };
            assert_eq!(classify(&img, false), want, "pat={pat:#x}");
        }
        // Một slot hợp lệ cũ, slot kia rác với incarnation không liền kề: Corrupt (C4).
        let mut img = image_after(&c[..5]);
        let other = slot_of(c[4].inc + 1, false) * SLOT;
        img[other..other + SLOT].fill(0xEE);
        img[other + 8..other + 16].copy_from_slice(&1000u64.to_le_bytes());
        assert_eq!(classify(&img, false), Boot::Corrupt);
        // Slot hợp lệ inc >= 2 mà slot kia trống (mất hẳn): Corrupt, không nhận như lần ghi đầu.
        let mut img = image_after(&c[..5]);
        img[other..other + SLOT].fill(0);
        assert_eq!(classify(&img, false), Boot::Corrupt);
    }

    /// Định dạng bị xé hoặc mất: chưa ai được trả lời nên về `Fresh`; lần ghi đầu bị xé thì còn slot 0.
    #[test]
    fn unformatted_or_torn_first_write() {
        let c = chain();
        let formatted = image_after(&c[..1]);
        let mut img = formatted.clone();
        // Lần ghi đầu (inc 1, một sector vì value rỗng) mất hẳn hoặc đáp xuống.
        assert_eq!(classify(&img, false), Boot::Ready(c[0].clone()));
        put(&mut img, &c[1]);
        assert_eq!(classify(&img, false), Boot::Ready(c[1].clone()));
        // Slot 0 rot sau định dạng, slot 1 trống: chưa trả lời gì nên về Fresh.
        let mut img = formatted;
        img[16] ^= 0xFF; // phá crc, giữ raw_inc = 0
        assert_eq!(classify(&img, false), Boot::Fresh);
    }

    #[test]
    fn single_slot_layout_of_d3_turns_a_tear_into_corrupt() {
        let c = chain();
        let single = |states: &[State]| {
            let mut img = vec![0u8; 2 * SLOT];
            for s in states {
                let b = encode_slot(s);
                img[..b.len()].copy_from_slice(&b);
            }
            img
        };
        let old = single(&c[..4]);
        let bytes = encode_slot(&c[4]);
        let mut torn = old.clone();
        torn[..SECTOR].copy_from_slice(&bytes[..SECTOR]);
        assert_eq!(classify(&torn, true), Boot::Corrupt);
        assert_eq!(classify(&old, true), Boot::Ready(c[3].clone()));
    }
}
