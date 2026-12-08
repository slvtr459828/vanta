//! `coord-register` (M2a phase 04, gate A2): quorum register của ba coordinator (`vanta_kv::coord`, ADR-0016) chạy riêng,
//! trước khi recovery dựa vào nó. Bản đúng cộng ba đột biến của catalog: D1 (`write` so với `value_gen`, không nâng
//! `promised_gen`), D2 (coordinator hỏng reset về rỗng), D3 (một slot ghi tại chỗ).
//!
//! # Topology
//! Ba machine coordinator (mỗi AZ một machine, một process, một file `coord`) và một machine client (AZ 0) chạy 2..4 ứng
//! viên cùng một peeker, mỗi người một process. Ứng viên lặp `read(g) -> write(g, v)`; `g = round * 8 + idx` nên gen của
//! hai ứng viên không bao giờ trùng, và sau `Rejected` nhảy `round` qua `promised_gen` (KHÔNG lùi: R5 là việc của phase
//! 06a). Giá trị `v` mang `(g, idx, value_gen đã đọc, digest của value đã đọc)` cộng phần đệm xác định theo `g` (dài tới
//! `MAX_VALUE`, nhiều sector nên xé được). Mọi fault của swarm đều bật. Hai ràng buộc: bit flip của sim tắt sau `Corrupt`
//! đầu tiên của seed; và một seed trong bốn (khi fault bật) có `inject`: bit rot CẢ HAI slot của một coordinator, vì
//! fault của sim chỉ lật một bit mỗi file mỗi lần crash máy nên hầu như không bao giờ hỏng cả hai slot (đo: 0 `Corrupt`
//! trong 3000 seed), mà `Corrupt` (C4) và D2 chỉ có nghĩa khi hai slot hỏng. Tối đa một coordinator bị `inject` mỗi seed.
//!
//! # Oracle (thuần, không WGL, không đọc đĩa)
//! Chân lý là sổ sự kiện do chính coordinator đẩy (`coord::Event`): `Ack` được đẩy SAU `sync` và TRƯỚC reply, `Boot` ghi
//! kết quả khởi động. `chosen(g, v)` = đa số (>= 2 coordinator KHÁC NHAU) đã `Ack` `Write(g, v)`.
//! - (a) mỗi `g` có nhiều nhất một giá trị chosen;
//! - (b1) mọi `read(g')` thành công trả `value_gen >= max g chosen, g < g'` (bất biến không phụ thuộc thời gian: một
//!   `write(g)` được đa số nhận sau khi đa số đã nhận `read(g')` là không thể, vì giao của hai đa số từ chối nó); nếu
//!   `value_gen` đúng bằng một `g` chosen thì value phải là value chosen đó;
//! - (b2) value của mọi `g` chosen dựng từ một cặp `(value_gen, digest)` mà một ứng viên đã thực sự gửi `write` (hoặc
//!   gốc rỗng); mọi value đọc ra (cả `peek`) là value hợp lệ đúng như `make_value` sinh ra: bắt value hỏng lọt crc;
//! - (c) không `Ack` nào của coordinator mà lần `Boot` gần nhất của nó là `Corrupt` (D2);
//! - (d) liveness: một ứng viên chạy một mình sau heal xong `read`+`write` trong ngân sách `T`, MIỄN LÀ có <= 1
//!   coordinator `Corrupt` (phase 04: ngoài giả định đó register kẹt là kẹt hợp lệ).
//! - Oracle D3: coordinator vào `Corrupt` mà file của nó chưa từng bị bit flip (sim hoặc `inject`) là vi phạm. Một fault đĩa chỉ hỏng một
//!   slot, và xé chỉ chạm lần ghi đang bay (slot kia vẫn đúng), nên chỉ có bit rot mới đưa bản đúng tới `Corrupt`; D3
//!   (một slot) thì một lần xé là đủ.
//!
//! # Giới hạn của thiết kế được đo ở đây (xem báo cáo phase 04)
//! Slot mới nhất bị bit rot SAU khi trả lời trong khi slot kia là lần ghi liền trước, không phân biệt được với lần ghi bị
//! xé chưa trả lời: coordinator lùi về trạng thái cũ (ADR-0016 C4 chỉ có hai ca `Corrupt`). Với một coordinator như vậy
//! và một coordinator chậm, `read` kế tiếp có thể bỏ lỡ giá trị đã chosen. Giống DurableLog (`flip_from`), (a) và (b1)
//! được miễn trong seed có file coordinator bị bit flip; (b2), (c), (d) và oracle D3 vẫn kiểm.
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use vanta_kv::BugFlags;
use vanta_kv::coord::{self, Ack, BootKind, Client, Error, Event, MAJORITY, MAX_VALUE, N};
use vanta_rt::sim::{
    self, AzId, FaultConfig, FaultEvent, Targets, create_az, create_machine, spawn_process_on,
};
use vanta_rt::sync::oneshot;
use vanta_rt::{
    Duration, Fx64, IoBuf, MachineId, Port, ProcessId, Stream, disk, kill, process_alive, restart,
    sleep, spawn, spawn_in, with_rng,
};
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, Workload};

const PORT: Port = 7300;
/// Bước gen: `g = round * K + idx`, `idx < K`. Ứng viên 0..=3, ứng viên một mình của heal là `SOLO`.
const K: u64 = 8;
const SOLO: u64 = 7;
const FILE: &str = "coord";
const VAL_HDR: usize = 25;

pub const OK: u8 = 0;
pub const D1: u8 = 1;
pub const D2: u8 = 2;
pub const D3: u8 = 3;

pub struct CoordRegister<const B: u8>;

const fn name_of(b: u8) -> &'static str {
    match b {
        OK => "coord-register",
        D1 => "coord-register-d1",
        D2 => "coord-register-d2",
        D3 => "coord-register-d3",
        _ => panic!("bug lạ"),
    }
}

fn bugs_of(b: u8) -> BugFlags {
    BugFlags {
        d1: b == D1,
        d2: b == D2,
        d3: b == D3,
        ..BugFlags::default()
    }
}

fn below(n: u64) -> u64 {
    with_rng(Stream::App, |r| r.below(n))
}

// ---------------------------------------------------------------- value chuẩn

fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn digest(b: &[u8]) -> u64 {
    let mut h = Fx64::default();
    h.write_bytes(b);
    h.finish()
}

/// Value chuẩn của `g`: `[g u64][idx u8][prior_vg u64][prior_dig u64]` rồi đệm theo `g`, dài `VAL_HDR..VAL_HDR + 1900`
/// (tối đa 1925 < `MAX_VALUE`: một slot hai tới bốn sector).
fn make_value(g: u64, idx: u8, pvg: u64, pdig: u64) -> Vec<u8> {
    let len = VAL_HDR + (mix(g) % 1900) as usize;
    let mut v = Vec::with_capacity(len + 8);
    v.extend_from_slice(&g.to_le_bytes());
    v.push(idx);
    v.extend_from_slice(&pvg.to_le_bytes());
    v.extend_from_slice(&pdig.to_le_bytes());
    let mut k = 0u64;
    while v.len() < len {
        v.extend_from_slice(&mix(g ^ (k << 32) ^ 0xC0DE_F00D).to_le_bytes());
        k += 1;
    }
    v.truncate(len);
    debug_assert!(v.len() <= MAX_VALUE);
    v
}

/// `(g, idx, prior_vg, prior_dig)` nếu `v` đúng là `make_value` của chính nó.
fn parse_value(v: &[u8]) -> Option<(u64, u8, u64, u64)> {
    if v.len() < VAL_HDR {
        return None;
    }
    let u = |o: usize| u64::from_le_bytes(v[o..o + 8].try_into().expect("8 byte"));
    let (g, idx, pvg, pdig) = (u(0), v[8], u(9), u(17));
    (make_value(g, idx, pvg, pdig) == v).then_some((g, idx, pvg, pdig))
}

/// Value đọc ra hợp lệ: gốc rỗng khi `vg = 0`, ngược lại đúng là value chuẩn của chính `vg`.
fn value_ok(vg: u64, v: &[u8]) -> bool {
    if vg == 0 {
        return v.is_empty();
    }
    parse_value(v).is_some_and(|(g, ..)| g == vg)
}

// ---------------------------------------------------------------- history

#[derive(Clone, Debug, PartialEq, Eq)]
enum CEv {
    ReadOk { g: u64, vg: u64, dig: u64, ok: bool },
    WriteStart { g: u64, dig: u64 },
    WriteOk { g: u64 },
    Peek { vg: u64, dig: u64, ok: bool },
    Rejected,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Heal {
    /// Ứng viên một mình xong `read` + `write`.
    Done,
    /// Có >= 2 coordinator `Corrupt`: ngoài giả định liveness, không kiểm.
    Skipped,
    Timeout,
}

pub struct History {
    coord: Vec<Event>,
    cand: Vec<CEv>,
    /// Mỗi lần `Boot { Corrupt }` thấy được: `(coord, file của nó đã từng bị bit flip)`, đo ngay lúc thấy.
    corrupt_obs: Vec<(u8, bool)>,
    /// File coordinator nào đã từng bị bit flip (đo suốt seed).
    flipped: [bool; N],
    /// Coordinator nào bị harness ghi đè hỏng cả hai slot (xem `inject`).
    injected: [bool; N],
    heal: Heal,
}

fn feed_ack(a: &Ack, h: &mut HistHasher) {
    match a {
        Ack::Read { g } => {
            h.write_u64(1);
            h.write_u64(*g);
        }
        Ack::Write { g, value } => {
            h.write_u64(2);
            h.write_u64(*g);
            h.write_u64(digest(value));
        }
        Ack::Peek => h.write_u64(3),
    }
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        h.write_u64(self.coord.len() as u64);
        for e in &self.coord {
            match e {
                Event::Boot { coord, boot } => {
                    h.write_u64(10);
                    h.write_u64(u64::from(*coord));
                    h.write_u64(*boot as u64);
                }
                Event::Writing { coord } => {
                    h.write_u64(11);
                    h.write_u64(u64::from(*coord));
                }
                Event::Ack { coord, op } => {
                    h.write_u64(12);
                    h.write_u64(u64::from(*coord));
                    feed_ack(op, h);
                }
            }
        }
        h.write_u64(self.cand.len() as u64);
        for e in &self.cand {
            match e {
                CEv::ReadOk { g, vg, dig, ok } => {
                    h.write_u64(20);
                    h.write_u64(*g);
                    h.write_u64(*vg);
                    h.write_u64(*dig);
                    h.write_u64(u64::from(*ok));
                }
                CEv::WriteStart { g, dig } => {
                    h.write_u64(21);
                    h.write_u64(*g);
                    h.write_u64(*dig);
                }
                CEv::WriteOk { g } => {
                    h.write_u64(22);
                    h.write_u64(*g);
                }
                CEv::Peek { vg, dig, ok } => {
                    h.write_u64(23);
                    h.write_u64(*vg);
                    h.write_u64(*dig);
                    h.write_u64(u64::from(*ok));
                }
                CEv::Rejected => h.write_u64(24),
                CEv::Unavailable => h.write_u64(25),
            }
        }
        h.write_u64(self.corrupt_obs.len() as u64);
        for (c, f) in &self.corrupt_obs {
            h.write_u64(u64::from(*c));
            h.write_u64(u64::from(*f));
        }
        for f in self.flipped {
            h.write_u64(u64::from(f));
        }
        for f in self.injected {
            h.write_u64(u64::from(f));
        }
        h.write_u64(self.heal as u64);
    }
}

// ---------------------------------------------------------------- chia sẻ + điều khiển

struct Shared {
    coord: coord::Events,
    cand: RefCell<Vec<CEv>>,
    /// Gợi ý `round` cao nhất đã thấy (chỉ để ứng viên mới khởi động không đâm vào gen cũ; không phải thông tin an toàn).
    top: Cell<u64>,
    stop: Cell<bool>,
    corrupt_obs: RefCell<Vec<(u8, bool)>>,
    flipped: RefCell<[bool; N]>,
    injected: RefCell<[bool; N]>,
    /// Coordinator đang bị `inject` ghi đè: `revive` chưa được dựng lại nó.
    injecting: Cell<Option<u8>>,
    /// Hết heal: giám sát dừng (ứng viên dừng sớm hơn, ở `stop`).
    done: Cell<bool>,
    /// Đang trong `fault_phase`: chỉ khi đó mới được đổi cấu hình fault.
    in_fault: Cell<bool>,
    /// Bit flip đã bị tắt (sau `Corrupt` đầu tiên của seed).
    flips_off: Cell<bool>,
}

impl Shared {
    fn cand(&self, e: CEv) {
        self.cand.borrow_mut().push(e);
    }

    fn note_top(&self, g: u64) {
        self.top.set(self.top.get().max(g / K));
    }

    /// Số coordinator mà lần `Boot` gần nhất là `Corrupt`.
    fn corrupt_now(&self) -> usize {
        let mut last = [None; N];
        for e in self.coord.borrow().iter() {
            if let Event::Boot { coord, boot } = e {
                last[usize::from(*coord)] = Some(*boot);
            }
        }
        last.iter()
            .filter(|b| **b == Some(BootKind::Corrupt))
            .count()
    }
}

#[derive(Clone, Copy)]
enum Role {
    Coord(u8),
    Cand(u8),
    Peek,
}

#[derive(Clone)]
struct Topo {
    coords: [MachineId; N],
    procs: Vec<(ProcessId, Role)>,
}

impl Topo {
    fn addrs(&self) -> [vanta_rt::Addr; N] {
        self.coords.map(|m| (m, PORT))
    }
}

fn start_role(sh: &Rc<Shared>, t: &Topo, pid: ProcessId, role: Role, bugs: BugFlags) {
    let sh = Rc::clone(sh);
    let addrs = t.addrs();
    let _ = match role {
        Role::Coord(i) => spawn_in(pid, coord::run(PORT, i, bugs, Rc::clone(&sh.coord))),
        Role::Cand(i) => spawn_in(pid, candidate(sh, addrs, i)),
        Role::Peek => spawn_in(pid, peeker(sh, addrs)),
    };
}

/// Khởi động lại process nào đang chết và chạy lại task của nó. Machine đã bật lại (xem `on_event`); nếu chưa thì
/// `restart` lỗi và lượt giám sát sau thử lại. Không chạm process khi đã `stop` (heal đã giết ứng viên).
fn revive(sh: &Rc<Shared>, t: &Topo, bugs: BugFlags) {
    for (pid, role) in &t.procs {
        if sh.stop.get() && !matches!(role, Role::Coord(_)) {
            continue;
        }
        if matches!(role, Role::Coord(i) if sh.injecting.get() == Some(*i)) {
            continue;
        }
        if !process_alive(*pid) && restart(*pid).is_ok() {
            start_role(sh, t, *pid, *role, bugs);
        }
    }
}

// ---------------------------------------------------------------- ứng viên và peeker

/// Một vòng `read(g) -> write(g, v)` của ứng viên `idx` ở `round`; cập nhật `round` cho vòng sau. `true` = cả hai xong.
async fn attempt(sh: &Shared, cl: &Client, idx: u64, round: &mut u64) -> bool {
    let g = *round * K + idx;
    match cl.read(g).await {
        Ok(r) => {
            let dig = digest(&r.value);
            sh.cand(CEv::ReadOk {
                g,
                vg: r.value_gen,
                dig,
                ok: value_ok(r.value_gen, &r.value),
            });
            let v = make_value(g, u8::try_from(idx).expect("idx nhỏ"), r.value_gen, dig);
            sh.cand(CEv::WriteStart { g, dig: digest(&v) });
            match cl.write(g, &v).await {
                Ok(()) => {
                    sh.cand(CEv::WriteOk { g });
                    sh.note_top(g);
                    *round += 1;
                    true
                }
                Err(e) => {
                    after_err(sh, e, round);
                    false
                }
            }
        }
        Err(e) => {
            after_err(sh, e, round);
            false
        }
    }
}

/// `Rejected` nhảy qua `promised_gen` (không lùi, không ngủ); `Unavailable` thì chỉ sang vòng kế.
fn after_err(sh: &Shared, e: Error, round: &mut u64) {
    match e {
        Error::Rejected { promised_gen } => {
            sh.cand(CEv::Rejected);
            sh.note_top(promised_gen);
            *round = (*round + 1).max(promised_gen / K + 1);
        }
        Error::Unavailable => {
            sh.cand(CEv::Unavailable);
            *round += 1;
        }
    }
}

async fn candidate(sh: Rc<Shared>, addrs: [vanta_rt::Addr; N], idx: u8) {
    let cl = Client::new(addrs);
    let mut round = sh.top.get() + 1;
    while !sh.stop.get() {
        attempt(&sh, &cl, u64::from(idx), &mut round).await;
        sleep(Duration::from_micros(300 + below(800))).await;
    }
}

async fn peeker(sh: Rc<Shared>, addrs: [vanta_rt::Addr; N]) {
    let cl = Client::new(addrs);
    while !sh.stop.get() {
        match cl.peek().await {
            Ok(r) => sh.cand(CEv::Peek {
                vg: r.value_gen,
                dig: digest(&r.value),
                ok: value_ok(r.value_gen, &r.value),
            }),
            Err(_) => sh.cand(CEv::Unavailable),
        }
        sleep(Duration::from_micros(1000 + below(1500))).await;
    }
}

/// Heal: ứng viên một mình (từ ROOT), thử tới khi `read` + `write` đều xong, hoặc có >= 2 coordinator `Corrupt`.
async fn solo(sh: Rc<Shared>, addrs: [vanta_rt::Addr; N]) -> Heal {
    let cl = Client::new(addrs);
    let mut round = sh.top.get() + 2;
    loop {
        if sh.corrupt_now() >= 2 {
            return Heal::Skipped;
        }
        if attempt(&sh, &cl, SOLO, &mut round).await {
            return Heal::Done;
        }
        sleep(Duration::from_micros(500)).await;
    }
}

/// Bit rot cả hai slot của MỘT coordinator (tối đa một lần mỗi seed): fault của sim chỉ lật một bit mỗi file mỗi lần
/// crash máy nên gần như không bao giờ hỏng cả hai slot, mà `Corrupt` (C4) và đột biến D2 chỉ có nghĩa khi hai slot
/// hỏng. Giết process coordinator, cho một process tạm trên cùng machine ghi rác đè sector đầu của hai slot rồi `sync`,
/// rồi để `revive` dựng lại nó. Chỉ chạy khi fault bật.
async fn inject(sh: Rc<Shared>, t: Topo, at: Duration) {
    sleep(at).await;
    if sh.stop.get() {
        return;
    }
    let i = usize::try_from(below(N as u64)).expect("small");
    let id = u8::try_from(i).expect("3");
    sh.injecting.set(Some(id));
    let _ = kill(t.procs[i].0);
    if let Ok(p) = spawn_process_on(t.coords[i]) {
        let (tx, rx) = oneshot::channel();
        let junk: Vec<u8> = (0..512u64)
            .map(|k| (mix(k ^ 0xBAD0_BAD0) >> 8) as u8 | 0x80)
            .collect();
        let _ = spawn_in(p, async move {
            if let Ok(f) = disk::open(FILE, false) {
                for slot in 0..2u64 {
                    let _ = f
                        .write_at(IoBuf::from_slice(&junk), slot * coord::SLOT as u64)
                        .await;
                }
                let _ = f.sync().await;
            }
            let _ = tx.send(());
        });
        let _ = rx.await;
        let _ = kill(p);
    }
    sh.injected.borrow_mut()[i] = true;
    sh.injecting.set(None);
}

// ---------------------------------------------------------------- workload

impl<const B: u8> Workload for CoordRegister<B> {
    type History = History;
    const NAME: &'static str = name_of(B);
    // Cửa sổ đủ dài cho vài lần coordinator khởi động lại (mỗi lần chờ `ZOMBIE_QUIESCE` 60 ms) và nhiều vòng đua.
    const FAULT_WINDOW: Duration = Duration::from_millis(300);
    // Hiệu chỉnh từ `vsim run --workload coord-register --faults off`; phải phủ cả lần coordinator khởi động lại ngay
    // trước heal (chờ 60 ms) nên cao hơn số đo không lỗi (xem docs/bug-catalog.md).
    const HEAL_BASE: Duration = Duration::from_millis(40);

    async fn run(ctx: Ctx) -> History {
        let bugs = bugs_of(B);
        let sh = Rc::new(Shared {
            coord: Rc::default(),
            cand: RefCell::default(),
            top: Cell::new(0),
            stop: Cell::new(false),
            corrupt_obs: RefCell::default(),
            flipped: RefCell::new([false; N]),
            injected: RefCell::new([false; N]),
            injecting: Cell::new(None),
            done: Cell::new(false),
            in_fault: Cell::new(false),
            flips_off: Cell::new(false),
        });
        let azs = [
            AzId(0),
            create_az().expect("root"),
            create_az().expect("root"),
        ];
        let coords: [MachineId; N] =
            std::array::from_fn(|i| create_machine(azs[i]).expect("root alive"));
        let cm = create_machine(azs[0]).expect("root alive");
        let ncand = 2 + below(3);
        let mut procs: Vec<(ProcessId, Role)> = Vec::new();
        for (i, m) in coords.iter().enumerate() {
            let role = Role::Coord(u8::try_from(i).expect("3"));
            procs.push((spawn_process_on(*m).expect("up"), role));
        }
        for i in 0..ncand {
            let role = Role::Cand(u8::try_from(i).expect("4"));
            procs.push((spawn_process_on(cm).expect("up"), role));
        }
        procs.push((spawn_process_on(cm).expect("up"), Role::Peek));
        let topo = Topo { coords, procs };
        for (pid, role) in &topo.procs {
            start_role(&sh, &topo, *pid, *role, bugs);
        }

        // Giám sát (ROOT): khởi động lại process tự crash (`sync` lỗi => `crash_self`, không có sự kiện driver), đo bit
        // flip, và tắt bit flip sau `Corrupt` đầu tiên của seed.
        {
            let (sh, topo, faults) = (Rc::clone(&sh), topo.clone(), ctx.faults);
            let _ = spawn(async move {
                let mut seen = 0;
                while !sh.done.get() {
                    sleep(Duration::from_micros(300)).await;
                    revive(&sh, &topo, bugs);
                    for (i, m) in topo.coords.iter().enumerate() {
                        if sim::disk_flipped(*m, FILE) {
                            sh.flipped.borrow_mut()[i] = true;
                        }
                    }
                    let evs = sh.coord.borrow();
                    for e in &evs[seen..] {
                        if let Event::Boot {
                            coord,
                            boot: BootKind::Corrupt,
                        } = e
                        {
                            let m = topo.coords[usize::from(*coord)];
                            let damaged = sim::disk_flipped(m, FILE)
                                || sh.injected.borrow()[usize::from(*coord)];
                            sh.corrupt_obs.borrow_mut().push((*coord, damaged));
                            if sh.in_fault.get() && !sh.flips_off.get() {
                                sh.flips_off.set(true);
                                let _ = sim::set_faults(FaultConfig {
                                    bitflip_ppm: 0,
                                    ..faults
                                });
                            }
                        }
                    }
                    seen = evs.len();
                }
            });
        }

        if ctx.faults.enabled && below(4) == 0 {
            let (sh, topo) = (Rc::clone(&sh), topo.clone());
            let w = ctx.fault_window.as_nanos();
            let at = Duration::from_nanos(w / 10 + below(w * 6 / 10));
            let _ = spawn(inject(sh, topo, at));
        }
        let (sh2, topo2) = (Rc::clone(&sh), topo.clone());
        sh.in_fault.set(true);
        ctx.fault_phase(
            Targets {
                machines: topo.coords.iter().copied().chain([cm]).collect(),
                processes: topo.procs.iter().map(|(p, _)| *p).collect(),
            },
            move |ev| {
                if let FaultEvent::MachineCrash(m) = ev {
                    let _ = sim::restart_machine(m);
                }
                revive(&sh2, &topo2, bugs);
            },
        )
        .await;
        sh.in_fault.set(false);

        // Heal: giết mọi ứng viên và peeker (không còn client nào khác ngoài ứng viên một mình), rồi `read` + `write`.
        sh.stop.set(true);
        for (pid, role) in &topo.procs {
            if !matches!(role, Role::Coord(_)) {
                let _ = kill(*pid);
            }
        }
        let heal = ctx
            .heal_phase(Box::pin(solo(Rc::clone(&sh), topo.addrs())))
            .await
            .unwrap_or(Heal::Timeout);
        // Một lượt giám sát cuối để thấy `Boot` và bit flip mới nhất.
        sleep(Duration::from_micros(400)).await;
        sh.done.set(true);
        let flipped = *sh.flipped.borrow();
        let injected = *sh.injected.borrow();
        History {
            coord: sh.coord.borrow().clone(),
            cand: sh.cand.borrow().clone(),
            corrupt_obs: sh.corrupt_obs.borrow().clone(),
            flipped,
            injected,
            heal,
        }
    }

    fn check(h: &History) -> Verdict {
        check_history(h)
    }

    fn stats(h: &History) -> Vec<(&'static str, u64)> {
        let c = |f: &dyn Fn(&CEv) -> bool| h.cand.iter().filter(|e| f(e)).count() as u64;
        let acks = |f: &dyn Fn(&Ack) -> bool| {
            h.coord
                .iter()
                .filter(|e| matches!(e, Event::Ack { op, .. } if f(op)))
                .count() as u64
        };
        let boots = |k: BootKind| {
            h.coord
                .iter()
                .filter(|e| matches!(e, Event::Boot { boot, .. } if *boot == k))
                .count() as u64
        };
        vec![
            ("reads_ok", c(&|e| matches!(e, CEv::ReadOk { .. }))),
            ("writes_ok", c(&|e| matches!(e, CEv::WriteOk { .. }))),
            ("rejected", c(&|e| matches!(e, CEv::Rejected))),
            ("unavailable", c(&|e| matches!(e, CEv::Unavailable))),
            ("peeks", c(&|e| matches!(e, CEv::Peek { .. }))),
            ("chosen", chosen_of(&h.coord).len() as u64),
            ("write_acks", acks(&|a| matches!(a, Ack::Write { .. }))),
            ("boots_ready", boots(BootKind::Ready)),
            ("boots_corrupt", boots(BootKind::Corrupt)),
            (
                "flipped_files",
                h.flipped.iter().filter(|f| **f).count() as u64,
            ),
        ]
    }
}

// ---------------------------------------------------------------- checker (thuần)

/// `(g, value)` được đa số (>= 2 coordinator khác nhau) `Ack`.
fn chosen_of(events: &[Event]) -> BTreeMap<u64, Vec<Vec<u8>>> {
    let mut acks: BTreeMap<(u64, &[u8]), BTreeSet<u8>> = BTreeMap::new();
    for e in events {
        if let Event::Ack {
            coord,
            op: Ack::Write { g, value },
        } = e
        {
            acks.entry((*g, value)).or_default().insert(*coord);
        }
    }
    let mut out: BTreeMap<u64, Vec<Vec<u8>>> = BTreeMap::new();
    for ((g, v), who) in acks {
        if who.len() >= MAJORITY {
            out.entry(g).or_default().push(v.to_vec());
        }
    }
    out
}

fn check_history(h: &History) -> Verdict {
    let bad = Verdict::SafetyViolation;

    // (c) không Ack sau Boot Corrupt; D3: Corrupt mà chưa từng có bit flip.
    let mut last = [None; N];
    for e in &h.coord {
        match e {
            Event::Boot { coord, boot } => last[usize::from(*coord)] = Some(*boot),
            Event::Ack { coord, op } if last[usize::from(*coord)] == Some(BootKind::Corrupt) => {
                return bad(format!(
                    "coordinator {coord} acked {op:?} after booting Corrupt (c)"
                ));
            }
            _ => {}
        }
    }
    if let Some((c, _)) = h.corrupt_obs.iter().find(|(_, flipped)| !flipped) {
        return bad(format!(
            "coordinator {c} went Corrupt although its disk was never bit-flipped (one fault damages at most one slot)"
        ));
    }

    // Dữ liệu đọc ra phải là value chuẩn (bắt value hỏng lọt crc), kể cả peek.
    let sent: BTreeSet<(u64, u64)> = h
        .cand
        .iter()
        .filter_map(|e| match e {
            CEv::WriteStart { g, dig } => Some((*g, *dig)),
            _ => None,
        })
        .collect();
    let genesis = digest(&[]);
    for e in &h.cand {
        let (vg, dig, ok) = match e {
            CEv::ReadOk { vg, dig, ok, .. } | CEv::Peek { vg, dig, ok } => (*vg, *dig, *ok),
            _ => continue,
        };
        if !ok {
            return bad(format!(
                "a read returned a corrupt value at value_gen {vg} (b2)"
            ));
        }
        if vg == 0 && dig != genesis {
            return bad("a read returned a value at value_gen 0 (b2)".into());
        }
        if vg > 0 && !sent.contains(&(vg, dig)) {
            return bad(format!(
                "a read returned a value at value_gen {vg} that no candidate ever wrote (b2)"
            ));
        }
    }

    let chosen = chosen_of(&h.coord);
    // (b2) value chosen dựng từ một value mà ứng viên đã đọc ra thật.
    for (g, vs) in &chosen {
        for v in vs {
            let Some((vg, _, pvg, pdig)) = parse_value(v) else {
                return bad(format!(
                    "chosen value of gen {g} is not a canonical value (b2)"
                ));
            };
            if vg != *g
                || (pvg > 0 && !sent.contains(&(pvg, pdig)))
                || (pvg == 0 && pdig != genesis)
            {
                return bad(format!(
                    "value chosen at gen {g} is built from (value_gen {pvg}) that nobody wrote (b2)"
                ));
            }
        }
    }

    // (a), (b1): miễn khi file coordinator bị bit flip (giới hạn đã biết, xem đầu file).
    if !h.flipped.iter().any(|f| *f) {
        if let Some((g, vs)) = chosen.iter().find(|(_, vs)| vs.len() > 1) {
            return bad(format!(
                "gen {g} has {} distinct chosen values (a)",
                vs.len()
            ));
        }
        for e in &h.cand {
            let CEv::ReadOk { g, vg, dig, .. } = e else {
                continue;
            };
            let Some((cg, vs)) = chosen.range(..*g).next_back() else {
                continue;
            };
            if vg < cg {
                return bad(format!(
                    "read({g}) returned value_gen {vg} but gen {cg} was already chosen (b1)"
                ));
            }
            if let Some(vs) = chosen.get(vg)
                && !vs.iter().any(|v| digest(v) == *dig)
            {
                return bad(format!(
                    "read({g}) returned a value at gen {vg} that differs from the chosen one (b1)"
                ));
            }
            let _ = vs;
        }
    }

    match h.heal {
        Heal::Timeout => Verdict::LivenessViolation(
            "heal phase did not finish within T: a solo candidate could not read+write (d)".into(),
        ),
        Heal::Done | Heal::Skipped => Verdict::Pass,
    }
}
