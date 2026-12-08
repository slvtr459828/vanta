//! Workload `log-server` (M2a phase 02, cổng A0): log server bền (`vanta_kv::log`) chạy MỘT MÌNH, harness đóng vai proxy
//! (gửi `Append`) và master (`Lock`, `InitSegment`, `Fetch`, `Copy`, `Retire`). Chưa nối vào đường commit.
//!
//! # Topology
//! Hai log LA, LB, mỗi log một machine một process (đĩa riêng), cùng cổng. Scenario, các sender, các puller chạy trong
//! ROOT (không bị crash). Đích của `Driver`: hai machine và hai process log (crash máy với chính sách mất dữ liệu của sim:
//! xé, tập con, lật bit, `MetaLost`; crash process, `sync` lỗi, zombie write). Thêm vào đó scenario tự restart log ngẫu
//! nhiên (cả crash process lẫn crash máy), nên `--faults off` vẫn có restart (mất hết dữ liệu chưa sync, sạch).
//!
//! # Scenario (3 gen)
//! Mỗi log có một chuỗi append RIÊNG (`v` duy nhất toàn cục) từ một sender: gửi lại batch trùng, lệch `prev` (lỗ hổng,
//! thấp hơn `end`), và "hedging" (bỏ batch X chưa ack, gửi Y cùng `prev`: `Conflict` nghĩa là X đã vào log, gửi lại X).
//! Sau mỗi gen, master giả: `Lock{g+1, of g}` cả hai log (sender vẫn đang gửi: khoá chen vào append đang bay), chọn log
//! nguồn S không nghi ngờ, `RV = end(S)`; S giữ tiền tố (`InitSegment{g+1, g, RV}`), log kia O được thay bằng bản chép
//! (`InitSegment{g+1, 0, 0}` + `Fetch` từ S + `Copy` từng chunk nhỏ, `OkEnd.end == RV`). Retire ngẫu nhiên giữa chừng và
//! luôn ở cuối. S trùng hai lần liên tiếp cho chuỗi tiền tố ba tầng (g -> g+1 -> g+2). Cả hai log nghi ngờ thì scenario dừng
//! (kẹt hợp lệ, đếm `stuck`).
//!
//! # Checker (vi phạm ghi tại chỗ vào `Shared::bad`, KHÔNG miễn trừ log nghi ngờ)
//! - (a) log KHÔNG nghi ngờ ở `Lock` thì mọi `v` đã ack của segment đó `<= end` của `Lock` (kể cả ack tới sau khi `Lock`
//!   trả lời) và `Fetch (0, end]` chứa đủ mọi ack, đúng nội dung, chuỗi `prev` liền, `v` tăng nghiêm ngặt, không trùng;
//! - (b) log nghi ngờ thì bộ đếm `TornWrite`/`BitFlip` của sim phải > 0 (nghi ngờ mà không có fault đĩa là vi phạm); đo tỷ
//!   lệ seed có log nghi ngờ (`stats`);
//! - `end >= prefix_rv`; mọi `v <= prefix_rv` và mọi tiền tố chép sang vẫn đọc được sau `Retire` (bắt D18);
//! - `Pull` không bao giờ trả `v > KCV` đã gửi của segment (tiền tố `<= prefix_rv` chỉ sau `Append` đầu), segment có lịch
//!   sử trả `NotYet` khi chưa có `Append` nào, và `Pull` đầy đủ sau cùng chứa mọi ack `<= KCV`;
//! - `Gap` mà `end` thấp hơn ack đã nhận, `Append` trùng không được ack lại, probe lỗ hổng/thấp hơn `end` được nhận: vi phạm
//!   (trừ khi sim đã xé/lật đĩa).
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;

use vanta_kv::msg::{LogReq, LogResp};
use vanta_kv::rpc::RpcClient;
use vanta_kv::types::{Batch, Gen, Mutation, TxnSlice, Version};
use vanta_kv::{BugFlags, RPC_TIMEOUT, log};
use vanta_rt::sim::{self, AzId, FaultEvent, FaultKind, Targets, create_machine, spawn_process_on};
use vanta_rt::sync::oneshot;
use vanta_rt::{
    Addr, Duration, MachineId, Port, ProcessId, net, process_alive, restart, sleep, spawn, spawn_in,
};
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, Workload};

use crate::kv_harness::below;

const P_LOG: Port = 9101;
const NLOG: usize = 2;
const MAX_GEN: Gen = 3;
/// Log crash giữa chừng thì không trả lời: thử lại sau mỗi timeout (mọi request đều idempotent).
const CALL_TIMEOUT: Duration = RPC_TIMEOUT;

pub const OK: u8 = 0;
pub const LB4: u8 = 1;
pub const LB5: u8 = 2;
pub const LB11: u8 = 3;
pub const K8: u8 = 4;
pub const D4: u8 = 5;
pub const D17: u8 = 6;
pub const D18: u8 = 7;

pub struct LogServer<const B: u8>;

const fn name_of(b: u8) -> &'static str {
    match b {
        OK => "log-server",
        LB4 => "log-server-lb4",
        LB5 => "log-server-lb5",
        LB11 => "log-server-lb11",
        K8 => "log-server-k8",
        D4 => "log-server-d4",
        D17 => "log-server-d17",
        D18 => "log-server-d18",
        _ => panic!("bug lạ"),
    }
}

fn bugs_of(b: u8) -> BugFlags {
    let d = BugFlags::default();
    match b {
        LB4 => BugFlags { lb4: true, ..d },
        LB5 => BugFlags { lb5: true, ..d },
        LB11 => BugFlags { lb11: true, ..d },
        K8 => BugFlags { k8: true, ..d },
        D4 => BugFlags { d4: true, ..d },
        D17 => BugFlags { d17: true, ..d },
        D18 => BugFlags { d18: true, ..d },
        _ => d,
    }
}

type Key2 = (usize, Gen);

struct Sent {
    prev: Version,
    slices: Vec<TxnSlice>,
}

#[derive(Default)]
struct Shared {
    /// Sự thật của mọi batch đã tạo, theo `v` (duy nhất toàn cục).
    sent: RefCell<BTreeMap<Version, Sent>>,
    next_v: Cell<Version>,
    bad: RefCell<Option<String>>,
    /// `v` đã ack theo (log, gen).
    acked: RefCell<BTreeMap<Key2, BTreeSet<Version>>>,
    /// Tập `v` mà segment (log, gen) phải đọc được: ack của chính nó cộng tiền tố/bản chép.
    req: RefCell<BTreeMap<Key2, BTreeSet<Version>>>,
    kcv_sent: RefCell<BTreeMap<Key2, Version>>,
    kcv_acked: RefCell<BTreeMap<Key2, Version>>,
    sent_any: RefCell<BTreeSet<Key2>>,
    /// `(prev_gen, prefix_rv, có lịch sử)` của segment (log, gen).
    meta: RefCell<BTreeMap<Key2, (Gen, Version, bool)>>,
    /// Kết quả `Lock` đầu tiên của (log, gen): `(end, nghi ngờ)`.
    lock: RefCell<BTreeMap<Key2, (Version, bool)>>,
    cur_gen: RefCell<[Gen; NLOG]>,
    /// Bất thường chờ đối chiếu với cờ nghi ngờ của `Lock` (xem `flag`).
    deferred: RefCell<BTreeMap<Key2, String>>,
    retire_floor: Cell<Gen>,
    active: Cell<usize>,
    stop_all: Cell<bool>,
    /// Hết `run`: dừng giám sát revive (khác `stop_all`: kiểm cuối vẫn cần log sống).
    fin: Cell<bool>,
    events: RefCell<Vec<[u64; 5]>>,
    counters: RefCell<BTreeMap<&'static str, u64>>,
}

fn faulty() -> bool {
    let c = sim::fault_counts();
    c.get(FaultKind::TornWrite) + c.get(FaultKind::BitFlip) > 0
}

impl Shared {
    /// Bất thường của log `k`. Chưa có xé/lật đĩa nào thì là vi phạm ngay. Có thì chỉ hợp lệ nếu log tự nhận nghi ngờ: ghi
    /// lại, `on_lock` đối chiếu (log không nghi ngờ mà bất thường TRƯỚC `Lock` là vi phạm, KHÔNG miễn trừ).
    fn flag(&self, k: Key2, m: String) {
        if !faulty() {
            self.bad(m);
        } else if self.lock.borrow().get(&k).is_none_or(|l| l.1) {
            self.deferred.borrow_mut().entry(k).or_insert(m);
        }
        // Còn lại: log đã báo không nghi ngờ tại `Lock`, đĩa hỏng SAU đó (lần recover kế tiếp mới đánh dấu): không phân
        // biệt được với bug, bỏ qua.
    }
    fn bad(&self, m: impl Into<String>) {
        let mut b = self.bad.borrow_mut();
        if b.is_none() {
            *b = Some(m.into());
        }
    }
    fn count(&self, k: &'static str) {
        *self.counters.borrow_mut().entry(k).or_insert(0) += 1;
    }
    fn ev(&self, e: [u64; 5]) {
        self.events.borrow_mut().push(e);
    }
    fn alloc_v(&self) -> Version {
        let v = self.next_v.get() + 1 + below(3);
        self.next_v.set(v);
        v
    }
    fn new_batch(&self, prev: Version) -> (Version, Vec<TxnSlice>) {
        let v = self.alloc_v();
        let slices = rand_slices();
        self.sent.borrow_mut().insert(
            v,
            Sent {
                prev,
                slices: slices.clone(),
            },
        );
        (v, slices)
    }
    fn note_send(&self, k: Key2, kcv: Version) {
        self.sent_any.borrow_mut().insert(k);
        let mut m = self.kcv_sent.borrow_mut();
        let e = m.entry(k).or_insert(0);
        *e = (*e).max(kcv);
    }
    fn max_acked(&self, k: Key2) -> Version {
        self.acked
            .borrow()
            .get(&k)
            .and_then(|s| s.last().copied())
            .unwrap_or(0)
    }
    fn n_acked(&self, k: Key2) -> usize {
        self.acked.borrow().get(&k).map_or(0, BTreeSet::len)
    }
    fn prefix_rv(&self, k: Key2) -> Version {
        self.meta.borrow().get(&k).map_or(0, |m| m.1)
    }
    fn has_history(&self, k: Key2) -> bool {
        self.meta.borrow().get(&k).is_some_and(|m| m.2)
    }

    fn on_ack(&self, k: Key2, v: Version, kcv: Version) {
        self.count("ack");
        self.acked.borrow_mut().entry(k).or_default().insert(v);
        self.req.borrow_mut().entry(k).or_default().insert(v);
        let mut m = self.kcv_acked.borrow_mut();
        let e = m.entry(k).or_insert(0);
        *e = (*e).max(kcv);
        drop(m);
        self.ev([1, k.0 as u64, k.1, v, kcv]);
        self.check_lock(k);
    }

    /// (a): ack tới sau `Lock` cũng phải `<= end` của `Lock` (log đúng xử lý nhóm đang bay TRƯỚC khi khoá).
    fn check_lock(&self, k: Key2) {
        let Some((end, false)) = self.lock.borrow().get(&k).copied() else {
            return;
        };
        let m = self.max_acked(k);
        if m > end {
            self.bad(format!(
                "log {} gen {}: ack v={m} > end={end} của Lock (log không nghi ngờ)",
                k.0, k.1
            ));
        }
    }

    fn on_lock(&self, k: Key2, end: Version, susp: bool) {
        self.count("lock");
        self.ev([2, k.0 as u64, k.1, end, u64::from(susp)]);
        if self.lock.borrow().contains_key(&k) {
            return;
        }
        self.lock.borrow_mut().insert(k, (end, susp));
        if !susp && let Some(m) = self.deferred.borrow().get(&k) {
            self.bad(format!("{m} (log không nghi ngờ)"));
        }
        if susp {
            self.count("susp");
            if !faulty() {
                self.bad(format!(
                    "log {} gen {}: nghi ngờ mà sim chưa xé/lật đĩa nào",
                    k.0, k.1
                ));
            }
            return;
        }
        if end < self.prefix_rv(k) {
            self.bad(format!(
                "log {} gen {}: end={end} < prefix_rv={}",
                k.0,
                k.1,
                self.prefix_rv(k)
            ));
        }
        let req_max = self.req.borrow().get(&k).and_then(|s| s.last().copied());
        if req_max.is_some_and(|m| m > end) {
            self.bad(format!(
                "log {} gen {}: Lock end={end} < v đã ack/chép {}",
                k.0,
                k.1,
                req_max.unwrap_or(0)
            ));
        }
        self.check_lock(k);
    }

    /// Nội dung đọc ra khớp sự thật; chuỗi `prev` liền từ `*last` (`None` = không biết điểm bắt đầu); `v` tăng nghiêm ngặt.
    fn check_chain(
        &self,
        k: Key2,
        what: &str,
        last: &mut Option<Version>,
        batches: &[Batch],
    ) -> bool {
        let sent = self.sent.borrow();
        for (v, sl) in batches {
            let Some(s) = sent.get(v) else {
                self.flag(k, format!("{what}: v={v} chưa từng được gửi"));
                return false;
            };
            if &s.slices != sl {
                self.flag(k, format!("{what}: nội dung v={v} khác nội dung đã gửi"));
                return false;
            }
            if let Some(p) = *last {
                if *v <= p {
                    self.flag(k, format!("{what}: v không tăng nghiêm ngặt ({p} -> {v})"));
                    return false;
                }
                if s.prev != p {
                    self.flag(
                        k,
                        format!(
                            "{what}: chuỗi prev đứt tại v={v} (prev={} nhưng bản ghi trước là {p})",
                            s.prev
                        ),
                    );
                    return false;
                }
            }
            *last = Some(*v);
        }
        true
    }
}

// ---------------------------------------------------------------- dữ liệu ngẫu nhiên

fn rand_bytes(n: usize) -> Vec<u8> {
    (0..n)
        .map(|_| u8::try_from(below(256)).expect("byte"))
        .collect()
}

fn rand_slices() -> Vec<TxnSlice> {
    let n = below(4);
    (0..n)
        .map(|_| {
            (0..1 + below(2))
                .map(|_| {
                    if below(10) == 0 {
                        Mutation::ClearRange(vanta_kv::types::KeyRange::new(
                            rand_bytes(3),
                            rand_bytes(3),
                        ))
                    } else {
                        // Thỉnh thoảng một value lớn: record nhiều sector thì crash máy xé được.
                        let len = if below(8) == 0 {
                            600 + below(2400)
                        } else {
                            4 + below(160)
                        };
                        Mutation::Set(
                            rand_bytes(4),
                            rand_bytes(usize::try_from(len).expect("small")),
                        )
                    }
                })
                .collect()
        })
        .collect()
}

// ---------------------------------------------------------------- hạ tầng

#[derive(Clone)]
struct Topo {
    m: [MachineId; NLOG],
    p: [ProcessId; NLOG],
}

impl Topo {
    fn addr(&self, i: usize) -> Addr {
        (self.m[i], P_LOG)
    }
}

async fn run_log(bugs: BugFlags) {
    log::run(net::listen(P_LOG).expect("listen"), bugs).await;
}

/// Dựng lại process log nào đang chết (crash do driver, do scenario, hoặc tự crash vì `sync` lỗi). Machine luôn bật khi
/// tới đây.
fn revive(t: &Topo, bugs: BugFlags) {
    for i in 0..NLOG {
        if !process_alive(t.p[i]) {
            let _ = restart(t.p[i]);
            let _ = spawn_in(t.p[i], run_log(bugs));
        }
    }
}

type Rpc = RpcClient<LogReq, LogResp>;

/// Gửi tới khi có câu trả lời (mọi request của master đều idempotent). Quá hạn heal thì để liveness bắt.
async fn call(rpc: &Rpc, req: &LogReq) -> LogResp {
    loop {
        match rpc.call(req, CALL_TIMEOUT).await {
            Ok(r) => return r,
            Err(_) => sleep(Duration::from_micros(500)).await,
        }
    }
}

// ---------------------------------------------------------------- proxy giả: sender

struct Req {
    prev: Version,
    v: Version,
    kcv: Version,
    slices: Vec<TxnSlice>,
}

fn append(g: Gen, r: &Req) -> LogReq {
    LogReq::Append {
        generation: g,
        prev: r.prev,
        v: r.v,
        kcv: r.kcv,
        slices: r.slices.clone(),
    }
}

/// Phản ứng của sender khi một probe/ack lại nhận trả lời lạ. `true` = sender phải dừng (gen đã bị khoá/xoá).
fn stray(sh: &Shared, k: Key2, what: &str, r: &LogResp) -> bool {
    match r {
        LogResp::Locked { .. } => true,
        LogResp::WrongGen { .. } => {
            if k.1 >= sh.retire_floor.get() {
                sh.flag(
                    k,
                    format!(
                        "log {} gen {}: {what}: WrongGen khi segment chưa bị Retire",
                        k.0, k.1
                    ),
                );
            }
            true
        }
        other => {
            sh.flag(
                k,
                format!("log {} gen {}: {what}: nhận {other:?}", k.0, k.1),
            );
            false
        }
    }
}

async fn sender(sh: Rc<Shared>, t: Topo, i: usize, g: Gen, prev0: Version, stop: Rc<Cell<bool>>) {
    let rpc = Rpc::new(t.addr(i));
    let k = (i, g);
    let (mut prev, mut kcv) = (prev0, prev0);
    let mut recent: VecDeque<Req> = VecDeque::new();
    let mut cur: Option<Req> = None;
    let mut held: Option<Req> = None;
    while !stop.get() && !sh.stop_all.get() {
        if cur.is_none() {
            match below(14) {
                0 if !recent.is_empty() => {
                    // Gửi lại một batch đã ack: log đúng ack lại, không ghi.
                    let r = &recent[usize::try_from(below(recent.len() as u64)).expect("small")];
                    sh.note_send(k, r.kcv);
                    if let Ok(resp) = rpc.call(&append(g, r), CALL_TIMEOUT).await {
                        match resp {
                            LogResp::Ack { .. } => sh.count("dup_ack"),
                            LogResp::Locked { .. } | LogResp::WrongGen { .. } => {
                                if stray(&sh, k, "dup", &resp) {
                                    break;
                                }
                            }
                            other => {
                                if stray(&sh, k, "dup", &other) {
                                    break;
                                }
                            }
                        }
                    }
                }
                1 => {
                    // Lỗ hổng: `prev` vượt `end` thì log đúng trả `Gap`.
                    let p = sh.next_v.get() + 1000;
                    let v = p + 1;
                    sh.next_v.set(v);
                    sh.sent.borrow_mut().insert(
                        v,
                        Sent {
                            prev: p,
                            slices: Vec::new(),
                        },
                    );
                    let r = Req {
                        prev: p,
                        v,
                        kcv,
                        slices: Vec::new(),
                    };
                    sh.note_send(k, kcv);
                    if let Ok(resp) = rpc.call(&append(g, &r), CALL_TIMEOUT).await {
                        match resp {
                            LogResp::Gap { end } => {
                                sh.count("gap_probe");
                                if end < sh.max_acked(k) {
                                    sh.flag(
                                        k,
                                        format!(
                                            "log {i} gen {g}: Gap end={end} < ack đã nhận {}",
                                            sh.max_acked(k)
                                        ),
                                    );
                                }
                            }
                            LogResp::Ack { .. } => sh.bad(format!(
                                "log {i} gen {g}: probe lỗ hổng (prev={p}) được ack"
                            )),
                            other => {
                                if stray(&sh, k, "gap probe", &other) {
                                    break;
                                }
                            }
                        }
                    }
                }
                2 if recent.len() >= 2 => {
                    // `prev` thấp hơn `end`, `v` mới: không phải batch đã có, log đúng trả `Conflict`.
                    let (v, _) = sh.new_batch(recent[recent.len() - 2].v);
                    let r = Req {
                        prev: recent[recent.len() - 2].v,
                        v,
                        kcv,
                        slices: sh.sent.borrow()[&v].slices.clone(),
                    };
                    sh.note_send(k, kcv);
                    if let Ok(resp) = rpc.call(&append(g, &r), CALL_TIMEOUT).await {
                        match resp {
                            LogResp::Conflict => sh.count("conflict_probe"),
                            LogResp::Ack { .. } => sh.flag(
                                k,
                                format!("log {i} gen {g}: probe prev thấp hơn end được ack"),
                            ),
                            LogResp::Gap { .. } => {}
                            other => {
                                if stray(&sh, k, "low-prev probe", &other) {
                                    break;
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
            let (v, slices) = sh.new_batch(prev);
            cur = Some(Req {
                prev,
                v,
                kcv,
                slices,
            });
        }
        let Some(r) = cur.take() else { continue };
        sh.note_send(k, r.kcv);
        match rpc.call(&append(g, &r), CALL_TIMEOUT).await {
            Ok(LogResp::Ack { generation, v }) if generation == g && v == r.v => {
                sh.on_ack(k, r.v, r.kcv);
                prev = r.v;
                kcv = r.v;
                held = None;
                recent.push_back(r);
                if recent.len() > 3 {
                    recent.pop_front();
                }
            }
            Ok(LogResp::Gap { end }) => {
                sh.count("gap");
                if end < sh.max_acked(k) {
                    sh.flag(
                        k,
                        format!(
                            "log {i} gen {g}: Gap end={end} < ack đã nhận {}",
                            sh.max_acked(k)
                        ),
                    );
                }
                // Log mất đuôi (chỉ hợp lệ sau fault đĩa): nối lại từ `end`.
                prev = end;
                held = None;
            }
            Ok(LogResp::Conflict) => match held.take() {
                // Hedging: X đã vào log (mất reply), gửi lại X.
                Some(x) => {
                    sh.count("hedge_conflict");
                    cur = Some(x);
                }
                None => {
                    sh.flag(k, format!("log {i} gen {g}: Conflict cho batch v={}", r.v));
                    held = None;
                }
            },
            Ok(other @ (LogResp::Locked { .. } | LogResp::WrongGen { .. })) => {
                if stray(&sh, k, "append", &other) {
                    break;
                }
            }
            Ok(other) => {
                sh.bad(format!("log {i} gen {g}: Append nhận {other:?}"));
                break;
            }
            Err(_) => {
                if below(4) == 0 && held.is_none() {
                    // Hedging: bỏ X, thử Y cùng `prev`.
                    sh.count("hedge");
                    held = Some(r);
                } else {
                    cur = Some(r);
                    sleep(Duration::from_micros(200)).await;
                }
            }
        }
    }
    sh.active.set(sh.active.get() - 1);
}

// ---------------------------------------------------------------- puller

async fn puller(sh: Rc<Shared>, t: Topo, i: usize) {
    let rpc = Rpc::new(t.addr(i));
    while !sh.stop_all.get() {
        sleep(Duration::from_micros(below(3000))).await;
        let g = sh.cur_gen.borrow()[i];
        let k = (i, g);
        let from = if below(2) == 0 {
            0
        } else {
            let r = sh.req.borrow();
            r.get(&k)
                .and_then(|s| {
                    s.iter()
                        .nth(usize::try_from(below(s.len() as u64 + 1)).expect("small"))
                        .copied()
                })
                .unwrap_or(0)
        };
        let acked_before = sh.n_acked(k);
        let max_bytes = if below(2) == 0 {
            1 << 20
        } else {
            300 + u32::try_from(below(4000)).expect("small")
        };
        let req = LogReq::Pull {
            generation: g,
            from,
            max_bytes,
        };
        let Ok(resp) = rpc.call(&req, CALL_TIMEOUT).await else {
            continue;
        };
        sh.count("pull");
        check_pull(&sh, k, from, acked_before, &resp);
    }
}

fn check_pull(sh: &Shared, k: Key2, from: Version, acked_before: usize, resp: &LogResp) {
    let what = format!("Pull log {} gen {}", k.0, k.1);
    match resp {
        LogResp::NotYet => {
            sh.count("not_yet");
            if !sh.has_history(k) {
                sh.flag(k, format!("{what}: NotYet cho segment không có lịch sử"));
            }
            if acked_before > 0 {
                sh.flag(k, format!("{what}: NotYet sau khi Append đã được ack"));
            }
        }
        LogResp::WrongGen { .. } => {
            if k.1 >= sh.retire_floor.get() {
                sh.flag(k, format!("{what}: WrongGen, segment chưa bị Retire"));
            }
        }
        LogResp::Batches {
            generation,
            batches,
            ..
        } => {
            if *generation != k.1 {
                sh.flag(k, format!("{what}: trả gen {generation}"));
                return;
            }
            sh.ev([
                3,
                k.0 as u64,
                k.1,
                batches.len() as u64,
                batches.last().map_or(0, |b| b.0),
            ]);
            let sent_any = sh.sent_any.borrow().contains(&k);
            if !sent_any && (!batches.is_empty() || sh.has_history(k)) {
                sh.flag(
                    k,
                    format!("{what}: giao dữ liệu hoặc không NotYet trước Append đầu của gen"),
                );
                return;
            }
            let limit = sh
                .kcv_sent
                .borrow()
                .get(&k)
                .copied()
                .unwrap_or(0)
                .max(sh.prefix_rv(k));
            if let Some((v, _)) = batches.iter().find(|b| b.0 > limit) {
                sh.flag(k, format!("{what}: giao v={v} > KCV đã gửi {limit}"));
                return;
            }
            if batches.first().is_some_and(|b| b.0 <= from) {
                sh.flag(k, format!("{what}: v <= from={from}"));
                return;
            }
            let mut last = if from == 0 { Some(0) } else { None };
            sh.check_chain(k, &what, &mut last, batches);
        }
        other => sh.flag(k, format!("{what}: nhận {other:?}")),
    }
}

// ---------------------------------------------------------------- master giả

struct Master {
    sh: Rc<Shared>,
    t: Topo,
    ctl: [Rpc; NLOG],
}

enum Stuck {
    /// Hợp lệ: cả hai log nghi ngờ, hoặc dữ liệu mất sau fault đĩa.
    Valid,
}

impl Master {
    async fn lock(&self, i: usize, g: Gen) -> (Version, bool) {
        let req = LogReq::Lock {
            generation: g + 1,
            of_gen: g,
        };
        let r = call(&self.ctl[i], &req).await;
        let (end, susp) = match r {
            LogResp::LockedOk { end, suspicious } => (end, suspicious),
            other => {
                if !faulty() {
                    self.sh.bad(format!("Lock log {i} gen {g}: nhận {other:?}"));
                }
                (0, true)
            }
        };
        self.sh.on_lock((i, g), end, susp);
        (end, susp)
    }

    /// Mọi trả lời khác `Ok` là bug giao thức, trừ khi sim đã xé/lật đĩa (khi đó master tuyển lại: ở đây dừng).
    fn expect_ok(&self, what: &str, r: &LogResp) -> Result<(), Stuck> {
        if *r == LogResp::Ok {
            return Ok(());
        }
        if faulty() {
            return Err(Stuck::Valid);
        }
        self.sh.bad(format!("{what}: nhận {r:?}"));
        Err(Stuck::Valid)
    }

    /// Đọc `(0, to]` của segment `g` trên log `i` bằng `Fetch`, kiểm chuỗi. `None` nếu log không trả được.
    async fn read_all(&self, i: usize, g: Gen, to: Version, what: &str) -> Option<Vec<Batch>> {
        let (mut from, mut all, mut last) = (0, Vec::new(), Some(0));
        loop {
            let r = call(
                &self.ctl[i],
                &LogReq::Fetch {
                    of_gen: g,
                    from,
                    to,
                },
            )
            .await;
            let LogResp::Batches { batches, .. } = r else {
                if !faulty() {
                    self.sh
                        .bad(format!("{what}: Fetch log {i} gen {g} nhận {r:?}"));
                }
                return None;
            };
            self.sh.count("fetch");
            if batches.is_empty() {
                return Some(all);
            }
            if !self.sh.check_chain((i, g), what, &mut last, &batches) {
                return None;
            }
            from = batches.last().map_or(from, |b| b.0);
            all.extend(batches);
        }
    }

    /// Chép toàn bộ `(0, rv]` của segment `g` trên S sang segment `g + 1` của O.
    async fn copy_over(
        &self,
        s: usize,
        o: usize,
        g: Gen,
        rv: Version,
    ) -> Result<Vec<Version>, Stuck> {
        let (mut from, mut got) = (0, Vec::new());
        let mut last = Some(0);
        loop {
            let r = call(
                &self.ctl[s],
                &LogReq::Fetch {
                    of_gen: g,
                    from,
                    to: rv,
                },
            )
            .await;
            let LogResp::Batches { batches, .. } = r else {
                if !faulty() {
                    self.sh.bad(format!("copy: Fetch S={s} gen {g} nhận {r:?}"));
                }
                return Err(Stuck::Valid);
            };
            if batches.is_empty() {
                break;
            }
            if !self.sh.check_chain((s, g), "copy", &mut last, &batches) {
                return Err(Stuck::Valid);
            }
            let mut rest = &batches[..];
            while !rest.is_empty() {
                let n = (1 + usize::try_from(below(3)).expect("small")).min(rest.len());
                let (piece, tail) = rest.split_at(n);
                let req = LogReq::Copy {
                    generation: g + 1,
                    from,
                    chunk: piece.to_vec(),
                    last: false,
                };
                self.expect_ok("Copy", &call(&self.ctl[o], &req).await)?;
                self.sh.count("copy");
                if below(5) == 0 {
                    // Chunk lặp (retry sau mất reply): idempotent.
                    self.expect_ok("Copy lặp", &call(&self.ctl[o], &req).await)?;
                }
                from = piece.last().map_or(from, |b| b.0);
                got.extend(piece.iter().map(|b| b.0));
                rest = tail;
            }
        }
        let r = call(
            &self.ctl[o],
            &LogReq::Copy {
                generation: g + 1,
                from,
                chunk: Vec::new(),
                last: true,
            },
        )
        .await;
        match r {
            LogResp::OkEnd { end } if end == rv => Ok(got),
            other => {
                if !faulty() {
                    self.sh
                        .bad(format!("Copy cuối: end phải = RV={rv}, nhận {other:?}"));
                }
                Err(Stuck::Valid)
            }
        }
    }

    async fn retire(&self, floor: Gen) {
        self.sh.retire_floor.set(floor);
        for i in 0..NLOG {
            let r = call(&self.ctl[i], &LogReq::Retire { generation: floor }).await;
            if r != LogResp::Ok {
                self.sh.bad(format!("Retire log {i}: nhận {r:?}"));
            }
        }
        self.sh.count("retire");
    }

    /// Chuyển gen `g` -> `g + 1`. `Ok(rv)`: `RV` của gen mới.
    async fn transition(&self, g: Gen) -> Result<Version, Stuck> {
        let sh = &self.sh;
        let order = if below(2) == 0 { [0, 1] } else { [1, 0] };
        let mut res = [(0, true); NLOG];
        for i in order {
            res[i] = self.lock(i, g).await;
        }
        let cand: Vec<usize> = (0..NLOG).filter(|i| !res[*i].1).collect();
        if cand.is_empty() {
            sh.count("stuck");
            return Err(Stuck::Valid);
        }
        let s = cand[usize::try_from(below(cand.len() as u64)).expect("small")];
        let o = 1 - s;
        let rv = res[s].0;
        let r = call(
            &self.ctl[s],
            &LogReq::InitSegment {
                generation: g + 1,
                prev_gen: g,
                prefix_rv: rv,
            },
        )
        .await;
        self.expect_ok("InitSegment tiền tố", &r)?;
        sh.meta.borrow_mut().insert((s, g + 1), (g, rv, true));
        let r = call(
            &self.ctl[o],
            &LogReq::InitSegment {
                generation: g + 1,
                prev_gen: 0,
                prefix_rv: 0,
            },
        )
        .await;
        self.expect_ok("InitSegment thay thế", &r)?;
        let got = self.copy_over(s, o, g, rv).await?;
        // `Fetch (0, end]` của S phải chứa mọi ack của S.
        let req_s: BTreeSet<Version> = sh.req.borrow().get(&(s, g)).cloned().unwrap_or_default();
        let have: BTreeSet<Version> = got.iter().copied().collect();
        if let Some(v) = req_s.iter().find(|v| !have.contains(v)) {
            if faulty() {
                return Err(Stuck::Valid);
            }
            sh.bad(format!(
                "Fetch (0, end] của log {s} gen {g} thiếu v={v} đã ack"
            ));
            return Err(Stuck::Valid);
        }
        sh.meta.borrow_mut().insert((o, g + 1), (0, 0, rv > 0));
        sh.req.borrow_mut().insert(
            (s, g + 1),
            req_s.iter().copied().filter(|v| *v <= rv).collect(),
        );
        sh.req.borrow_mut().insert((o, g + 1), have);
        // Segment gen mới chưa nhận `Append`: có lịch sử thì chưa được giao gì.
        for i in [s, o] {
            let k = (i, g + 1);
            let r = call(
                &self.ctl[i],
                &LogReq::Pull {
                    generation: g + 1,
                    from: 0,
                    max_bytes: 1 << 20,
                },
            )
            .await;
            if !sh.sent_any.borrow().contains(&k) {
                check_pull(sh, k, 0, 0, &r);
            }
        }
        Ok(rv)
    }
}

/// Đọc cuối cùng của log `i` ở gen `g` (sau heal, hết fault): `Pull` đầy đủ, `Lock`, `Retire`, `Fetch`.
async fn final_check(m: &Master, i: usize, g: Gen) {
    let sh = &m.sh;
    let k = (i, g);
    let (end, susp) = m.lock(i, g).await;
    if susp {
        return;
    }
    // Pull đầy đủ từ 0 (phải xong trước khi segment bị khoá? Không: đọc segment đã khoá vẫn hợp lệ).
    let mut from = 0;
    let mut got: BTreeSet<Version> = BTreeSet::new();
    let mut last = Some(0);
    let mut not_yet = false;
    loop {
        let r = call(
            &m.ctl[i],
            &LogReq::Pull {
                generation: g,
                from,
                max_bytes: 1 << 20,
            },
        )
        .await;
        match r {
            LogResp::NotYet => {
                not_yet = true;
                break;
            }
            LogResp::Batches { batches, .. } => {
                if batches.is_empty() {
                    break;
                }
                if !sh.check_chain(k, "Pull cuối", &mut last, &batches) {
                    return;
                }
                from = batches.last().map_or(from, |b| b.0);
                got.extend(batches.iter().map(|b| b.0));
            }
            other => {
                sh.flag(k, format!("Pull cuối log {i} gen {g}: nhận {other:?}"));
                return;
            }
        }
    }
    let kcv = sh.kcv_acked.borrow().get(&k).copied().unwrap_or(0);
    let started = sh.n_acked(k) > 0;
    if not_yet && started {
        sh.flag(k, format!("Pull cuối log {i} gen {g}: NotYet dù đã có ack"));
    }
    if !not_yet {
        let lim = if started { kcv.max(sh.prefix_rv(k)) } else { 0 };
        let req: Vec<Version> = sh
            .req
            .borrow()
            .get(&k)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default();
        if let Some(v) = req.iter().find(|v| **v <= lim && !got.contains(v)) {
            sh.flag(
                k,
                format!("Pull cuối log {i} gen {g}: thiếu v={v} (<= KCV {lim})"),
            );
        }
    }
    // Retire rồi đọc lại bằng `Fetch`: chuỗi tiền tố phải còn đủ (D18).
    m.retire(g).await;
    let Some(all) = m.read_all(i, g, u64::MAX, "Fetch cuối").await else {
        return;
    };
    let have: BTreeSet<Version> = all.iter().map(|b| b.0).collect();
    if let Some(v) = sh
        .req
        .borrow()
        .get(&k)
        .and_then(|s| s.iter().find(|v| !have.contains(v)).copied())
    {
        sh.flag(
            k,
            format!("Fetch cuối log {i} gen {g}: thiếu v={v} đã ack hoặc đã chép"),
        );
    }
    if all.last().map_or(0, |b| b.0) != end {
        sh.flag(
            k,
            format!("Fetch cuối log {i} gen {g}: chuỗi không kết thúc ở end={end}"),
        );
    }
}

async fn scenario(m: Rc<Master>) {
    let sh = &m.sh;
    for i in 0..NLOG {
        let r = call(
            &m.ctl[i],
            &LogReq::InitSegment {
                generation: 1,
                prev_gen: 0,
                prefix_rv: 0,
            },
        )
        .await;
        if r != LogResp::Ok {
            sh.bad(format!("InitSegment gen 1 log {i}: nhận {r:?}"));
            return;
        }
        sh.meta.borrow_mut().insert((i, 1), (0, 0, false));
    }
    for i in 0..NLOG {
        let _ = spawn(puller(Rc::clone(sh), m.t.clone(), i));
    }
    let mut g: Gen = 1;
    let mut prev0 = 0;
    loop {
        let stop = Rc::new(Cell::new(false));
        sh.cur_gen.replace([g; NLOG]);
        for i in 0..NLOG {
            sh.active.set(sh.active.get() + 1);
            let _ = spawn(sender(
                Rc::clone(sh),
                m.t.clone(),
                i,
                g,
                prev0,
                Rc::clone(&stop),
            ));
        }
        sleep(Duration::from_micros(25_000 + below(30_000))).await;
        if g == MAX_GEN {
            break;
        }
        let rv = m.transition(g).await;
        stop.set(true);
        match rv {
            Ok(rv) => {
                prev0 = rv;
                g += 1;
                if below(2) == 0 {
                    m.retire(g).await;
                }
            }
            Err(Stuck::Valid) => break,
        }
    }
    // Dừng sender của gen cuối, chờ chúng ra hết rồi kiểm cuối.
    sh.stop_all.set(true);
    while sh.active.get() > 0 {
        sleep(Duration::from_micros(200)).await;
    }
    let g_now = sh.cur_gen.borrow()[0];
    for i in 0..NLOG {
        final_check(&m, i, g_now).await;
    }
}

// ---------------------------------------------------------------- History + Workload

pub struct History {
    events: Vec<[u64; 5]>,
    counters: Vec<(&'static str, u64)>,
    bad: Option<String>,
    heal_ok: bool,
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        h.write_u64(self.events.len() as u64);
        for e in &self.events {
            e.iter().for_each(|x| h.write_u64(*x));
        }
        h.write_u64(self.counters.len() as u64);
        for (k, v) in &self.counters {
            h.write_bytes(k.as_bytes());
            h.write_u64(*v);
        }
        self.bad.feed(h);
        h.write_u64(u64::from(self.heal_ok));
    }
}

impl<const B: u8> Workload for LogServer<B> {
    type History = History;
    const NAME: &'static str = name_of(B);
    const FAULT_WINDOW: Duration = Duration::from_millis(250);
    // Hiệu chỉnh từ `vsim run --workload log-server --faults off --seeds 0..10000` (xem docs/bug-catalog.md).
    const HEAL_BASE: Duration = Duration::from_millis(400);

    async fn run(ctx: Ctx) -> History {
        let bugs = bugs_of(B);
        let sh = Rc::new(Shared::default());
        let mk = || {
            let m = create_machine(AzId(0)).expect("root alive");
            let p = spawn_process_on(m).expect("up");
            let _ = spawn_in(p, run_log(bugs));
            (m, p)
        };
        let (m0, p0) = mk();
        let (m1, p1) = mk();
        let t = Topo {
            m: [m0, m1],
            p: [p0, p1],
        };
        let master = Rc::new(Master {
            sh: Rc::clone(&sh),
            t: t.clone(),
            ctl: [Rpc::new(t.addr(0)), Rpc::new(t.addr(1))],
        });
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let m2 = Rc::clone(&master);
        let _ = spawn(async move {
            scenario(m2).await;
            let _ = done_tx.send(());
        });
        // Giám sát: bắt process tự crash (`sync` lỗi => `crash_self`), không có sự kiện driver đi kèm. Cộng restart tường
        // minh của scenario (crash process và crash máy) để `--faults off` vẫn có restart.
        {
            let (sh1, t1) = (Rc::clone(&sh), t.clone());
            let _ = spawn(async move {
                while !sh1.fin.get() {
                    sleep(Duration::from_micros(300)).await;
                    revive(&t1, bugs);
                }
            });
            let (sh, t) = (Rc::clone(&sh), t.clone());
            let _ = spawn(async move {
                while !sh.stop_all.get() {
                    sleep(Duration::from_micros(30_000 + below(70_000))).await;
                    let i = usize::try_from(below(NLOG as u64)).expect("small");
                    if sh.stop_all.get() {
                        break;
                    }
                    sh.count("restart");
                    if below(4) == 0 {
                        let _ = sim::crash_machine(t.m[i]);
                        let _ = sim::restart_machine(t.m[i]);
                    } else {
                        let _ = sim::crash_process(t.p[i]);
                    }
                    revive(&t, bugs);
                }
            });
        }
        let t2 = t.clone();
        ctx.fault_phase(
            Targets {
                machines: t.m.to_vec(),
                processes: t.p.to_vec(),
            },
            move |ev| {
                if let FaultEvent::MachineCrash(m) = ev {
                    let _ = sim::restart_machine(m);
                }
                revive(&t2, bugs);
            },
        )
        .await;
        let heal = ctx.heal_phase(Box::pin(done_rx)).await;
        sh.stop_all.set(true);
        sh.fin.set(true);
        let events = sh.events.borrow().clone();
        let counters: Vec<(&'static str, u64)> =
            sh.counters.borrow().iter().map(|(k, v)| (*k, *v)).collect();
        let bad = sh.bad.borrow().clone();
        History {
            events,
            counters,
            bad,
            heal_ok: heal.is_some(),
        }
    }

    fn check(h: &History) -> Verdict {
        if let Some(m) = &h.bad {
            return Verdict::SafetyViolation(m.clone());
        }
        if !h.heal_ok {
            return Verdict::LivenessViolation("scenario không xong trong ngân sách heal".into());
        }
        Verdict::Pass
    }

    fn stats(h: &History) -> Vec<(&'static str, u64)> {
        let mut v = h.counters.clone();
        // Tỷ lệ seed có log nghi ngờ: `susp_seed` cộng qua các seed / số seed.
        v.push((
            "susp_seed",
            u64::from(h.counters.iter().any(|(k, n)| *k == "susp" && *n > 0)),
        ));
        v
    }
}
