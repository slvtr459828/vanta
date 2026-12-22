//! Workload `btree-engine` (M3a phase 02, ADR-0018): engine B+tree COW (`vanta_btree`) chạy MỘT MÌNH trên một machine riêng,
//! file `eng-btree` (tiền tố `eng-` bật fault đĩa M3a: LSE, write chuyển hướng, đĩa đầy; xem `DISK_FAULT_PREFIX`).
//!
//! # Topology
//! ROOT giữ `Shared` (mô hình và oracle, sống qua crash). Machine `M` có process `P` chạy `engine_task`: `open`, kiểm toàn
//! bộ, rồi vòng `commit` (một writer) cùng vài getter chạy chồng. Crasher (ROOT) nhắm vào giữa commit: crash process
//! (rồi `open` ngay khi zombie write còn bay) hoặc crash máy (mất dữ liệu chưa sync theo chính sách đĩa của sim). Monitor
//! (ROOT) dựng lại `P` sau mọi crash, kể cả `crash_self` của engine (`sync` lỗi).
//!
//! # Mô hình và oracle
//! Mỗi commit có `D` riêng (`D = số thứ tự`) và trạng thái đầy đủ `BTreeMap` của nó (`states`). `acked_d` là commit ack cuối,
//! `issued_d` là commit đang bay (nếu có).
//! - Sau mỗi `open`: `D` phải là một commit đã phát; mọi khoá của vũ trụ khoá phải đọc ra ĐÚNG nội dung của một lần phát `D` (`states[D]`).
//!   Một `D` có thể được phát hơn một lần: commit `D` bị crash giữa chừng, `open` thấy `D' < D` (page/meta của nó chưa bền,
//!   hoặc root bị LSE nên `open` lùi slot, ADR-0018 E-5), writer phát lại `D` với batch khác. Bản phát đầu vẫn nằm trên đĩa
//!   (meta slot cũ, page chưa bị ghi đè trọn: ghi xé giữ nguyên sector cũ) nên lần `open` sau có thể thấy chính nó. Snapshot
//!   đọc ra phải khớp trọn MỘT lần phát, không trộn.
//!   `D < acked_d` (lùi) chỉ hợp lệ khi sổ fault có sector hỏng còn sống ở page meta của slot mới hơn hoặc ở một page thuộc
//!   cây của slot đó.
//! - `Corrupt{page}` của `get`/`commit` chỉ hợp lệ khi sổ fault báo sector của page đó hỏng. `Corrupt{page}` của `open`
//!   hợp lệ khi sổ có sector hỏng còn sống ở page meta 0/1 hoặc ở một page thuộc cây của một trong hai slot meta (`open` rơi
//!   về meta cũ khi root mới hỏng, cây cũ đã bị COW dùng lại nên page nào của nó cũng có thể `Corrupt`), và `page` nằm trong
//!   các page đó. Tập page cây đọc thô từ file qua `vanta_btree::format`, SAU `open` (xem `Raw`). Hợp lệ thì dựng lại file
//!   (`REBUILD_CAP` lần; quá thì dừng sớm, vẫn xanh).
//! - `NoSpace` chỉ hợp lệ khi một khoảng đĩa đầy chồng lên `[bắt đầu thao tác, lúc nhận lỗi]`; commit hỏng không đổi trạng thái.
//! - Getter chạy chồng với commit: kết quả phải bằng giá trị ở MỘT trạng thái trong `[acked_d lúc bắt đầu, issued_d lúc xong]`.
//!   `range(r, limit)` cũng vậy, so với `BTreeMap::range` + `take(limit)` của trạng thái đó (một lượt scan thấy đúng MỘT trạng thái,
//!   kể cả scan dài chạy chồng nhiều commit liên tiếp: bắt E9, E13). Mỗi lần quét sau commit còn so `range` toàn vũ trụ với `states[D]`.
//! - Commit trộn ghi, xoá (`None`) và xoá cả khoảng (mở rộng thành xoá từng khoá của mô hình); ~1% value lớn đuôi dài tới
//!   `MAX_VALUE` (chuỗi overflow). Page overflow nằm trong tập page cây của oracle `Corrupt` (`raw_chain`).
//! - Cuối cùng, sau pha lỗi, vài commit sạch rồi crash process lần cuối: lần `open` đó kiểm mọi ack còn nguyên.
//!
//! Chế độ (rút theo seed): khoá dài (cây 3-4 tầng), vũ trụ khoá rất nhỏ (dùng lại page dày, `reuse`).
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::rc::Rc;

use vanta_btree::format::{
    Child, INLINE_MAX, MAX_VALUE, Meta, Node, OVF_CAP, Val, decode_meta, decode_overflow,
    decode_page,
};
use vanta_btree::{Engine, EngineError, KeyRange};
use vanta_rt::sim::{self, AzId, FaultEvent, Targets, create_machine, spawn_process_on};
use vanta_rt::sync::oneshot;
use vanta_rt::{
    Duration, File, Instant, IoBuf, MachineId, ProcessId, disk, now, process_alive, restart, sleep,
    spawn, spawn_in,
};
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, Workload};

use crate::kv_harness::below;

const PATH: &str = "eng-btree";
const PAGE: u64 = 4096;
/// Số lần dựng lại file tối đa trong một seed: quá thì dừng sớm (fault đĩa dày quá thì không còn gì để kiểm thêm).
const REBUILD_CAP: u32 = 8;
/// Số commit lùi tối đa mà oracle còn chấp nhận sau một lần `open` (cần có sector hỏng trong sổ).
const RETREAT_WINDOW: u64 = 8;
const GETTERS: usize = 3;
/// Số commit sạch sau pha lỗi trước lần crash kiểm cuối.
const CLEAN_COMMITS: u64 = 8;

pub const OK: u32 = vanta_btree::OK;
pub const E1: u32 = vanta_btree::E1;
pub const E2: u32 = vanta_btree::E2;
pub const E3: u32 = vanta_btree::E3;
pub const E4: u32 = vanta_btree::E4;
pub const E5: u32 = vanta_btree::E5;
pub const E6: u32 = vanta_btree::E6;
pub const E7: u32 = vanta_btree::E7;
pub const E8: u32 = vanta_btree::E8;
pub const E9: u32 = vanta_btree::E9;
pub const E10: u32 = vanta_btree::E10;
pub const E11: u32 = vanta_btree::E11;
pub const E12: u32 = vanta_btree::E12;
pub const E13: u32 = vanta_btree::E13;
pub const E14: u32 = vanta_btree::E14;

pub struct BtreeEngine<const B: u32>;

const fn name_of(b: u32) -> &'static str {
    match b {
        OK => "btree-engine",
        E1 => "btree-engine-e1",
        E2 => "btree-engine-e2",
        E3 => "btree-engine-e3",
        E4 => "btree-engine-e4",
        E5 => "btree-engine-e5",
        E6 => "btree-engine-e6",
        E7 => "btree-engine-e7",
        E8 => "btree-engine-e8",
        E9 => "btree-engine-e9",
        E10 => "btree-engine-e10",
        E11 => "btree-engine-e11",
        E12 => "btree-engine-e12",
        E13 => "btree-engine-e13",
        E14 => "btree-engine-e14",
        _ => panic!("bug lạ"),
    }
}

/// Value chia sẻ (`Rc`): mỗi commit sao cả mô hình, value 128 KiB không được sao theo.
type Map = BTreeMap<Vec<u8>, Rc<Vec<u8>>>;

/// Cấu hình khoá/giá trị của seed.
#[derive(Clone, Copy)]
struct Mode {
    span: u64,
    long_keys: bool,
    /// Số khoá tối đa mỗi batch.
    batch: u64,
}

impl Mode {
    fn draw() -> Mode {
        let long_keys = below(4) == 0;
        // Khoảng khoá rất nhỏ: mọi commit sửa lại gần như cả cây, page được nhả rồi dùng lại liên tục.
        let tiny = below(4) == 0;
        let span = match (tiny, long_keys) {
            (true, _) => 6 + below(7),
            (false, true) => 90 + below(60),
            (false, false) => 200 + below(300),
        };
        Mode {
            span,
            long_keys,
            batch: if tiny { 4 } else { 24 },
        }
    }

    fn key(&self, i: u64) -> Vec<u8> {
        let mut k = format!("k{i:06}").into_bytes();
        let len = if self.long_keys {
            300 + usize::try_from(i * 37 % 725).expect("small")
        } else {
            8 + usize::try_from(i % 40).expect("small")
        };
        k.resize(len, b'.');
        k
    }

    /// Value của khoá `i` ở commit `d`: ~1% lớn, đuôi dài log-đều từ ~0,5 KiB tới `MAX_VALUE` (chuỗi overflow 1..33 page).
    /// Nội dung phụ thuộc vị trí byte: hai page của một chuỗi không hoán đổi được mà không lộ.
    fn value(&self, d: u64, i: u64) -> Vec<u8> {
        let len = if below(100) == 0 {
            let b = 9 + below(9);
            usize::try_from((1u64 << b) - below(1 << (b - 1)))
                .expect("small")
                .clamp(INLINE_MAX + 1, MAX_VALUE)
        } else {
            let (lo, hi): (usize, usize) = if self.long_keys { (16, 48) } else { (16, 300) };
            lo + usize::try_from(below((hi - lo) as u64)).expect("small")
        };
        let salt = d ^ i.rotate_left(17);
        let mut v = Vec::with_capacity(len);
        v.extend_from_slice(&d.to_le_bytes());
        v.extend_from_slice(&i.to_le_bytes());
        v.resize(len.max(16), 0);
        for (j, b) in v.iter_mut().enumerate().skip(16) {
            *b = ((j as u64).wrapping_mul(0x9E37_79B9) >> 11) as u8 ^ salt as u8;
        }
        v.truncate(len.max(16));
        v
    }

    /// Một cận của khoảng đọc: chính khoá, tiền tố ngắn hơn của nó, hoặc khoá ngay sau nó.
    fn bound(&self) -> Vec<u8> {
        let i = below(self.span + 1);
        match below(3) {
            0 => self.key(i),
            1 => format!("k{i:06}").into_bytes(),
            _ => {
                let mut k = self.key(i);
                k.push(0);
                k
            }
        }
    }
}

/// Ảnh thô của file đọc qua `vanta_btree::format`, không qua engine: meta của từng slot (nếu giải mã được) và tập page mà
/// bước đi cây từ root của slot đó chạm tới (gồm cả page làm bước đi dừng: không đọc được, sai `page_no`/`write_gen`).
#[derive(Default)]
struct Raw {
    metas: [Option<Meta>; 2],
    trees: [BTreeSet<u64>; 2],
}

/// Đọc nguyên page `no`; `None` khi EIO hoặc file ngắn hơn.
async fn raw_read(f: &File, no: u64) -> Option<IoBuf> {
    let (r, buf) = f.read_at(IoBuf::zeroed(PAGE as usize), no * PAGE).await;
    (r == Ok(PAGE as usize)).then_some(buf)
}

/// Các page của chuỗi overflow từ `head` (dài `len` byte), kể cả page làm bước đi dừng; chặn bằng số page tối đa của `len`.
async fn raw_chain(f: &File, head: Child, len: u32, seen: &mut BTreeSet<u64>) {
    let mut cur = head;
    for _ in 0..(len as usize).div_ceil(OVF_CAP).max(1) {
        seen.insert(cur.no);
        let Some(buf) = raw_read(f, cur.no).await else {
            return;
        };
        match decode_overflow(&buf, true) {
            Ok(o) if o.no == cur.no && o.wgen == cur.wgen && o.next.no != 0 => cur = o.next,
            _ => return,
        }
    }
}

/// Các page đi từ `root` (cây và chuỗi overflow của mọi cell); chặn vòng bằng tập đã thăm.
async fn raw_tree(f: &File, root: Child) -> BTreeSet<u64> {
    let mut seen = BTreeSet::new();
    let mut stack = vec![root];
    while let Some(c) = stack.pop() {
        if !seen.insert(c.no) {
            continue;
        }
        let Some(buf) = raw_read(f, c.no).await else {
            continue;
        };
        let Ok(p) = decode_page(&buf, true) else {
            continue;
        };
        if p.no != c.no || p.wgen != c.wgen {
            continue;
        }
        match p.node {
            Node::Branch { kids, .. } => stack.extend(kids),
            Node::Leaf(es) => {
                for (_, v) in es {
                    if let Val::Overflow { len, head } = v {
                        raw_chain(f, head, len, &mut seen).await;
                    }
                }
            }
        }
    }
    seen
}

#[derive(Clone, Copy)]
struct Topo {
    m: MachineId,
    p: ProcessId,
}

struct Shared {
    mode: Mode,
    t: Topo,
    /// `--disable-fault process_crash`: crasher của workload không crash process (chỉ crash máy).
    no_process_crash: bool,
    /// Trạng thái của mọi commit còn có thể là kết quả hợp lệ của `open`: `D -> nội dung`.
    /// Mọi lần phát `D`, cũ tới mới. Hơn một phần tử khi một commit `D` bị bỏ dở (crash) rồi `open` thấy `D' < D` và phát lại `D`
    /// với batch khác: bản cũ vẫn có thể là cái bền (xem `scan`). Phần tử cuối là lần phát hiện hành.
    states: RefCell<BTreeMap<u64, Vec<Rc<Map>>>>,
    acked_d: Cell<u64>,
    issued_d: Cell<u64>,
    in_commit: Cell<bool>,
    commits: Cell<u64>,
    opens: Cell<u64>,
    /// Tăng mỗi lần `open` hoặc dựng lại: getter của lần trước bỏ qua kết quả đang dở.
    inc: Cell<u64>,
    rebuilds: Cell<u32>,
    give_up: Cell<bool>,
    stop: Cell<bool>,
    crash_stop: Cell<bool>,
    fin: Cell<bool>,
    bad: RefCell<Option<String>>,
    counters: RefCell<BTreeMap<&'static str, u64>>,
}

impl Shared {
    fn new(t: Topo, no_process_crash: bool) -> Shared {
        let mut st = BTreeMap::new();
        st.insert(0, vec![Rc::new(Map::new())]);
        Shared {
            mode: Mode::draw(),
            t,
            no_process_crash,
            states: RefCell::new(st),
            acked_d: Cell::new(0),
            issued_d: Cell::new(0),
            in_commit: Cell::new(false),
            commits: Cell::new(0),
            opens: Cell::new(0),
            inc: Cell::new(0),
            rebuilds: Cell::new(0),
            give_up: Cell::new(false),
            stop: Cell::new(false),
            crash_stop: Cell::new(false),
            fin: Cell::new(false),
            bad: RefCell::new(None),
            counters: RefCell::new(BTreeMap::new()),
        }
    }

    fn count(&self, k: &'static str) {
        *self.counters.borrow_mut().entry(k).or_insert(0) += 1;
    }

    /// Ghi vi phạm đầu tiên rồi dừng mọi thứ.
    fn fail(&self, m: String) {
        self.bad.borrow_mut().get_or_insert(m);
        self.stop.set(true);
    }

    /// `Corrupt{page}` của `get`/`commit` (cây đã qua `open`) có chính đáng không: sector của page đó hỏng theo sổ.
    fn damaged_page(&self, p: u64) -> bool {
        sim::disk_damaged(self.t.m, PATH, p * PAGE, (p + 1) * PAGE)
    }

    /// Ảnh thô của file ngay sau một `open` (xem `Raw`). `open` không ghi gì (ngoài `sync`; file mới thì không có gì để so) và
    /// đã quiesce nên không write mồ côi nào còn bay: ảnh và sổ lúc này chính là cái `open` đã thấy.
    async fn raw(&self) -> Raw {
        let Ok(f) = disk::open(PATH, false) else {
            return Raw::default();
        };
        let mut raw = Raw::default();
        for s in 0..2 {
            raw.metas[s] = match raw_read(&f, s as u64).await {
                Some(b) => decode_meta(s as u64, &b),
                None => None,
            };
            if let Some(m) = raw.metas[s] {
                raw.trees[s] = raw_tree(
                    &f,
                    Child {
                        no: m.root,
                        wgen: m.root_gen,
                    },
                )
                .await;
            }
        }
        raw
    }

    /// Sổ có sector hỏng còn sống ở page meta 0/1 hoặc ở một page nào đó của một trong hai cây?
    fn any_damage(&self, raw: &Raw) -> bool {
        self.damaged_page(0)
            || self.damaged_page(1)
            || raw.trees.iter().flatten().any(|&p| self.damaged_page(p))
    }

    /// `Corrupt{page}` của `open` có chính đáng không.
    async fn open_corrupt_ok(&self, page: u64) -> bool {
        let raw = self.raw().await;
        (page < 2 || raw.trees.iter().any(|t| t.contains(&page))) && self.any_damage(&raw)
    }

    /// `open` trả `D = d` mà `acked_d > d`: slot của một commit đã ack phải có meta hoặc một page thuộc cây của nó bị hỏng theo
    /// sổ. Lùi 1 commit: slot không giữ `d`. Lùi >= 2: cả hai slot (commit `d+2` đã ghi vào đúng slot giữ `d`).
    async fn retreat_ok(&self, d: u64) -> bool {
        let raw = self.raw().await;
        let Some(kept) = (0..2).find(|&s| raw.metas[s].is_some_and(|m| m.d == d)) else {
            return self.any_damage(&raw);
        };
        // Lùi >= 2 commit: commit `d+2` ghi meta vào đúng slot đang giữ `d` (cùng chẵn lẻ), write meta của nó bị chuyển hướng/mất
        // thì slot đó vẫn giữ `d` còn hợp lệ, `d+1` thì bị engine tái dùng page (tin `d+2` đã bền) mà làm hỏng cây. Nên cả hai
        // slot đều là chỗ của một commit đã ack.
        let lost: &[usize] = if self.acked_d.get() - d >= 2 {
            &[0, 1]
        } else if kept == 0 {
            &[1]
        } else {
            &[0]
        };
        lost.iter().any(|&s| {
            self.damaged_page(s as u64) || raw.trees[s].iter().any(|&p| self.damaged_page(p))
        })
    }

    /// Có khoảng đĩa đầy nào chồng lên `[t0, bây giờ]` không?
    fn full_since(&self, t0: Instant) -> bool {
        let n = now();
        sim::disk_full_log(self.t.m)
            .iter()
            .any(|s| s.start <= n && s.end.is_none_or(|e| e >= t0))
    }

    /// Xoá file, mô hình về rỗng. `false` = quá `REBUILD_CAP`: dừng sớm.
    fn rebuild(&self) -> bool {
        self.count("rebuild");
        self.rebuilds.set(self.rebuilds.get() + 1);
        self.inc.set(self.inc.get() + 1);
        if self.rebuilds.get() > REBUILD_CAP {
            self.give_up.set(true);
            self.stop.set(true);
            return false;
        }
        let _ = disk::remove(PATH);
        let _ = disk::sync_dir();
        self.states.borrow_mut().clear();
        self.states
            .borrow_mut()
            .insert(0, vec![Rc::new(Map::new())]);
        self.acked_d.set(0);
        self.issued_d.set(0);
        true
    }
}

async fn engine_task<const B: u32>(sh: Rc<Shared>) {
    // Chờ `Rc<Engine>` của lần mở này; vòng ngoài mở lại khi dựng lại file.
    while !sh.stop.get() {
        let t0 = now();
        let e = match Engine::<B>::open(PATH).await {
            Ok(e) => Rc::new(e),
            Err(EngineError::NoSpace) => {
                if !sh.full_since(t0) {
                    sh.fail("open: NoSpace khi không có khoảng đĩa đầy".into());
                    return;
                }
                sh.count("nospace_open");
                sleep(Duration::from_millis(2)).await;
                continue;
            }
            Err(EngineError::Corrupt { page }) => {
                if !sh.open_corrupt_ok(page).await {
                    sh.fail(format!(
                        "open: Corrupt{{page {page}}} mà sổ fault không báo hỏng meta hay cây của slot nào"
                    ));
                    return;
                }
                sh.count("corrupt_open");
                if !sh.rebuild() {
                    return;
                }
                continue;
            }
            Err(EngineError::Io(x)) => {
                sh.fail(format!("open: Io({x:?})"));
                return;
            }
        };
        sh.inc.set(sh.inc.get() + 1);
        match verify_open(&sh, &e).await {
            Verify::Go => {}
            Verify::Reopen => continue,
            Verify::Stop => return,
        }
        let me = sh.inc.get();
        for _ in 0..GETTERS {
            let _ = spawn(getter(Rc::clone(&sh), Rc::clone(&e), me));
        }
        writer(&sh, &e, me).await;
    }
}

enum Verify {
    Go,
    /// Hỏng thật ở page sống, đã dựng lại file: mở lại.
    Reopen,
    /// Đã `fail` hoặc quá `REBUILD_CAP`.
    Stop,
}

/// Kiểm sau `open`: `D` hợp lệ và mọi khoá đọc ra đúng nội dung của `states[D]`.
async fn verify_open<const B: u32>(sh: &Rc<Shared>, e: &Engine<B>) -> Verify {
    let d = e.durable_point();
    let known = sh.states.borrow().get(&d).cloned();
    let Some(want) = known else {
        sh.fail(format!(
            "open: D={d} chưa từng được commit (ack {}, đã phát {})",
            sh.acked_d.get(),
            sh.issued_d.get()
        ));
        return Verify::Stop;
    };
    if d < sh.acked_d.get() {
        if sh.retreat_ok(d).await {
            sh.count("retreat");
        } else {
            sh.fail(format!(
                "open: D lùi {d} < {} đã ack mà sổ fault không báo hỏng meta hay cây của slot mới hơn",
                sh.acked_d.get()
            ));
            return Verify::Stop;
        }
    } else if d > sh.acked_d.get() {
        sh.count("inflight_durable");
    }
    match scan(sh, e, &want, d).await {
        Scan::Ok(m) => {
            // Từ đây `D` chỉ còn một nội dung: cái engine vừa đọc ra.
            sh.states.borrow_mut().insert(d, vec![m]);
        }
        Scan::Failed => return Verify::Stop,
        Scan::Corrupt => {
            sh.count("corrupt_scan");
            return if sh.rebuild() {
                Verify::Reopen
            } else {
                Verify::Stop
            };
        }
    }
    // Giữ thêm một cửa sổ: meta khởi động của chính `open` này có thể bị misdirect, khi đó lần `open` sau thấy meta cũ hơn.
    sh.states
        .borrow_mut()
        .retain(|k, _| *k + RETREAT_WINDOW >= d);
    sh.acked_d.set(d);
    sh.issued_d.set(d);
    sh.opens.set(sh.opens.get() + 1);
    sh.count("open");
    Verify::Go
}

enum Scan {
    /// Trạng thái trong `want` khớp mọi khoá và `range` toàn vũ trụ.
    Ok(Rc<Map>),
    Corrupt,
    Failed,
}

/// `Corrupt{page}` của một lần đọc (cây đã qua `open`): chính đáng khi sổ báo hỏng; không thì `fail`. `true` = chính đáng.
fn corrupt_ok(sh: &Shared, what: &str, page: u64) -> bool {
    let ok = sh.damaged_page(page);
    if !ok {
        sh.fail(format!(
            "{what}: Corrupt{{page {page}}} mà sổ fault không báo hỏng"
        ));
    }
    ok
}

fn same(got: Option<&Vec<u8>>, want: Option<&Rc<Vec<u8>>>) -> bool {
    got == want.map(|v| &**v)
}

/// `got` có đúng bằng `BTreeMap::range(b..e).take(limit)` của `m` không (`b >= e` là rỗng).
fn range_eq(m: &Map, b: &[u8], e: &[u8], limit: usize, got: &[(Vec<u8>, Vec<u8>)]) -> bool {
    if b >= e {
        return got.is_empty();
    }
    let mut want = m
        .range::<[u8], _>((Bound::Included(b), Bound::Excluded(e)))
        .take(limit);
    got.iter()
        .all(|(k, v)| want.next().is_some_and(|(wk, wv)| wk == k && **wv == *v))
        && want.next().is_none()
}

/// Cả vũ trụ khoá (mọi khoá bắt đầu bằng `k`).
fn full() -> KeyRange {
    KeyRange::new(Vec::new(), vec![0xff; 2])
}

/// Đọc mọi khoá của vũ trụ (từng `get`, rồi một `range` toàn vũ trụ) và so với `want` (các lần phát của một `D`): phải còn
/// ít nhất MỘT trạng thái khớp trọn vẹn cả snapshot, không trộn khoá của hai lần phát.
async fn scan<const B: u32>(sh: &Shared, e: &Engine<B>, want: &[Rc<Map>], d: u64) -> Scan {
    let mut alive: Vec<&Rc<Map>> = want.iter().collect();
    for i in 0..sh.mode.span {
        let k = sh.mode.key(i);
        match e.get(&k).await {
            Ok(v) => {
                alive.retain(|m| same(v.as_ref(), m.get(&k)));
                if alive.is_empty() {
                    sh.fail(format!("scan: khoá {i} sai nội dung (D={d})"));
                    return Scan::Failed;
                }
            }
            Err(EngineError::Corrupt { page }) => {
                return if corrupt_ok(sh, "scan", page) {
                    Scan::Corrupt
                } else {
                    Scan::Failed
                };
            }
            Err(x) => {
                sh.fail(format!("scan: lỗi {x:?}"));
                return Scan::Failed;
            }
        }
    }
    let r = full();
    match e.range(&r, usize::MAX).await {
        Ok(got) => {
            alive.retain(|m| range_eq(m, &r.begin, &r.end, usize::MAX, &got));
            if alive.is_empty() {
                sh.fail(format!(
                    "scan: range toàn vũ trụ lệch mô hình (D={d}, {} khoá)",
                    got.len()
                ));
                return Scan::Failed;
            }
        }
        Err(EngineError::Corrupt { page }) => {
            return if corrupt_ok(sh, "scan range", page) {
                Scan::Corrupt
            } else {
                Scan::Failed
            };
        }
        Err(x) => {
            sh.fail(format!("scan range: lỗi {x:?}"));
            return Scan::Failed;
        }
    }
    sh.count("scan");
    Scan::Ok(Rc::clone(alive[0]))
}

fn range_has(sh: &Shared, lo: u64, hi: u64, k: &[u8], v: Option<&Vec<u8>>) -> bool {
    sh.states
        .borrow()
        .range(lo..=hi)
        .any(|(_, ms)| same(v, ms.last().and_then(|m| m.get(k))))
}

/// Kết quả `range` bằng kết quả của MỘT trạng thái trong `[lo, hi]`.
fn range_has_all(
    sh: &Shared,
    (lo, hi): (u64, u64),
    r: &KeyRange,
    limit: usize,
    got: &[(Vec<u8>, Vec<u8>)],
) -> bool {
    sh.states.borrow().range(lo..=hi).any(|(_, ms)| {
        ms.last()
            .is_some_and(|m| range_eq(m, &r.begin, &r.end, limit, got))
    })
}

/// Một lần đọc `range` của getter: scan dài (cả vũ trụ) 1/4, còn lại khoảng ngẫu nhiên với `limit` nhỏ hoặc không giới hạn.
async fn range_op<const B: u32>(sh: &Shared, e: &Engine<B>, me: u64) -> bool {
    let long = below(4) == 0;
    let (r, limit) = if long {
        (full(), usize::MAX)
    } else {
        (
            KeyRange::new(sh.mode.bound(), sh.mode.bound()),
            [1, 2, 5, 17, usize::MAX][usize::try_from(below(5)).expect("small")],
        )
    };
    let lo = sh.acked_d.get();
    let got = e.range(&r, limit).await;
    if sh.inc.get() != me {
        return true;
    }
    let hi = sh.issued_d.get();
    match got {
        Ok(got) => {
            if !range_has_all(sh, (lo, hi), &r, limit, &got) {
                sh.fail(format!(
                    "range: {} khoá (limit {limit}, khoảng {}..{}) không khớp trạng thái nào trong D {lo}..={hi}",
                    got.len(),
                    r.begin.len(),
                    r.end.len()
                ));
                return false;
            }
            sh.count(if long { "range_long" } else { "range" });
        }
        Err(EngineError::Corrupt { page }) => {
            if !corrupt_ok(sh, "range", page) {
                return false;
            }
            sh.count("corrupt_get");
        }
        Err(x) => {
            sh.fail(format!("range: lỗi {x:?}"));
            return false;
        }
    }
    true
}

async fn getter<const B: u32>(sh: Rc<Shared>, e: Rc<Engine<B>>, me: u64) {
    while !sh.stop.get() && sh.inc.get() == me {
        if below(3) == 0 {
            if !range_op(&sh, &e, me).await {
                return;
            }
            sleep(Duration::from_micros(100 + below(900))).await;
            continue;
        }
        let i = below(sh.mode.span);
        let k = sh.mode.key(i);
        let lo = sh.acked_d.get();
        let r = e.get(&k).await;
        if sh.inc.get() != me {
            return;
        }
        let hi = sh.issued_d.get();
        match r {
            Ok(v) => {
                if !range_has(&sh, lo, hi, &k, v.as_ref()) {
                    sh.fail(format!(
                        "get: khoá {i} không khớp trạng thái nào trong D {lo}..={hi}"
                    ));
                    return;
                }
                sh.count("get");
            }
            Err(EngineError::Corrupt { page }) => {
                if !corrupt_ok(&sh, "get", page) {
                    return;
                }
                sh.count("corrupt_get");
            }
            Err(x) => {
                sh.fail(format!("get: lỗi {x:?}"));
                return;
            }
        }
        sleep(Duration::from_micros(100 + below(900))).await;
    }
}

/// Vòng commit của một lần mở. Trở về khi dừng, hoặc khi commit báo `Corrupt` hợp lệ (dựng lại file).
async fn writer<const B: u32>(sh: &Rc<Shared>, e: &Engine<B>, me: u64) {
    let mode = sh.mode;
    let mut n = 0u64;
    while !sh.stop.get() && sh.inc.get() == me {
        n += 1;
        let acked = sh.acked_d.get();
        let base = sh.states.borrow()[&acked]
            .last()
            .expect("có lần phát")
            .clone();
        let d = acked + 1;
        let mut edits: BTreeMap<Vec<u8>, Option<Rc<Vec<u8>>>> = BTreeMap::new();
        for _ in 0..=below(mode.batch) {
            let i = below(mode.span);
            let v = (below(5) != 0).then(|| Rc::new(mode.value(d, i)));
            if v.as_ref().is_some_and(|v| v.len() > INLINE_MAX) {
                sh.count("big_value");
            }
            edits.insert(mode.key(i), v);
        }
        if below(12) == 0 {
            // Xoá cả khoảng: mọi khoá của mô hình trong `[key(a), key(b))`, để gỡ page rỗng nhiều tầng.
            let (a, b) = (below(mode.span), below(mode.span));
            let (lo, hi) = (mode.key(a.min(b)), mode.key(a.max(b)));
            for (k, _) in base.range(lo..hi) {
                edits.insert(k.clone(), None);
            }
            sh.count("range_delete");
        }
        let mut next = (*base).clone();
        let batch: Vec<_> = edits
            .into_iter()
            .map(|(k, v)| {
                match &v {
                    Some(v) => next.insert(k.clone(), Rc::clone(v)),
                    None => next.remove(&k),
                };
                (k, v.map(|v| (*v).clone()))
            })
            .collect();
        sh.states
            .borrow_mut()
            .entry(d)
            .or_default()
            .push(Rc::new(next));
        sh.issued_d.set(d);
        sh.in_commit.set(true);
        let t0 = now();
        let r = e.commit(&batch, d).await;
        sh.in_commit.set(false);
        match r {
            Ok(()) => {
                sh.acked_d.set(d);
                sh.commits.set(sh.commits.get() + 1);
                sh.count("commit");
            }
            Err(x) => {
                // Commit hỏng không đổi trạng thái: bỏ trạng thái đã phát.
                // Chỉ bỏ lần phát vừa hỏng; lần phát cũ của `d` (nếu có) vẫn là ứng viên.
                let mut st = sh.states.borrow_mut();
                let ms = st.get_mut(&d).expect("vừa phát");
                ms.pop();
                if ms.is_empty() {
                    st.remove(&d);
                }
                drop(st);
                sh.issued_d.set(acked);
                match x {
                    EngineError::NoSpace if sh.full_since(t0) => sh.count("nospace_commit"),
                    EngineError::Corrupt { page } if sh.damaged_page(page) => {
                        sh.count("corrupt_commit");
                        let _ = sh.rebuild();
                        return;
                    }
                    other => {
                        sh.fail(format!(
                            "commit: lỗi {other:?} không có lý do trong sổ fault"
                        ));
                        return;
                    }
                }
            }
        }
        // Đọc lại vài khoá ngay sau commit (và định kỳ quét toàn bộ): bắt page ghi hụt mà engine tưởng đã xong.
        let want_d = sh.acked_d.get();
        let want = vec![
            sh.states.borrow()[&want_d]
                .last()
                .expect("có lần phát")
                .clone(),
        ];
        if n.is_multiple_of(8) || below(6) == 0 {
            match scan(sh, e, &want, want_d).await {
                Scan::Ok(_) => {}
                Scan::Failed => return,
                Scan::Corrupt => {
                    sh.count("corrupt_scan");
                    let _ = sh.rebuild();
                    return;
                }
            }
        }
        sleep(Duration::from_micros(below(400))).await;
    }
}

/// Dựng lại process `P` nếu chết (crash do driver, crasher, hoặc `crash_self` của engine).
fn revive<const B: u32>(sh: &Rc<Shared>) {
    if !process_alive(sh.t.p) {
        let _ = restart(sh.t.p);
        let _ = spawn_in(sh.t.p, engine_task::<B>(Rc::clone(sh)));
    }
}

/// Crash nhắm vào giữa commit (70%): process (rồi `open` ngay khi zombie còn bay) hoặc cả máy.
async fn crasher<const B: u32>(sh: Rc<Shared>) {
    while !sh.crash_stop.get() && !sh.stop.get() {
        sleep(Duration::from_millis(40 + below(220))).await;
        if sh.crash_stop.get() {
            break;
        }
        if below(10) < 7 {
            let mut waited = 0;
            while !sh.in_commit.get() && waited < 400 {
                sleep(Duration::from_micros(100)).await;
                waited += 1;
            }
            sleep(Duration::from_micros(below(2_500))).await;
        }
        // Vẫn rút `below(10)` khi bị ablation: lịch rng của các nhánh còn lại không đổi.
        if below(10) < 6 && !sh.no_process_crash {
            sh.count("crash_process");
            let _ = sim::crash_process(sh.t.p);
        } else {
            sh.count("crash_machine");
            let _ = sim::crash_machine(sh.t.m);
            let _ = sim::restart_machine(sh.t.m);
        }
        revive::<B>(&sh);
    }
}

#[derive(Default)]
pub struct History {
    counters: Vec<(&'static str, u64)>,
    bad: Option<String>,
    heal_ok: bool,
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        h.write_u64(self.counters.len() as u64);
        for (k, v) in &self.counters {
            h.write_bytes(k.as_bytes());
            h.write_u64(*v);
        }
        self.bad.feed(h);
        h.write_u64(u64::from(self.heal_ok));
    }
}

impl<const B: u32> Workload for BtreeEngine<B> {
    type History = History;
    const NAME: &'static str = name_of(B);
    // Mỗi `open` tốn ~128ms ảo (quiesce `ZOMBIE_MAX`): cửa sổ phải đủ cho vài chục lần crash và `open`.
    const FAULT_WINDOW: Duration = Duration::from_millis(3_000);
    // Hiệu chỉnh từ `vsim run --workload btree-engine --faults off --seeds 0..1000` (xem docs/bug-catalog.md).
    const HEAL_BASE: Duration = Duration::from_millis(350);
    const DISK_FAULT_PREFIX: &'static str = "eng-";

    async fn run(ctx: Ctx) -> History {
        let m = create_machine(AzId(0)).expect("root alive");
        let p = spawn_process_on(m).expect("up");
        let sh = Rc::new(Shared::new(Topo { m, p }, ctx.no_process_crash));
        let _ = spawn_in(p, engine_task::<B>(Rc::clone(&sh)));
        // Giám sát: bắt process tự crash (`crash_self`) và dựng lại sau mọi crash.
        {
            let sh = Rc::clone(&sh);
            let _ = spawn(async move {
                while !sh.fin.get() {
                    sleep(Duration::from_micros(300)).await;
                    revive::<B>(&sh);
                }
            });
        }
        let _ = spawn(crasher::<B>(Rc::clone(&sh)));
        let sh2 = Rc::clone(&sh);
        ctx.fault_phase(
            Targets {
                machines: vec![m],
                processes: vec![p],
            },
            move |ev| {
                if let FaultEvent::MachineCrash(mm) = ev {
                    let _ = sim::restart_machine(mm);
                }
                revive::<B>(&sh2);
            },
        )
        .await;
        sh.crash_stop.set(true);
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let shw = Rc::clone(&sh);
        let _ = spawn(async move {
            let mark = shw.commits.get();
            while shw.commits.get() < mark + CLEAN_COMMITS && !shw.stop.get() {
                sleep(Duration::from_micros(500)).await;
            }
            if !shw.stop.get() {
                // Lần kiểm cuối: crash process rồi chờ `open` mới kiểm mọi ack.
                let o = shw.opens.get();
                let _ = sim::crash_process(shw.t.p);
                revive::<B>(&shw);
                while shw.opens.get() == o && !shw.stop.get() {
                    sleep(Duration::from_micros(500)).await;
                }
            }
            let _ = done_tx.send(());
        });
        let heal = ctx.heal_phase(Box::pin(done_rx)).await;
        sh.stop.set(true);
        sh.fin.set(true);
        let mut c: Vec<(&'static str, u64)> =
            sh.counters.borrow().iter().map(|(k, v)| (*k, *v)).collect();
        c.push(("rebuild_cap_hit", u64::from(sh.give_up.get())));
        let bad = sh.bad.borrow().clone();
        History {
            counters: c,
            bad,
            heal_ok: heal.is_some(),
        }
    }

    fn check(h: &History) -> Verdict {
        if let Some(m) = &h.bad {
            return Verdict::SafetyViolation(m.clone());
        }
        if !h.heal_ok {
            return Verdict::LivenessViolation("không xong trong ngân sách heal".into());
        }
        Verdict::Pass
    }

    fn stats(h: &History) -> Vec<(&'static str, u64)> {
        h.counters.clone()
    }
}
