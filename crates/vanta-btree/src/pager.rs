//! Pager: file, cache page đã giải mã, cấp page, vé đọc và hàng chờ nhả page. Mọi trạng thái nằm trong `Inner` sau
//! `Cell`/`RefCell`; không có `borrow` nào sống qua `await` (ADR-0018 E-10).
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use vanta_io::IoBuf;
use vanta_rt::{File, IoError};

use crate::meta::Meta;
use crate::page::{Child, Node, PAGE, Page, decode};
use crate::{E1, E2, E3, E4, E6, E9, EngineError};

pub(crate) const CACHE_PAGES: usize = 256;
/// Cache nhỏ khi `buggify!()` nổ lúc `open`: ép đường đọc từ đĩa.
pub(crate) const CACHE_PAGES_TINY: usize = 3;

pub(crate) fn io(e: IoError) -> EngineError {
    match e {
        IoError::NoSpace => EngineError::NoSpace,
        e => EngineError::Io(e),
    }
}

struct Cache {
    map: BTreeMap<u64, (u64, Rc<Page>)>,
    tick: u64,
    cap: usize,
}

pub(crate) struct Inner<const B: u32> {
    pub file: Rc<File>,
    pub meta: Cell<Meta>,
    cache: RefCell<Cache>,
    /// Page dùng lại được ngay (không cây nào, không vé nào giữ).
    pub free: RefCell<BTreeSet<u64>>,
    /// `(seq của meta cũ nhất còn thấy page, page)`: chờ vé của mọi root `<= seq` trả (E-7).
    limbo: RefCell<Vec<(u64, Vec<u64>)>>,
    /// `seq` của root -> số vé đang giữ nó.
    tickets: RefCell<BTreeMap<u64, u32>>,
    pub committing: Cell<bool>,
    /// Sàn `seq`: commit kế dùng `seq` lớn hơn nó. Khởi đầu (từ `open`) = lớn nhất của mọi `seq` meta hợp lệ và mọi
    /// `write_gen` còn trên đĩa; sau đó = `seq` lớn nhất mà một commit đã bắt đầu ghi page (dù hỏng hay bị huỷ). Page dở
    /// dang của các lần đó mang `write_gen` ấy: dùng lại `seq` thì lost write ở page trùng số lọt qua kiểm E-3.
    pub burned: Cell<u64>,
}

/// Vé đọc: giữ root `seq` cho tới khi drop (kể cả future bị huỷ).
pub(crate) struct Ticket<const B: u32> {
    inner: Rc<Inner<B>>,
    seq: u64,
}

impl<const B: u32> Drop for Ticket<B> {
    fn drop(&mut self) {
        {
            let mut t = self.inner.tickets.borrow_mut();
            if let Some(n) = t.get_mut(&self.seq) {
                *n -= 1;
                if *n == 0 {
                    t.remove(&self.seq);
                }
            }
        }
        self.inner.flush_limbo();
    }
}

impl<const B: u32> Inner<B> {
    pub fn new(file: Rc<File>, meta: Meta, cache_cap: usize) -> Self {
        Inner {
            file,
            meta: Cell::new(meta),
            cache: RefCell::new(Cache {
                map: BTreeMap::new(),
                tick: 0,
                cap: cache_cap,
            }),
            free: RefCell::default(),
            limbo: RefCell::default(),
            tickets: RefCell::default(),
            committing: Cell::new(false),
            burned: Cell::new(0),
        }
    }

    /// Lấy vé và root hiện hành trong MỘT bước đồng bộ (không `await` giữa chừng).
    pub fn ticket(self: &Rc<Self>) -> (Ticket<B>, Child) {
        let m = self.meta.get();
        *self.tickets.borrow_mut().entry(m.seq).or_insert(0) += 1;
        let t = Ticket {
            inner: Rc::clone(self),
            seq: m.seq,
        };
        (
            t,
            Child {
                no: m.root,
                wgen: m.root_gen,
            },
        )
    }

    /// Nhả page vào tập trống khi không còn vé nào của root `<= bound`. E9 bỏ qua vé.
    pub fn flush_limbo(&self) {
        let min = if B == E9 {
            u64::MAX
        } else {
            self.tickets
                .borrow()
                .first_key_value()
                .map_or(u64::MAX, |(s, _)| *s)
        };
        let mut limbo = self.limbo.borrow_mut();
        let n = limbo.partition_point(|(bound, _)| *bound < min);
        let mut free = self.free.borrow_mut();
        for (_, pages) in limbo.drain(..n) {
            free.extend(pages);
        }
    }

    pub fn defer_free(&self, bound: u64, pages: Vec<u64>) {
        self.limbo.borrow_mut().push((bound, pages));
        self.flush_limbo();
    }

    pub fn cache_put(&self, p: Rc<Page>) {
        let mut c = self.cache.borrow_mut();
        c.tick += 1;
        let t = c.tick;
        c.map.insert(p.no, (t, p));
        while c.map.len() > c.cap {
            let Some(old) = c.map.iter().min_by_key(|(_, (t, _))| *t).map(|(no, _)| *no) else {
                break;
            };
            c.map.remove(&old);
        }
    }

    fn cache_get(&self, no: u64) -> Option<Rc<Page>> {
        let mut c = self.cache.borrow_mut();
        c.tick += 1;
        let t = c.tick;
        c.map.get_mut(&no).map(|e| {
            e.0 = t;
            Rc::clone(&e.1)
        })
    }

    /// Đọc một page cây qua con trỏ `(no, wgen)` (E-3). Cache hit cũng kiểm `write_gen`.
    pub async fn read_node(&self, no: u64, wgen: u64) -> Result<Rc<Page>, EngineError> {
        if let Some(p) = self.cache_get(no) {
            return if p.wgen == wgen || B == E3 {
                Ok(p)
            } else {
                Err(EngineError::Corrupt { page: no })
            };
        }
        let (r, buf) = self
            .file
            .read_at(IoBuf::zeroed(PAGE), no * PAGE as u64)
            .await;
        let page = match r {
            Ok(PAGE) => decode(&buf, B != E1).map_err(|_| EngineError::Corrupt { page: no })?,
            Ok(_) => return Err(EngineError::Corrupt { page: no }),
            // E6: nuốt lỗi đọc, coi như page rỗng.
            Err(IoError::Io(_)) if B == E6 => Page {
                no,
                wgen,
                node: Node::Leaf(Vec::new()),
            },
            Err(IoError::Io(_)) => return Err(EngineError::Corrupt { page: no }),
            Err(e) => return Err(io(e)),
        };
        if (page.no != no && B != E2) || (page.wgen != wgen && B != E3) {
            return Err(EngineError::Corrupt { page: no });
        }
        let p = Rc::new(page);
        self.cache_put(Rc::clone(&p));
        Ok(p)
    }

    /// Nhả page cũ của cây đang COW. E4: vào tập trống NGAY (trước khi meta mới bền).
    pub fn retire(&self, plan: &mut Plan, no: u64) {
        if B == E4 {
            self.free.borrow_mut().insert(no);
        } else {
            plan.freed.push(no);
        }
    }

    /// Cấp page: tập trống trước, rồi nối dài file.
    pub fn alloc(&self, plan: &mut Plan) -> u64 {
        if let Some(p) = self.free.borrow_mut().pop_first() {
            plan.reused.push(p);
            return p;
        }
        plan.next += 1;
        plan.next - 1
    }
}

/// Kế hoạch của một commit: page đã cấp, page mới (bẩn), page cây cũ bị thay.
pub(crate) struct Plan {
    pub seq: u64,
    /// Page nối dài tiếp theo (khởi đầu `page_count` của meta cũ).
    pub next: u64,
    pub reused: Vec<u64>,
    pub dirty: Vec<Rc<Page>>,
    pub freed: Vec<u64>,
}

impl Plan {
    pub fn new(seq: u64, page_count: u64) -> Self {
        Plan {
            seq,
            next: page_count,
            reused: Vec::new(),
            dirty: Vec::new(),
            freed: Vec::new(),
        }
    }
}
