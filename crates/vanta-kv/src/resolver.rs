//! Resolver (ADR-0006, ADR-0015 V2/V4, plan M1 phase 04).
//!
//! `StepMap` là hàm bậc thang từ key tới version của write cuối cùng. `Resolver` là vai trò: nhận batch `(prev, v,
//! txns)` theo thứ tự chuỗi, xử lý từng transaction theo `idx` (V4) rồi trả một `Decision` mỗi transaction:
//! 1. `rv < oldest` ⇒ `TooOld`;
//! 2. read range giao write ở version `> rv` ⇒ `Conflict`. Write của transaction đứng trước trong cùng batch đã được
//!    chấp nhận mang version `v > rv` và đã nằm trong `StepMap`, nên cùng một phép kiểm phủ cả hai ca;
//! 3. còn lại ⇒ `Accepted`, ghi write range với version `v`.
//!
//! Dedupe (V2): proxy chỉ có một batch đang bay nên resolver chỉ giữ MỘT kết quả, cùng nội dung của batch đó. Retry
//! trùng `(prev, v, txns)` trả lại đúng kết quả cũ, không chạy lại (chạy lại sẽ tự xung đột với write của chính nó).
//! Mọi batch khác mà không nối đúng vào chuỗi (cùng `v` khác nội dung, `v` cũ hơn, `prev` không khớp version cuối) bị
//! từ chối tường minh, kể cả `prev` vượt version cuối: như log (`AppendGap`), không chờ, vì M1 có một proxy duy nhất
//! nên batch tới sớm hơn chuỗi chỉ có thể là bug.
use std::cell::{Cell, RefCell};
use std::rc::Rc;

use std::collections::BTreeMap;
use std::ops::Bound;

use vanta_rt::Listener;

use crate::BugFlags;
use crate::msg::{RsReq, RsResp};
use crate::rpc::serve;
use crate::types::{ConflictTxn, Decision, Key, KeyRange, Version};

/// Cửa sổ `too_old`: 5 s giả lập = 5·10^6 version (ADR-0015 V1: 1 version = 1 µs). Heartbeat của proxy (V3, 100 ms)
/// giữ `committed_version`, tức GRV, trong cửa sổ khi hệ rảnh.
pub const WINDOW: Version = 5_000_000;
/// Số biên tối thiểu trước khi `expire` chạy; sau mỗi lần chạy ngưỡng thành gấp đôi số biên còn lại, nên `expire`
/// (O(số biên)) không chạy trên mỗi batch và bộ nhớ không quá ~2 lần số bậc còn sống.
const EXPIRE_MIN: usize = 4096;

/// Hàm bậc thang `key -> version`: entry `(b, v)` nghĩa là mọi key trong `[b, b_kế)` có write cuối ở version `v`.
/// Biên đầu tiên luôn là key rỗng (không bao giờ bị xoá), nên mọi key đều thuộc đúng một bậc; version `0` là "chưa ai
/// ghi, hoặc đã quá cũ để còn quan trọng".
///
/// Không có hai bậc kề nhau cùng giá trị sau `expire`; `insert` không gộp (gộp lúc đó tốn thêm một lần tra mỗi đầu
/// range mà `expire` chạy định kỳ làm gọn hơn).
pub struct StepMap {
    steps: BTreeMap<Key, Version>,
}

impl Default for StepMap {
    fn default() -> Self {
        StepMap {
            steps: BTreeMap::from([(Key::new(), 0)]),
        }
    }
}

impl StepMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Số biên (số bậc), để quyết định lúc nào `expire`.
    fn len(&self) -> usize {
        self.steps.len()
    }

    /// Version của bậc chứa `k`.
    fn at(&self, k: &[u8]) -> Version {
        *self
            .steps
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(k)))
            .next_back()
            .expect("biên key rỗng luôn có")
            .1
    }

    /// Version của các bậc giao `r`, từ bậc chứa `r.begin` tới bậc cuối có biên `< r.end`. `r` PHẢI không rỗng.
    fn over(&self, r: &KeyRange) -> impl Iterator<Item = Version> {
        let first = self
            .steps
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(r.begin.as_slice())))
            .next_back()
            .expect("biên key rỗng luôn có")
            .0;
        self.steps
            .range::<Key, _>((Bound::Included(first), Bound::Excluded(&r.end)))
            .map(|(_, v)| *v)
    }

    /// Version lớn nhất của các bậc giao `r` (0 nếu `r` rỗng).
    pub fn max_version(&self, r: &KeyRange) -> Version {
        if r.is_empty() {
            return 0;
        }
        self.over(r).max().unwrap_or(0)
    }

    /// Có write nào giao `r` ở version `> rv` không (read range của transaction đọc tại `rv`).
    pub fn conflicts(&self, r: &KeyRange, rv: Version) -> bool {
        !r.is_empty() && self.over(r).any(|v| v > rv)
    }

    /// Đặt `[r.begin, r.end)` = `v`; ngoài `r` giữ nguyên. `r` rỗng thì không làm gì.
    pub fn insert(&mut self, r: &KeyRange, v: Version) {
        if r.is_empty() {
            return;
        }
        // Giá trị tại `end` phải đọc TRƯỚC khi xoá biên trong (b, e): có thể nó đến từ một biên sắp bị xoá.
        let at_end = self.at(&r.end);
        self.insert_with(r, v, at_end);
    }

    /// `insert` với giá trị tại `r.end` do người gọi đã đọc trước (`at_end`).
    fn insert_with(&mut self, r: &KeyRange, v: Version, at_end: Version) {
        if r.is_empty() {
            return;
        }
        self.steps
            .extract_if(
                (Bound::Excluded(&r.begin), Bound::Excluded(&r.end)),
                |_, _| true,
            )
            .for_each(drop);
        self.steps.entry(r.end.clone()).or_insert(at_end);
        self.steps.insert(r.begin.clone(), v);
    }

    /// Version `< oldest` coi như `0` (không transaction hợp lệ nào còn có `rv` thấp hơn `oldest`), rồi gộp các bậc kề
    /// nhau cùng giá trị.
    pub fn expire(&mut self, oldest: Version) {
        let mut prev = None;
        self.steps.retain(|_, v| {
            if *v < oldest {
                *v = 0;
            }
            let keep = prev != Some(*v);
            prev = Some(*v);
            keep
        });
    }
}

/// Kết quả đang giữ để trả lại cho retry: đúng một batch (V2).
struct Cached {
    prev: Version,
    v: Version,
    txns: Vec<ConflictTxn>,
    decisions: Vec<Decision>,
}

/// Trạng thái của vai trò resolver; hàm thuần theo trạng thái nên test được không cần runtime.
pub struct Resolver {
    map: StepMap,
    /// Version của batch cuối đã xử lý (0 = chưa có).
    last: Version,
    /// Sàn của `oldest`: RV của gen. Step map của resolver mới rỗng nên không biết ghi nào trong `(rv, RV]`: transaction
    /// đọc ở `rv < RV` phải bị `TooOld`.
    floor: Version,
    cached: Option<Cached>,
    expire_at: usize,
    /// Số lần `expire` chạy với `oldest > 0`, tức có thể xoá bậc cũ (workload báo coverage của nhánh này).
    expires: u32,
    bugs: BugFlags,
}

impl Resolver {
    pub fn new(bugs: BugFlags) -> Self {
        Self::from(bugs, 0)
    }

    /// Resolver của gen mới: batch đầu có `prev = rv`, và `rv < RV` là `TooOld` (R3 bước 5).
    pub fn from(bugs: BugFlags, rv: Version) -> Self {
        Resolver {
            map: StepMap::new(),
            last: rv,
            floor: rv,
            cached: None,
            expire_at: EXPIRE_MIN,
            expires: 0,
            bugs,
        }
    }

    fn put(&mut self, w: &KeyRange, v: Version) {
        if self.bugs.h3 {
            let at_end = self.map.at(&w.begin);
            self.map.insert_with(w, v, at_end);
        } else {
            self.map.insert(w, v);
        }
    }

    /// Decision của từng transaction của batch `(prev, v)`, hoặc `None` nếu batch bị từ chối (xem đầu file).
    pub fn resolve(
        &mut self,
        prev: Version,
        v: Version,
        txns: Vec<ConflictTxn>,
    ) -> Option<Vec<Decision>> {
        if let Some(c) = &self.cached
            && c.v == v
        {
            return (c.prev == prev && c.txns == txns).then(|| c.decisions.clone());
        }
        if prev != self.last || v <= prev {
            return None;
        }
        let oldest = v.saturating_sub(WINDOW);
        // D11 (đột biến): bỏ sàn RV của gen, chỉ còn cửa sổ.
        let floor = if self.bugs.d11 {
            oldest
        } else {
            oldest.max(self.floor)
        };
        // K2 (đột biến): write của transaction đứng trước chỉ vào step map sau khi cả batch đã quyết.
        let mut deferred: Vec<&KeyRange> = Vec::new();
        let decisions: Vec<Decision> = txns
            .iter()
            .map(|t| {
                // K7 (đột biến): không bao giờ trả `TooOld`.
                if t.rv < floor && !self.bugs.k7 {
                    Decision::TooOld
                // K1 (đột biến): bỏ kiểm read range.
                } else if !self.bugs.k1 && t.reads.iter().any(|r| self.map.conflicts(r, t.rv)) {
                    Decision::Conflict
                } else {
                    if self.bugs.k2 {
                        deferred.extend(&t.writes);
                    } else {
                        t.writes.iter().for_each(|w| self.put(w, v));
                    }
                    Decision::Accepted
                }
            })
            .collect();
        deferred.into_iter().for_each(|w| self.map.insert(w, v));
        self.last = v;
        if self.map.len() > self.expire_at {
            self.map.expire(oldest);
            // Chỉ tính lần `oldest > 0`: trước đó không bậc nào có version `< oldest`, `expire` chỉ gộp bậc kề nhau.
            self.expires += u32::from(oldest > 0);
            self.expire_at = (2 * self.map.len()).max(EXPIRE_MIN);
        }
        self.cached = Some(Cached {
            prev,
            v,
            txns,
            decisions: decisions.clone(),
        });
        Some(decisions)
    }
}

/// Phục vụ `resolve` trên `listener` cho tới khi process chết. `expires` luôn bằng số lần `expire` có `oldest > 0` đã chạy.
pub async fn run(listener: Listener, bugs: BugFlags, expires: Rc<Cell<u32>>) {
    serve_resolver(listener, Resolver::new(bugs), expires).await;
}

/// Như `run`, với trạng thái cho trước (`Resolver::from` ở worker).
pub async fn serve_resolver(listener: Listener, r: Resolver, expires: Rc<Cell<u32>>) {
    let r = Rc::new(RefCell::new(r));
    serve(listener, move |q: RsReq| {
        let (r, expires) = (Rc::clone(&r), Rc::clone(&expires));
        async move {
            let RsReq::Resolve { prev, v, txns } = q;
            let mut r = r.borrow_mut();
            let out = r.resolve(prev, v, txns);
            expires.set(r.expires);
            match out {
                Some(decisions) => RsResp::Resolved(decisions),
                None => RsResp::Rejected,
            }
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Không gian key đã sắp xếp, gồm biên đầu `""`, key 1-3 byte, và các cặp `k`/`k\0` (key liền kề nhau trong thứ
    /// tự) để chạm biên đầu và biên `[k, k\0)` của point range. `end = KEYS` là "sau key cuối".
    const UNIVERSE: [&[u8]; 16] = [
        b"", b"\0", b"\0\0", b"a", b"a\0", b"a\0\0", b"ab", b"b", b"k", b"k\0", b"k\0\0", b"kk",
        b"kz", b"z", b"z\0", b"\xff",
    ];
    const KEYS: usize = UNIVERSE.len();

    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }
    }

    fn key(i: usize) -> Key {
        // `KEYS` là mốc "sau cùng" (vẫn là một key hợp lệ lớn hơn mọi key khác).
        UNIVERSE
            .get(i)
            .map_or_else(|| vec![0xff; 4], |k| k.to_vec())
    }

    fn range(g: &mut Lcg) -> (usize, usize) {
        let n = u64::try_from(KEYS + 1).expect("small");
        (
            usize::try_from(g.next(n)).expect("small"),
            usize::try_from(g.next(n)).expect("small"),
        )
    }

    fn kr((b, e): (usize, usize)) -> KeyRange {
        KeyRange::new(key(b), key(e))
    }

    /// Mô hình brute-force: một version cho mỗi key.
    struct Model([Version; KEYS]);

    impl Model {
        fn insert(&mut self, (b, e): (usize, usize), v: Version) {
            for k in b..e.min(KEYS) {
                self.0[k] = v;
            }
        }
        fn max_version(&self, (b, e): (usize, usize)) -> Version {
            (b..e.min(KEYS)).map(|k| self.0[k]).max().unwrap_or(0)
        }
        fn expire(&mut self, oldest: Version) {
            for v in &mut self.0 {
                if *v < oldest {
                    *v = 0;
                }
            }
        }
    }

    /// Mọi key của không gian có cùng version ở hai bên, và bất biến cấu trúc giữ nguyên.
    fn same(sm: &StepMap, m: &Model, ctx: &str) {
        for k in 0..KEYS {
            assert_eq!(sm.at(&key(k)), m.0[k], "{ctx}: key {k}");
        }
        assert_eq!(sm.steps.keys().next(), Some(&Key::new()), "{ctx}: biên đầu");
    }

    #[test]
    fn universe_is_strictly_sorted() {
        assert!((0..KEYS).all(|i| key(i) < key(i + 1)));
    }

    #[test]
    fn matches_brute_force_on_random_op_sequences() {
        for seed in 0..100_000u64 {
            let mut g = Lcg(seed);
            let (mut sm, mut m) = (StepMap::new(), Model([0; KEYS]));
            let mut v = 0;
            for step in 0..1 + g.next(12) {
                let ctx = format!("seed {seed} step {step}");
                match g.next(5) {
                    0..=2 => {
                        let r = range(&mut g);
                        v += 1 + g.next(3);
                        sm.insert(&kr(r), v);
                        m.insert(r, v);
                        same(&sm, &m, &ctx);
                    }
                    3 => {
                        let (r, rv) = (range(&mut g), g.next(v + 2));
                        assert_eq!(sm.max_version(&kr(r)), m.max_version(r), "{ctx}: max");
                        assert_eq!(
                            sm.conflicts(&kr(r), rv),
                            m.max_version(r) > rv,
                            "{ctx}: conflicts r {r:?} rv {rv}"
                        );
                    }
                    _ => {
                        let oldest = g.next(v + 2);
                        let before = sm.steps.len();
                        sm.expire(oldest);
                        m.expire(oldest);
                        same(&sm, &m, &ctx);
                        assert!(sm.steps.len() <= before, "{ctx}: expire không thêm biên");
                        let vals: Vec<_> = sm.steps.values().collect();
                        assert!(vals.windows(2).all(|w| w[0] != w[1]), "{ctx}: bậc kề trùng");
                    }
                }
            }
        }
    }

    #[test]
    fn hand_written_edges() {
        let (a, b, c, d) = (b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec());
        let mut sm = StepMap::new();
        let r = |x: &[u8], y: &[u8]| KeyRange::new(x, y);

        // Range rỗng và ngược: không làm gì.
        sm.insert(&r(b"b", b"b"), 5);
        sm.insert(&r(b"c", b"a"), 5);
        assert_eq!(sm.steps.len(), 1);
        assert!(!sm.conflicts(&r(b"b", b"b"), 0));
        assert!(!sm.conflicts(&r(b"c", b"a"), 0));

        // Range chứa biên đầu (key rỗng): bậc đầu bị ghi đè, biên rỗng vẫn còn.
        sm.insert(&r(b"", b"b"), 7);
        assert_eq!(sm.at(b""), 7);
        assert_eq!(sm.at(b"a"), 7);
        assert_eq!(sm.at(b"b"), 0);
        assert_eq!(sm.steps.keys().next(), Some(&Key::new()));

        // Write ở version đúng bằng rv không xung đột; lớn hơn rv thì có.
        assert!(!sm.conflicts(&r(b"a", b"b"), 7));
        assert!(sm.conflicts(&r(b"a", b"b"), 6));
        // Range đọc chỉ chạm biên phải của bậc: [b, c) không giao [.., b).
        assert!(!sm.conflicts(&r(b"b", b"c"), 0));
        // Giao đúng một key: point read `[a, a\0)`.
        assert!(sm.conflicts(&KeyRange::point(&a), 0));
        assert!(!sm.conflicts(&KeyRange::point(&b), 0));

        // Insert giữa một bậc dài tách nó làm ba, giữ giá trị cũ ở hai đầu.
        sm.insert(&r(b"a", b"b"), 9);
        assert_eq!((sm.at(b""), sm.at(b"a"), sm.at(b"b")), (7, 9, 0));
        // Insert phủ lên nhiều biên: xoá hết biên trong, giữ giá trị cũ ở `end`.
        sm.insert(&r(b"b", b"d"), 11);
        sm.insert(&r(b"", b"c"), 13);
        assert_eq!((sm.at(b""), sm.at(&c), sm.at(&d)), (13, 11, 0));
        assert_eq!(sm.max_version(&r(b"", b"z")), 13);
        assert_eq!(sm.max_version(&r(b"c", b"d")), 11);

        // expire gộp bậc cũ về 0 và bậc kề trùng.
        sm.expire(12);
        assert_eq!((sm.at(b""), sm.at(&c), sm.at(&d)), (13, 0, 0));
        assert_eq!(sm.steps.len(), 2);
        let _ = (a, b);
    }

    fn rng(b: &str, e: &str) -> KeyRange {
        KeyRange::new(b, e)
    }

    fn txn(rv: Version, reads: &[KeyRange], writes: &[KeyRange]) -> ConflictTxn {
        ConflictTxn {
            rv,
            reads: reads.to_vec(),
            writes: writes.to_vec(),
        }
    }

    fn resolve(
        r: &mut Resolver,
        prev: Version,
        v: Version,
        txns: Vec<ConflictTxn>,
    ) -> Vec<Decision> {
        r.resolve(prev, v, txns).expect("batch hợp lệ")
    }

    #[test]
    fn verdicts_follow_the_chain_in_idx_order() {
        use Decision::{Accepted, Conflict, TooOld};
        let mut r = Resolver::new(BugFlags::default());
        // Batch 10: A ghi [a,c) rồi B đọc [b,d) cùng batch (rv 5 < 10): conflict với write của A đứng trước.
        // C đọc [x,y) không giao: nhận. D chỉ ghi, không đọc: nhận dù giao write của A.
        let a = txn(5, &[], &[rng("a", "c")]);
        let b = txn(5, &[rng("b", "d")], &[rng("m", "n")]);
        let c = txn(5, &[rng("x", "y")], &[rng("p", "q")]);
        let d = txn(5, &[], &[rng("a", "b")]);
        assert_eq!(
            resolve(&mut r, 0, 10, vec![a, b, c, d]),
            [Accepted, Conflict, Accepted, Accepted]
        );
        // B abort nên [m,n) không được ghi: batch kế đọc nó với rv 5 vẫn qua; đọc [a,b) rv 9 conflict (write ở 10);
        // đọc với rv 10 (write đúng bằng rv) không conflict.
        let t = |rv, k: &str, e: &str| txn(rv, &[rng(k, e)], &[]);
        assert_eq!(
            resolve(
                &mut r,
                10,
                20,
                vec![t(5, "m", "n"), t(9, "a", "b"), t(10, "a", "b")]
            ),
            [Accepted, Conflict, Accepted]
        );
        // TooOld: `rv < v - WINDOW`; đúng bằng thì còn trong cửa sổ.
        let v = WINDOW + 100;
        assert_eq!(
            resolve(&mut r, 20, v, vec![t(99, "a", "b"), t(100, "k", "l")]),
            [TooOld, Accepted]
        );
        // Transaction chỉ ghi nhưng `rv` quá cũ cũng bị `TooOld` (spec: bước 1 áp cho mọi transaction).
        assert_eq!(
            resolve(&mut r, v, v + 1, vec![txn(0, &[], &[rng("a", "b")])]),
            [TooOld]
        );
    }

    #[test]
    fn empty_batch_advances_the_chain() {
        let mut r = Resolver::new(BugFlags::default());
        assert_eq!(resolve(&mut r, 0, 5, vec![]), []);
        assert_eq!(
            resolve(&mut r, 5, 9, vec![txn(1, &[], &[rng("a", "b")])]),
            [Decision::Accepted]
        );
    }

    #[test]
    fn retry_of_the_same_batch_returns_the_same_verdicts_without_rerunning() {
        use Decision::{Accepted, Conflict};
        let mut r = Resolver::new(BugFlags::default());
        // Hai transaction: T0 ghi [a,b); T1 đọc [a,b) (xung đột trong batch). Chạy lại thật sự sẽ cho T0 `Conflict`
        // (tự xung đột với write của chính nó ở version 10 nếu rv của nó là 10) hoặc đổi bitmap; cache thì không.
        let batch = vec![
            txn(5, &[rng("a", "b")], &[rng("a", "b")]),
            txn(5, &[rng("a", "b")], &[]),
        ];
        let first = resolve(&mut r, 0, 10, batch.clone());
        assert_eq!(first, [Accepted, Conflict]);
        for _ in 0..3 {
            assert_eq!(resolve(&mut r, 0, 10, batch.clone()), first);
        }
        // Batch kế nối đúng chuỗi vẫn chạy bình thường sau các retry.
        assert_eq!(
            resolve(&mut r, 10, 11, vec![txn(5, &[rng("a", "b")], &[])]),
            [Conflict]
        );
    }

    #[test]
    fn batches_off_the_chain_are_rejected_explicitly() {
        let mut r = Resolver::new(BugFlags::default());
        let batch = vec![txn(1, &[], &[rng("a", "b")])];
        assert!(r.resolve(0, 10, batch.clone()).is_some());
        // cùng v khác nội dung / khác prev
        assert_eq!(r.resolve(0, 10, vec![txn(1, &[], &[rng("a", "c")])]), None);
        assert_eq!(r.resolve(3, 10, batch.clone()), None);
        assert!(r.resolve(10, 20, vec![]).is_some());
        // v cũ hơn kết quả đang giữ (kể cả đúng batch cũ đã bị thay): lỗi, không đoán
        assert_eq!(r.resolve(0, 10, batch.clone()), None);
        // prev vượt version cuối (lỗ hổng), prev cũ với v mới, v <= prev
        assert_eq!(r.resolve(30, 40, batch.clone()), None);
        assert_eq!(r.resolve(10, 30, batch.clone()), None);
        assert_eq!(r.resolve(20, 20, batch), None);
        // chuỗi không bị các lần từ chối làm lệch
        assert!(r.resolve(20, 21, vec![]).is_some());
    }

    #[test]
    fn k1_skips_the_read_check_but_keeps_too_old() {
        let mut r = Resolver::new(BugFlags {
            k1: true,
            ..BugFlags::default()
        });
        let w = txn(0, &[], &[rng("a", "b")]);
        let rd = txn(0, &[rng("a", "b")], &[]);
        assert_eq!(resolve(&mut r, 0, 10, vec![w, rd]), [Decision::Accepted; 2]);
        let v = WINDOW + 50;
        assert_eq!(
            resolve(&mut r, 10, v, vec![txn(1, &[], &[])]),
            [Decision::TooOld]
        );
    }

    #[test]
    fn k2_ignores_writes_of_earlier_transactions_in_the_same_batch() {
        let batch = || vec![txn(0, &[], &[rng("a", "b")]), txn(5, &[rng("a", "b")], &[])];
        let mut ok = Resolver::new(BugFlags::default());
        assert_eq!(
            resolve(&mut ok, 0, 10, batch()),
            [Decision::Accepted, Decision::Conflict]
        );
        let mut r = Resolver::new(BugFlags {
            k2: true,
            ..BugFlags::default()
        });
        assert_eq!(resolve(&mut r, 0, 10, batch()), [Decision::Accepted; 2]);
        // Batch sau vẫn thấy write của batch trước: K2 chỉ bỏ xung đột TRONG batch.
        let rd = txn(5, &[rng("a", "b")], &[]);
        assert_eq!(resolve(&mut r, 10, 11, vec![rd]), [Decision::Conflict]);
    }

    #[test]
    fn k7_accepts_a_transaction_past_the_window_that_the_resolver_must_refuse() {
        let v = WINDOW + 50;
        let stale = || vec![txn(10, &[rng("a", "b")], &[rng("c", "d")])];
        let mut ok = Resolver::new(BugFlags::default());
        assert_eq!(resolve(&mut ok, 0, v, stale()), [Decision::TooOld]);
        let mut r = Resolver::new(BugFlags {
            k7: true,
            ..BugFlags::default()
        });
        assert_eq!(resolve(&mut r, 0, v, stale()), [Decision::Accepted]);
    }

    #[test]
    fn expire_runs_when_boundaries_pile_up_and_keeps_verdicts_correct() {
        let mut r = Resolver::new(BugFlags::default());
        let key = |i: u32| format!("k{i:06}");
        // Nhiều ghi điểm rời nhau ở version cũ, rồi một batch ở xa hơn WINDOW: expire gộp, kết quả đọc không đổi.
        let writes: Vec<ConflictTxn> = (0..3 * EXPIRE_MIN as u32)
            .map(|i| txn(0, &[], &[KeyRange::point(key(i).as_bytes())]))
            .collect();
        assert!(
            resolve(&mut r, 0, 10, writes)
                .iter()
                .all(|v| *v == Decision::Accepted)
        );
        assert!(r.map.len() > EXPIRE_MIN);
        assert_eq!(r.expires, 0, "oldest = 0: chưa bậc nào đủ cũ");
        // Sau batch đầu ngưỡng đã nhảy lên 2x số biên; đặt lại để batch sau chạm nhánh `expire`.
        assert!(r.expire_at > r.map.len());
        r.expire_at = EXPIRE_MIN;
        let far = 10 * WINDOW;
        // rv = far - WINDOW: còn trong cửa sổ; mọi write ở version 10 đã cũ hơn rv nên không conflict.
        let rd = txn(far - WINDOW, &[rng("k", "l")], &[rng("zz", "zzz")]);
        assert_eq!(resolve(&mut r, 10, far, vec![rd]), [Decision::Accepted]);
        assert_eq!(r.expires, 1);
        assert_eq!(r.map.len(), 3, "{{\"\"→0, zz→far, zzz→0}} sau expire");
        let rd = txn(far - 1, &[rng("zz", "zzy")], &[]);
        assert_eq!(
            resolve(&mut r, far, far + 1, vec![rd]),
            [Decision::Conflict]
        );
    }

    /// Cờ `h3` làm bản đúng và bản đột biến cho quyết định khác nhau ở ít nhất một lịch (cờ không được là no-op).
    #[test]
    fn h3_flag_changes_a_verdict() {
        let run = |bugs| {
            let mut r = Resolver::new(bugs);
            let a = resolve(&mut r, 0, 10, vec![txn(0, &[], &[rng("m", "p")])]);
            let b = resolve(&mut r, 10, 20, vec![txn(0, &[], &[rng("a", "n")])]);
            let c = resolve(&mut r, 20, 30, vec![txn(5, &[rng("o", "p")], &[])]);
            [a, b, c].concat()
        };
        let ok = run(BugFlags::default());
        assert_eq!(ok[2], Decision::Conflict);
        let h3 = run(BugFlags {
            h3: true,
            ..BugFlags::default()
        });
        assert_eq!(h3[2], Decision::Accepted);
    }
}
