//! Test đơn vị của storage trên engine giả (`Fake`): chạy được ở build thường, không cần sim. Engine thật được kiểm bởi các workload `kv-*`.
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::pin::{Pin, pin};
use std::rc::{Rc, Weak};
use std::task::{Context, Poll, Waker};

use super::flush::{DEPLOY_CAP, Flushed};
use super::*;
use crate::resolver::WINDOW;

fn block_on<T>(f: impl Future<Output = T>) -> T {
    let mut f = pin!(f);
    match f.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(v) => v,
        Poll::Pending => panic!("future treo trong test không có executor"),
    }
}

/// Treo đúng một lần (một điểm `await` thật).
struct YieldOnce(bool);
impl Future for YieldOnce {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        if std::mem::replace(&mut self.0, true) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

type Rows = BTreeMap<Key, Value>;

#[derive(Default)]
struct Fake {
    map: RefCell<Rows>,
    d: Cell<Version>,
    /// Lỗi trả ở các `commit` kế tiếp (trước khi đổi gì).
    fail: RefCell<VecDeque<EngineError>>,
    /// `commit` đổi map và `D` ở lần poll đầu (meta mới có hiệu lực) rồi treo một lần trước khi trả `Ok`.
    yield_in_commit: Cell<bool>,
    ranges: Cell<usize>,
    /// Chạy sau khi một `range` đã lấy xong dòng (vé đã giữ root cũ), trước khi trả cho storage.
    after_range: RefCell<Option<Box<dyn FnMut()>>>,
}

impl Backing for Rc<Fake> {
    fn durable_point(&self) -> Version {
        self.d.get()
    }
    async fn get(&self, key: &[u8]) -> Result<Option<Value>, EngineError> {
        Ok(self.map.borrow().get(key).cloned())
    }
    async fn range(&self, r: &KeyRange, limit: usize) -> Result<Vec<(Key, Value)>, EngineError> {
        self.ranges.set(self.ranges.get() + 1);
        let rows: Vec<_> = if r.is_empty() {
            Vec::new()
        } else {
            self.map
                .borrow()
                .range::<[u8], _>(bounds(r))
                .take(limit)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        };
        let hook = self.after_range.borrow_mut().take();
        if let Some(mut f) = hook {
            f();
            *self.after_range.borrow_mut() = Some(f);
        }
        Ok(rows)
    }
    async fn commit(&self, batch: &[(Key, Option<Value>)], d: Version) -> Result<(), EngineError> {
        if let Some(e) = self.fail.borrow_mut().pop_front() {
            return Err(e);
        }
        {
            let mut m = self.map.borrow_mut();
            for (k, v) in batch {
                match v {
                    Some(v) => m.insert(k.clone(), v.clone()),
                    None => m.remove(k),
                };
            }
        }
        self.d.set(d);
        if self.yield_in_commit.get() {
            YieldOnce(false).await;
        }
        Ok(())
    }
}

/// LCG nhỏ: test không dùng `Rng` của sim (không cần runtime).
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

fn key(i: u64) -> Key {
    format!("k{i:03}").into_bytes()
}

fn val(s: &str) -> Value {
    s.as_bytes().to_vec()
}

fn store(fake: &Rc<Fake>) -> Rc<Store<Rc<Fake>>> {
    store_with(fake, BugFlags::default())
}

fn store_with(fake: &Rc<Fake>, bugs: BugFlags) -> Rc<Store<Rc<Fake>>> {
    Rc::new(Store::new(Rc::clone(fake), Rc::default(), bugs))
}

/// Một giây giả lập (version = µs). `WINDOW` = 5 s.
const SEC: Version = 1_000_000;

fn kr(a: u64, b: u64) -> KeyRange {
    KeyRange::new(key(a), key(b))
}

/// Mô hình áp tuần tự từng mutation lên `BTreeMap` thường.
fn model_apply(m: &mut Rows, slices: &[TxnSlice]) {
    for mu in slices.iter().flatten() {
        match mu {
            Mutation::Set(k, v) => {
                m.insert(k.clone(), v.clone());
            }
            Mutation::ClearRange(r) => m.retain(|k, _| !r.contains(k)),
        }
    }
}

fn model_range(m: &Rows, r: &KeyRange, limit: usize) -> Vec<(Key, Value)> {
    m.iter()
        .filter(|(k, _)| r.contains(k))
        .take(limit)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Kiểm mọi snapshot `(version, trạng thái)` còn đọc được: `rv >= D` đọc đúng, `rv < D` thì `TooOld`.
fn check_reads(g: &mut Lcg, s: &Store<Rc<Fake>>, snaps: &[(Version, Rows)], nkeys: u64, ctx: &str) {
    let d = s.engine.durable_point();
    for (sv, snap) in snaps {
        if *sv < d {
            assert_eq!(
                block_on(s.get(&key(0), *sv)),
                Err(ReadError::TooOld),
                "{ctx}"
            );
            continue;
        }
        for i in 0..nkeys {
            assert_eq!(
                block_on(s.get(&key(i), *sv)).as_ref(),
                Ok(&snap.get(&key(i)).cloned()),
                "{ctx} get {i} @ {sv} (D {d})"
            );
        }
        for _ in 0..4 {
            let r = kr(g.next(nkeys + 1), g.next(nkeys + 1));
            let limit = usize::try_from(g.next(7) * (nkeys / 3 + 1)).expect("small");
            assert_eq!(
                block_on(s.range(&r, *sv, limit)),
                Ok(model_range(snap, &r, limit)),
                "{ctx} range {r:?} limit {limit} @ {sv} (D {d})"
            );
        }
    }
}

/// Áp ngẫu nhiên `Set`/`ClearRange` kèm flush ngẫu nhiên; mọi lúc, đọc ở mọi version `>= D` phải khớp mô hình tuần tự, trên cả
/// phần RAM lẫn phần engine, qua range-tombstone, dọn RAM và nhiều lượt nạp.
fn model_run(seeds: u64, nkeys: u64, steps: u64) {
    for seed in 0..seeds {
        let mut g = Lcg(seed);
        let fake = Rc::new(Fake::default());
        let s = store(&fake);
        let mut model = Rows::new();
        let mut snaps: Vec<(Version, Rows)> = vec![(0, Rows::new())];
        let mut v = 0;
        let mut flushed = 0;
        for step in 0..steps {
            v += SEC / 2 + g.next(SEC);
            let slices: Vec<TxnSlice> = (0..g.next(4))
                .map(|_| {
                    (0..g.next(5))
                        .map(|_| {
                            if g.next(4) == 0 {
                                Mutation::ClearRange(kr(g.next(nkeys + 1), g.next(nkeys + 1)))
                            } else {
                                Mutation::Set(
                                    key(g.next(nkeys)),
                                    vec![b'a' + u8::try_from(g.next(26)).expect("< 26")],
                                )
                            }
                        })
                        .collect()
                })
                .collect();
            model_apply(&mut model, &slices);
            s.apply(v, &slices);
            snaps.push((v, model.clone()));
            if g.next(2) == 0 {
                while let Flushed::Committed { .. } = block_on(s.flush_once()).expect("flush") {
                    flushed += 1;
                }
            }
            let ctx = format!("seed {seed} step {step}");
            check_reads(&mut g, &s, &snaps, nkeys, &ctx);
            // Bất biến của witness (d): `D <= applied - WINDOW`.
            assert!(
                s.durable.get() <= s.applied.get().saturating_sub(WINDOW),
                "{ctx}"
            );
        }
        assert!(
            flushed > 0 || steps < 12,
            "seed {seed}: flush chưa từng chạy, test không phủ engine"
        );
    }
}

#[test]
fn reads_match_the_sequential_model_across_flushes() {
    model_run(300, 9, 30);
}

/// Nhiều key hơn `RANGE_CHUNK` và `DEPLOY_CAP` không chạm, nhưng `engine.range` phải nạp nhiều lượt.
#[test]
fn reads_match_the_model_when_range_needs_several_engine_passes() {
    model_run(20, 3 * RANGE_CHUNK as u64, 25);
}

#[test]
fn clear_hits_a_key_set_earlier_in_the_same_version_but_not_one_set_after() {
    let s = store(&Rc::default());
    let slices = vec![
        vec![
            Mutation::Set(val("b"), val("1")),
            Mutation::ClearRange(KeyRange::new("a", "c")),
            Mutation::Set(val("b2"), val("2")),
        ],
        vec![Mutation::ClearRange(KeyRange::new("b2", "b3"))],
        vec![Mutation::Set(val("b2"), val("3"))],
    ];
    s.apply(5, &slices);
    assert_eq!(block_on(s.get(b"b", 5)), Ok(None));
    assert_eq!(block_on(s.get(b"b2", 5)), Ok(Some(val("3"))));
    assert_eq!(block_on(s.get(b"b2", 4)), Ok(None));
}

fn engine_with(n: u64) -> Rc<Fake> {
    let fake = Rc::new(Fake::default());
    for i in 0..n {
        fake.map.borrow_mut().insert(key(i), val("e"));
    }
    fake
}

/// Tombstone che hết lượt nạp đầu của engine, `limit` nhỏ: phải nạp tiếp từ key sau dòng cuối thay vì trả thiếu.
#[test]
fn tombstones_at_the_limit_boundary_trigger_another_engine_pass() {
    let fake = engine_with(100);
    let s = store(&fake);
    // Hai kiểu che: range-tombstone (key chỉ có trong engine) cho 0..70, và `Set` đè key 70, 71 ở RAM.
    s.apply(
        SEC,
        &[vec![
            Mutation::ClearRange(kr(0, 70)),
            Mutation::Set(key(70), val("r")),
        ]],
    );
    let rows = block_on(s.range(&kr(0, 100), SEC, 4)).unwrap();
    let want: Vec<_> = [(70, "r"), (71, "e"), (72, "e"), (73, "e")]
        .into_iter()
        .map(|(i, v)| (key(i), val(v)))
        .collect();
    assert_eq!(rows, want);
    // Lượt 1: 0..32, lượt 2: 32..64, lượt 3: 64..96 (đủ `limit`).
    assert_eq!(fake.ranges.get(), 3);
    // Tombstone ngay biên `limit`: key 71 bị xoá ở RAM, `limit` = 2 phải lấy 70 và 72.
    s.apply(
        2 * SEC,
        &[vec![Mutation::ClearRange(KeyRange::point(&key(71)))]],
    );
    let rows = block_on(s.range(&kr(70, 100), 2 * SEC, 2)).unwrap();
    assert_eq!(rows, vec![(key(70), val("r")), (key(72), val("e"))]);
}

/// Đã xoá khoảng `[a, b)` bằng range-tombstone rồi `Set` lại một key trong đó: engine không được lộ ra lại, RAM đè.
#[test]
fn range_tombstone_hides_engine_values_and_is_deployed_on_flush() {
    let fake = engine_with(10);
    let s = store(&fake);
    s.apply(SEC, &[vec![Mutation::ClearRange(kr(2, 8))]]);
    s.apply(2 * SEC, &[vec![Mutation::Set(key(5), val("n"))]]);
    for rv in [SEC, 2 * SEC] {
        assert_eq!(block_on(s.get(&key(3), rv)), Ok(None));
    }
    assert_eq!(block_on(s.get(&key(3), 0)), Ok(Some(val("e"))));
    assert_eq!(block_on(s.get(&key(5), SEC)), Ok(None));
    assert_eq!(block_on(s.get(&key(5), 2 * SEC)), Ok(Some(val("n"))));
    assert_eq!(block_on(s.get(&key(8), SEC)), Ok(Some(val("e"))));
    // Chưa đủ già để flush.
    assert_eq!(block_on(s.flush_once()), Ok(Flushed::Idle));
    s.apply(7 * SEC, &[vec![Mutation::Set(key(9), val("z"))]]);
    assert_eq!(
        block_on(s.flush_once()),
        Ok(Flushed::Committed {
            d: 2 * SEC,
            deployed: 6
        })
    );
    // Tombstone đã nằm trong engine, danh sách range-tombstone đã bỏ, RAM chỉ còn `> D`.
    assert!(s.rtombs.borrow().is_empty());
    let m = fake.map.borrow();
    assert_eq!(
        m.keys().cloned().collect::<Vec<_>>(),
        [0, 1, 5, 8, 9].map(key)
    );
    assert_eq!(m[&key(5)], val("n"));
    assert_eq!(
        s.data.borrow().keys().cloned().collect::<Vec<_>>(),
        [key(9)]
    );
    drop(m);
    assert_eq!(block_on(s.get(&key(3), 2 * SEC)), Ok(None));
    assert_eq!(block_on(s.get(&key(5), 2 * SEC)), Ok(Some(val("n"))));
    assert_eq!(block_on(s.get(&key(5), SEC)), Err(ReadError::TooOld));
}

/// Range-tombstone đầu phủ `DEPLOY_CAP` key thì commit dừng ngay sau nó: range-tombstone version lớn hơn để lượt sau, và mỗi `D` là một
/// trạng thái trọn vẹn của log (đọc tại `D` thấy range-tombstone sau chưa có hiệu lực).
#[test]
fn deploy_is_split_at_version_boundaries() {
    let kk = |i: usize| format!("k{i:06}").into_bytes();
    let n = DEPLOY_CAP + 10;
    let fake = Rc::new(Fake::default());
    for i in 0..n {
        fake.map.borrow_mut().insert(kk(i), val("e"));
    }
    let s = store(&fake);
    s.apply(
        SEC,
        &[vec![Mutation::ClearRange(KeyRange::new(
            kk(0),
            kk(DEPLOY_CAP),
        ))]],
    );
    s.apply(
        2 * SEC,
        &[vec![Mutation::ClearRange(KeyRange::new(
            kk(DEPLOY_CAP),
            kk(n),
        ))]],
    );
    s.apply(9 * SEC, &[vec![Mutation::Set(kk(0), val("x"))]]);
    assert_eq!(
        block_on(s.flush_once()),
        Ok(Flushed::Committed {
            d: SEC,
            deployed: DEPLOY_CAP
        })
    );
    assert_eq!(s.rtombs.borrow().len(), 1);
    assert_eq!(fake.map.borrow().len(), 10);
    // Tại `D = 1 s` range-tombstone thứ hai chưa có hiệu lực: các key của nó vẫn sống.
    assert_eq!(block_on(s.get(&kk(DEPLOY_CAP), SEC)), Ok(Some(val("e"))));
    assert_eq!(block_on(s.get(&kk(DEPLOY_CAP), 2 * SEC)), Ok(None));
    assert_eq!(
        block_on(s.flush_once()),
        Ok(Flushed::Committed {
            d: 2 * SEC,
            deployed: 10
        })
    );
    assert!(s.rtombs.borrow().is_empty() && fake.map.borrow().is_empty());
}

fn aged(fake: &Rc<Fake>) -> Rc<Store<Rc<Fake>>> {
    aged_with(fake, BugFlags::default())
}

fn aged_with(fake: &Rc<Fake>, bugs: BugFlags) -> Rc<Store<Rc<Fake>>> {
    let s = store_with(fake, bugs);
    s.apply(SEC, &[vec![Mutation::Set(key(1), val("a"))]]);
    s.apply(
        2 * SEC,
        &[vec![
            Mutation::Set(key(1), val("b")),
            Mutation::Set(key(2), val("c")),
        ]],
    );
    s.apply(8 * SEC, &[vec![Mutation::Set(key(3), val("d"))]]);
    s
}

/// `NoSpace` giữ `D` và RAM; nhịp sau thử lại và chỉ sau `Ok` mới đặt `D` và dọn RAM.
#[test]
fn nospace_keeps_d_and_ram_then_retries() {
    let fake = Rc::new(Fake::default());
    let s = aged(&fake);
    fake.fail.borrow_mut().push_back(EngineError::NoSpace);
    assert_eq!(block_on(s.flush_once()), Ok(Flushed::NoSpace));
    assert_eq!(s.durable.get(), 0);
    assert_eq!(s.data.borrow().len(), 3);
    assert_eq!(s.batches.borrow().len(), 3);
    assert!(fake.map.borrow().is_empty());
    assert_eq!(block_on(s.get(&key(1), SEC)), Ok(Some(val("a"))));
    assert_eq!(
        block_on(s.flush_once()),
        Ok(Flushed::Committed {
            d: 2 * SEC,
            deployed: 0
        })
    );
    assert_eq!(s.durable.get(), 2 * SEC);
    assert_eq!(
        s.data.borrow().keys().cloned().collect::<Vec<_>>(),
        [key(3)]
    );
    assert_eq!(fake.map.borrow().len(), 2);
    assert_eq!(block_on(s.flush_once()), Ok(Flushed::Idle));
    // `Corrupt` không bị nuốt: trả về để `fatal` dựng lại.
    s.apply(20 * SEC, &[]);
    fake.fail
        .borrow_mut()
        .push_back(EngineError::Corrupt { page: 3 });
    assert_eq!(
        block_on(s.flush_once()),
        Err(EngineError::Corrupt { page: 3 })
    );
    assert_eq!(s.durable.get(), 2 * SEC);
}

/// Trong lúc `commit` đang treo sau khi meta mới có hiệu lực (`D` của storage còn cũ, RAM chưa dọn): đọc ở `rv >= D'` đúng,
/// `rv < D'` là `TooOld` (root engine đã là `D'`), và đọc không bao giờ thấy giá trị của `D'` ở `rv` cũ hơn.
#[test]
fn reads_during_an_inflight_commit_are_correct_or_too_old() {
    let fake = Rc::new(Fake::default());
    fake.yield_in_commit.set(true);
    let s = aged(&fake);
    let mut flush = pin!(s.flush_once());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(flush.as_mut().poll(&mut cx).is_pending());
    assert_eq!(s.durable.get(), 0, "D chưa đặt trước khi commit trả Ok");
    assert_eq!(fake.d.get(), 2 * SEC, "meta mới đã có hiệu lực");
    assert_eq!(block_on(s.get(&key(1), SEC)), Err(ReadError::TooOld));
    assert_eq!(block_on(s.get(&key(1), 2 * SEC)), Ok(Some(val("b"))));
    assert_eq!(block_on(s.get(&key(3), 8 * SEC)), Ok(Some(val("d"))));
    assert_eq!(
        block_on(s.range(&kr(0, 10), 8 * SEC, 10)),
        Ok(vec![
            (key(1), val("b")),
            (key(2), val("c")),
            (key(3), val("d"))
        ])
    );
    assert_eq!(
        block_on(s.range(&kr(0, 10), SEC, 10)),
        Err(ReadError::TooOld)
    );
    match flush.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(Flushed::Committed { d, .. })) => assert_eq!(d, 2 * SEC),
        other => panic!("{other:?}"),
    }
    assert_eq!(s.durable.get(), 2 * SEC);
}

/// Flush chen vào giữa hai lượt nạp của một `range`: root của lượt sau đã khác, nên phải làm lại (hoặc `TooOld`), không trộn hai root.
#[test]
fn range_restarts_when_a_flush_lands_between_engine_passes() {
    for rv in [SEC, 2 * SEC, 8 * SEC] {
        let fake = engine_with(2 * RANGE_CHUNK as u64);
        let s = store(&fake);
        // Key 0..10 bị range-tombstone che (lượt nạp đầu thiếu so với `limit`, nên cần lượt hai), key 5 `Set` lại cùng version.
        s.apply(
            SEC,
            &[vec![
                Mutation::ClearRange(kr(0, 10)),
                Mutation::Set(key(5), val("a")),
            ]],
        );
        s.apply(2 * SEC, &[vec![Mutation::Set(key(50), val("b"))]]);
        s.apply(8 * SEC, &[vec![Mutation::Set(key(6), val("c"))]]);
        let want: Rows = {
            let mut m = fake.map.borrow().clone();
            if rv >= SEC {
                m.retain(|k, _| !kr(0, 10).contains(k));
                m.insert(key(5), val("a"));
            }
            if rv >= 2 * SEC {
                m.insert(key(50), val("b"));
            }
            if rv >= 8 * SEC {
                m.insert(key(6), val("c"));
            }
            m
        };
        let weak: Weak<Store<Rc<Fake>>> = Rc::downgrade(&s);
        let fired = Rc::new(Cell::new(false));
        let f2 = Rc::clone(&fired);
        *fake.after_range.borrow_mut() = Some(Box::new(move || {
            // Chỉ lần đầu: flush ngay khi lượt nạp 1 vừa lấy xong dòng (vé của lượt 1 giữ root `D = 0`).
            if !f2.replace(true) {
                let s = weak.upgrade().expect("store sống");
                assert!(matches!(
                    block_on(s.flush_once()),
                    Ok(Flushed::Committed { d, .. }) if d == 2 * SEC
                ));
            }
        }));
        let got = block_on(s.range(&kr(0, 200), rv, 50));
        assert!(fired.get());
        // Flush đặt `D = 2 s`: `rv = 1 s` nay cũ hơn `D`.
        if rv < 2 * SEC {
            assert_eq!(got, Err(ReadError::TooOld), "rv {rv}");
        } else {
            assert_eq!(got, Ok(model_range(&want, &kr(0, 200), 50)), "rv {rv}");
            // Lượt 1 (bị bỏ), rồi lượt 1 và 2 của lần làm lại.
            assert_eq!(fake.ranges.get(), 3, "rv {rv}");
        }
    }
}

/// Bộ đếm độ phủ đếm đúng: đọc do engine phục vụ, `NoSpace` thử lại, range-tombstone đã triển khai.
#[test]
fn coverage_counters_count_the_hard_to_reach_paths() {
    let fake = engine_with(20);
    let s = store(&fake);
    s.apply(SEC, &[vec![Mutation::ClearRange(kr(0, 10))]]);
    s.apply(8 * SEC, &[vec![Mutation::Set(key(50), val("b"))]]);
    let n = |s: &Store<Rc<Fake>>| s.stats.snapshot().map(|(_, v)| v);
    assert_eq!(n(&s), [0; 6]);
    assert_eq!(block_on(s.get(&key(15), 8 * SEC)), Ok(Some(val("e"))));
    // Key 5 bị range-tombstone che, key 50 ở RAM: không phải đọc do engine phục vụ.
    assert_eq!(block_on(s.get(&key(5), 8 * SEC)), Ok(None));
    assert_eq!(block_on(s.get(&key(50), 8 * SEC)), Ok(Some(val("b"))));
    fake.fail.borrow_mut().push_back(EngineError::NoSpace);
    assert_eq!(block_on(s.flush_once()), Ok(Flushed::NoSpace));
    assert!(matches!(
        block_on(s.flush_once()),
        Ok(Flushed::Committed { deployed: 10, .. })
    ));
    // `snapshot`: engine_reads, restart_d, crash_in_commit, corrupt_rebuild, nospace_retry, rtomb_deployed.
    assert_eq!(n(&s), [1, 0, 0, 0, 1, 1]);
    assert!(!s.stats.committing.get());
}

/// S1: `NoSpace` mà vẫn đặt `D` và dọn RAM: giá trị của `(D cũ, D']` mất khỏi cả RAM lẫn engine.
#[test]
fn mutant_s1_loses_the_window_after_nospace() {
    let fake = Rc::new(Fake::default());
    let s = aged_with(
        &fake,
        BugFlags {
            s1: true,
            ..BugFlags::default()
        },
    );
    fake.fail.borrow_mut().push_back(EngineError::NoSpace);
    assert_eq!(block_on(s.flush_once()), Ok(Flushed::NoSpace));
    assert_eq!(
        block_on(s.get(&key(2), 8 * SEC)),
        Ok(None),
        "đúng là Some(c)"
    );
}

/// S2: dọn RAM trước khi `commit` bền: lúc commit còn treo (meta mới đã có hiệu lực) một đọc ở `rv >= D'` vẫn đúng với bản đúng,
/// nhưng sau `NoSpace` giá trị đã dọn không còn ở đâu.
#[test]
fn mutant_s2_purges_ram_before_the_commit_is_durable() {
    let fake = Rc::new(Fake::default());
    let s = aged_with(
        &fake,
        BugFlags {
            s2: true,
            ..BugFlags::default()
        },
    );
    fake.fail.borrow_mut().push_back(EngineError::NoSpace);
    assert_eq!(block_on(s.flush_once()), Ok(Flushed::NoSpace));
    assert_eq!(
        block_on(s.get(&key(2), 8 * SEC)),
        Ok(None),
        "đúng là Some(c)"
    );
}

/// S3: sau restart có `D > 0` bỏ batch đầu tiên log giao; chỉ một lần.
#[test]
fn mutant_s3_skips_the_first_batch_after_restart() {
    let fake = engine_with(1);
    fake.d.set(SEC);
    let s = store_with(
        &fake,
        BugFlags {
            s3: true,
            ..BugFlags::default()
        },
    );
    let resp = |v| LogResp::Batches {
        generation: 1,
        last_version: v,
        batches: vec![
            (v - 1, vec![vec![Mutation::Set(key(1), val("x"))]]),
            (v, vec![vec![Mutation::Set(key(2), val("y"))]]),
        ],
    };
    take_batches(&s, resp(3 * SEC));
    assert_eq!(s.applied(), 3 * SEC);
    assert_eq!(
        block_on(s.get(&key(1), 3 * SEC)),
        Ok(None),
        "batch đầu bị bỏ"
    );
    assert_eq!(block_on(s.get(&key(2), 3 * SEC)), Ok(Some(val("y"))));
    take_batches(&s, resp(5 * SEC));
    assert_eq!(
        block_on(s.get(&key(1), 5 * SEC)),
        Ok(Some(val("x"))),
        "chỉ bỏ một lần"
    );
}

/// S4: `rv < D` đọc từ engine thay vì `TooOld`; S5: `ClearRange` không che key chỉ nằm trong engine.
#[test]
fn mutants_s4_and_s5_break_too_old_and_range_masking() {
    let fake = Rc::new(Fake::default());
    let s = aged_with(
        &fake,
        BugFlags {
            s4: true,
            ..BugFlags::default()
        },
    );
    assert!(matches!(
        block_on(s.flush_once()),
        Ok(Flushed::Committed { .. })
    ));
    assert_eq!(
        block_on(s.get(&key(1), SEC)),
        Ok(Some(val("b"))),
        "đúng là TooOld"
    );
    let fake = engine_with(5);
    let s = store_with(
        &fake,
        BugFlags {
            s5: true,
            ..BugFlags::default()
        },
    );
    s.apply(SEC, &[vec![Mutation::ClearRange(kr(0, 10))]]);
    assert_eq!(
        block_on(s.get(&key(3), SEC)),
        Ok(Some(val("e"))),
        "đúng là None"
    );
}
