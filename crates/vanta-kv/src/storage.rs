//! Storage MVCC trong RAM (ADR-0014 L1, ADR-0015 V4): một bản, một bên đọc của log. `BTreeMap<Key, Vec<(Version,
//! Option<Value>)>>` (mỗi key một danh sách tăng theo version; `None` = tombstone) và `applied`.
//!
//! - **Áp batch** theo thứ tự `idx` của transaction và thứ tự ghi của mutation (V4), gộp thành giá trị cuối của mỗi key
//!   tại version đó RỒI mới chèn: mỗi key tối đa một entry mỗi version. `ClearRange` đặt tombstone ở mọi key đang
//!   sống tại thời điểm áp (kể cả key vừa `Set` trước đó trong cùng version); `Set` sau `ClearRange` thì sống.
//! - **Đọc** `get(k, rv)`/`get_range(r, rv, limit)`: chờ `applied >= rv` tối đa `FUTURE_WAIT`, quá thì `FutureVersion`
//!   (ADR-0015 V5); trả phiên bản lớn nhất <= `rv`.
//! - **Vòng kéo** `pull(applied)` tới một trong ba log bằng một `RpcClient` riêng: reply của một long-poll giữ một chỗ trong cổng
//!   `MAX_INFLIGHT`, nên không dùng chung client với RPC khác.
//!
//! Bộ nhớ MVCC không bao giờ dọn ở M1 (bị chặn bởi độ dài một run, ADR-0015 trade-off).
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::ops::Bound;
use std::rc::Rc;

use vanta_rt::sync::{Either, Notify, select2};
use vanta_rt::{Addr, Duration, Listener, now, sleep, spawn};

use crate::core_state::CoreState;
use crate::msg::{LogReq, LogResp, StReq, StResp};
use crate::rpc::{RpcClient, RpcError, serve};
use crate::types::{Gen, Key, KeyRange, Mutation, TxnSlice, Value, Version};
use crate::{BugFlags, RPC_TIMEOUT, coord, crash_point};

/// Thời gian tối đa một đọc chờ `applied >= rv`. Nhỏ hơn `RPC_TIMEOUT` để `FutureVersion` về kịp client.
pub const FUTURE_WAIT: Duration = Duration::from_millis(50);
/// Trần byte một lần `pull` (mềm: luôn ít nhất một batch).
const PULL_BYTES: u32 = 256 * 1024;
const PULL_RETRY: Duration = Duration::from_millis(10);
/// C1 (đột biến): log im lặng quá ngần này (tip cũ hơn, tính bằng version = µs) thì storage coi là không còn gì phải chờ.
/// Lớn hơn nhịp heartbeat của proxy (`proxy::HEARTBEAT`, 100 ms) và một vòng retry `append`, nên chỉ cắt dài mới chạm.
pub const C1_IDLE_US: u64 = 250_000;

/// `[begin, end)` làm cận của `BTreeMap::range` (`Range<&[u8]>` không dùng được vì `[u8]` không `Sized`). Chỉ gọi khi
/// khoảng không rỗng: `range` panic nếu `begin > end`.
fn bounds(r: &KeyRange) -> (Bound<&[u8]>, Bound<&[u8]>) {
    (Bound::Included(&r.begin), Bound::Excluded(&r.end))
}

type Versions = Vec<(Version, Option<Value>)>;

#[derive(Default)]
pub struct Store {
    data: RefCell<BTreeMap<Key, Versions>>,
    applied: Cell<Version>,
    advanced: Notify,
    /// Đã kéo log thành công ít nhất một lần (K9, C1).
    warm: Cell<bool>,
    /// `last_version` của log trong reply `pull` gần nhất (C1).
    tip: Cell<Version>,
}

fn at(vs: &Versions, rv: Version) -> Option<&Value> {
    let i = vs.partition_point(|e| e.0 <= rv);
    vs[..i].last().and_then(|e| e.1.as_ref())
}

impl Store {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn applied(&self) -> Version {
        self.applied.get()
    }

    /// Áp batch `v` (các transaction theo thứ tự `idx`). `v` phải lớn hơn `applied`: log chỉ giao batch mới.
    pub fn apply(&self, v: Version, slices: &[TxnSlice]) {
        assert!(
            v > self.applied.get(),
            "storage: batch {v} không lớn hơn applied {}",
            self.applied.get()
        );
        let mut data = self.data.borrow_mut();
        let mut staged: BTreeMap<Key, Option<Value>> = BTreeMap::new();
        for m in slices.iter().flatten() {
            match m {
                Mutation::Set(k, val) => {
                    staged.insert(k.clone(), Some(val.clone()));
                }
                Mutation::ClearRange(r) if !r.is_empty() => {
                    let live = data
                        .range::<[u8], _>(bounds(r))
                        .filter(|(_, vs)| vs.last().is_some_and(|e| e.1.is_some()))
                        .map(|(k, _)| k.clone());
                    let hit: Vec<Key> = live
                        .chain(staged.range::<[u8], _>(bounds(r)).map(|(k, _)| k.clone()))
                        .collect();
                    for k in hit {
                        staged.insert(k, None);
                    }
                }
                Mutation::ClearRange(_) => {}
            }
        }
        for (k, val) in staged {
            data.entry(k).or_default().push((v, val));
        }
        self.applied.set(v);
        drop(data);
        self.advanced.notify_waiters();
    }

    /// Không chờ: người gọi đã bảo đảm `applied >= rv`.
    pub fn get_at(&self, k: &[u8], rv: Version) -> Option<Value> {
        self.data.borrow().get(k).and_then(|vs| at(vs, rv).cloned())
    }

    pub fn range_at(&self, r: &KeyRange, rv: Version, limit: usize) -> Vec<(Key, Value)> {
        if r.is_empty() {
            return Vec::new();
        }
        self.data
            .borrow()
            .range::<[u8], _>(bounds(r))
            .filter_map(|(k, vs)| at(vs, rv).map(|v| (k.clone(), v.clone())))
            .take(limit)
            .collect()
    }

    /// `true` khi `applied >= rv`; `false` nếu quá `FUTURE_WAIT`.
    pub async fn wait_applied(&self, rv: Version) -> bool {
        let mut timer = Box::pin(sleep(FUTURE_WAIT));
        loop {
            if self.applied.get() >= rv {
                return true;
            }
            if let Either::Right(()) = select2(Box::pin(self.advanced.notified()), &mut timer).await
            {
                return self.applied.get() >= rv;
            }
        }
    }

    async fn handle(&self, q: StReq, bugs: BugFlags) -> StResp {
        // K4: bỏ chờ `applied >= rv`, đọc ngay phần đã áp (thiếu commit `<= rv` nếu storage đang tụt sau).
        // K9: bỏ chờ tới khi vòng kéo xong lần đầu. C1: đã kéo, nhưng tip của log cũ quá `C1_IDLE_US` (log im lặng).
        let idle = now().as_nanos() / 1_000 > self.tip.get() + C1_IDLE_US;
        let stale_ok =
            bugs.k4 || (bugs.k9 && !self.warm.get()) || (bugs.c1 && self.warm.get() && idle);
        crash_point().await;
        let resp = match q {
            StReq::Get { key, rv } => {
                if !stale_ok && !self.wait_applied(rv).await {
                    return StResp::FutureVersion;
                }
                StResp::Value(self.get_at(&key, rv))
            }
            StReq::GetRange { range, rv, limit } => {
                if !stale_ok && !self.wait_applied(rv).await {
                    return StResp::FutureVersion;
                }
                let limit = usize::try_from(limit).unwrap_or(usize::MAX);
                StResp::Range(self.range_at(&range, rv, limit))
            }
        };
        // Đã đọc xong, chưa trả lời: crash ở đây làm client thấy `Reset`.
        crash_point().await;
        resp
    }
}

/// Storage dừng vì log trả phản hồi ngoài giao thức của `Pull` (chỉ ở `Source::Fixed`, nơi gen không bao giờ đổi).
#[derive(Debug)]
pub struct PullError(pub Box<LogResp>);

/// Nơi storage biết nên kéo log nào.
pub enum Source {
    /// Gen và log cố định (test M1, không có recovery): phản hồi lạ của log là bug giao thức (`PullError`).
    Fixed { generation: Gen, logs: [Addr; 3] },
    /// Đọc `CoreState` từ coordinator (`peek`); chuyển sang gen mới khi log của gen đó chịu giao (R3, `Pull` không
    /// `NotYet`/`WrongGen`/`Locked`). Gen cũ còn giao được tới KCV cuối của nó trong lúc chờ.
    Coord([Addr; 3]),
}

/// Chu kỳ `peek` của storage ở `Source::Coord`.
const DISCOVER: Duration = Duration::from_millis(50);

/// Log đang kéo: (gen, ba log, chỉ số log đang dùng, RPC tới log đó).
type Pulling = (Gen, [Addr; 3], usize, RpcClient<LogReq, LogResp>);

type Target = Rc<RefCell<Option<(Gen, [Addr; 3])>>>;

/// Task dò gen mới nhất: `peek` mỗi `DISCOVER`, chỉ ghi nhận gen lớn hơn. Lỗi `peek` hay giá trị chưa có là chuyện thường.
async fn discover(coords: [Addr; 3], target: Target) {
    let cc = coord::Client::new(coords);
    loop {
        if let Ok(r) = cc.peek().await
            && r.value_gen > 0
            && let Ok(core) = CoreState::decode(&r.value)
            && target.borrow().is_none_or(|(g, _)| core.generation > g)
        {
            *target.borrow_mut() = Some((core.generation, core.logs));
        }
        sleep(DISCOVER).await;
    }
}

async fn pull_once(
    rpc: &RpcClient<LogReq, LogResp>,
    generation: Gen,
    from: Version,
) -> Result<LogResp, RpcError> {
    let req = LogReq::Pull {
        generation,
        from,
        max_bytes: PULL_BYTES,
    };
    rpc.call(&req, RPC_TIMEOUT).await
}

fn take_batches(store: &Store, resp: LogResp) {
    if let LogResp::Batches {
        batches,
        last_version,
        ..
    } = resp
    {
        for (v, slices) in batches {
            store.apply(v, &slices);
        }
        store.tip.set(last_version);
        store.warm.set(true);
    }
}

/// Vòng kéo log: một log bất kỳ trong ba (log nào cũng giao cùng một chuỗi, chỉ tới KCV mà chính nó đã nhận), đổi sang log
/// kế khi RPC lỗi để một log bị cắt không chặn storage. Không có điểm crash có nhãn trong vòng này: `apply` đồng bộ và state
/// chỉ ở RAM nên crash trước hay sau đều dẫn tới cùng một storage rỗng kéo lại từ log, còn điểm đầu vòng từng có (M1) nay
/// 0 hit ở 10^4 seed (cổng `scripts/ci.sh`): task kéo gần như luôn treo trong `pull` RPC, crash ở đó đã được đếm ở `rpc.rs`.
///
/// `target` là gen mới nhất đã biết. Gen lớn hơn gen đang kéo thì thử `Pull` ở đó trước: chỉ khi nhận `Batches` mới chuyển
/// (gen mới chưa có `Append` đầu thì tiền tố `<= RV` chưa giao; storage không rollback, chỉ tiến theo log đã chịu giao).
async fn pull_loop(store: Rc<Store>, target: Target, strict: bool) -> PullError {
    let mut cur: Option<Pulling> = None;
    loop {
        let want = *target.borrow();
        if let Some((g, logs)) = want
            && cur.as_ref().is_none_or(|c| g > c.0)
        {
            for (i, a) in logs.iter().enumerate() {
                let probe = RpcClient::<LogReq, LogResp>::new(*a);
                match pull_once(&probe, g, store.applied()).await {
                    Ok(r @ LogResp::Batches { .. }) => {
                        take_batches(&store, r);
                        cur = Some((g, logs, i, probe));
                        break;
                    }
                    Ok(LogResp::NotYet) => break,
                    Ok(other) if strict => return PullError(Box::new(other)),
                    Ok(LogResp::WrongGen { .. } | LogResp::Locked { .. }) => break,
                    Err(_) => {}
                    Ok(other) => return PullError(Box::new(other)),
                }
            }
            if cur.as_ref().is_some_and(|c| c.0 == g) {
                continue;
            }
        }
        let Some((g, logs, idx, rpc)) = cur.as_mut() else {
            sleep(PULL_RETRY).await;
            continue;
        };
        match pull_once(rpc, *g, store.applied()).await {
            Ok(r @ LogResp::Batches { .. }) => take_batches(&store, r),
            // Segment gen mới chưa nhận `Append` đầu: chưa giao gì, thử lại.
            Ok(LogResp::NotYet) => sleep(PULL_RETRY).await,
            Ok(other) if strict => return PullError(Box::new(other)),
            // Log đã sang gen khác: chờ `target` cho gen mới.
            Ok(_) => sleep(PULL_RETRY).await,
            Err(_) => {
                *idx = (*idx + 1) % logs.len();
                *rpc = RpcClient::new(logs[*idx]);
                sleep(PULL_RETRY).await;
            }
        }
    }
}

/// Kéo log theo `source` và phục vụ đọc trên `listener` cho tới khi process chết. `Err` khi vòng kéo gặp phản hồi ngoài giao thức
/// (xem `PullError`).
pub async fn run(listener: Listener, source: Source, bugs: BugFlags) -> Result<(), PullError> {
    let store = Rc::new(Store::new());
    let serving = serve(listener, {
        let store = Rc::clone(&store);
        move |q: StReq| {
            let store = Rc::clone(&store);
            async move { store.handle(q, bugs).await }
        }
    });
    let (target, strict) = match source {
        Source::Fixed { generation, logs } => {
            (Rc::new(RefCell::new(Some((generation, logs)))), true)
        }
        Source::Coord(coords) => {
            let t: Target = Rc::new(RefCell::new(None));
            let _ = spawn(discover(coords, Rc::clone(&t)));
            (t, false)
        }
    };
    match select2(
        Box::pin(pull_loop(store, target, strict)),
        Box::pin(serving),
    )
    .await
    {
        Either::Left(e) => Err(e),
        Either::Right(()) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        vec![b'a' + u8::try_from(i).expect("small")]
    }

    fn rrange(g: &mut Lcg) -> KeyRange {
        KeyRange::new(key(g.next(9)), key(g.next(9)))
    }

    /// Mô hình áp tuần tự từng mutation lên `BTreeMap` thường.
    fn model_apply(m: &mut BTreeMap<Key, Value>, slices: &[TxnSlice]) {
        for mu in slices.iter().flatten() {
            match mu {
                Mutation::Set(k, v) => {
                    m.insert(k.clone(), v.clone());
                }
                Mutation::ClearRange(r) => m.retain(|k, _| !r.contains(k)),
            }
        }
    }

    #[test]
    fn set_and_clear_interleaved_in_one_version_match_the_sequential_model() {
        for seed in 0..300 {
            let mut g = Lcg(seed);
            let store = Store::new();
            let mut model = BTreeMap::new();
            let mut snaps: Vec<(Version, BTreeMap<Key, Value>)> = vec![(0, BTreeMap::new())];
            let mut v = 0;
            for _ in 0..12 {
                v += 1 + g.next(3);
                let slices: Vec<TxnSlice> = (0..g.next(4))
                    .map(|_| {
                        (0..g.next(5))
                            .map(|_| {
                                if g.next(3) == 0 {
                                    Mutation::ClearRange(rrange(&mut g))
                                } else {
                                    Mutation::Set(
                                        key(g.next(8)),
                                        vec![u8::try_from(g.next(256)).expect("< 256")],
                                    )
                                }
                            })
                            .collect()
                    })
                    .collect();
                model_apply(&mut model, &slices);
                store.apply(v, &slices);
                snaps.push((v, model.clone()));
            }
            for (sv, snap) in &snaps {
                for i in 0..9 {
                    assert_eq!(
                        store.get_at(&key(i), *sv),
                        snap.get(&key(i)).cloned(),
                        "seed {seed} v {sv}"
                    );
                }
                for _ in 0..6 {
                    let r = rrange(&mut g);
                    let limit = usize::try_from(g.next(5)).expect("small");
                    let want: Vec<_> = snap
                        .iter()
                        .filter(|(k, _)| r.contains(k))
                        .take(limit)
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    assert_eq!(
                        store.range_at(&r, *sv, limit),
                        want,
                        "seed {seed} v {sv} {r:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn clear_hits_a_key_set_earlier_in_the_same_version_but_not_one_set_after() {
        let s = Store::new();
        let k = |x: &str| x.as_bytes().to_vec();
        let slices = vec![
            vec![
                Mutation::Set(k("b"), k("1")),
                Mutation::ClearRange(KeyRange::new("a", "c")),
                Mutation::Set(k("b2"), k("2")),
            ],
            vec![Mutation::ClearRange(KeyRange::new("b2", "b3"))],
            vec![Mutation::Set(k("b2"), k("3"))],
        ];
        s.apply(5, &slices);
        assert_eq!(s.get_at(b"b", 5), None);
        assert_eq!(s.get_at(b"b2", 5), Some(k("3")));
        assert_eq!(s.get_at(b"b2", 4), None);
    }
}
