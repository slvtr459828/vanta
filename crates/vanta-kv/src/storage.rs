//! Storage MVCC (ADR-0014 L1, ADR-0015 V4/V5, ADR-0018): một bản, một bên đọc của log. Phần `<= D` nằm trong engine
//! (`vanta-btree`, file `eng-storage`), cửa sổ `(D, applied]` nằm trong RAM.
//!
//! - **RAM** = `BTreeMap<Key, Vec<(Version, Option<Value>)>>` (mỗi key một danh sách tăng theo version; `None` = tombstone) cộng
//!   danh sách **range-tombstone** `(version, range)` và danh sách version các batch đã áp (`> D`).
//! - **Áp batch** theo thứ tự `idx` của transaction và thứ tự ghi của mutation (V4), gộp thành giá trị cuối của mỗi key
//!   tại version đó RỒI mới chèn: mỗi key tối đa một entry mỗi version. `ClearRange` đặt tombstone ở mọi key đang
//!   sống trong RAM tại thời điểm áp (kể cả key vừa `Set` trước đó trong cùng version) và ghi thêm một range-tombstone cho các
//!   key chỉ có trong engine; `Set` sau `ClearRange` thì sống. `apply` vẫn đồng bộ.
//! - **Đọc** `get(k, rv)`/`range(r, rv, limit)`: (a) chờ `applied >= rv` tối đa `FUTURE_WAIT`, quá thì `FutureVersion` (V5); (b) `rv`
//!   thấp hơn điểm bền của engine thì `TooOld`; (c) trong CÙNG MỘT bước đồng bộ (không `await` xen giữa) quyết định phần RAM và
//!   khởi động lần đọc engine, vì `Engine::{get, range}` lấy vé đọc lúc GỌI (đồng bộ, trước khi trả future; hợp đồng của `Engine`, từ `2cbc314`). Điểm bền dùng ở (b) là
//!   `engine.durable_point()`: đó là điểm bền của chính root mà vé đọc sẽ thấy (storage không giữ bản sao `D` riêng). Khoảng
//!   "root đã là `D'` mà RAM chưa dọn" không có ở engine hiện tại (`meta.set` và `Ok` của `commit` cùng một lượt poll), chỉ có ở `Fake`
//!   trong test, nhưng storage không dựa vào điều đó. Key không có entry RAM nào `<= rv` thì giá trị là giá trị
//!   engine, trừ khi một range-tombstone `T <= rv` phủ nó (RAM không có version nào của key trong `(T, rv]` vì không có entry `<= rv`).
//! - **Range** trộn RAM tại `rv` với `engine.range` theo từng lượt: tombstone che dòng của engine làm thiếu so với `limit` thì nạp
//!   tiếp từ key sau dòng cuối. Mỗi lượt là một vé đọc mới, nên sau lượt phải kiểm điểm bền chưa đổi; đổi (một lần flush chen vào,
//!   RAM `<= D'` có thể đã bị dọn) thì làm lại từ đầu, và `rv < D'` mới thì `TooOld`. Nhờ vậy không cần ghi nhớ vé đọc để hoãn dọn RAM.
//! - **Flush/`D`/restart/`Corrupt`**: xem `flush`.
//! - **Vòng kéo** `pull(applied)` tới một trong ba log bằng một `RpcClient` riêng: reply của một long-poll giữ một chỗ trong cổng
//!   `MAX_INFLIGHT`, nên không dùng chung client với RPC khác.
mod flush;
#[cfg(test)]
mod tests;

use std::cell::{Cell, OnceCell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::rc::Rc;

use vanta_btree::{E1, Engine, EngineError, OK};
use vanta_rt::sync::{Either, Notify, select2};
use vanta_rt::{Addr, Duration, Listener, now, sleep, spawn};

use crate::core_state::CoreState;
use crate::msg::{LogReq, LogResp, StReq, StResp};
use crate::rpc::{RpcClient, RpcError, serve};
use crate::types::{Gen, Key, KeyRange, Mutation, TxnSlice, Value, Version, key_after};
use crate::{BugFlags, RPC_TIMEOUT, coord, crash_point};

/// Thời gian tối đa một đọc chờ `applied >= rv`. Nhỏ hơn `RPC_TIMEOUT` để `FutureVersion` về kịp client.
pub const FUTURE_WAIT: Duration = Duration::from_millis(50);
/// Trần byte một lần `pull` (mềm: luôn ít nhất một batch).
const PULL_BYTES: u32 = 256 * 1024;
const PULL_RETRY: Duration = Duration::from_millis(10);
/// File engine trên đĩa của máy storage. Tiền tố `eng-` đưa nó vào phạm vi fault đĩa M3a (`disk_fault_prefix`).
const PATH: &str = "eng-storage";
/// Độ dài điểm `await` của mutant S6: vài nhịp flush ngắn (`buggify`), để một flush rơi vào khe.
const S6_GAP: Duration = Duration::from_millis(40);
/// Số dòng tối thiểu mỗi lần nạp `engine.range` trong một lượt đọc: lượt nhỏ hơn thì tombstone làm lượt sau lặp lại quá nhiều lần.
const RANGE_CHUNK: usize = 32;
/// C1 (đột biến): log im lặng quá ngần này (tip cũ hơn, tính bằng version = µs) thì storage coi là không còn gì phải chờ.
/// Lớn hơn nhịp heartbeat của proxy (`proxy::HEARTBEAT`, 100 ms) và một vòng retry `append`, nên chỉ cắt dài mới chạm.
pub const C1_IDLE_US: u64 = 250_000;

/// `[begin, end)` làm cận của `BTreeMap::range` (`Range<&[u8]>` không dùng được vì `[u8]` không `Sized`). Chỉ gọi khi
/// khoảng không rỗng: `range` panic nếu `begin > end`.
fn bounds(r: &KeyRange) -> (Bound<&[u8]>, Bound<&[u8]>) {
    (Bound::Included(&r.begin), Bound::Excluded(&r.end))
}

type Versions = Vec<(Version, Option<Value>)>;

/// Entry lớn nhất `<= rv` của một key.
fn at(vs: &Versions, rv: Version) -> Option<&(Version, Option<Value>)> {
    let i = vs.partition_point(|e| e.0 <= rv);
    vs[..i].last()
}

/// Thứ storage cần từ engine; `Engine` là hiện thực thật, test đơn vị dùng một engine giả (không cần sim) để chèn `NoSpace`, điểm
/// giữa `commit`, và đọc chen giữa các lượt.
pub(crate) trait Backing {
    fn durable_point(&self) -> Version;
    async fn get(&self, key: &[u8]) -> Result<Option<Value>, EngineError>;
    async fn range(&self, r: &KeyRange, limit: usize) -> Result<Vec<(Key, Value)>, EngineError>;
    async fn commit(&self, batch: &[(Key, Option<Value>)], d: Version) -> Result<(), EngineError>;
}

impl<const E: u32> Backing for Engine<E> {
    fn durable_point(&self) -> Version {
        Engine::durable_point(self)
    }
    async fn get(&self, key: &[u8]) -> Result<Option<Value>, EngineError> {
        Engine::get(self, key).await
    }
    async fn range(&self, r: &KeyRange, limit: usize) -> Result<Vec<(Key, Value)>, EngineError> {
        let r = vanta_btree::KeyRange::new(r.begin.clone(), r.end.clone());
        Engine::range(self, &r, limit).await
    }
    async fn commit(&self, batch: &[(Key, Option<Value>)], d: Version) -> Result<(), EngineError> {
        Engine::commit(self, batch, d).await
    }
}

/// Bộ đếm độ phủ của storage (M3a phase 04a mục 8): số lần đường khó chạm xảy ra. Chung một `Rc` cho mọi incarnation trong cả sim
/// (như `expires` của resolver), harness đọc cuối seed. Chỉ là số đo: không đổi hành vi, không vào digest.
#[derive(Default)]
pub struct StorageStats {
    /// Dòng đọc do engine phục vụ (key không có version nào `<= rv` trong RAM, cũng không bị range-tombstone che).
    engine_reads: Cell<u64>,
    /// Lần mở engine với `D > 0`.
    restart_d: Cell<u64>,
    /// Incarnation chết khi `engine.commit` còn đang chạy (cờ `committing` còn dựng lúc `open_store` của incarnation sau).
    crash_in_commit: Cell<u64>,
    committing: Cell<bool>,
    /// Lần xoá file engine vì `Corrupt` rồi dựng lại từ log.
    corrupt_rebuild: Cell<u64>,
    /// Lần `commit` trả `NoSpace` (nhịp sau thử lại).
    nospace_retry: Cell<u64>,
    /// Range-tombstone đã triển khai thành tombstone theo key trong một commit thành công.
    rtomb_deployed: Cell<u64>,
}

impl StorageStats {
    fn bump(c: &Cell<u64>, n: u64) {
        c.set(c.get() + n);
    }

    /// `(tên, giá trị)` của từng bộ đếm, cho `Workload::stats`.
    pub fn snapshot(&self) -> [(&'static str, u64); 6] {
        [
            ("st_engine_reads", self.engine_reads.get()),
            ("st_restart_d", self.restart_d.get()),
            ("st_crash_in_commit", self.crash_in_commit.get()),
            ("st_corrupt_rebuild", self.corrupt_rebuild.get()),
            ("st_nospace_retry", self.nospace_retry.get()),
            ("st_rtomb_deployed", self.rtomb_deployed.get()),
        ]
    }
}

/// Đọc không trả được giá trị.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReadError {
    /// `rv` thấp hơn điểm bền của engine.
    TooOld,
    Engine(EngineError),
}

impl From<EngineError> for ReadError {
    fn from(e: EngineError) -> Self {
        ReadError::Engine(e)
    }
}

pub(crate) struct Store<B: Backing> {
    engine: B,
    /// Cửa sổ MVCC trong RAM: mọi entry `> engine.durable_point()` (RAM chỉ dọn sau `Ok` của `commit`).
    data: RefCell<BTreeMap<Key, Versions>>,
    /// Range-tombstone `(version, range)` chưa triển khai xuống engine (`version > engine.durable_point()`), tăng theo version.
    rtombs: RefCell<Vec<(Version, KeyRange)>>,
    /// Version các batch đã áp mà `> engine.durable_point()`, tăng dần: `D'` của flush luôn là version của một batch có thật.
    batches: RefCell<VecDeque<Version>>,
    applied: Cell<Version>,
    advanced: Notify,
    /// Đã kéo log thành công ít nhất một lần (K9, C1).
    warm: Cell<bool>,
    /// `last_version` của log trong reply `pull` gần nhất (C1).
    tip: Cell<Version>,
    stats: Rc<StorageStats>,
    bugs: BugFlags,
    /// S3: bỏ batch đầu tiên của lần `Pull` kế tiếp (đặt một lần sau restart có `D > 0`).
    skip_first: Cell<bool>,
}

impl<B: Backing> Store<B> {
    /// Storage mới mở trên `engine`: `applied = D`, RAM rỗng; vòng kéo lấy phần `> D` từ log.
    pub(crate) fn new(engine: B, stats: Rc<StorageStats>, bugs: BugFlags) -> Self {
        let d = engine.durable_point();
        Store {
            engine,
            data: RefCell::default(),
            rtombs: RefCell::default(),
            batches: RefCell::default(),
            applied: Cell::new(d),
            advanced: Notify::default(),
            warm: Cell::new(false),
            tip: Cell::new(0),
            stats,
            bugs,
            skip_first: Cell::new(bugs.s3 && d > 0),
        }
    }

    pub(crate) fn applied(&self) -> Version {
        self.applied.get()
    }

    /// Áp batch `v` (các transaction theo thứ tự `idx`). `v` phải lớn hơn `applied`: log chỉ giao batch mới.
    pub(crate) fn apply(&self, v: Version, slices: &[TxnSlice]) {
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
                    // Key chỉ có trong engine không có entry RAM để đặt tombstone: range-tombstone che chúng khi đọc và được
                    // triển khai thành tombstone theo key lúc flush. Mutant S5: bỏ dòng này (`ClearRange` chỉ che key trong RAM).
                    if !self.bugs.s5 {
                        self.rtombs.borrow_mut().push((v, r.clone()));
                    }
                }
                Mutation::ClearRange(_) => {}
            }
        }
        for (k, val) in staged {
            data.entry(k).or_default().push((v, val));
        }
        self.batches.borrow_mut().push_back(v);
        self.applied.set(v);
        drop(data);
        self.advanced.notify_waiters();
    }

    /// Range-tombstone `T <= rv` phủ `key` (đã biết RAM không có entry nào của `key` `<= rv`).
    fn masked(&self, key: &[u8], rv: Version) -> bool {
        self.rtombs
            .borrow()
            .iter()
            .take_while(|(t, _)| *t <= rv)
            .any(|(_, r)| r.contains(key))
    }

    /// Không chờ `applied`: người gọi đã bảo đảm `applied >= rv` (xem đầu file về thứ tự (a) (b) (c)).
    pub(crate) async fn get(&self, key: &[u8], rv: Version) -> Result<Option<Value>, ReadError> {
        // (b) + (c): từ đây tới lúc gọi `engine.get` (lấy vé đồng bộ lúc gọi) không có `await`.
        if !self.bugs.s4 && rv < self.engine.durable_point() {
            return Err(ReadError::TooOld);
        }
        let ram = self
            .data
            .borrow()
            .get(key)
            .and_then(|vs| at(vs, rv).cloned());
        match ram {
            Some((_, v)) => Ok(v),
            None if self.masked(key, rv) => Ok(None),
            None => {
                StorageStats::bump(&self.stats.engine_reads, 1);
                // Mutant S6: `await` giữa quyết định phần RAM và lúc gọi `engine.get` (lấy vé); flush chen vào làm engine đã ở `D' > rv`.
                if self.bugs.s6 {
                    self.s6_gap().await;
                }
                Ok(self.engine.get(key).await?)
            }
        }
    }

    pub(crate) async fn range(
        &self,
        r: &KeyRange,
        rv: Version,
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, ReadError> {
        if r.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        'restart: loop {
            let d0 = self.engine.durable_point();
            if !self.bugs.s4 && rv < d0 {
                return Err(ReadError::TooOld);
            }
            let mut out = Vec::new();
            let mut cursor = r.begin.clone();
            loop {
                let n = (limit - out.len()).max(RANGE_CHUNK);
                if self.bugs.s6 {
                    self.s6_gap().await;
                }
                let rows = self
                    .engine
                    .range(&KeyRange::new(cursor.clone(), r.end.clone()), n)
                    .await?;
                // Điểm bền không đổi => vé của lượt này giữ đúng root `d0`, và RAM chưa bị dọn quá `d0`.
                if self.engine.durable_point() != d0 {
                    continue 'restart;
                }
                let next = (rows.len() == n)
                    .then(|| key_after(&rows[rows.len() - 1].0))
                    .filter(|b| *b < r.end);
                let end = next.as_ref().unwrap_or(&r.end);
                self.merge(&cursor, end, rows, rv, limit, &mut out);
                match next {
                    Some(b) if out.len() < limit => cursor = b,
                    _ => return Ok(out),
                }
            }
        }
    }

    /// Mutant S6: điểm `await` buggify; chỉ được gọi khi cờ bật (bản đúng không có `await` ở đây: xem đầu file về thứ tự (b) (c)).
    async fn s6_gap(&self) {
        if vanta_rt::buggify!() {
            sleep(S6_GAP).await;
        }
    }

    /// Trộn dòng engine trong `[cursor, end)` với RAM tại `rv`, nối vào `out` tới `limit`. Đồng bộ.
    fn merge(
        &self,
        cursor: &[u8],
        end: &[u8],
        rows: Vec<(Key, Value)>,
        rv: Version,
        limit: usize,
        out: &mut Vec<(Key, Value)>,
    ) {
        let data = self.data.borrow();
        let mut ram = (cursor < end)
            .then(|| data.range::<[u8], _>((Bound::Included(cursor), Bound::Excluded(end))))
            .into_iter()
            .flatten()
            .peekable();
        let mut eng = rows.into_iter().peekable();
        while out.len() < limit {
            let key = match (ram.peek(), eng.peek()) {
                (None, None) => return,
                (Some((k, _)), None) => (*k).clone(),
                (None, Some((k, _))) => k.clone(),
                (Some((a, _)), Some((b, _))) => (*a).min(b).clone(),
            };
            let from_ram = ram.next_if(|(k, _)| **k == key);
            let from_eng = eng.next_if(|(k, _)| *k == key);
            let hit = from_ram.and_then(|(_, vs)| at(vs, rv));
            let value = match (hit, from_eng) {
                (Some((_, v)), _) => v.clone(),
                (None, Some((_, v))) if !self.masked(&key, rv) => {
                    StorageStats::bump(&self.stats.engine_reads, 1);
                    Some(v)
                }
                (None, _) => None,
            };
            if let Some(v) = value {
                out.push((key, v));
            }
        }
    }

    /// `true` khi `applied >= rv`; `false` nếu quá `FUTURE_WAIT`.
    pub(crate) async fn wait_applied(&self, rv: Version) -> bool {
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
                self.get(&key, rv).await.map(StResp::Value)
            }
            StReq::GetRange { range, rv, limit } => {
                if !stale_ok && !self.wait_applied(rv).await {
                    return StResp::FutureVersion;
                }
                let limit = usize::try_from(limit).unwrap_or(usize::MAX);
                self.range(&range, rv, limit).await.map(StResp::Range)
            }
        };
        let resp = match resp {
            Ok(r) => r,
            Err(ReadError::TooOld) => StResp::TooOld,
            // Hỏng engine: không có replica khác để sửa (M3a), dựng lại từ log. Không trả lời; client thấy `Reset`.
            Err(ReadError::Engine(e)) => match flush::fatal(e, &self.stats).await {},
        };
        // Đã đọc xong, chưa trả lời: crash ở đây làm client thấy `Reset`.
        crash_point().await;
        resp
    }
}

/// Reply trong lúc engine còn đang mở (sau restart `open` chờ `ZOMBIE_MAX`): chưa có gì để đọc. Bản đúng để client abort
/// (`FutureVersion`); K4/K9 bỏ chờ nên trả rỗng như storage rỗng của M1.
async fn not_open(q: StReq, bugs: BugFlags) -> StResp {
    if bugs.k4 || bugs.k9 {
        return match q {
            StReq::Get { .. } => StResp::Value(None),
            StReq::GetRange { .. } => StResp::Range(Vec::new()),
        };
    }
    sleep(FUTURE_WAIT).await;
    StResp::FutureVersion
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

fn take_batches<B: Backing>(store: &Store<B>, resp: LogResp) {
    if let LogResp::Batches {
        batches,
        last_version,
        ..
    } = resp
    {
        for (i, (v, slices)) in batches.into_iter().enumerate() {
            // Mutant S3: sau restart có `D > 0` bỏ batch đầu tiên log giao.
            if i == 0 && store.skip_first.replace(false) {
                continue;
            }
            store.apply(v, &slices);
        }
        store.tip.set(last_version);
        store.warm.set(true);
    }
}

/// Vòng kéo log: một log bất kỳ trong ba (log nào cũng giao cùng một chuỗi, chỉ tới KCV mà chính nó đã nhận), đổi sang log
/// kế khi RPC lỗi để một log bị cắt không chặn storage. Không có điểm crash có nhãn trong vòng này: `apply` đồng bộ và cửa sổ
/// RAM chỉ là `(D, applied]` nên crash trước hay sau đều dẫn tới cùng một storage mở lại tại `D` và kéo phần còn lại từ log, còn
/// điểm đầu vòng từng có (M1) nay 0 hit ở 10^4 seed (cổng `scripts/ci.sh`): task kéo gần như luôn treo trong `pull` RPC, crash ở đó
/// đã được đếm ở `rpc.rs`.
///
/// `target` là gen mới nhất đã biết. Gen lớn hơn gen đang kéo thì thử `Pull` ở đó trước: chỉ khi nhận `Batches` mới chuyển
/// (gen mới chưa có `Append` đầu thì tiền tố `<= RV` chưa giao; storage không rollback, chỉ tiến theo log đã chịu giao).
async fn pull_loop<const E: u32>(
    store: Rc<Store<Engine<E>>>,
    target: Target,
    strict: bool,
) -> PullError {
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
/// (xem `PullError`). Mở engine tại `PATH` trước khi kéo (`open` chờ `ZOMBIE_MAX`; trong lúc đó đọc nhận `not_open`), bắt đầu từ
/// `applied = D`; flush chạy ở một task riêng của process này.
pub async fn run(
    listener: Listener,
    source: Source,
    bugs: BugFlags,
    stats: Rc<StorageStats>,
) -> Result<(), PullError> {
    // E1 (mutant của engine, bỏ kiểm crc khi đọc page): chọn kiểu engine một lần, đường đúng không có nhánh runtime.
    if bugs.e1 {
        run_on::<E1>(listener, source, bugs, stats).await
    } else {
        run_on::<OK>(listener, source, bugs, stats).await
    }
}

async fn run_on<const E: u32>(
    listener: Listener,
    source: Source,
    bugs: BugFlags,
    stats: Rc<StorageStats>,
) -> Result<(), PullError> {
    let cell: Rc<OnceCell<Rc<Store<Engine<E>>>>> = Rc::default();
    let serving = serve(listener, {
        let cell = Rc::clone(&cell);
        move |q: StReq| {
            let cell = Rc::clone(&cell);
            async move {
                match cell.get() {
                    Some(store) => store.handle(q, bugs).await,
                    None => not_open(q, bugs).await,
                }
            }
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
    let pulling = async move {
        let store = flush::open_store::<E>(stats, bugs).await;
        let _ = cell.set(Rc::clone(&store));
        let _ = spawn(flush::flush_loop(Rc::clone(&store)));
        pull_loop(store, target, strict).await
    };
    match select2(Box::pin(pulling), Box::pin(serving)).await {
        Either::Left(e) => Err(e),
        Either::Right(()) => Ok(()),
    }
}
