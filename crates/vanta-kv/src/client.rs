//! Client KV (ADR-0015 V5). `Client` giữ hai `RpcClient` (proxy, storage); `Transaction` giữ read version, read range,
//! write set và conflict range tường minh.
//!
//! - `get` xem write set trước (read-your-writes); chỉ khi phải hỏi storage mới thêm read range của key đó.
//! - `get_range(r, limit)` trộn kết quả storage với write set cục bộ (`Set` và `ClearRange` đã ghi) RỒI mới cắt `limit`.
//!   Read range = `[r.begin, key_cuối_đã_trả\0)` nếu chạm `limit`, ngược lại `r`, tính trên kết quả đã trộn.
//! - Lỗi đọc (`FutureVersion`, mất kết nối) làm hỏng cả transaction: mọi thao tác sau và `commit` trả lại lỗi đó, không gửi gì.
//! - `commit` không tự retry. Outcome (V5): `Committed`; lý do tường minh của proxy (`Conflict`, `TooOld`); `NotSent`
//!   (RPC chắc chắn chưa gửi byte nào, nên chắc chắn chưa có hiệu lực); còn lại sau khi đã bắt đầu gửi là `Unknown`.
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::rc::Rc;

use vanta_rt::Addr;

use crate::core_state::CoreState;
use crate::msg::{PxReq, PxResp, StReq, StResp};
use crate::rpc::{RpcClient, RpcError};
use crate::types::{Key, KeyRange, Mutation, TxnSlice, Value, Version, key_after};
use crate::{BugFlags, RPC_TIMEOUT, coord, crash_point};

/// Trần kích thước một transaction (write set + conflict range, byte xấp xỉ): giữ batch nhỏ hơn trần frame 4 MiB.
pub const MAX_TXN_BYTES: usize = 16 * 1024;
/// Key dài nhất engine nhận (`vanta_btree::format::MAX_KEY`): storage đẩy mọi key đã commit xuống engine nên vượt là lỗi lập
/// trình ở client, không phải lỗi runtime ở storage. Value đã bị `MAX_TXN_BYTES` chặn thấp hơn nhiều so với `MAX_VALUE` của engine.
pub const MAX_KEY: usize = vanta_btree::format::MAX_KEY;
/// Số hàng tối đa mỗi lần hỏi storage trong `get_range`.
pub const SCAN_CHUNK: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// Verdict của resolver (phase 04). Aborted.
    Conflict,
    /// `rv` ngoài cửa sổ: verdict của resolver (phase 04) hoặc `StResp::TooOld` của storage (`rv` thấp hơn điểm bền `D`). Aborted.
    TooOld,
    /// Storage chưa áp tới `rv` sau một timeout. Aborted (lỗi đọc).
    FutureVersion,
    /// Quá `MAX_TXN_BYTES`; không gửi gì. Aborted.
    TooLarge,
    /// Lỗi RPC khi GRV hoặc đọc (không có hiệu ứng ghi). Aborted.
    Reset,
    /// `commit` chắc chắn chưa gửi byte nào. Aborted.
    NotSent,
    /// `commit` đã bắt đầu gửi mà không có kết quả: có thể đã commit.
    Unknown,
    /// Proxy/storage trả phản hồi không thuộc giao thức của lời gọi (bug giao thức; sau recovery còn là phản hồi gen khác).
    /// Với `commit`: transaction có thể đã commit, người gọi phải coi như `Unknown`.
    Unexpected,
}

/// Đường tới proxy và storage của một gen (một `RpcClient` mỗi bên).
struct Route {
    addrs: (Addr, Addr),
    px: RpcClient<PxReq, PxResp>,
    st: RpcClient<StReq, StResp>,
}

impl Route {
    fn new(proxy: Addr, storage: Addr) -> Rc<Self> {
        Rc::new(Route {
            addrs: (proxy, storage),
            px: RpcClient::new(proxy),
            st: RpcClient::new(storage),
        })
    }
}

pub struct Client {
    route: RefCell<Option<Rc<Route>>>,
    /// Có `coords` thì địa chỉ proxy/storage lấy từ `CoreState` (`peek`); lỗi RPC đánh dấu `stale` để `begin` kế tiếp dò lại.
    coords: Option<coord::Client>,
    stale: Cell<bool>,
    bugs: BugFlags,
}

impl Client {
    /// Phải gọi trong process của client (hai `RpcClient` spawn task quản lý kết nối vào process gọi).
    pub fn new(proxy: Addr, storage: Addr) -> Self {
        Client {
            route: RefCell::new(Some(Route::new(proxy, storage))),
            coords: None,
            stale: Cell::new(false),
            bugs: BugFlags::default(),
        }
    }

    /// Client tìm proxy/storage qua `CoreState` ở 3 coordinator (R3: proxy chết hoặc sang gen khác thì dò lại).
    pub fn discovering(coords: [Addr; 3]) -> Self {
        Client {
            route: RefCell::new(None),
            coords: Some(coord::Client::new(coords)),
            stale: Cell::new(false),
            bugs: BugFlags::default(),
        }
    }

    /// Bật cờ đột biến của client (chỉ `k3`), cho fixture của checker.
    pub fn with_bugs(mut self, bugs: BugFlags) -> Self {
        self.bugs = bugs;
        self
    }

    /// Đường hiện hành; dò lại `CoreState` khi chưa có hoặc vừa có lỗi. Không dò được mà chưa có đường thì `Reset`.
    async fn route(&self) -> Result<Rc<Route>, Error> {
        if let Some(cc) = &self.coords
            && (self.stale.get() || self.route.borrow().is_none())
            && let Ok(r) = cc.peek().await
            && r.value_gen > 0
            && let Ok(core) = CoreState::decode(&r.value)
        {
            let same = self
                .route
                .borrow()
                .as_ref()
                .is_some_and(|c| c.addrs == (core.proxy, core.storage));
            if !same {
                *self.route.borrow_mut() = Some(Route::new(core.proxy, core.storage));
            }
            self.stale.set(false);
        }
        self.route.borrow().clone().ok_or(Error::Reset)
    }

    pub async fn begin(&self) -> Result<Transaction<'_>, Error> {
        crash_point().await;
        let route = self.route().await?;
        let res = route.px.call(&PxReq::Grv, RPC_TIMEOUT).await;
        crash_point().await;
        match res {
            // `Grv(0)` là reply bỏ đi của `proxy::submit` khi hết `COMMIT_WAIT`, không phải read version: coi là lỗi để route lại,
            // không bao giờ đọc snapshot 0 sau khi đã có commit được ack. (Với `RPC_TIMEOUT < COMMIT_WAIT` reply này không tới
            // được một `call` còn sống; kiểm ở đây để không phụ thuộc bất đẳng thức đó.)
            Ok(PxResp::Grv(0)) => {
                self.stale.set(true);
                Err(Error::Reset)
            }
            Ok(PxResp::Grv(rv)) => Ok(Transaction {
                client: self,
                route,
                rv,
                reads: Vec::new(),
                writes: Vec::new(),
                wranges: Vec::new(),
                bytes: 0,
                failed: None,
            }),
            Ok(_) => {
                self.stale.set(true);
                Err(Error::Unexpected)
            }
            Err(_) => {
                self.stale.set(true);
                Err(Error::Reset)
            }
        }
    }
}

pub struct Transaction<'a> {
    client: &'a Client,
    route: Rc<Route>,
    rv: Version,
    reads: Vec<KeyRange>,
    writes: TxnSlice,
    wranges: Vec<KeyRange>,
    bytes: usize,
    failed: Option<Error>,
}

/// Giá trị cục bộ của `key` theo write set: `Some(Some(v))` đã `Set`, `Some(None)` đã bị xoá, `None` chưa đụng tới.
fn local_get(writes: &[Mutation], key: &[u8]) -> Option<Option<Value>> {
    writes.iter().rev().find_map(|m| match m {
        Mutation::Set(k, v) if k == key => Some(Some(v.clone())),
        Mutation::ClearRange(r) if r.contains(key) => Some(None),
        _ => None,
    })
}

/// Trộn hàng của storage với write set rồi cắt `limit`. `fetch(range, n)` trả tối đa `n` hàng của storage trong `range`
/// theo thứ tự key tăng. Trả các hàng đã trộn và read range đúng biên (xem đầu file). `pub` để `vanta-workload` kiểm chéo
/// với `witness::expected_range` (hai bản viết độc lập của cùng ngữ nghĩa).
pub async fn scan_merged<F>(
    writes: &[Mutation],
    r: &KeyRange,
    limit: usize,
    fetch: F,
) -> Result<(Vec<(Key, Value)>, KeyRange), Error>
where
    F: AsyncFn(&KeyRange, usize) -> Result<Vec<(Key, Value)>, Error>,
{
    if r.is_empty() {
        return Ok((Vec::new(), r.clone()));
    }
    if limit == 0 {
        return Ok((Vec::new(), KeyRange::new(r.begin.clone(), r.begin.clone())));
    }
    let locals: BTreeSet<Key> = writes
        .iter()
        .filter_map(|m| match m {
            Mutation::Set(k, _) if r.contains(k) => Some(k.clone()),
            _ => None,
        })
        .collect();
    let chunk = limit.min(SCAN_CHUNK);
    let mut out: Vec<(Key, Value)> = Vec::new();
    let mut cursor = r.begin.clone();
    'scan: loop {
        let rows = fetch(&KeyRange::new(cursor.clone(), r.end.clone()), chunk).await?;
        let exhausted = rows.len() < chunk;
        // Mọi hàng của storage trong [cursor, bound) đã có trong `rows`.
        let bound = rows
            .last()
            .filter(|_| !exhausted)
            .map(|(k, _)| key_after(k));
        let mut keys: std::collections::BTreeMap<Key, Option<Value>> =
            rows.into_iter().map(|(k, v)| (k, Some(v))).collect();
        for k in locals.range::<[u8], _>((
            std::ops::Bound::Included(cursor.as_slice()),
            std::ops::Bound::Unbounded,
        )) {
            if bound.as_ref().is_some_and(|b| k >= b) {
                break;
            }
            keys.entry(k.clone()).or_insert(None);
        }
        for (k, stored) in keys {
            let v = local_get(writes, &k).unwrap_or(stored);
            if let Some(v) = v {
                out.push((k, v));
                if out.len() == limit {
                    break 'scan;
                }
            }
        }
        match bound {
            Some(b) => cursor = b,
            None => break,
        }
    }
    let read = if out.len() == limit {
        let last = &out[out.len() - 1].0;
        KeyRange::new(r.begin.clone(), key_after(last))
    } else {
        r.clone()
    };
    Ok((out, read))
}

impl Transaction<'_> {
    pub fn read_version(&self) -> Version {
        self.rv
    }

    fn check(&self) -> Result<(), Error> {
        self.failed.map_or(Ok(()), Err)
    }

    fn fail<T>(&mut self, e: Error) -> Result<T, Error> {
        self.failed = Some(e);
        Err(e)
    }

    async fn storage(&self, req: StReq) -> Result<StResp, Error> {
        crash_point().await;
        let res = self.route.st.call(&req, RPC_TIMEOUT).await;
        crash_point().await;
        match res {
            Ok(StResp::FutureVersion) => Err(Error::FutureVersion),
            Ok(StResp::TooOld) => Err(Error::TooOld),
            Ok(r) => Ok(r),
            Err(RpcError::NotSent | RpcError::Unknown) => {
                self.client.stale.set(true);
                Err(Error::Reset)
            }
        }
    }

    pub async fn get(&mut self, key: &[u8]) -> Result<Option<Value>, Error> {
        self.check()?;
        if let Some(v) = local_get(&self.writes, key) {
            return Ok(v);
        }
        let req = StReq::Get {
            key: key.to_vec(),
            rv: self.rv,
        };
        match self.storage(req).await {
            Ok(StResp::Value(v)) => {
                self.add_read_conflict_range(KeyRange::point(key));
                Ok(v)
            }
            Ok(_) => self.fail(Error::Unexpected),
            Err(e) => self.fail(e),
        }
    }

    pub async fn get_range(
        &mut self,
        r: &KeyRange,
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, Error> {
        self.check()?;
        let rv = self.rv;
        let this = &*self;
        let scanned = scan_merged(&this.writes, r, limit, async |sub: &KeyRange, n: usize| {
            let req = StReq::GetRange {
                range: sub.clone(),
                rv,
                limit: u32::try_from(n).expect("chunk <= SCAN_CHUNK"),
            };
            match this.storage(req).await? {
                StResp::Range(rows) => Ok(rows),
                _ => Err(Error::Unexpected),
            }
        })
        .await;
        match scanned {
            Ok((rows, mut read)) => {
                // K3 (đột biến): read range của `get_range` bị `limit` cắt mở sai biên, thiếu chính key cuối đã trả.
                if self.client.bugs.k3
                    && let Some((last, _)) = rows.last().filter(|_| rows.len() == limit)
                {
                    read = KeyRange::new(read.begin, last.clone());
                }
                self.add_read_conflict_range(read);
                Ok(rows)
            }
            Err(e) => self.fail(e),
        }
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) {
        assert!(
            key.len() <= MAX_KEY,
            "key {} byte > MAX_KEY {MAX_KEY}",
            key.len()
        );
        let m = Mutation::Set(key.to_vec(), value.to_vec());
        self.bytes += m.wire_len();
        self.writes.push(m);
    }

    pub fn clear_range(&mut self, r: KeyRange) {
        let m = Mutation::ClearRange(r);
        self.bytes += m.wire_len();
        self.writes.push(m);
    }

    pub fn add_read_conflict_range(&mut self, r: KeyRange) {
        self.bytes += r.wire_len();
        self.reads.push(r);
    }

    pub fn add_write_conflict_range(&mut self, r: KeyRange) {
        self.bytes += r.wire_len();
        self.wranges.push(r);
    }

    /// Các read range đã ghi nhận (để test và history).
    pub fn read_ranges(&self) -> &[KeyRange] {
        &self.reads
    }

    pub async fn commit(self) -> Result<(Version, u32), Error> {
        self.check()?;
        if self.bytes > MAX_TXN_BYTES {
            return Err(Error::TooLarge);
        }
        let req = PxReq::Commit {
            rv: self.rv,
            reads: self.reads,
            writes: self.writes,
            wranges: self.wranges,
        };
        crash_point().await;
        let mut res = self.route.px.call(&req, RPC_TIMEOUT).await;
        // K10 (đột biến): retry commit một lần sau `Unknown` dù lần đầu có thể đã vào log.
        if self.client.bugs.k10 && matches!(res, Err(RpcError::Unknown)) {
            res = self.route.px.call(&req, RPC_TIMEOUT).await;
        }
        crash_point().await;
        match res {
            Ok(PxResp::Committed { cv, idx }) => Ok((cv, idx)),
            Ok(PxResp::Conflict) => Err(Error::Conflict),
            Ok(PxResp::TooOld) => Err(Error::TooOld),
            // `Grv(0)` là reply bỏ đi của `proxy::submit` khi hết `COMMIT_WAIT` (xem `begin`): commit có thể đã vào log nên là
            // `Unknown`. Client bị pause quá `COMMIT_WAIT` thì reply này nằm sẵn cùng timer của `call` và thắng nó, nên bất
            // đẳng thức `RPC_TIMEOUT < COMMIT_WAIT` không đủ để loại reply này.
            Ok(PxResp::Grv(0)) | Err(RpcError::Unknown) => {
                self.client.stale.set(true);
                Err(Error::Unknown)
            }
            Ok(_) => {
                self.client.stale.set(true);
                Err(Error::Unexpected)
            }
            Err(RpcError::NotSent) => {
                self.client.stale.set(true);
                Err(Error::NotSent)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    fn block_on<F: Future>(f: F) -> F::Output {
        let mut f = std::pin::pin!(f);
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                return v;
            }
        }
    }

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
        KeyRange::new(key(g.next(10)), key(g.next(10)))
    }

    /// `scan_merged` so với mô hình: áp write set lên snapshot, lọc range, cắt limit; read range đúng biên.
    /// Storage giả trả tối đa `n` hàng nên chunk nhỏ (limit 1..) ép vòng tiếp tục khi clear cục bộ xoá hết chunk.
    #[test]
    fn get_range_merged_with_write_set_matches_brute_force() {
        for seed in 0..2000 {
            let mut g = Lcg(seed);
            let snap: BTreeMap<Key, Value> = (0..g.next(10))
                .map(|_| {
                    (
                        key(g.next(9)),
                        vec![b's', u8::try_from(g.next(200)).expect("small")],
                    )
                })
                .collect();
            let writes: Vec<Mutation> = (0..g.next(6))
                .map(|_| {
                    if g.next(3) == 0 {
                        Mutation::ClearRange(rrange(&mut g))
                    } else {
                        Mutation::Set(
                            key(g.next(9)),
                            vec![b'w', u8::try_from(g.next(200)).expect("small")],
                        )
                    }
                })
                .collect();
            let r = rrange(&mut g);
            let limit = usize::try_from(g.next(6)).expect("small");

            let mut model = snap.clone();
            for m in &writes {
                match m {
                    Mutation::Set(k, v) => {
                        model.insert(k.clone(), v.clone());
                    }
                    Mutation::ClearRange(c) => model.retain(|k, _| !c.contains(k)),
                }
            }
            let want: Vec<(Key, Value)> = model
                .iter()
                .filter(|(k, _)| r.contains(k))
                .take(limit)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let want_read = if r.is_empty() {
                r.clone()
            } else if limit == 0 {
                KeyRange::new(r.begin.clone(), r.begin.clone())
            } else if want.len() == limit {
                KeyRange::new(r.begin.clone(), key_after(&want[limit - 1].0))
            } else {
                r.clone()
            };

            let (got, read) = block_on(scan_merged(
                &writes,
                &r,
                limit,
                async |sub: &KeyRange, n: usize| {
                    Ok(snap
                        .iter()
                        .filter(|(k, _)| sub.contains(k))
                        .take(n)
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect())
                },
            ))
            .expect("fetch ok");
            assert_eq!(
                got, want,
                "seed {seed} r {r:?} limit {limit} writes {writes:?} snap {snap:?}"
            );
            assert_eq!(read, want_read, "seed {seed}");
        }
    }

    #[test]
    fn read_your_writes_sees_the_last_mutation() {
        let w = vec![
            Mutation::Set(b"a".to_vec(), b"1".to_vec()),
            Mutation::ClearRange(KeyRange::new("a", "b")),
            Mutation::Set(b"c".to_vec(), b"2".to_vec()),
        ];
        assert_eq!(local_get(&w, b"a"), Some(None));
        assert_eq!(local_get(&w, b"c"), Some(Some(b"2".to_vec())));
        assert_eq!(local_get(&w, b"z"), None);
    }
}
