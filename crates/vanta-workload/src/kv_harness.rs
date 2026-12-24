//! Nền chung của các workload trên đường commit KV (client -> proxy -> sequencer -> log -> storage, có recovery): `kv-random`,
//! `kv-bank`, `kv-write-skew`, `kv-register`. Mỗi workload chỉ viết `Scenario` (dữ liệu ban đầu và MỘT transaction của
//! client) và hàm `check` trên history; topology, fault, liveness và barrier dùng chung ở đây.
//!
//! # Topology và lỗi
//! AZ0 = machine 0 (ROOT, không bao giờ là đích fault) + máy client; AZ1-3 mỗi AZ 3 máy, mỗi máy một worker, mỗi AZ một
//! coordinator (`kv_fleet`). Gen 1 và mọi gen sau do master recovery R3 dựng (`vanta_kv::master`): hệ tự phát hiện và tự phục hồi (candidate
//! `vanta_kv::fd`), harness chỉ đọc `CoreState`. Vai trò đổi máy theo gen nên `Driver` chạy với mọi machine (trừ machine 0) làm
//! đích partition và KHÔNG có đích process: crash process do `crasher` (client, storage, coordinator, vai trò lõi của
//! `CoreState` hiện tại). Crash máy, mất AZ và partition giữa hai AZ do `domain_loop` (06b); `SyncError` bật. Không sửa `Driver`.
//!
//! - **Miền lỗi** (`domain_loop`): một máy, một AZ (AZ1-3) tắt rồi bật lại, hoặc hai AZ mất liên lạc. Mỗi lần chỉ một miền,
//!   không chồng với crash lõi chưa qua gen mới; máy bật lại TRƯỚC heal (docs/fault-model.md, mục M2a).
//! - **Storage crash** => restart ngay (hoặc ở nhịp `init` kế khi storage tự chết vì engine `sync` lỗi/`Corrupt`): mở lại engine trên file
//!   `eng-storage` của máy rồi kéo log từ `D`, không còn dựng lại từ rỗng; đọc chờ `applied >= rv` trong lúc đó. File `eng-` nằm trong phạm vi
//!   fault đĩa M3a (`Workload::DISK_FAULT_PREFIX`: LSE khi crash máy, write chuyển hướng, đĩa đầy).
//! - **Client crash** => transaction đang dở là `Unknown` (invoke đã ghi trước RPC đầu); client thay thế dùng `cid` MỚI
//!   nên marker và trường `client` của history không trùng client cũ.
//! - **Crash vai trò lõi** (master, proxy, resolver, log) và **coordinator**: tối đa một cái treo cùng lúc. Coordinator
//!   được dựng lại ngay; vai trò lõi do master/candidate phát hiện và thay.
//! - **Partition tường minh** (`chaos`): `Driver` chọn cặp machine không theo vai trò (phần lớn vô nghĩa), nên thêm một
//!   task cắt đúng các cặp quan trọng của `CoreState` hiện tại (proxy-từng log, proxy-resolver, storage-từng log) và, khi cắt
//!   proxy-log, thường crash storage ngay giữa lúc đó (C1 của phase 06 cần tổ hợp này). Cùng núm với `Driver`
//!   (`partition_every`, `crash_process_every`) nên `--faults off`/`--disable-fault` tắt chúng theo.
//!
//! # Heal, liveness và kết thúc (ADR-0015 V6)
//! `heal` (ngân sách `T`) gồm bốn bước theo thứ tự, vượt ngân sách ở bất kỳ bước nào là `LivenessViolation` kèm tên
//! bước kẹt: (0) một gen khoẻ: mọi vai trò lõi sống, proxy đã mở, hai lần quan sát cùng gen (không dặn master chết); (1) mỗi slot client commit được ít nhất một transaction MỚI (bắt đầu sau heal);
//! (2) giết MỌI process client (không còn commit nào đang bay từ client), commit transaction barrier từ ROOT và kéo một
//! log tới hết version của nó. Mọi commit của client có `cv` nhỏ hơn `cv` barrier nên đã nằm trong log kéo về: log là bản
//! chốt để checker so; (3) storage đuổi kịp `committed_version` của proxy: một đọc tại GRV mới phải trả đúng giá trị barrier.
//!
//! Transaction chạy trong task phụ (`spawn`) của process client (ví dụ transaction "ngủ" của `kv-bank`) chết cùng
//! process: không tính cho liveness của slot, và ở lúc heal bị giết như mọi thứ của client.
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::future::Future;
use std::rc::Rc;

use vanta_io::crc32c::crc32c;
use vanta_io::frame::FRAME_MAX_LEN;
use vanta_kv::client::{Client, Error, MAX_TXN_BYTES, SCAN_CHUNK, Transaction};
use vanta_kv::coord::BootKind;
use vanta_kv::core_state::CoreState;
use vanta_kv::master::GenRecord;
use vanta_kv::msg::{LogReq, LogResp, PxReq, PxResp};
use vanta_kv::rpc::RpcClient;
use vanta_kv::types::{Batch, Gen, Key, KeyRange, Mutation, Value, Version};
use vanta_kv::{BugFlags, RPC_TIMEOUT, coord, log};
use vanta_rt::sim::{
    self, AzId, Cut, Domain, FaultConfig, Targets, create_az, create_machine, spawn_process_on,
};
use vanta_rt::sync::{Either, oneshot, select2};
use vanta_rt::{
    Addr, Duration, Instant, MachineId, ProcessId, Stream, kill, now, process_alive, restart,
    sleep, spawn, spawn_in, with_rng,
};
use vanta_sim::{Ctx, HistHasher, HistoryHash, OneFault, Verdict};

use crate::history::{Op, Outcome, Recorder, Txn, feed_log};
use crate::kv_fleet::{Fleet, init};
use crate::kv_sched::{self, Sched};
use crate::witness::{BARRIER_KEY, MARKER, PRELOAD_PREFIX};
pub(crate) const CLIENTS: u8 = 3;

pub(crate) fn below(n: u64) -> u64 {
    with_rng(Stream::App, |r| r.below(n))
}

/// Lý do của lỗi trước/trong lúc đọc: transaction bị bỏ, chưa gửi commit nên chắc chắn không vào log.
pub(crate) fn why(e: Error) -> &'static str {
    match e {
        Error::Conflict => "conflict",
        Error::TooOld => "too_old",
        Error::FutureVersion => "future_version",
        Error::TooLarge => "too_large",
        Error::Reset => "reset",
        Error::NotSent => "not_sent",
        Error::Unknown => "unknown",
        // Phản hồi ngoài giao thức: gen tĩnh nên là bug, không phải lỗi thường. Giữ như panic của M1 (seed fail rõ ràng).
        Error::Unexpected => panic!("client: phản hồi ngoài giao thức"),
    }
}

/// Một kịch bản trên đường commit KV: dữ liệu ban đầu và một transaction của client.
pub(crate) trait Scenario: 'static {
    /// Trạng thái dùng chung của các client trong một seed (ví dụ số op đã dùng của từng key).
    type State: Default + 'static;

    /// Ghi dữ liệu ban đầu, một lần, TRƯỚC khi client chạy và trước fault (nên commit được ngay). Phải đi qua `begin` và
    /// `commit_marked` để vào history như transaction thường.
    async fn setup(_rec: &Recorder, _cl: &Client) {}

    /// Chạy một transaction (từ `invoke` tới `finish`); `true` nếu nó `Committed`.
    async fn txn(rec: &Recorder, state: &Self::State, cl: &Client, cid: u8) -> bool;

    /// Lịch chaos tường minh của fixture (`kv_sched`); bản đúng không có.
    const SCHED: Sched = Sched::None;

    /// Lịch sử tối thiểu (byte) nạp trước client và fault, cho lịch cần bước chép dài (D22). `--preload-bytes` lớn hơn thì thắng.
    const PRELOAD: u64 = 0;
}

// ---- Value tự mô tả (M3a phase 04b) ------------------------------------------------------------------------------------
// `value_gốc || writer_txn_id (u64 BE) || crc32c(key || writer_txn_id || value_gốc) (u32 BE)`. Bọc ở MỘT chỗ (`KvTxn`, và
// `seal`/`unseal_log` cho các đường ghi/đọc log không qua `Transaction`), mở ngay khi nhận: history, witness và logic workload
// chỉ thấy value gốc. Phép kiểm độc lập với engine (không nằm ở storage): page hỏng lọt qua engine thì crc hoặc key không khớp.

/// Byte phụ của value bọc: 8 (writer) + 4 (crc).
const TAIL: usize = 12;
/// Writer của ghi không thuộc transaction nào trong history (preload, barrier, `Cluster::root_client`).
const HARNESS_WRITER: u64 = u64::MAX;
/// Trần key và value ĐÃ BỌC mà mọi workload `kv-*` ghi qua `KvTxn::set` (assert ở `set`). Key dài nhất ~12 byte, value ~20 byte: trần
/// thoáng nhưng đủ nhỏ để chứng minh phản hồi `Range` (tối đa `SCAN_CHUNK` hàng mỗi RPC) nằm trong một frame.
const KV_KEY_MAX: usize = 64;
const KV_VALUE_MAX: usize = 1024;
const _: () = assert!(KV_VALUE_MAX <= MAX_TXN_BYTES);
const _: () = assert!(SCAN_CHUNK * (KV_KEY_MAX + KV_VALUE_MAX) < FRAME_MAX_LEN as usize);

pub(crate) fn seal(key: &[u8], writer: u64, value: &[u8]) -> Value {
    let w = writer.to_be_bytes();
    let crc = crc32c(&[key, &w, value].concat());
    let mut out = Vec::with_capacity(value.len() + TAIL);
    out.extend_from_slice(value);
    out.extend_from_slice(&w);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

/// Value gốc nếu `wrapped` là value đã bọc hợp lệ của `key`; `None` nếu cụt, crc sai hoặc của key khác.
fn unseal<'v>(key: &[u8], wrapped: &'v [u8]) -> Option<&'v [u8]> {
    let (body, tail) = wrapped.split_at(wrapped.len().checked_sub(TAIL)?);
    let (writer, crc) = tail.split_at(8);
    let want = crc32c(&[key, writer, body].concat());
    (u32::from_be_bytes(crc.try_into().ok()?) == want).then_some(body)
}

/// Log không qua engine: value không mở ra là bug của harness (ghi thô quên bọc), không phải `corrupt_reached_client`.
fn unseal_log(log: Vec<Batch>) -> Vec<Batch> {
    let open = |m| match m {
        Mutation::Set(k, v) => {
            let v = unseal(&k, &v)
                .unwrap_or_else(|| {
                    panic!(
                        "harness: log chứa value chưa bọc ở key {}",
                        k.escape_ascii()
                    )
                })
                .to_vec();
            Mutation::Set(k, v)
        }
        m => m,
    };
    log.into_iter()
        .map(|(v, slices)| {
            (
                v,
                slices
                    .into_iter()
                    .map(|s| s.into_iter().map(open).collect())
                    .collect(),
            )
        })
        .collect()
}

/// `Transaction` của client, bọc value khi ghi và mở khi đọc. Value mở không ra thì ghi `corrupt_reached_client` vào `Recorder` và
/// trả `Error::Reset` (transaction bị bỏ, workload không đi tiếp trên byte rác).
pub(crate) struct KvTxn<'a> {
    t: Transaction<'a>,
    rec: &'a Recorder,
    writer: u64,
}

impl<'a> KvTxn<'a> {
    fn new(t: Transaction<'a>, rec: &'a Recorder, writer: u64) -> Self {
        Self { t, rec, writer }
    }

    fn open(&self, key: &[u8], wrapped: Value) -> Result<Value, Error> {
        if let Some(v) = unseal(key, &wrapped) {
            return Ok(v.to_vec());
        }
        self.rec.corrupt(format!(
            "writer-txn {} read key {} at rv {}: {} byte do not unseal (crc or key mismatch)",
            self.writer,
            key.escape_ascii(),
            self.t.read_version(),
            wrapped.len()
        ));
        Err(Error::Reset)
    }

    pub(crate) async fn get(&mut self, key: &[u8]) -> Result<Option<Value>, Error> {
        match self.t.get(key).await? {
            Some(w) => self.open(key, w).map(Some),
            None => Ok(None),
        }
    }

    pub(crate) async fn get_range(
        &mut self,
        r: &KeyRange,
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, Error> {
        let rows = self.t.get_range(r, limit).await?;
        rows.into_iter()
            .map(|(k, w)| self.open(&k, w).map(|v| (k, v)))
            .collect()
    }

    pub(crate) fn set(&mut self, key: &[u8], value: &[u8]) {
        let w = seal(key, self.writer, value);
        assert!(
            key.len() <= KV_KEY_MAX && w.len() <= KV_VALUE_MAX,
            "kv-*: key {} byte, value bọc {} byte vượt trần ({KV_KEY_MAX}, {KV_VALUE_MAX})",
            key.len(),
            w.len()
        );
        self.t.set(key, &w);
    }

    pub(crate) fn clear_range(&mut self, r: KeyRange) {
        self.t.clear_range(r);
    }

    pub(crate) async fn commit(self) -> Result<(Version, u32), Error> {
        self.t.commit().await
    }
}

/// Mở transaction trong history: `invoke` trước RPC đầu, `rv` ngay sau GRV. `None` = GRV lỗi (đã ghi `Aborted`).
pub(crate) async fn begin<'a>(
    rec: &'a Recorder,
    cl: &'a Client,
    cid: u8,
) -> Option<(u64, usize, KvTxn<'a>)> {
    let (id, idx) = rec.invoke(cid);
    match cl.begin().await {
        Ok(t) => {
            rec.set_rv(idx, t.read_version());
            Some((id, idx, KvTxn::new(t, rec, id)))
        }
        Err(e) => {
            rec.finish(idx, Outcome::Aborted(why(e)));
            None
        }
    }
}

/// Bỏ giữa chừng vì lỗi đọc (chưa gửi commit): luôn trả `false` ("không commit").
pub(crate) fn abort(rec: &Recorder, idx: usize, e: Error) -> bool {
    rec.finish(idx, Outcome::Aborted(why(e)));
    false
}

/// Đuôi chung của transaction ghi: marker (cũng là một ghi của transaction, vào history để write set của history khớp
/// từng mutation của slice trong log), commit, ghi outcome. `true` nếu `Committed`.
pub(crate) async fn commit_marked(
    rec: &Recorder,
    idx: usize,
    id: u64,
    cid: u8,
    mut t: KvTxn<'_>,
) -> bool {
    let mut mk = MARKER.to_vec();
    mk.push(b'0'.wrapping_add(cid));
    let value = id.to_be_bytes().to_vec();
    t.set(&mk, &value);
    rec.op(idx, Op::Set { key: mk, value });
    let outcome = match t.commit().await {
        Ok((cv, i)) => Outcome::Committed(cv, i),
        Err(Error::Unknown) => Outcome::Unknown,
        Err(e) => Outcome::Aborted(why(e)),
    };
    let committed = matches!(outcome, Outcome::Committed(..));
    rec.finish(idx, outcome);
    committed
}

/// Trạng thái dùng chung của các client trong một seed: cấp `cid`, và sổ liveness của giai đoạn heal.
struct Live {
    /// `cid` kế tiếp cho client thay thế (slot `i` khởi đầu với `cid = i`): marker và history không bao giờ trùng client chết.
    next_cid: Cell<u8>,
    /// Đã vào `heal_phase`: transaction BẮT ĐẦU từ giờ mới tính là "mới" cho liveness.
    healing: Cell<bool>,
    /// Slot đã commit thành công một transaction mới sau khi heal bắt đầu.
    fresh: RefCell<[bool; CLIENTS as usize]>,
}

impl Live {
    fn missing(&self) -> Vec<usize> {
        let f = self.fresh.borrow();
        (0..f.len()).filter(|i| !f[*i]).collect()
    }
}

async fn client_loop<S: Scenario>(c: Rc<Cluster<S>>, slot: usize, cid: u8) {
    let cl = Client::discovering(c.fleet.coords).with_bugs(c.bugs);
    loop {
        // Nghỉ 10..30 ms: ~1000 transaction mỗi seed với 3 client trong 10 s giả lập.
        sleep(Duration::from_millis(10 + below(21))).await;
        let after_heal = c.live.healing.get();
        if S::txn(&c.rec, &c.state, &cl, cid).await && after_heal {
            c.live.fresh.borrow_mut()[slot] = true;
        }
    }
}

/// Cluster của một seed: `Fleet` (coordinator, worker, candidate) cộng process client.
pub(crate) struct Cluster<S: Scenario> {
    pub(crate) rec: Recorder,
    pub(crate) state: S::State,
    live: Live,
    pub(crate) fleet: Rc<Fleet>,
    bugs: BugFlags,
    /// Process client theo slot.
    pub(crate) clients: Vec<ProcessId>,
}

/// Vị trí máy (xem đầu file). `machines`: mọi machine trừ machine 0 (đích partition của `Driver`).
pub(crate) struct Topo {
    /// Ba máy của mỗi AZ1-3.
    az: [[MachineId; 3]; 3],
    az_ids: [AzId; 3],
    clients: Vec<MachineId>,
    pub(crate) machines: Vec<MachineId>,
}

/// Dựng AZ và machine: AZ1-3 mỗi AZ 3 máy, AZ0 = ROOT + `CLIENTS` máy client.
pub(crate) fn topology() -> Topo {
    let azs = [
        create_az().expect("root"),
        create_az().expect("root"),
        create_az().expect("root"),
    ];
    let m = |az| create_machine(az).expect("root alive");
    let rows = azs.map(|az| [m(az), m(az), m(az)]);
    let clients: Vec<MachineId> = (0..CLIENTS).map(|_| m(AzId(0))).collect();
    let mut machines: Vec<MachineId> = rows.iter().flatten().copied().collect();
    machines.extend(&clients);
    Topo {
        az: rows,
        az_ids: azs,
        clients,
        machines,
    }
}

impl<S: Scenario> Cluster<S> {
    /// Dựng coordinator, worker và chờ gen 1 `Opened` (candidate tự tuyển master đầu tiên). `bugs` là cờ đột biến của fixture.
    pub(crate) async fn boot(t: &Topo, bugs: BugFlags) -> Rc<Cluster<S>> {
        let fleet = Fleet::boot(&t.az, bugs);
        let _ = spawn(init(Rc::clone(&fleet)));
        while fleet.stable_core().is_none() {
            sleep(Duration::from_millis(1)).await;
        }
        Rc::new(Cluster {
            rec: Recorder::default(),
            state: S::State::default(),
            live: Live {
                next_cid: Cell::new(CLIENTS),
                healing: Cell::new(false),
                fresh: RefCell::new([false; CLIENTS as usize]),
            },
            fleet,
            bugs,
            clients: t
                .clients
                .iter()
                .map(|m| spawn_process_on(*m).expect("up"))
                .collect(),
        })
    }

    /// Chạy client của mọi slot (`cid` = slot). Gọi sau `Scenario::setup`.
    pub(crate) fn start_clients(self: &Rc<Self>) {
        for (slot, pc) in self.clients.iter().enumerate() {
            let cid = u8::try_from(slot).expect("few clients");
            spawn_in(*pc, client_loop(Rc::clone(self), slot, cid)).expect("alive");
        }
    }

    /// Client của ROOT (setup, barrier, heal): tìm đường qua `CoreState` như client thật.
    pub(crate) fn root_client(&self) -> Client {
        Client::discovering(self.fleet.coords)
    }

    /// `cid` chưa dùng (marker và history không bao giờ trùng).
    pub(crate) fn fresh_cid(&self) -> u8 {
        let cid = self.live.next_cid.get();
        self.live
            .next_cid
            .set(cid.checked_add(1).expect("quá 255 client trong một seed"));
        cid
    }

    /// Dựng lại client vừa crash với `cid` mới (marker và history không trùng client cũ).
    pub(crate) fn revive_client(self: &Rc<Self>, pid: ProcessId) {
        let _ = restart(pid);
        if let Some(slot) = self.clients.iter().position(|c| *c == pid) {
            let cid = self.fresh_cid();
            spawn_in(pid, client_loop(Rc::clone(self), slot, cid)).expect("alive");
        }
    }

    /// Crash storage rồi dựng lại ngay (lịch tường minh của `chaos`).
    pub(crate) fn crash_storage(&self) {
        if let Some(row) = self.fleet.storage_row()
            && process_alive(row.pid)
            && sim::crash_process(row.pid).is_ok()
        {
            self.fleet.respawn_storage(&row);
        }
    }

    /// Crash một process do lịch fault chọn: client (dựng lại cid mới), storage, coordinator hoặc vai trò lõi của
    /// `CoreState` hiện tại (coordinator và vai trò lõi tối đa một cái treo, xem `Fleet::may_crash_core`).
    fn crash_one(self: &Rc<Self>) {
        let f = &self.fleet;
        let r = below(100);
        let core = f.probe().confirmed();
        if r >= 40 && f.may_crash_core() {
            if r < 60 {
                let i = usize::try_from(below(3)).expect("small");
                f.crash_core(f.coord_pid(i), true);
            } else if let Some(c) = core {
                let roles = [
                    c.master, c.proxy, c.resolver, c.logs[0], c.logs[1], c.logs[2],
                ];
                let a = roles[usize::try_from(below(roles.len() as u64)).expect("small")];
                if let Some(pid) = f.pid_of(a) {
                    f.crash_core(pid, false);
                }
            }
        } else if r < 25 {
            let pid =
                self.clients[usize::try_from(below(self.clients.len() as u64)).expect("small")];
            if process_alive(pid) && sim::crash_process(pid).is_ok() {
                self.revive_client(pid);
            }
        } else {
            self.crash_storage();
        }
    }
}

impl<S: Scenario> Cluster<S> {
    /// Một process sống do lịch pause chọn: cùng tập đích với `crash_one` (client, storage, coordinator, vai trò lõi của `CoreState`
    /// hiện tại), chọn đều. Không có đích thì `None`.
    fn pause_target(&self) -> Option<ProcessId> {
        let f = &self.fleet;
        let mut v: Vec<ProcessId> = (0..3).map(|i| f.coord_pid(i)).collect();
        v.extend(&self.clients);
        v.extend(f.storage_row().map(|r| r.pid));
        if let Some(c) = f.probe().confirmed() {
            for a in [
                c.master, c.proxy, c.resolver, c.logs[0], c.logs[1], c.logs[2],
            ] {
                v.extend(f.pid_of(a));
            }
        }
        v.retain(|p| process_alive(*p));
        (!v.is_empty()).then(|| v[usize::try_from(below(v.len() as u64)).expect("small")])
    }
}

/// Lịch pause (M3a phase 01b, `pause_every`/`pause_len_max`, tắt mặc định): như `crasher`, `Driver` không có đích process. Mỗi lần
/// chỉ một process bị pause và luôn được resume trước khi trả về (nên không còn pause khi sang heal); process bị crash trong lúc
/// pause thì resume là no-op.
async fn pauser<S: Scenario>(c: Rc<Cluster<S>>, f: FaultConfig, end: Instant) {
    let (every, max) = (f.pause_every.as_nanos(), f.pause_len_max.as_nanos());
    if every == 0 || max == 0 {
        return;
    }
    loop {
        let gap = Duration::from_nanos(1 + below(2 * every));
        if now() + gap >= end {
            return;
        }
        sleep(gap).await;
        if let Some(pid) = c.pause_target()
            && sim::pause_process(pid).is_ok()
        {
            sleep(Duration::from_nanos(1 + below(max))).await;
            let _ = sim::resume_process(pid);
        }
    }
}

/// Ba cặp đầu là proxy-log (cặp combo của `chaos`), rồi proxy-resolver, rồi storage-từng log, theo `CoreState` hiện tại.
fn core_pairs(f: &Fleet) -> Vec<(MachineId, MachineId)> {
    let Some(c) = f.probe().confirmed() else {
        return Vec::new();
    };
    let mut p: Vec<_> = c.logs.iter().map(|l| (c.proxy.0, l.0)).collect();
    p.push((c.proxy.0, c.resolver.0));
    p.extend(c.logs.iter().map(|l| (c.storage.0, l.0)));
    p.into_iter().filter(|(a, b)| a != b).collect()
}

/// Lịch crash tường minh: `Driver` không còn đích process (vai trò đổi theo gen), nên chaos tự crash theo cùng cadence
/// `crash_process_every` (`--faults off`/`--disable-fault` tắt theo).
async fn crasher<S: Scenario>(c: Rc<Cluster<S>>, f: FaultConfig, end: Instant) {
    let every = f.crash_process_every.as_nanos();
    if every == 0 {
        return;
    }
    loop {
        let gap = Duration::from_nanos(1 + below(2 * every));
        if now() + gap >= end {
            return;
        }
        sleep(gap).await;
        c.crash_one();
    }
}

/// Lần tiêm duy nhất của cổng thời gian (`--one-fault`): sau `at`, chờ gen ổn định rồi tiêm; ghi `(giờ, gen)` vào `Fleet::strike`.
/// Mất AZ chọn AZ đang chứa master của gen chốt (xấu nhất: master cùng log/proxy) và bật lại khi gen mới `Opened` (tối đa 8 s).
async fn strike<S: Scenario>(c: Rc<Cluster<S>>, t: Rc<Topo>, kind: OneFault, at: Duration) {
    sleep(at).await;
    let f = &c.fleet;
    let core = loop {
        if let Some(core) = f.stable_core() {
            break core;
        }
        sleep(Duration::from_millis(1)).await;
    };
    let before = f.counters.borrow().core_crashes;
    let row =
        t.az.iter()
            .position(|r| r.contains(&core.master.0))
            .expect("master nằm ở AZ1-3");
    let when = now().as_nanos();
    let hit = match kind {
        OneFault::Master => f.crash_master(),
        OneFault::Log => {
            let a = core.logs[usize::try_from(below(3)).expect("small")];
            if let Some(pid) = f.pid_of(a) {
                f.crash_core(pid, false);
            }
            f.counters.borrow().core_crashes > before
        }
        OneFault::Az => f.lose(Some(t.az_ids[row]), &t.az[row]),
    };
    if !hit {
        return;
    }
    f.strike.set(Some((when, core.generation)));
    if kind == OneFault::Az {
        let until = now() + Duration::from_secs(8);
        while f.probe().opened_gen.get() <= core.generation && now() < until {
            sleep(Duration::from_millis(10)).await;
        }
        f.restore(&t.az[row]);
    }
}

/// Số đo của cổng thời gian từ history và `Probe`: gen mới `G` = gen đầu tiên được chốt sau lần tiêm; mỗi bước là hiệu hai mốc.
/// Không có lần tiêm, không có gen mới, hoặc không có commit ack của gen mới thì chỉ `gate_ns = u64::MAX` (∞, không loại seed).
fn gate_stats<S: Scenario>(c: &Cluster<S>) -> Vec<(&'static str, u64)> {
    let inf = vec![("gate_ns", u64::MAX)];
    let Some((t0, old)) = c.fleet.strike.get() else {
        return inf;
    };
    let p = c.fleet.probe();
    let Some(g) = p
        .chosen()
        .into_iter()
        .filter(|r| r.generation > old && r.at_ns >= t0)
        .min_by_key(|r| r.generation)
    else {
        return inf;
    };
    // Commit ack đầu tiên của gen mới: `cv > RV` của nó (gen cũ bị khoá, không ack được version trên RV).
    let ack = c
        .rec
        .snapshot()
        .iter()
        .filter(|t| matches!(t.outcome, Outcome::Committed(cv, _) if cv > g.rv))
        .filter_map(|t| t.response)
        .filter(|r| *r >= g.at_ns)
        .min();
    let (Some(ack), Some(s1), Some(s2), Some(s4), Some(s5), Some(s6)) = (
        ack,
        p.step_at(g.generation, 1),
        p.step_at(g.generation, 2),
        p.step_at(g.generation, 4),
        p.step_at(g.generation, 5),
        p.step_at(g.generation, 6),
    ) else {
        return inf;
    };
    vec![
        ("gate_ns", ack - t0),
        ("gate_detect_ns", s1.saturating_sub(t0)),
        ("gate_read_ns", s2 - s1),
        ("gate_lock_ns", s4 - s2),
        ("gate_copy_ns", s5 - s4),
        ("gate_recruit_ns", s6 - s5),
        ("gate_write_ns", g.at_ns - s6),
        ("gate_open_ns", ack - g.at_ns),
    ]
}

/// Loại miền lỗi của `domain_loop`.
#[derive(Clone, Copy)]
enum Blast {
    /// Một máy của AZ1-3 tắt (`crash_machine_every`).
    Machine,
    /// Cả AZ1-3 tắt (`az_loss_every`).
    Az,
    /// Hai AZ trong AZ1-3 mất liên lạc (`az_partition_every`, `az_partition_len`).
    Cut,
}

/// Miền lỗi dài nhất (tắt hoặc cắt): không mở miền mới khi còn ít hơn khoảng này tới hết cửa sổ fault, để mọi miền đã
/// đóng (máy bật lại, partition heal) trước khi `fault_phase` tắt fault.
const MAX_DOWN: Duration = Duration::from_secs(2);

/// Ngân sách lỗi M2a (docs/fault-model.md): mỗi lần chỉ một miền (máy, AZ, process) hỏng, và chỉ khi `Fleet::try_open_domain`
/// (không crash lõi treo, gen ổn định); máy/AZ tắt được bật lại và dựng lại worker/coordinator/storage TRƯỚC heal. Chạy
/// tới `end`; mọi miền do nó mở đã đóng khi trả về.
async fn domain_loop<S: Scenario>(
    c: Rc<Cluster<S>>,
    t: Rc<Topo>,
    f: FaultConfig,
    blast: Blast,
    end: Instant,
) {
    let every = match blast {
        Blast::Machine => f.crash_machine_every,
        Blast::Az => f.az_loss_every,
        Blast::Cut => f.az_partition_every,
    }
    .as_nanos();
    if every == 0 {
        return;
    }
    let three = || usize::try_from(below(3)).expect("small");
    loop {
        let gap = Duration::from_nanos(1 + below(2 * every));
        if now() + gap + MAX_DOWN >= end {
            return;
        }
        sleep(gap).await;
        if !c.fleet.try_open_domain() {
            continue;
        }
        let down = Duration::from_millis(200 + below(1800));
        match blast {
            Blast::Machine => {
                let m = t.az[three()][three()];
                if c.fleet.lose(None, &[m]) {
                    sleep(down).await;
                    c.fleet.restore(&[m]);
                }
            }
            Blast::Az => {
                let i = three();
                if c.fleet.lose(Some(t.az_ids[i]), &t.az[i]) {
                    sleep(down).await;
                    c.fleet.restore(&t.az[i]);
                }
            }
            Blast::Cut => {
                let i = three();
                let j = (i + 1 + usize::from(below(2) == 0)) % 3;
                let (a, b) = (Domain::Az(t.az_ids[i]), Domain::Az(t.az_ids[j]));
                let cut = if below(1_000_000) >= u64::from(f.partition_asym_ppm) {
                    Cut::Both
                } else if below(2) == 0 {
                    Cut::AtoB
                } else {
                    Cut::BtoA
                };
                let len = f.az_partition_len.as_nanos().max(1);
                if sim::partition(a, b, cut).is_ok() {
                    sleep(Duration::from_nanos(1 + below(len))).await;
                    let _ = sim::heal(a, b);
                }
            }
        }
        c.fleet.close_domain();
    }
}

/// Partition tường minh giữa các vai trò quan trọng của `CoreState` hiện tại, cộng crash storage giữa lúc cắt proxy-log.
/// Cùng cadence và độ dài với `Driver` (`partition_every`, `partition_len_*`, `partition_asym_ppm`); crash chỉ khi
/// `crash_process_every > 0`. Chạy tới `end`, mọi partition của nó đã heal khi trả về.
async fn chaos<S: Scenario>(c: Rc<Cluster<S>>, f: FaultConfig, end: Instant) {
    let every = f.partition_every.as_nanos();
    if every == 0 {
        return;
    }
    loop {
        let gap = Duration::from_nanos(1 + below(2 * every));
        if now() + gap >= end {
            return;
        }
        sleep(gap).await;
        let pairs = core_pairs(&c.fleet);
        if pairs.len() < 7 {
            continue;
        }
        // Có crash thì một nửa số lần cắt là một cặp proxy-log (ba cặp đầu), đi kèm crash storage; còn lại chọn đều.
        let combo = f.crash_process_every.as_nanos() > 0 && below(2) == 0;
        let i = if combo {
            usize::try_from(below(3)).expect("small")
        } else {
            usize::try_from(below(pairs.len() as u64)).expect("small")
        };
        let (a, b) = pairs[i];
        let cut = if below(1_000_000) >= u64::from(f.partition_asym_ppm) {
            Cut::Both
        } else if below(2) == 0 {
            Cut::AtoB
        } else {
            Cut::BtoA
        };
        let span = f.partition_len_max.as_nanos() - f.partition_len_min.as_nanos();
        let len = f.partition_len_min.as_nanos() + below(span + 1);
        if sim::partition(Domain::Machine(a), Domain::Machine(b), cut).is_err() {
            return;
        }
        // Crash storage tại một điểm ngẫu nhiên của khoảng cắt proxy-log.
        let at = combo.then(|| below(len + 1));
        if let Some(at) = at {
            sleep(Duration::from_nanos(at)).await;
            c.crash_storage();
            sleep(Duration::from_nanos(len - at)).await;
        } else {
            sleep(Duration::from_nanos(len)).await;
        }
        let _ = sim::heal(Domain::Machine(a), Domain::Machine(b));
    }
}

/// Số lần `Pull` rỗng liên tiếp tới khi dò lại gen của log (heartbeat 100 ms ~ 2 lần; 8 lần ~ 400 ms).
const STALE_PULLS: u32 = 8;

/// Barrier (V6): commit tới khi `Committed`, rồi kéo log từ đầu tới hết version đó. Log chỉ giao tới KCV nên `cv` tới được
/// khi proxy gửi batch kế (GRV của harness, hoặc nhịp `proxy::HEARTBEAT`). Chạy trong ROOT. Sau recovery, log của gen mới
/// giao cả tiền tố (chuỗi nhiều tầng) nên cùng một `Pull` từ 0 trả lịch sử đầy đủ; gen đổi giữa chừng thì dò lại `CoreState`
/// và kéo lại từ đầu. Trả `(cv, log, lần thử thành công)`.
async fn barrier<S: Scenario>(c: &Cluster<S>) -> (Version, Vec<Batch>, u64) {
    let cl = c.root_client();
    let mut attempt = 0u64;
    let cv = loop {
        attempt += 1;
        if let Ok(t) = cl.begin().await {
            let mut t = KvTxn::new(t, &c.rec, HARNESS_WRITER);
            t.set(BARRIER_KEY, &attempt.to_be_bytes());
            if let Ok((cv, _)) = t.commit().await {
                break cv;
            }
        }
        sleep(Duration::from_millis(1)).await;
    };
    let pc = coord::Client::new(c.fleet.coords);
    'regen: loop {
        let Some(core) = peek_core(&pc).await else {
            sleep(Duration::from_millis(1)).await;
            continue;
        };
        let (mut from, mut all, mut empty) = (0, Vec::new(), 0u32);
        let mut i = 0;
        let mut rpc = RpcClient::<LogReq, LogResp>::new(core.logs[i]);
        loop {
            let req = LogReq::Pull {
                generation: core.generation,
                from,
                max_bytes: 1 << 20,
            };
            match rpc.call(&req, RPC_TIMEOUT).await {
                Ok(LogResp::Batches { batches, .. }) => {
                    // Gen của `core` có thể đã bị thay giữa chừng (recovery kích lúc heal): segment cũ bị khoá không bao giờ
                    // lên KCV, `Pull` vẫn trả rỗng chứ không `WrongGen`/`Locked`, và commit barrier nằm sau KCV của nó
                    // (seed soak: kv-random 73099...). Rỗng quá `STALE_PULLS` lần (healthy: heartbeat 100 ms ~ vài lần) thì dò lại `CoreState`.
                    empty = if batches.is_empty() { empty + 1 } else { 0 };
                    if empty >= STALE_PULLS
                        && peek_core(&pc)
                            .await
                            .is_some_and(|n| n.generation != core.generation)
                    {
                        continue 'regen;
                    }
                    if let Some(b) = batches.last() {
                        from = b.0;
                    }
                    all.extend(batches);
                    // Không đòi một pull rỗng: cụm đột biến K6/D12 đẩy KCV liên tục (mỗi 1 ms một batch rỗng) nên pull
                    // luôn thấy batch mới. Batch cuối đã tới `cv` là đủ: mọi batch `<= cv` đã nằm trong `all`. Không dùng
                    // `last_version` của reply: đó là đuôi log, không phải batch cuối được giao (reply bị cắt ở `max_bytes`).
                    if all.last().is_some_and(|b| b.0 >= cv) {
                        return (cv, unseal_log(all), attempt);
                    }
                }
                // Gen đã sang: dò `CoreState` mới, kéo lại từ đầu. `NotYet`: gen mới chưa có `Append` đầu, thử lại.
                Ok(LogResp::WrongGen { .. } | LogResp::Locked { .. }) => {
                    sleep(Duration::from_millis(1)).await;
                    continue 'regen;
                }
                Ok(LogResp::NotYet) => sleep(Duration::from_millis(1)).await,
                Ok(other) => panic!("log trả {other:?} cho pull"),
                Err(_) => {
                    i = (i + 1) % 3;
                    rpc = RpcClient::new(core.logs[i]);
                    sleep(Duration::from_millis(1)).await;
                }
            }
        }
    }
}

/// `CoreState` hiện hành theo `peek` (có thể chưa chốt; nơi gọi chịu lỗi bằng cách thử lại).
async fn peek_core(pc: &coord::Client) -> Option<CoreState> {
    let r = pc.peek().await.ok().filter(|r| r.value_gen > 0)?;
    CoreState::decode(&r.value).ok()
}

/// Kết quả giai đoạn heal.
pub(crate) struct Fin {
    /// `cv` của barrier.
    pub(crate) barrier_cv: Version,
    /// Log chốt.
    pub(crate) log: Vec<Batch>,
    /// Storage (đã kéo kịp `committed_version` của proxy) trả đúng giá trị barrier.
    pub(crate) storage_ok: bool,
}

/// Giai đoạn heal (bốn bước, xem đầu file). `stage` ghi bước đang chạy để báo kẹt ở đâu khi quá ngân sách.
pub(crate) async fn heal<S: Scenario>(c: Rc<Cluster<S>>, stage: Rc<Cell<&'static str>>) -> Fin {
    c.live.healing.set(true);
    c.fleet.chaos.set(false);
    // Nhãn "master chết ở bước k" đã đặt trong cửa sổ fault mà chưa master nào chạm tới bước đó: hết cửa sổ là hết fault, không để
    // nó nổ giữa heal (một master chết lúc heal đã chạy được 0,3 s phải chờ phát hiện + backoff, không nằm trong ngân sách `T`).
    c.fleet.probe().die_plan.set(0);
    stage.set("a stable generation: every core role alive and opened");
    // Hai lần quan sát cách nhau một nhịp cùng một gen khoẻ: recovery đang chạy hoặc vai trò vừa chết thì chưa tính.
    let mut seen: Option<Gen> = None;
    loop {
        match c.fleet.stable_core() {
            Some(core) if seen == Some(core.generation) => break,
            s => seen = s.map(|core| core.generation),
        }
        sleep(Duration::from_millis(20)).await;
    }
    stage.set("clients commit a new transaction");
    while !c.live.missing().is_empty() {
        sleep(Duration::from_millis(1)).await;
    }
    // V6: giết mọi client TRƯỚC barrier; từ đây không còn commit nào của client đang bay hay sắp gửi. `kill` không đếm
    // `ProcessCrash` nên không làm phồng coverage của crash do lịch fault.
    for pc in &c.clients {
        let _ = kill(*pc);
    }
    stage.set("barrier and log pull");
    let (barrier_cv, log, attempt) = barrier(&c).await;
    stage.set("storage catches up with the proxy");
    let cl = c.root_client();
    let value = loop {
        if let Ok(t) = cl.begin().await
            && let Ok(v) = KvTxn::new(t, &c.rec, HARNESS_WRITER).get(BARRIER_KEY).await
        {
            break v;
        }
        sleep(Duration::from_millis(1)).await;
    };
    Fin {
        barrier_cv,
        log,
        storage_ok: value.as_deref() == Some(&attempt.to_be_bytes()[..]),
    }
}

pub struct History {
    pub(crate) txns: Vec<Txn>,
    /// Các gen đã chốt (sự kiện `write` ok của master, `Probe::chosen`): cho mục (d) của witness. Không vào digest: gen và
    /// lịch kích đã nằm trong `txns` (outcome, `rv`, `cv`) và log, nên digest bản đúng không đổi.
    pub(crate) gens: Vec<GenRecord>,
    /// `None` nếu heal quá hạn; khi đó `stuck` nói kẹt ở bước nào.
    pub(crate) fin: Option<Fin>,
    pub(crate) stuck: Option<String>,
    /// Heal quá hạn nhưng kẹt là hợp lệ (xem `valid_stuck`): `check_kv` không tính là vi phạm, `stats` đếm riêng.
    pub(crate) valid_stuck: Option<ValidStuck>,
    /// Cổng thời gian (`--one-fault`): số đo `*_ns` của lần tiêm duy nhất; rỗng khi không chạy chế độ đó.
    pub(crate) gate: Vec<(&'static str, u64)>,
    /// Số lần `expire` của resolver đã chạy (số đo; không vào digest).
    pub(crate) expires: u32,
    /// Số đo của recovery (nhãn crash bước 1-8, zombie, crash chủ ý): không vào digest.
    pub(crate) rec: Vec<(&'static str, u64)>,
    /// `corrupt_reached_client`: số transaction bị `Reset` vì value mở không ra và mô tả lần đầu (không vào digest: bản đúng luôn 0).
    pub(crate) corrupt: (u64, Option<String>),
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        self.txns.feed(h);
        match &self.fin {
            None => h.write_u64(0),
            Some(f) => {
                h.write_u64(1);
                h.write_u64(f.barrier_cv);
                feed_log(&f.log, h);
                h.write_u64(u64::from(f.storage_ok));
            }
        }
        match &self.stuck {
            None => h.write_u64(0),
            Some(m) => {
                h.write_u64(1);
                h.write_bytes(m.as_bytes());
            }
        }
    }
}

/// Tên `<bộ đếm>_seeds` của bộ đếm storage (chuỗi `'static`, không cấp phát lúc chạy).
fn seeds_name(k: &str) -> &'static str {
    match k {
        "st_engine_reads" => "st_engine_reads_seeds",
        "st_restart_d" => "st_restart_d_seeds",
        "st_crash_in_commit" => "st_crash_in_commit_seeds",
        "st_corrupt_rebuild" => "st_corrupt_rebuild_seeds",
        "st_nospace_retry" => "st_nospace_retry_seeds",
        "st_rtomb_deployed" => "st_rtomb_deployed_seeds",
        _ => unreachable!("bộ đếm storage lạ"),
    }
}

/// Số đo recovery cho `stats`: nhãn crash bước, zombie master, crash chủ ý.
fn recovery_stats(f: &Fleet) -> Vec<(&'static str, u64)> {
    const STEP: [&str; 8] = [
        "crash_step_1",
        "crash_step_2",
        "crash_step_3",
        "crash_step_4",
        "crash_step_5",
        "crash_step_6",
        "crash_step_7",
        "crash_step_8",
    ];
    let p = f.probe();
    let c = *f.counters.borrow();
    let mut v: Vec<(&'static str, u64)> = STEP
        .iter()
        .zip(&p.hits)
        .map(|(k, h)| (*k, h.get()))
        .collect();
    v.extend([
        ("lock_short", p.lock_short.get()),
        ("lock_short_seeds", u64::from(p.lock_short.get() > 0)),
        ("zombie_master", p.zombie.get()),
        ("gens_opened", p.opened_gen.get()),
        ("core_crashes", c.core_crashes),
        ("coord_crashes", c.coord_crashes),
        ("coord_corrupt", c.coord_corrupt),
    ]);
    // Độ phủ của storage trên engine (M3a 04a): mỗi bộ đếm kèm `_seeds` (1 nếu seed chạm) để `vsim` cộng ra số seed chạm.
    for (k, n) in f.env.storage.snapshot() {
        v.extend([(k, n), (seeds_name(k), u64::from(n > 0))]);
    }
    v
}

/// Chạy một seed: dựng cluster, `setup`, client + chaos + fault, heal. `bugs` là cờ đột biến của fixture.
pub(crate) async fn run_kv<S: Scenario>(ctx: Ctx, bugs: BugFlags) -> History {
    let topo = topology();
    let c = Cluster::<S>::boot(&topo, bugs).await;
    S::setup(&c.rec, &c.root_client()).await;
    preload(&c, ctx.preload_bytes.max(S::PRELOAD)).await;
    c.start_clients();

    // Crash máy và mất AZ do harness (`domain_loop`, một miền một lúc, rồi bật lại): `Driver` dùng `Targets.machines` cho cả
    // crash máy lẫn partition nên được đưa bản cấu hình không có crash máy, giữ mọi machine làm đích partition. Crash
    // process do `crasher` (đích đổi theo gen nên không đưa cho `Driver`); `SyncError` bật: coordinator và log tự crash
    // khi `sync` lỗi, harness chỉ dựng lại coordinator (init của máy); vai trò chết khác do master/candidate phát hiện
    // và thay (phase 06a).
    let mut ctx = ctx;
    let domain_faults = ctx.faults;
    ctx.faults.crash_machine_every = Duration::ZERO;
    c.fleet.fault_cfg.set(Some(ctx.faults));
    // "Master chết ở bước k" là crash process: theo núm `crash_process_every`. Không có thì crash master một lần giữa giai
    // đoạn lỗi để `--faults off` vẫn đo được heal có kèm một recovery (hệ tự phát hiện, không ai kích).
    let topo = Rc::new(topo);
    if let Some(kind) = ctx.one_fault {
        // Cổng thời gian: đúng một lần tiêm giữa cửa sổ fault, không gì khác (`faults` là `none()`).
        let (cc, t) = (Rc::clone(&c), Rc::clone(&topo));
        let half = Duration::from_nanos(ctx.fault_window.as_nanos() / 2);
        let _ = spawn(strike(cc, t, kind, half));
    } else if ctx.faults.crash_process_every.as_nanos() > 0 {
        c.fleet.chaos.set(true);
    } else {
        let (f, half) = (
            Rc::clone(&c.fleet),
            Duration::from_nanos(ctx.fault_window.as_nanos() / 2),
        );
        let _ = spawn(async move {
            sleep(half).await;
            let _ = f.crash_master();
        });
    }
    let end = now() + ctx.fault_window;
    let (done_tx, done_rx) = oneshot::channel();
    let (cc, faults) = (Rc::clone(&c), ctx.faults);
    let _ = spawn(async move {
        chaos(cc, faults, end).await;
        let _ = done_tx.send(());
    });
    // `SlowCopy` chạy không fault ngẫu nhiên (xem `kv_random`): nó không chờ núm crash.
    if S::SCHED != Sched::None
        && (ctx.faults.crash_process_every.as_nanos() > 0 || S::SCHED == Sched::SlowCopy)
    {
        let (cc, faults) = (Rc::clone(&c), ctx.faults);
        let _ = spawn(kv_sched::run(cc, faults, end));
    }
    let (done2_tx, done2_rx) = oneshot::channel();
    let (cc, faults) = (Rc::clone(&c), ctx.faults);
    let _ = spawn(async move {
        crasher(cc, faults, end).await;
        let _ = done2_tx.send(());
    });
    // Chỉ spawn khi pause bật: tắt thì không thêm task nào (digest các workload hiện có không đổi).
    let done3_rx = (ctx.faults.pause_every.as_nanos() > 0).then(|| {
        let (tx, rx) = oneshot::channel();
        let (cc, faults) = (Rc::clone(&c), ctx.faults);
        let _ = spawn(async move {
            pauser(cc, faults, end).await;
            let _ = tx.send(());
        });
        rx
    });
    let domains: Vec<_> = [Blast::Machine, Blast::Az, Blast::Cut]
        .into_iter()
        .map(|b| {
            let (tx, rx) = oneshot::channel();
            let (cc, t) = (Rc::clone(&c), Rc::clone(&topo));
            let _ = spawn(async move {
                domain_loop(cc, t, domain_faults, b, end).await;
                let _ = tx.send(());
            });
            rx
        })
        .collect();
    ctx.fault_phase(
        Targets {
            machines: topo.machines.clone(),
            processes: Vec::new(),
        },
        |_| {},
    )
    .await;
    let _ = done_rx.await;
    let _ = done2_rx.await;
    if let Some(rx) = done3_rx {
        let _ = rx.await;
    }
    for rx in domains {
        let _ = rx.await;
    }
    c.fleet.fault_cfg.set(None);

    let stage = Rc::new(Cell::new("not started"));
    let fin = ctx
        .heal_phase(Box::pin(heal(Rc::clone(&c), Rc::clone(&stage))))
        .await;
    let valid_stuck = match fin {
        None => valid_stuck(&c.fleet).await,
        Some(_) => None,
    };
    let stuck = fin.is_none().then(|| {
        format!(
            "heal phase did not finish within T: stuck at step '{}', slots without a new commit {:?}; {}",
            stage.get(),
            c.live.missing(),
            c.fleet.describe()
        )
    });
    History {
        txns: c.rec.snapshot(),
        gens: c.fleet.probe().chosen(),
        fin,
        stuck,
        valid_stuck,
        gate: if ctx.one_fault.is_some() {
            gate_stats(&c)
        } else {
            Vec::new()
        },
        expires: c.fleet.env.expires.get(),
        rec: recovery_stats(&c.fleet),
        corrupt: c.rec.corrupt_seen(),
    }
}

/// Chạy `f` trong một process tạm trên máy `m` (đĩa của máy là thứ cần đọc), chờ tối đa 2 s; `None` nếu quá hạn hoặc không dựng
/// được process.
pub(crate) async fn on_machine<T: 'static>(
    m: MachineId,
    f: impl Future<Output = T> + 'static,
) -> Option<T> {
    let pid = spawn_process_on(m).ok()?;
    let (tx, rx) = oneshot::channel();
    spawn_in(pid, async move {
        let _ = tx.send(f.await);
    })
    .ok()?;
    let r = match select2(rx, Box::pin(sleep(Duration::from_secs(2)))).await {
        Either::Left(Ok(v)) => Some(v),
        _ => None,
    };
    let _ = kill(pid);
    r
}

/// Oracle "kẹt hợp lệ", tính TỪ TRẠNG THÁI ĐĨA (không từ nhật ký fault) lúc heal quá hạn.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValidStuck {
    /// Bộ log của `CoreState` chốt cuối phủ dưới 3 AZ và các log còn segment đọc được nằm ở dưới 2 AZ (nợ E của M3b):
    /// recovery không bao giờ đủ điều kiện chọn `RV` (ADR-0017 R3).
    Logs,
    /// Đa số coordinator `Corrupt` (không đủ quorum; ngân sách fault chặn ở 1 nên nhánh này chỉ đúng với đột biến D2/D3 hay
    /// khi ngân sách bị phá).
    Coordinators,
}

async fn valid_stuck(f: &Fleet) -> Option<ValidStuck> {
    let core = f.probe().confirmed()?;
    let az = |a: Addr| f.env.workers.iter().position(|w| w.0 == a.0).map(|i| i / 3);
    if core.logs.map(az).into_iter().collect::<BTreeSet<_>>().len() < 3 {
        let mut readable = BTreeSet::new();
        for l in core.logs {
            let r = on_machine(l.0, log::readable_on_disk(core.generation)).await;
            // Không kiểm được đĩa (process tạm không dựng được, quá hạn, lỗi đọc) thì coi như còn đọc được: oracle chỉ tha khi
            // chắc chắn, nếu không nó che lỗi liveness.
            if !matches!(r, Some(Ok(false))) {
                readable.insert(az(l));
            }
        }
        if readable.len() < 2 {
            return Some(ValidStuck::Logs);
        }
    }
    let mut corrupt = 0;
    for a in f.coords {
        if matches!(
            on_machine(a.0, coord::boot_on_disk()).await,
            Some(Ok(BootKind::Corrupt))
        ) {
            corrupt += 1;
        }
    }
    (corrupt >= 2).then_some(ValidStuck::Coordinators)
}

/// Phần `check` chung: liveness của heal, log tới barrier, storage phục vụ đúng barrier; rồi `f(txns, log)` là phần riêng
/// của workload (witness cộng bất biến của nó).
pub(crate) fn check_kv(
    h: &History,
    f: impl FnOnce(&[Txn], &[GenRecord], &[Batch]) -> Verdict,
) -> Verdict {
    // Trước mọi thứ khác: byte rác tới client là lỗi gốc, kể cả khi heal không xong sau đó.
    if let (n, Some(first)) = &h.corrupt {
        return Verdict::SafetyViolation(format!(
            "corrupt_reached_client: {n} transaction(s) reset on a value that does not unseal; first: {first}"
        ));
    }
    let Some(fin) = &h.fin else {
        if h.valid_stuck.is_some() {
            return Verdict::Pass;
        }
        return Verdict::LivenessViolation(
            h.stuck
                .clone()
                .unwrap_or_else(|| "heal phase did not finish within T".into()),
        );
    };
    // Log phải tới barrier: nếu không, `fin` sai và mọi kết luận sau đó vô nghĩa.
    if fin.log.last().map(|b| b.0) < Some(fin.barrier_cv) {
        return Verdict::SafetyViolation("log does not reach the barrier version".into());
    }
    if !fin.storage_ok {
        return Verdict::SafetyViolation(
            "storage, caught up with the proxy, does not serve the barrier write".into(),
        );
    }
    f(&h.txns, &h.gens, &fin.log)
}

/// `Workload::stats` chung: cơ cấu outcome của mọi transaction, số lần `expire` của resolver và số đo recovery.
pub(crate) fn stats(h: &History) -> Vec<(&'static str, u64)> {
    let n = |f: &dyn Fn(&Outcome) -> bool| h.txns.iter().filter(|t| f(&t.outcome)).count() as u64;
    let aborted = |why: &str| n(&|o| matches!(o, Outcome::Aborted(w) if *w == why));
    let (conflict, too_old) = (aborted("conflict"), aborted("too_old"));
    let mut v = vec![
        ("txns", h.txns.len() as u64),
        ("committed", n(&|o| matches!(o, Outcome::Committed(..)))),
        ("read_only", n(&|o| matches!(o, Outcome::ReadOnly))),
        ("unknown", n(&|o| matches!(o, Outcome::Unknown))),
        ("aborted_conflict", conflict),
        ("aborted_too_old", too_old),
        (
            "aborted_other",
            n(&|o| matches!(o, Outcome::Aborted(_))) - conflict - too_old,
        ),
        ("resolver_expires", u64::from(h.expires)),
    ];
    v.push(("valid_stuck", u64::from(h.valid_stuck.is_some())));
    v.push((
        "valid_stuck_logs",
        u64::from(h.valid_stuck == Some(ValidStuck::Logs)),
    ));
    v.push(("corrupt_reached_client", h.corrupt.0));
    v.extend(h.gate.iter().copied());
    v.extend(h.rec.iter().copied());
    v
}

/// Preload (`--preload-bytes`): ghi ~`bytes` byte dưới `PRELOAD_PREFIX` qua proxy (commit thô, 4 x 128 KiB mỗi lần) TRƯỚC khi
/// client chạy và trước fault, để log/storage có lịch sử lớn khi recovery chép và storage kéo lại. Không vào history:
/// witness chấp nhận slice preload (`witness::PRELOAD_PREFIX`).
async fn preload<S: Scenario>(c: &Cluster<S>, bytes: u64) {
    // Value đã bọc (`+ TAIL`) vừa đúng `MAX_VALUE`: storage đẩy mọi value xuống engine, preload thô (không qua `MAX_TXN_BYTES` của
    // client) không được vượt nó.
    const VALUE: usize = vanta_btree::format::MAX_VALUE - TAIL;
    const _: () = assert!(VALUE + TAIL <= vanta_btree::format::MAX_VALUE);
    let per_commit = 4;
    let n = bytes.div_ceil((VALUE * per_commit) as u64);
    let mut done = 0u64;
    while done < n {
        let Some(core) = c.fleet.stable_core() else {
            sleep(Duration::from_millis(1)).await;
            continue;
        };
        let px = RpcClient::<PxReq, PxResp>::new(core.proxy);
        let Ok(PxResp::Grv(rv)) = px.call(&PxReq::Grv, RPC_TIMEOUT).await else {
            sleep(Duration::from_millis(1)).await;
            continue;
        };
        let writes = (0..per_commit)
            .map(|j| {
                let mut k = PRELOAD_PREFIX.to_vec();
                k.extend_from_slice(format!("{done:08}-{j}").as_bytes());
                let v = seal(&k, HARNESS_WRITER, &[b'p'; VALUE]);
                Mutation::Set(k, v)
            })
            .collect();
        let req = PxReq::Commit {
            rv,
            reads: Vec::new(),
            writes,
            wranges: Vec::new(),
        };
        if let Ok(PxResp::Committed { .. }) = px.call(&req, RPC_TIMEOUT).await {
            done += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_roundtrips_and_rejects_wrong_key_or_flip() {
        let w = seal(b"k01", 7, b"12.3");
        assert_eq!(w.len(), 4 + TAIL);
        assert_eq!(unseal(b"k01", &w), Some(&b"12.3"[..]));
        assert_eq!(unseal(b"k02", &w), None, "key khác phải lộ qua crc");
        for i in 0..w.len() {
            let mut bad = w.clone();
            bad[i] ^= 1;
            assert_eq!(unseal(b"k01", &bad), None, "lật bit ở byte {i}");
        }
        assert_eq!(unseal(b"k01", &w[..TAIL - 1]), None);
        assert_eq!(unseal(b"k01", &seal(b"k01", 0, b"")), Some(&b""[..]));
    }
}
