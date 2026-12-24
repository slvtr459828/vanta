//! Master kiêm sequencer (ADR-0017 R3, `docs/m2a-messages.md`): một process mỗi gen, chạy recovery 8 bước rồi phục vụ
//! `get_version`. Candidate (`fd`) tuyển master khi nghi master trước chết hoặc kẹt; master gửi `Hb{gen, step}` tới candidate
//! suốt đời, và sau `Opened` còn gửi `Hb` tới proxy, resolver, log của gen. Một vai trò không ack trong `T_FD`, hoặc proxy
//! báo `LogStuck`, thì master tuyển master gen kế rồi tự chết (candidate là lưới đỡ khi việc tuyển hỏng).
//!
//! | bước | việc |
//! |---|---|
//! | 1 | `read(g)` ở coordinator: khoá register, lấy `CoreState` cũ (`value_gen = 0` = genesis) |
//! | 2 | `Lock{g, of_gen}` tới 3 log cũ; chờ >= 2 log ở >= 2 AZ khác nhau rồi thêm `LOCK_GRACE` cho log còn lại |
//! | 3 | `RV = max(end)` trên mọi log đã trả lời, kể cả đáng ngờ (`end` = mốc đọc được liền mạch) |
//! | 4 | giữ log đã trả lời và không đáng ngờ: `InitSegment{g, of_gen, p_i}`; thiếu thì tuyển log thay: `InitSegment{g, 0, 0}`; mọi log được chép `(p_i, RV]` |
//! | 5 | tuyển resolver (`Resolver::from(RV)`), rồi proxy (chưa mở) |
//! | 6 | `write(g, CoreState)`; `Rejected` = có master gen cao hơn, thoát |
//! | 7 | listen, `Sequencer::from(RV)` |
//! | 8 | `Open` proxy, `Retire{g}` tới log mới |
//!
//! Bước không có timeout riêng: kẹt thì `Hb` giữ nguyên `step` và candidate tuyển gen kế sau `stall` (luỹ thừa 2 theo số lần
//! hỏng, `fd`). Storage tuyển ở genesis và giữ qua các gen (tuyển lại storage chết là việc của 06b). `Probe` là kênh quan
//! sát của harness, không phải giao thức.
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use vanta_rt::sync::{Either, mpsc, select2};
use vanta_rt::{Addr, Duration, Instant, MachineId, crash_self, net, now, sleep, spawn};

use crate::BugFlags;
use crate::RPC_TIMEOUT;
use crate::coord;
use crate::core_state::CoreState;
use crate::fd;
use crate::msg::{CtlReq, CtlResp, LogReq, LogResp, PxReq, PxResp, Role, WorkerReq, WorkerResp};
use crate::rpc::RpcClient;
use crate::sequencer::{Sequencer, serve_seq};
use crate::types::{Batch, Gen, Version};
use crate::worker::{self, WORKER_PORT};

/// Đã đủ điều kiện chốt `RV` thì chờ thêm chừng này cho log còn lại (log chậm không bị bỏ lại không cần thiết, nhưng log
/// chết không làm treo bước 2).
const LOCK_GRACE: Duration = Duration::from_millis(30);
const RETRY: Duration = Duration::from_millis(10);
/// Bộ log phủ dưới 3 AZ thì candidate của AZ thiếu phải ack `Hb` liên tục chừng này (nhân đôi sau mỗi lần trải lại không
/// thành, tối đa `2^RESPREAD_MAX`) rồi master mới bàn giao để trải lại.
const RESPREAD_AFTER: Duration = Duration::from_secs(3);
const RESPREAD_MAX: u64 = 6;
/// Lý do bàn giao khi trải lại log (`handoff` đọc để tăng mức giãn).
const RESPREAD: &str = "trải lại log ra 3 AZ";
/// Số lần thử tối đa tới một log thay thế trước khi tuyển lại.
const NEW_LOG_TRIES: u32 = 4;
/// Trạng thái recovery của một gen, harness đọc.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GenState {
    /// Đang ở bước `k`.
    Running(u8),
    /// Bước 8 xong: proxy đã mở.
    Opened,
    /// Master thoát (bị gen cao hơn đè, hoặc không đủ log để chọn RV).
    Exited(&'static str),
}

/// Một gen đã chốt: `write(g)` ở register thành công lúc `at_ns` (giờ sim, ghi tại sự kiện master nhận `Ok`, không phải lúc
/// harness đọc register). Checker dùng để biết `too_old` nào hợp lệ (ADR-0017 R6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GenRecord {
    pub generation: Gen,
    pub rv: Version,
    pub at_ns: u64,
}

/// Kênh quan sát master -> harness (chung `Rc` giữa các process sim, như `expires` của resolver). Không ảnh hưởng hành vi.
#[derive(Default)]
pub struct Probe {
    /// `hits[k-1]`: số master đã chết đúng ở điểm vào bước `k` (`die_at == k`), nhãn crash của cổng A3.
    pub hits: [Cell<u64>; 8],
    /// Số lần cả ba log đã trả lời mà chưa đủ 2 log ở 2 AZ (recovery thoát, chờ candidate thử lại).
    pub lock_short: Cell<u64>,
    /// `(gen, bước, giờ sim ns)` mỗi lần master vào một bước: ngân sách từng bước của cổng thời gian 06b.
    steps: RefCell<Vec<(Gen, u8, u64)>>,
    /// Số lần một master vào bước `k >= 2` khi một gen CAO HƠN đã `read` thành công (zombie: bị fence mà vẫn chạy).
    pub zombie: Cell<u64>,
    /// Gen lớn nhất `read` thành công ở bước 1.
    pub max_read_gen: Cell<Gen>,
    /// Lời hứa lớn nhất master từng thấy (`read` của chính nó hoặc `Rejected`): harness kích gen `top_promised + 1`.
    pub top_promised: Cell<Gen>,
    gens: RefCell<BTreeMap<Gen, GenState>>,
    confirmed: RefCell<Option<CoreState>>,
    /// Mọi gen đã `write` thành công, theo thứ tự ghi nhận (gen không nhất thiết tăng: master zombie ghi muộn không bao giờ
    /// thành công, nên thực tế tăng).
    chosen: RefCell<Vec<GenRecord>>,
    /// Gen lớn nhất đã `Opened`.
    pub opened_gen: Cell<Gen>,
    /// Nhãn crash do harness đặt: master đầu tiên vào bước `k` bằng giá trị này thì chết ở đó (và xoá nó). 0 = không.
    pub die_plan: Cell<u8>,
}

impl Probe {
    pub fn state(&self, generation: Gen) -> Option<GenState> {
        self.gens.borrow().get(&generation).copied()
    }

    /// `CoreState` gen lớn nhất đã ghi thành công vào register (chưa chắc đã `Opened`); không bao giờ lùi gen.
    pub fn confirmed(&self) -> Option<CoreState> {
        self.confirmed.borrow().clone()
    }

    /// Giờ sim (ns) master của `generation` vào bước `k` lần đầu.
    pub fn step_at(&self, generation: Gen, k: u8) -> Option<u64> {
        self.steps
            .borrow()
            .iter()
            .find(|s| s.0 == generation && s.1 == k)
            .map(|s| s.2)
    }

    /// Các gen đã chốt (`write` ok) kèm RV và thời điểm.
    pub fn chosen(&self) -> Vec<GenRecord> {
        self.chosen.borrow().clone()
    }

    /// Số gen theo trạng thái cuối (Opened, từng lý do thoát, đang chạy): chẩn đoán khi heal kẹt.
    pub fn summary(&self) -> String {
        let mut n: BTreeMap<String, u32> = BTreeMap::new();
        for s in self.gens.borrow().values() {
            let k = match s {
                GenState::Running(_) => "running".to_owned(),
                GenState::Opened => "opened".to_owned(),
                GenState::Exited(w) => (*w).to_owned(),
            };
            *n.entry(k).or_default() += 1;
        }
        format!("{n:?}")
    }

    /// Gen đang chạy recovery (bước `k`), cho lịch chaos tường minh của harness.
    pub fn running(&self) -> Vec<(Gen, u8)> {
        let gens = self.gens.borrow();
        let it = gens.iter().filter_map(|(g, s)| match s {
            GenState::Running(k) => Some((*g, *k)),
            _ => None,
        });
        it.collect()
    }

    fn promised(&self, g: Gen) {
        self.top_promised.set(self.top_promised.get().max(g));
    }

    /// Ghi trạng thái gen. Nhiều master có thể tranh cùng một gen (candidate và bàn giao cùng tuyển g+1): chỉ một thắng `read`.
    /// Master thua (vào bước, hoặc thoát `fenced`) không được đè `Opened` của master thắng.
    fn set(&self, generation: Gen, s: GenState) {
        let mut gens = self.gens.borrow_mut();
        let loser = matches!(s, GenState::Running(_) | GenState::Exited("fenced"));
        if loser && gens.get(&generation) == Some(&GenState::Opened) {
            return;
        }
        gens.insert(generation, s);
    }

    /// Điểm vào bước `k`: ghi tiến độ, đếm zombie. `true` = master phải chết ở đây (`die_plan == k`, nhãn crash).
    fn enter(&self, generation: Gen, k: u8) -> bool {
        self.steps
            .borrow_mut()
            .push((generation, k, now().as_nanos()));
        if k >= 2 && self.max_read_gen.get() > generation {
            self.zombie.set(self.zombie.get() + 1);
        }
        if self.die_plan.get() == k {
            self.die_plan.set(0);
            self.hits[usize::from(k) - 1].set(self.hits[usize::from(k) - 1].get() + 1);
            return true;
        }
        self.set(generation, GenState::Running(k));
        false
    }
}

pub struct Params {
    pub generation: Gen,
    pub coords: [Addr; 3],
    /// Mọi worker, xếp theo AZ (3 worker mỗi AZ, AZ1 trước): master chọn máy cho log, resolver, proxy trong danh sách này.
    pub workers: Vec<Addr>,
    /// Địa chỉ của chính master (cũng là sequencer của gen).
    pub me: Addr,
    /// Cờ đột biến D8, D9, D10, D14 (mặc định tắt).
    pub bugs: BugFlags,
    /// Số lần liền trước đã trải lại log mà bộ log vẫn phủ dưới 3 AZ (`Recruit(Master).arg`).
    pub respread: u64,
}

/// Lý do recovery dừng.
enum Stop {
    /// Có gen cao hơn (`Rejected`, `Locked`): không còn quyền làm gì.
    Fenced,
    /// Không thể tiếp tục (không log nào để chọn RV, không listen được): thoát, candidate tuyển lại.
    Exit(&'static str),
}

/// Ngữ cảnh của một master: tham số, probe và RPC tới từng worker (cùng thứ tự `Params::workers`).
struct Ctx {
    p: Params,
    probe: Rc<Probe>,
    workers: Vec<RpcClient<WorkerReq, WorkerResp>>,
    /// Tiến độ recovery (`Hb` tới candidate).
    hb: Rc<fd::Progress>,
    /// Gửi vào khi cần recovery gen kế: một vai trò không ack `Hb`, hoặc proxy báo `LogStuck`.
    dead: mpsc::Sender<&'static str>,
    /// Chuỗi ack `Hb` liên tục của candidate mỗi AZ.
    streaks: [Rc<Cell<Option<Instant>>>; 3],
    /// Bộ log của gen này, khi đã `write` xong.
    logs: Cell<Option<[Addr; 3]>>,
}

impl Ctx {
    fn az_of(&self, a: Addr) -> Option<usize> {
        self.p
            .workers
            .iter()
            .position(|w| w.0 == a.0)
            .map(|i| i / 3)
    }

    /// AZ không có log nào trong `logs`.
    fn missing_azs(&self, logs: &[Addr]) -> Vec<usize> {
        (0..3)
            .filter(|z| !logs.iter().any(|a| self.az_of(*a) == Some(*z)))
            .collect()
    }

    /// Thứ tự thử tuyển `role` (khởi đầu xoay theo gen và `salt` để vai trò không dồn vào một máy): máy ở AZ chưa dùng
    /// (`taken`) và không thuộc `avoid` trước.
    fn order(&self, salt: usize, avoid: &[MachineId], taken: &[usize]) -> Vec<usize> {
        let n = self.workers.len();
        let start = (self.p.generation as usize)
            .wrapping_mul(3)
            .wrapping_add(salt)
            % n;
        let mut v: Vec<usize> = (0..n)
            .map(|i| (start + i) % n)
            .filter(|i| !avoid.contains(&self.p.workers[*i].0))
            .collect();
        v.sort_by_key(|i| taken.contains(&(i / 3)));
        v
    }

    /// `Recruit` tới lần lượt các worker theo `order` (vòng lại mãi; kẹt thì candidate tuyển gen kế), trả địa chỉ vai trò.
    async fn recruit(&self, order: &[usize], role: Role, arg: u64, addrs: Vec<Addr>) -> Addr {
        let req = WorkerReq::Recruit {
            role,
            generation: self.p.generation,
            arg,
            addrs,
        };
        loop {
            for i in order {
                if let Ok(WorkerResp::Recruited { addr }) =
                    self.workers[*i].call(&req, RPC_TIMEOUT).await
                {
                    return addr;
                }
            }
            sleep(RETRY).await;
        }
    }
}

/// `read(g)` tới khi đủ đa số; `Rejected` là bị fence.
async fn step1(cx: &Ctx, cc: &coord::Client) -> Result<Option<CoreState>, Stop> {
    let g = cx.p.generation;
    loop {
        match cc.read(g).await {
            Ok(r) => {
                cx.probe
                    .max_read_gen
                    .set(cx.probe.max_read_gen.get().max(g));
                cx.probe.promised(g);
                if r.value_gen == 0 {
                    return Ok(None);
                }
                let core = CoreState::decode(&r.value).expect("CoreState trong register hỏng");
                assert_eq!(
                    core.generation, r.value_gen,
                    "value_gen khác generation trong CoreState"
                );
                return Ok(Some(core));
            }
            Err(coord::Error::Rejected { promised_gen }) => {
                cx.probe.promised(promised_gen);
                return Err(Stop::Fenced);
            }
            Err(coord::Error::Unavailable) => sleep(RETRY).await,
        }
    }
}

enum LockRes {
    Ok { end: Version, suspicious: bool },
    Fenced,
    Unusable,
}

/// Nhờ worker của máy `log` dựng lại process log đã chết tại chỗ, từ đĩa (log tự phục hồi như khởi động lại). Dữ liệu đã ack
/// của gen cũ chỉ còn trên đĩa của ba log; cả ba chết thì không có `Lock` nào được trả lời nếu không ai dựng lại chúng, và
/// log thay thế cũng không có donor. Worker idempotent: log còn sống thì không làm gì.
async fn revive(log: Addr) {
    let rpc = RpcClient::<WorkerReq, WorkerResp>::new((log.0, WORKER_PORT));
    let req = WorkerReq::Recruit {
        role: Role::Log,
        generation: worker::gen_of_port(log),
        arg: 0,
        addrs: Vec::new(),
    };
    let _ = rpc.call(&req, RPC_TIMEOUT).await;
}

async fn lock_one(
    rpc: &RpcClient<LogReq, LogResp>,
    log: Addr,
    g: Gen,
    of_gen: Gen,
    done: &Cell<bool>,
) -> LockRes {
    let req = LogReq::Lock {
        generation: g,
        of_gen,
    };
    loop {
        if done.get() {
            return LockRes::Unusable;
        }
        match rpc.call(&req, RPC_TIMEOUT).await {
            Ok(LogResp::LockedOk { end, suspicious }) => return LockRes::Ok { end, suspicious },
            Ok(LogResp::Locked { .. }) => return LockRes::Fenced,
            // Log không giữ segment `of_gen` (log thay thế chưa chép xong, hoặc mất đĩa): không dùng được.
            Ok(LogResp::WrongGen { .. }) => return LockRes::Unusable,
            Ok(other) => panic!("master: log trả {other:?} cho Lock"),
            Err(_) => {
                revive(log).await;
                sleep(RETRY).await;
            }
        }
    }
}

/// Một log đã trả lời `Lock` ở bước 2.
#[derive(Clone, Copy)]
struct Locked {
    /// Chỉ số trong `CoreState::logs` của gen cũ.
    i: usize,
    /// Mốc đọc được liền mạch của segment gen cũ.
    end: Version,
    suspicious: bool,
}

/// Bước 2: khoá log gen cũ và chờ tới khi có `LockedOk` của >= 2 log ở >= 2 AZ khác nhau, rồi thêm `LOCK_GRACE` cho log còn
/// lại. Một log bất kỳ có thể nói sai (mất đuôi mà vẫn trông sạch), nhưng hai log ở hai AZ thì không cùng ở AZ xấu. Cả ba đã
/// trả lời mà chưa đủ thì thoát, candidate thử lại.
async fn step2(cx: &Ctx, old: &CoreState) -> Result<Vec<Locked>, Stop> {
    let g = cx.p.generation;
    let done = Rc::new(Cell::new(false));
    let (tx, mut rx) = mpsc::channel(3);
    for (i, a) in old.logs.iter().enumerate() {
        let (tx, done, of_gen, a) = (tx.clone(), Rc::clone(&done), old.generation, *a);
        let _ = spawn(async move {
            let rpc = RpcClient::<LogReq, LogResp>::new(a);
            let r = lock_one(&rpc, a, g, of_gen, &done).await;
            let _ = tx.send((i, r)).await;
        });
    }
    drop(tx);
    let (mut got, mut replied) = (Vec::<Locked>::new(), 0);
    let mut deadline = None;
    let out = loop {
        let wait = deadline.map_or(Duration::from_millis(3_600_000), |d| d - now());
        match select2(Box::pin(rx.recv()), Box::pin(sleep(wait))).await {
            Either::Left(Some((i, res))) => {
                replied += 1;
                match res {
                    LockRes::Ok { end, suspicious } => got.push(Locked { i, end, suspicious }),
                    LockRes::Fenced => break Err(Stop::Fenced),
                    LockRes::Unusable => {}
                }
                // D19 (đột biến): chốt ngay từ log trả lời đầu tiên.
                if cx.p.bugs.d19 && !got.is_empty() {
                    deadline = Some(now());
                    break Ok(());
                }
                let azs: BTreeSet<_> = got.iter().map(|l| cx.az_of(old.logs[l.i])).collect();
                if azs.len() >= 2 && deadline.is_none() {
                    deadline = Some(now() + LOCK_GRACE);
                }
                if replied == 3 {
                    break Ok(());
                }
            }
            Either::Left(None) | Either::Right(()) => break Ok(()),
        }
    };
    done.set(true);
    out?;
    if deadline.is_none() {
        cx.probe.lock_short.set(cx.probe.lock_short.get() + 1);
        return Err(Stop::Exit("chưa đủ 2 log ở 2 AZ để chọn RV"));
    }
    Ok(got)
}

/// Gọi `req` tới log `log` (lệnh của master đều idempotent). Lỗi RPC thì nhờ worker dựng lại log (nó có thể vừa chết sau
/// `Lock`, như lỗi `sync`) rồi thử lại, tối đa `NEW_LOG_TRIES` lần; `None` = log không trả lời và không dựng lại được. Worker
/// không dựng lại log của gen thấp khi máy đã có log gen cao hơn (master zombie tuyển log thay ở đó và giết nó), nên chờ mãi sẽ
/// kẹt tới `stall` của candidate (hàng chục giây): bỏ log đó, tuyển log thay.
async fn call(rpc: &RpcClient<LogReq, LogResp>, log: Addr, req: &LogReq) -> Option<LogResp> {
    for _ in 0..NEW_LOG_TRIES {
        match rpc.call(req, RPC_TIMEOUT).await {
            Ok(r) => return Some(r),
            Err(_) => {
                revive(log).await;
                sleep(RETRY).await;
            }
        }
    }
    None
}

/// Như `call` nhưng bỏ cuộc (`None`) sau `NEW_LOG_TRIES` lần lỗi: log thay thế vừa tuyển có thể đã chết (lỗi `sync`, crash)
/// trước khi trả lời; chờ mãi thì treo tới hết timeout bước 4, nên master tuyển lại (worker dựng process mới ở cùng địa chỉ).
async fn call_new(rpc: &RpcClient<LogReq, LogResp>, req: &LogReq) -> Option<LogResp> {
    for _ in 0..NEW_LOG_TRIES {
        if let Ok(r) = rpc.call(req, RPC_TIMEOUT).await {
            return Some(r);
        }
        sleep(RETRY).await;
    }
    None
}

/// Donor của `copy_history`: log đã trả lời `Lock` kèm `end` lúc đó (mốc đọc được).
type Donor = (Addr, RpcClient<LogReq, LogResp>, Version);

/// Chép `(from, rv]` của gen `of_gen` từ `donors` vào segment `g` của log `dst` (`from` = tiền tố `dst` đã có). `Copy` cuối trả
/// `OkEnd{end}`. Chỉ donor có `end > from` dùng được; donor đã khai `end > from` mà giờ không còn đoạn đó (bit rot sau crash
/// máy cắt đuôi segment, hoặc mất segment: log đó giờ nghi ngờ) bị bỏ khỏi `donors`. Hết donor, hoặc mọi donor im lặng liên
/// tiếp, thì master thoát (`Stop::Exit`): recovery kế `Lock` lại và tính `RV` từ cái còn đọc được.
#[allow(
    clippy::too_many_arguments,
    reason = "mỗi tham số là một đầu vào của một lần chép, chỉ gọi từ step4"
)]
async fn copy_history(
    dst: &RpcClient<LogReq, LogResp>,
    donors: &mut Vec<Donor>,
    g: Gen,
    of_gen: Gen,
    mut from: Version,
    rv: Version,
    d14: bool,
    hb: &fd::Progress,
) -> Result<bool, Stop> {
    let mut d = 0;
    let mut silent = 0;
    loop {
        // `from >= rv`: chỉ còn `Copy` cuối (rỗng) để lấy `OkEnd`.
        let batches: Vec<Batch> = if from >= rv {
            Vec::new()
        } else {
            let usable: Vec<usize> = (0..donors.len()).filter(|i| donors[*i].2 > from).collect();
            if usable.is_empty() {
                return Err(Stop::Exit("không còn log nguồn đủ lịch sử tới RV"));
            }
            let i = usable[d % usable.len()];
            match donors[i]
                .1
                .call(
                    &LogReq::Fetch {
                        of_gen,
                        from,
                        to: rv,
                    },
                    RPC_TIMEOUT,
                )
                .await
            {
                // Donor khai `end > from` mà không giao được gì sau `from`: đã mất dữ liệu.
                Ok(LogResp::Batches { batches, .. }) if batches.is_empty() => {
                    let _ = donors.remove(i);
                    continue;
                }
                Ok(LogResp::Batches { batches, .. }) => {
                    silent = 0;
                    batches
                }
                // Gen cao hơn đã dựng segment (và có thể đã `Retire` `of_gen`): master này là zombie.
                Ok(LogResp::WrongGen { generation }) if generation > g => return Err(Stop::Fenced),
                // Donor không còn segment `of_gen` (hoặc chuỗi tiền tố của nó).
                Ok(LogResp::WrongGen { .. }) => {
                    let _ = donors.remove(i);
                    continue;
                }
                Ok(other) => panic!("master: donor trả {other:?} cho Fetch"),
                Err(_) => {
                    silent += 1;
                    if silent > NEW_LOG_TRIES as usize * usable.len() {
                        return Err(Stop::Exit("log nguồn không trả lời"));
                    }
                    revive(donors[i].0).await;
                    d += 1;
                    sleep(RETRY).await;
                    continue;
                }
            }
        };
        let mut batches = batches;
        let last_v = batches.last().map_or(from, |b| b.0);
        let last = last_v >= rv;
        let sent = batches.len() as u64;
        // D14 (đột biến): chunk cuối bỏ batch `RV`.
        if d14 && last {
            batches.pop();
        }
        let req = LogReq::Copy {
            generation: g,
            from,
            chunk: batches,
            last,
        };
        let resp = call_new(dst, &req).await;
        if matches!(resp, Some(LogResp::Ok | LogResp::OkEnd { .. })) {
            hb.copied.set(hb.copied.get() + sent);
        }
        match resp {
            None => return Ok(false),
            Some(LogResp::Ok) if !last => from = last_v,
            Some(LogResp::OkEnd { end }) if last => {
                if !d14 {
                    assert_eq!(end, rv, "log thay thế chép xong mà end khác RV");
                }
                return Ok(true);
            }
            // Log chết giữa chừng và mất đuôi chưa sync: chép lại từ chỗ nó còn.
            Some(LogResp::Gap { end }) => from = end,
            Some(LogResp::Locked { .. }) => return Err(Stop::Fenced),
            Some(LogResp::WrongGen { generation }) if generation > g => return Err(Stop::Fenced),
            Some(other) => panic!("master: log trả {other:?} cho Copy"),
        }
    }
}

/// Bước 4: tập log của gen mới. Mọi log của gen mới nhận `InitSegment{prefix_rv: p_i}` rồi được chép `(p_i, rv]`: log đã
/// trả lời được giữ với `p_i = min(end_i, rv)` (thiếu đuôi thì bù, đủ thì không chép); thiếu log thì tuyển log thay (máy khác
/// mọi log cũ, ưu tiên AZ chưa dùng) với `p_i = 0`. `locked`: `(chỉ số log cũ, end)` của log đã khoá (rỗng ở genesis).
async fn step4(
    cx: &Ctx,
    old: Option<&CoreState>,
    locked: &[Locked],
    rv: Version,
) -> Result<[Addr; 3], Stop> {
    let g = cx.p.generation;
    let old_gen = old.map_or(0, |o| o.generation);
    // Log của gen mới kèm mốc đã có trước khi chép bù (log thay: `rv`).
    let mut logs: Vec<(Addr, Version)> = Vec::new();
    let mut donors: Vec<Donor> = old.map_or_else(Vec::new, |o| {
        locked
            .iter()
            .map(|l| (o.logs[l.i], RpcClient::new(o.logs[l.i]), l.end))
            .collect()
    });
    // `RV` vượt `end` của mọi log đã khoá thì không nguồn nào giao được: tính sai `RV`.
    assert!(
        rv == 0 || donors.iter().any(|d| d.2 >= rv),
        "RV vượt end đọc được của mọi log đã khoá"
    );
    if let Some(old) = old {
        for l in locked.iter().filter(|l| !l.suspicious) {
            let a = old.logs[l.i];
            let p_i = l.end.min(rv);
            let rpc = RpcClient::<LogReq, LogResp>::new(a);
            let req = LogReq::InitSegment {
                generation: g,
                prev_gen: old_gen,
                prefix_rv: p_i,
            };
            match call(&rpc, a, &req).await {
                Some(LogResp::Ok) => {
                    // D20 (đột biến): giữ log thiếu đuôi mà không chép.
                    if p_i < rv
                        && !cx.p.bugs.d20
                        && !copy_history(
                            &rpc,
                            &mut donors,
                            g,
                            old_gen,
                            p_i,
                            rv,
                            cx.p.bugs.d14,
                            &cx.hb,
                        )
                        .await?
                    {
                        donors.retain(|d| d.0 != a);
                        continue;
                    }
                    logs.push((a, p_i));
                }
                Some(LogResp::Locked { .. }) => return Err(Stop::Fenced),
                Some(LogResp::WrongGen { generation }) if generation > g => {
                    return Err(Stop::Fenced);
                }
                // `p_i <= end_i` nên log chỉ từ chối khi đã mất dữ liệu sau `Lock` (bit rot): không giữ, không làm donor; tuyển
                // log thay và chép từ log còn lại.
                Some(LogResp::WrongGen { .. }) => donors.retain(|d| d.0 != a),
                // Log không trả lời và không dựng lại được: không giữ, không làm donor.
                None => donors.retain(|d| d.0 != a),
                Some(other) => panic!("master: log trả {other:?} cho InitSegment"),
            }
        }
    }
    let avoid: Vec<MachineId> = old.map_or_else(Vec::new, |o| o.logs.iter().map(|a| a.0).collect());
    let mut bad: Vec<MachineId> = Vec::new();
    while logs.len() < 3 {
        let taken: Vec<usize> = logs.iter().filter_map(|(a, _)| cx.az_of(*a)).collect();
        let mut avoid = avoid.clone();
        avoid.extend(logs.iter().map(|(a, _)| a.0));
        let mut order = cx.order(logs.len(), &avoid, &taken);
        // Máy vừa không dựng được log (đầy đĩa, đang chết) xuống cuối, không loại: hết máy thì vẫn thử lại nó.
        order.sort_by_key(|i| bad.contains(&cx.p.workers[*i].0));
        let a = cx.recruit(&order, Role::Log, 0, Vec::new()).await;
        if seed_log(cx, a, &mut donors, old_gen, rv).await? {
            logs.push((a, rv));
        } else {
            bad.push(a.0);
        }
    }
    // Hai log giữ lại chung một AZ: thử MỘT lượt trên các máy của AZ thiếu, được thì bỏ log trùng có `end` thấp hơn. Không
    // được thì giữ nguyên, `lead` chờ AZ đó về rồi bàn giao. D33 (đột biến): không trải lại.
    let addrs: Vec<Addr> = logs.iter().map(|l| l.0).collect();
    if let Some(z) = cx.missing_azs(&addrs).first().copied()
        && !cx.p.bugs.d33
    {
        let mut avoid = avoid.clone();
        avoid.extend(addrs.iter().map(|a| a.0));
        for i in cx.order(3, &avoid, &[]) {
            if i / 3 != z {
                continue;
            }
            let req = WorkerReq::Recruit {
                role: Role::Log,
                generation: g,
                arg: 0,
                addrs: Vec::new(),
            };
            let Ok(WorkerResp::Recruited { addr }) = cx.workers[i].call(&req, RPC_TIMEOUT).await
            else {
                continue;
            };
            if !seed_log(cx, addr, &mut donors, old_gen, rv).await? {
                continue;
            }
            let dup = (0..3)
                .filter(|k| {
                    let az = cx.az_of(logs[*k].0);
                    logs.iter().filter(|l| cx.az_of(l.0) == az).count() > 1
                })
                .min_by_key(|k| logs[*k].1);
            if let Some(k) = dup {
                logs[k] = (addr, rv);
            }
            break;
        }
    }
    Ok([logs[0].0, logs[1].0, logs[2].0])
}

/// Dựng segment gen mới trên log vừa tuyển tại `a` (`InitSegment` không tiền tố, rồi chép toàn bộ tới `rv`). `false`: log
/// không trả lời.
async fn seed_log(
    cx: &Ctx,
    a: Addr,
    donors: &mut Vec<Donor>,
    old_gen: Gen,
    rv: Version,
) -> Result<bool, Stop> {
    let g = cx.p.generation;
    let rpc = RpcClient::<LogReq, LogResp>::new(a);
    let req = LogReq::InitSegment {
        generation: g,
        prev_gen: 0,
        prefix_rv: 0,
    };
    match call_new(&rpc, &req).await {
        None => return Ok(false),
        Some(LogResp::Ok) => {}
        Some(LogResp::Locked { .. }) => return Err(Stop::Fenced),
        Some(LogResp::WrongGen { generation }) if generation > g => return Err(Stop::Fenced),
        Some(other) => panic!("master: log mới trả {other:?} cho InitSegment"),
    }
    Ok(rv == 0 || copy_history(&rpc, donors, g, old_gen, 0, rv, cx.p.bugs.d14, &cx.hb).await?)
}

/// Bước 1-6. `enter(k)` chạy ở điểm vào mỗi bước (tiến độ, zombie, nhãn crash): `true` = chết ở đây.
async fn recover(
    cx: &Ctx,
    cc: &coord::Client,
    enter: &dyn Fn(u8) -> bool,
) -> Result<CoreState, Stop> {
    let g = cx.p.generation;
    if enter(1) {
        crash_here().await;
    }
    let old = step1(cx, cc).await?;
    if enter(2) {
        crash_here().await;
    }
    // Genesis (register chưa có giá trị): không log nào để khoá, RV = 0.
    let locked = match &old {
        Some(o) => step2(cx, o).await?,
        None => Vec::new(),
    };
    if enter(3) {
        crash_here().await;
    }
    // Mọi commit đã ack nằm ở cả ba log, nên log đọc được xa nhất có đủ. Log đáng ngờ vẫn góp: phần đọc được của nó đã qua
    // crc và nối chuỗi.
    let rv = match &old {
        Some(_) => {
            // D8 (đột biến): loại log đáng ngờ khỏi `max`.
            let ends = locked
                .iter()
                .filter(|l| !(cx.p.bugs.d8 && l.suspicious))
                .map(|l| l.end);
            // D9 (đột biến): `min` thay `max`.
            if cx.p.bugs.d9 { ends.min() } else { ends.max() }
                .ok_or(Stop::Exit("không log để chọn RV"))?
        }
        None => 0,
    };
    if enter(4) {
        crash_here().await;
    }
    let logs = step4(cx, old.as_ref(), &locked, rv).await?;
    if enter(5) {
        crash_here().await;
    }
    let (resolver, proxy, storage) = {
        let resolver = cx
            .recruit(&cx.order(1, &[], &[]), Role::Resolver, rv, Vec::new())
            .await;
        let mut addrs = vec![cx.p.me, resolver];
        addrs.extend(logs);
        let proxy = cx
            .recruit(&cx.order(2, &[], &[]), Role::Proxy, 0, addrs)
            .await;
        let storage = match &old {
            Some(o) => o.storage,
            None => {
                let avoid: Vec<MachineId> = logs.iter().map(|a| a.0).collect();
                let order = cx.order(0, &avoid, &[]);
                cx.recruit(&order, Role::Storage, 0, cx.p.coords.to_vec())
                    .await
            }
        };
        (resolver, proxy, storage)
    };
    let core = CoreState {
        generation: g,
        rv,
        logs,
        master: cx.p.me,
        proxy,
        resolver,
        storage,
    };
    if enter(6) {
        crash_here().await;
    }
    // D10 (đột biến): sequencer và proxy mở trước `write(g)`.
    if cx.p.bugs.d10 {
        start_sequencer(&core, cx.p.me)?;
        open_proxy(&core).await?;
    }
    loop {
        match cc.write(g, &core.encode()).await {
            Ok(()) => break,
            Err(coord::Error::Rejected { promised_gen }) => {
                cx.probe.promised(promised_gen);
                return Err(Stop::Fenced);
            }
            Err(coord::Error::Unavailable) => sleep(RETRY).await,
        }
    }
    // `Ok` của `write(g)` có thể tới master muộn hơn lúc gen `g+1` đã `write` xong (trễ đuôi): chỉ gen lớn nhất được là
    // `confirmed`, nếu không harness coi một core đã bị thay là core hiện hành và chờ mãi một gen ổn định.
    {
        let mut c = cx.probe.confirmed.borrow_mut();
        if c.as_ref().is_none_or(|o| o.generation < g) {
            *c = Some(core.clone());
        }
    }
    cx.probe.chosen.borrow_mut().push(GenRecord {
        generation: g,
        rv,
        at_ns: now().as_nanos(),
    });
    // Từ đây vai trò nào của gen không ack `Hb` trong `T_FD` thì recovery gen kế được kích (`run`).
    let named = [
        ("hb proxy", core.proxy),
        ("hb resolver", core.resolver),
        ("hb log0", core.logs[0]),
        ("hb log1", core.logs[1]),
        ("hb log2", core.logs[2]),
    ];
    for (why, a) in named {
        let dead = cx.dead.clone();
        let _ = spawn(async move {
            fd::beat(fd::ctl_of(a), g, Rc::default(), true, Rc::default()).await;
            let _ = dead.send(why).await;
        });
    }
    Ok(core)
}

/// Chết ngay tại điểm vào bước (`die_plan`): crash process (đếm `ProcessCrash`); không bao giờ hoàn tất.
async fn crash_here() {
    let _ = vanta_rt::sim::crash_process(vanta_rt::current_process().0);
    std::future::pending::<()>().await;
}

/// Phục vụ cổng điều khiển của master: `LogStuck` của proxy cùng gen kích recovery gen kế.
async fn serve_ctl(listener: vanta_rt::Listener, g: Gen, dead: mpsc::Sender<&'static str>) {
    crate::rpc::serve(listener, move |q: CtlReq| {
        let dead = dead.clone();
        async move {
            match q {
                CtlReq::LogStuck { generation, .. } if generation == g => {
                    let _ = dead.send("LogStuck: bàn giao gen kế").await;
                    CtlResp::Ok
                }
                CtlReq::Hb { .. } | CtlReq::LogStuck { .. } => CtlResp::WrongGen { generation: g },
            }
        }
    })
    .await;
}

/// Master của một gen. Trả về lý do thoát; thành công thì phục vụ sequencer cho tới khi một vai trò chết (rồi bàn giao cho
/// gen kế).
pub async fn run(p: Params, probe: Rc<Probe>) -> &'static str {
    let (g, me, coords) = (p.generation, p.me, p.coords);
    let cc = coord::Client::new(coords);
    let hb = Rc::new(fd::Progress::default());
    hb.step.set(1);
    let streaks: [Rc<Cell<Option<Instant>>>; 3] = Default::default();
    for (a, streak) in fd::candidates(&p.workers).into_iter().zip(&streaks) {
        let _ = spawn(fd::beat(a, g, Rc::clone(&hb), false, Rc::clone(streak)));
    }
    let (dead, mut rx) = mpsc::channel(8);
    if let Ok(l) = net::listen(fd::ctl_of(me).1) {
        let _ = spawn(serve_ctl(l, g, dead.clone()));
    }
    let workers = p.workers.iter().map(|a| RpcClient::new(*a)).collect();
    let cx = Ctx {
        p,
        probe,
        workers,
        dead,
        hb,
        streaks,
        logs: Cell::new(None),
    };
    match select2(Box::pin(lead(&cx, &cc)), Box::pin(rx.recv())).await {
        Either::Left(why) => why,
        Either::Right(why) => handoff(&cx, &cc, why.unwrap_or("kênh đóng")).await,
    }
}

/// Recovery 8 bước rồi phục vụ; chỉ trả khi master phải thoát.
async fn lead(cx: &Ctx, cc: &coord::Client) -> &'static str {
    let (g, me, p_d10) = (cx.p.generation, cx.p.me, cx.p.bugs.d10);
    let enter = |k: u8| {
        cx.hb.step.set(k);
        cx.probe.enter(g, k)
    };
    let core = match recover(cx, cc, &enter).await {
        Ok(c) => c,
        Err(Stop::Fenced) => return "fenced",
        Err(Stop::Exit(why)) => return why,
    };
    // Bước 7: listen và khởi tạo sequencer (chuỗi version bắt đầu từ RV).
    if enter(7) {
        crash_here().await;
    }
    if !p_d10 && start_sequencer(&core, me).is_err() {
        return "listen";
    }
    // Bước 8: mở proxy, rồi dọn segment cũ ở log mới (best effort: Retire lỗi chỉ để lại file thừa, không sai gì).
    if enter(8) {
        crash_here().await;
    }
    if !p_d10 {
        let _ = open_proxy(&core).await;
    }
    cx.probe.set(g, GenState::Opened);
    cx.probe.opened_gen.set(cx.probe.opened_gen.get().max(g));
    cx.hb.step.set(0);
    for a in core.logs {
        let rpc = RpcClient::<LogReq, LogResp>::new(a);
        let _ = rpc
            .call(&LogReq::Retire { generation: g }, RPC_TIMEOUT)
            .await;
    }
    cx.logs.set(Some(core.logs));
    let missing = cx.missing_azs(&core.logs);
    if !missing.is_empty() && !cx.p.bugs.d33 {
        let wait = Duration::from_nanos(RESPREAD_AFTER.as_nanos() << cx.p.respread);
        let back = |z: &usize| cx.streaks[*z].get().is_some_and(|s| now() - s >= wait);
        while !missing.iter().any(back) {
            sleep(fd::HB_PERIOD).await;
        }
        let _ = cx.dead.send(RESPREAD).await;
    }
    std::future::pending().await
}

/// Một vai trò của gen chết hoặc kẹt: tuyển master gen kế ở worker cùng máy rồi thoát. Register đã sang gen cao hơn thì chỉ
/// thoát. Việc tuyển có hỏng (gen kế đã bị hứa, máy cắt) cũng không sao: master thoát thì `Hb` im và candidate tuyển lại.
async fn handoff(cx: &Ctx, cc: &coord::Client, why: &'static str) -> &'static str {
    let g = cx.p.generation;
    if cc.peek().await.is_ok_and(|r| r.value_gen > g) {
        return "gen mới hơn";
    }
    let me = cx.p.workers.iter().position(|w| w.0 == cx.p.me.0);
    // Mức giãn trải lại đi theo chuỗi bàn giao: về 0 khi bộ log đã phủ 3 AZ.
    let spread = cx.logs.get().is_some_and(|l| cx.missing_azs(&l).is_empty());
    let respread = match why {
        _ if spread => 0,
        RESPREAD => (cx.p.respread + 1).min(RESPREAD_MAX),
        _ => cx.p.respread,
    };
    let req = WorkerReq::Recruit {
        role: Role::Master,
        generation: g + 1,
        arg: respread,
        addrs: Vec::new(),
    };
    if let Some(i) = me {
        let _ = cx.workers[i].call(&req, RPC_TIMEOUT).await;
    }
    why
}

/// Bước 7: listen và khởi tạo sequencer (chuỗi version bắt đầu từ RV).
fn start_sequencer(core: &CoreState, me: Addr) -> Result<(), Stop> {
    let listener = net::listen(me.1).map_err(|_| Stop::Exit("listen"))?;
    let _ = spawn(serve_seq(listener, Sequencer::from(core.rv)));
    Ok(())
}

/// Bước 8: `Open` proxy tới khi nó trả lời (idempotent).
async fn open_proxy(core: &CoreState) -> Result<(), Stop> {
    let px = RpcClient::<PxReq, PxResp>::new(core.proxy);
    loop {
        match px.call(&PxReq::Open, RPC_TIMEOUT).await {
            Ok(PxResp::Opened) => return Ok(()),
            _ => sleep(RETRY).await,
        }
    }
}

/// Dừng process master sau khi `run` trả: chết hẳn để `Hb` im và candidate tuyển lại.
pub async fn exit(probe: &Probe, generation: Gen, why: &'static str) {
    probe.set(generation, GenState::Exited(why));
    let _ = crash_self(why).await;
}
