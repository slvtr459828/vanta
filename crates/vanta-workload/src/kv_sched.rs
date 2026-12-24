//! Lịch chaos TƯỜNG MINH của fixture M2a phase 05b: bốn bug mà lịch ngẫu nhiên của `kv_harness` không bao giờ dựng được điều
//! kiện lộ (bảng phase 01 cột "Điều kiện lộ"; như C1 của M1). Mỗi lịch chỉ chạy khi `Scenario::SCHED` của fixture chọn nó,
//! nên bản đúng `kv-random` không đổi một byte (digest golden giữ nguyên). Mỗi lịch có workload đối chứng `kv-dN-ctl` (cùng
//! lịch, KHÔNG đột biến) chạy sạch: chứng minh bản đúng chịu được chính lịch đó.
//!
//! - **D5** `Sched::LockedLogsRestart`: master gen kế vừa qua bước 2 (log đã bị khoá) thì crash CẢ BA log của gen chốt và dựng
//!   lại ngay. Proxy gen cũ còn sống gửi lại `Append`; bản đúng nhận `Locked` (khoá bền), D5 quên khoá và ack 3/3 một commit
//!   mà `RV` đã tính xong không chứa.
//! - **D8** `Sched::LogRot`: crash proxy và một log, ghi rác đè GIỮA file của log (bit rot vào bản ghi đã ack), dựng lại log
//!   ngay. Log trả `Lock` với `suspicious`; D8 đưa `end` thấp của nó vào `RV` nên mất commit đã ack. Đúng bằng "crash máy lên
//!   log" của bảng phase 01 trừ việc crash máy bị tắt ở M2a; proxy chết cùng lúc để nó không gửi `Append` vào log đã mất đuôi
//!   (`Gap`: proxy panic, chuyện ngoài phạm vi).
//! - **D10** `Sched::HalfWrite`: master vào bước 5 hoặc 6 thì cắt nó khỏi hai trong ba coordinator, nên `write(g)` chỉ tới đúng một
//!   coordinator; `peek` của client trúng coordinator đó thấy gen chưa chốt. Sau một lúc master bị crash. Bản đúng: proxy gen
//!   đó chưa mở nên không commit nào đi qua; D10 mở proxy trước `write` nên commit được ack rồi mất khi gen kế đọc đa số.
//! - **D11** `Sched::StaleCommit`: lấy GRV ở gen cũ rồi gửi `Commit` THÔ tới proxy gen mới (client thật gắn chặt đường với GRV
//!   nên không bao giờ làm vậy). Bản đúng nhận `TooOld`; D11 chấp nhận commit có `rv < RV`. Transaction ghi vào history như
//!   mọi transaction khác, nên cả phía từ chối lẫn phía commit của witness mục (d) đều được dùng.
use std::rc::Rc;

use vanta_kv::RPC_TIMEOUT;
use vanta_kv::fd;
use vanta_kv::msg::{PxReq, PxResp};
use vanta_kv::rpc::RpcClient;
use vanta_kv::types::Mutation;
use vanta_rt::sim::{self, Cut, Domain, FaultConfig, Link, spawn_process_on};
use vanta_rt::sync::oneshot;
use vanta_rt::{Duration, Instant, IoBuf, disk, kill, now, process_alive, sleep, spawn_in};

use crate::history::{Op, Outcome};
use crate::kv_harness::{Cluster, Scenario, below, seal};
use crate::witness::MARKER;

/// Lịch tường minh của một fixture (`Scenario::SCHED`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sched {
    None,
    LockedLogsRestart,
    LogRot,
    HalfWrite,
    StaleCommit,
    SlowCopy,
}

/// Số lần tối đa mỗi seed (mỗi lần kéo theo một recovery thêm).
const MAX_RUNS: u32 = 2;

/// Chạy lịch của `S::SCHED` tới `end`. `faults` là cấu hình đã rút của seed: `HalfWrite` cần cả partition (ablation tắt theo).
pub(crate) async fn run<S: Scenario>(c: Rc<Cluster<S>>, faults: FaultConfig, end: Instant) {
    let mut runs = 0;
    while runs < MAX_RUNS {
        let gap = Duration::from_millis(150 + below(700));
        if now() + gap >= end {
            return;
        }
        sleep(gap).await;
        let done = match S::SCHED {
            Sched::None => return,
            Sched::LockedLogsRestart => locked_logs_restart(&c).await,
            Sched::LogRot => log_rot(&c).await,
            Sched::HalfWrite if faults.partition_every.as_nanos() > 0 => half_write(&c).await,
            Sched::HalfWrite => return,
            Sched::StaleCommit => stale_commit(&c).await,
            Sched::SlowCopy => slow_copy(&c).await,
        };
        // Lịch giữ một máy tắt tới hết seed thì chạy đúng một lần.
        if done && S::SCHED == Sched::SlowCopy {
            return;
        }
        runs += u32::from(done);
    }
}

/// Đợi tới khi một master (gen chưa chốt) đang ở bước `lo..=hi`; `None` nếu quá `limit`.
async fn wait_recovery<S: Scenario>(
    c: &Cluster<S>,
    lo: u8,
    hi: u8,
    limit: Duration,
) -> Option<u64> {
    let until = now() + limit;
    while now() < until {
        let top = c.fleet.probe().confirmed().map_or(0, |x| x.generation);
        if let Some((g, _)) = c
            .fleet
            .probe()
            .running()
            .into_iter()
            .find(|(g, k)| *g > top && (lo..=hi).contains(k))
        {
            return Some(g);
        }
        sleep(Duration::from_millis(1)).await;
    }
    None
}

fn role_pid<S: Scenario>(c: &Cluster<S>, a: vanta_rt::Addr) -> Option<vanta_rt::ProcessId> {
    c.fleet.pid_of(a).filter(|p| process_alive(*p))
}

async fn locked_logs_restart<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let Some(core) = c.fleet.stable_core() else {
        return false;
    };
    // Master gen cũ còn sống nhưng bị cắt khỏi candidate: `Hb` im, candidate nghi nhầm và tuyển gen kế trong khi proxy và
    // sequencer cũ vẫn nhận commit (master chết thì sequencer chết theo, proxy cũ hết commit để gửi lại `Append`).
    // Chỉ cắt candidate ở máy không chứa vai trò lõi nào của gen (partition cắt cả máy, không cắt riêng cổng candidate).
    let master = core.master.0;
    let busy = [
        core.master,
        core.proxy,
        core.resolver,
        core.logs[0],
        core.logs[1],
        core.logs[2],
    ];
    let cands: Vec<_> = fd::candidates(&c.fleet.env.workers)
        .iter()
        .map(|a| a.0)
        .filter(|m| busy.iter().all(|b| b.0 != *m))
        .collect();
    if cands.is_empty() {
        return false;
    }
    for m in &cands {
        let _ = sim::partition(Domain::Machine(master), Domain::Machine(*m), Cut::Both);
    }
    let reached = wait_recovery(c, 3, 5, Duration::from_millis(1500)).await;
    if reached.is_some() {
        for a in core.logs {
            if let Some(pid) = role_pid(c, a)
                && sim::crash_process(pid).is_ok()
                && let Some(row) = c.fleet.row_of(pid)
            {
                c.fleet.respawn_log(&row);
            }
        }
    }
    for m in &cands {
        let _ = sim::heal(Domain::Machine(master), Domain::Machine(*m));
    }
    reached.is_some()
}

/// Ghi rác đè giữa file mới nhất của gen `generation` trên `machine` (trong một process tạm của máy đó).
async fn rot_file(machine: vanta_rt::MachineId, generation: u64) {
    let Ok(p) = spawn_process_on(machine) else {
        return;
    };
    let (tx, rx) = oneshot::channel();
    let _ = spawn_in(p, async move {
        let prefix = format!("log-{generation:010}-");
        let name = disk::list()
            .ok()
            .and_then(|l| l.into_iter().filter(|n| n.starts_with(&prefix)).max());
        if let Some(f) = name.and_then(|n| disk::open(&n, false).ok())
            && let Ok(len) = f.len()
            && len > 400
        {
            let junk: Vec<u8> = (0..32u8).map(|i| 0xA5 ^ i).collect();
            let _ = f.write_at(IoBuf::from_slice(&junk), len / 2).await;
            let _ = f.sync().await;
        }
        let _ = tx.send(());
    });
    let _ = rx.await;
    let _ = kill(p);
}

async fn log_rot<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let f = &c.fleet;
    if !f.may_crash_core() {
        return false;
    }
    let Some(core) = f.stable_core() else {
        return false;
    };
    // Rot chỉ khi KHÔNG có recovery nào đang chạy: rot sau khi master đã khoá log là hỏng ngoài mô hình (log đã khai `end`).
    if f.probe()
        .running()
        .iter()
        .any(|(g, _)| *g > core.generation)
    {
        return false;
    }
    let log = core.logs[usize::try_from(below(3)).expect("small")];
    let (Some(px), Some(lg)) = (role_pid(c, core.proxy), role_pid(c, log)) else {
        return false;
    };
    // Proxy chết trước: master thấy `Hb` của nó im sau `T_FD` rồi tuyển gen kế; log kịp được dựng lại (từ đĩa đã rot) trước đó.
    f.crash_core(px, false);
    if sim::crash_process(lg).is_err() {
        return true;
    }
    rot_file(log.0, core.generation).await;
    if let Some(row) = f.row_of(lg) {
        f.respawn_log(&row);
    }
    true
}

/// Trễ một chiều giữa hai máy worker của lịch `SlowCopy`: một vòng 44 ms vẫn dưới `CONNECT_TIMEOUT` (50 ms, nên còn mở được kết
/// nối mới), `RPC_TIMEOUT` và `T_FD`, nhưng mỗi chunk chép (`Fetch` rồi `Copy`) tốn hơn 90 ms.
const SLOW_BASE: Duration = Duration::from_millis(22);

/// Chôn một log (chết tới hết seed, `Fleet::bury_log`) rồi làm chậm mạng giữa mọi máy worker: recovery kế phải chép cả lịch sử đã nạp
/// (`Scenario::PRELOAD`) sang log thay thế, lâu hơn `STALL_BASE << 2`. Bản đúng tính tiến độ theo batch đã chép nên chờ được.
async fn slow_copy<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let f = &c.fleet;
    let Some(core) = f.stable_core() else {
        return false;
    };
    // Không bao giờ đóng miền: không chồng thêm lỗi máy/AZ lên lúc chép.
    if !f.try_open_domain() {
        return false;
    }
    let slow = Link {
        base: SLOW_BASE,
        ..sim::DEFAULT_LINK
    };
    set_worker_links(c, slow);
    if !f.bury_log(core.logs[0]) {
        set_worker_links(c, sim::DEFAULT_LINK);
        return false;
    }
    // Mạng chậm chỉ trong lúc chép: một commit qua ba chặng 44 ms vượt `RPC_TIMEOUT`. Gen mới không mở được (D22) thì chậm tới
    // hết seed.
    while f.probe().opened_gen.get() <= core.generation {
        sleep(Duration::from_millis(10)).await;
    }
    set_worker_links(c, sim::DEFAULT_LINK);
    true
}

fn set_worker_links<S: Scenario>(c: &Cluster<S>, link: Link) {
    let workers = &c.fleet.env.workers;
    for a in workers {
        for b in workers {
            if a.0 != b.0 {
                let _ = sim::set_link(Domain::Machine(a.0), Domain::Machine(b.0), link);
            }
        }
    }
}

async fn half_write<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    if !c.fleet.crash_master() {
        return false;
    }
    let Some(g) = wait_recovery(c, 5, 6, Duration::from_millis(2000)).await else {
        return false;
    };
    let f = &c.fleet;
    let Some(master) = f
        .env
        .roster
        .borrow()
        .iter()
        .rev()
        .find(|r| r.generation == g && r.role == vanta_kv::msg::Role::Master)
        .copied()
        .filter(|r| process_alive(r.pid))
    else {
        return false;
    };
    // Coordinator duy nhất còn nối được: cái cùng máy với master nếu có (không cắt được), không thì ngẫu nhiên.
    let coords = f.coords;
    let lonely = coords
        .iter()
        .position(|a| a.0 == master.addr.0)
        .unwrap_or_else(|| usize::try_from(below(3)).expect("small"));
    let cut: Vec<_> = (0..3)
        .filter(|i| *i != lonely && coords[*i].0 != master.addr.0)
        .map(|i| coords[i].0)
        .collect();
    for m in &cut {
        let _ = sim::partition(
            Domain::Machine(master.addr.0),
            Domain::Machine(*m),
            Cut::Both,
        );
    }
    sleep(Duration::from_millis(30 + below(100))).await;
    // Client "thấy" proxy chưa chốt (peek trúng coordinator có `write(g)`): commit THÔ tới nó trước khi master chết.
    let proxy = f
        .env
        .roster
        .borrow()
        .iter()
        .rev()
        .find(|r| r.generation == g && r.role == vanta_kv::msg::Role::Proxy)
        .map(|r| r.addr);
    if let Some(proxy) = proxy {
        // `invoke` TRƯỚC GRV (real-time: GRV có thể về chậm sau khi commit khác đã ack). GRV 0 là proxy chưa mở (bản đúng): không có rv.
        let cid = c.fresh_cid();
        let (id, idx) = c.rec.invoke(cid);
        match RpcClient::<PxReq, PxResp>::new(proxy)
            .call(&PxReq::Grv, Duration::from_millis(300))
            .await
        {
            Ok(PxResp::Grv(rv @ 1..)) => {
                c.rec.set_rv(idx, rv);
                raw_commit(c, cid, id, idx, rv, proxy).await;
            }
            _ => c.rec.finish(idx, Outcome::Aborted("not_sent")),
        }
    }
    let _ = sim::crash_process(master.pid);
    for m in &cut {
        let _ = sim::heal(Domain::Machine(master.addr.0), Domain::Machine(*m));
    }
    // Coordinator giữ `write(g)` bị cô lập khỏi mọi máy worker một lúc: đa số mà recovery kế đọc nhiều khả năng không có nó
    // (peek trúng nó chỉ là xác suất 1/3 mỗi lần; muốn gen `g` biến mất thì đa số không được chứa nó).
    let lone = coords[lonely].0;
    let others: Vec<_> = f
        .env
        .workers
        .iter()
        .map(|w| w.0)
        .filter(|m| *m != lone)
        .collect();
    for m in &others {
        let _ = sim::partition(Domain::Machine(lone), Domain::Machine(*m), Cut::Both);
    }
    sleep(Duration::from_millis(400)).await;
    for m in &others {
        let _ = sim::heal(Domain::Machine(lone), Domain::Machine(*m));
    }
    true
}

async fn stale_commit<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let f = &c.fleet;
    let Some(core) = f.stable_core() else {
        return false;
    };
    let px = RpcClient::<PxReq, PxResp>::new(core.proxy);
    let cid = c.fresh_cid();
    let (id, idx) = c.rec.invoke(cid);
    let Ok(PxResp::Grv(rv @ 1..)) = px.call(&PxReq::Grv, RPC_TIMEOUT).await else {
        c.rec.finish(idx, Outcome::Aborted("not_sent"));
        return false;
    };
    c.rec.set_rv(idx, rv);
    if !f.crash_master() {
        c.rec.finish(idx, Outcome::Aborted("not_sent"));
        return false;
    }
    let until = now() + Duration::from_millis(2000);
    let new = loop {
        match f.stable_core() {
            Some(n) if n.generation > core.generation => break n,
            _ if now() >= until => {
                c.rec.finish(idx, Outcome::Aborted("not_sent"));
                return false;
            }
            _ => sleep(Duration::from_millis(2)).await,
        }
    };
    // Cho recovery chốt vài batch (RV mới chắc chắn vượt `rv`): heartbeat và đẩy KCV phát batch rỗng.
    sleep(Duration::from_millis(5)).await;
    raw_commit(c, cid, id, idx, rv, new.proxy).await;
    true
}

/// `Commit` THÔ (một ghi `k00` + marker) tới `proxy` với `rv` cho trước, ghi kết quả vào history như mọi transaction.
async fn raw_commit<S: Scenario>(
    c: &Rc<Cluster<S>>,
    cid: u8,
    id: u64,
    idx: usize,
    rv: vanta_kv::types::Version,
    proxy: vanta_rt::Addr,
) {
    let mut mk = MARKER.to_vec();
    mk.push(b'0'.wrapping_add(cid));
    let (key, value, mvalue) = (
        b"k00".to_vec(),
        format!("{id}.s").into_bytes(),
        id.to_be_bytes().to_vec(),
    );
    c.rec.op(
        idx,
        Op::Set {
            key: key.clone(),
            value: value.clone(),
        },
    );
    c.rec.op(
        idx,
        Op::Set {
            key: mk.clone(),
            value: mvalue.clone(),
        },
    );
    let (sk, smk) = (seal(&key, id, &value), seal(&mk, id, &mvalue));
    let req = PxReq::Commit {
        rv,
        reads: Vec::new(),
        writes: vec![Mutation::Set(key, sk), Mutation::Set(mk, smk)],
        wranges: Vec::new(),
    };
    let px = RpcClient::<PxReq, PxResp>::new(proxy);
    let outcome = match px.call(&req, RPC_TIMEOUT).await {
        Ok(PxResp::Committed { cv, idx: i }) => Outcome::Committed(cv, i),
        Ok(PxResp::TooOld) => Outcome::Aborted("too_old"),
        _ => Outcome::Unknown,
    };
    c.rec.finish(idx, outcome);
}
