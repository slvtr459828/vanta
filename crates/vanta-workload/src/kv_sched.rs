//! Lịch chaos TƯỜNG MINH của fixture M2a phase 05b và M3b phase 01: các bug mà lịch ngẫu nhiên của `kv_harness` không bao giờ dựng được điều
//! kiện lộ (bảng phase 01 cột "Điều kiện lộ"; như C1 của M1). Mỗi lịch chỉ chạy khi `Scenario::SCHED` của fixture chọn nó,
//! nên bản đúng `kv-random` không đổi một byte (digest golden giữ nguyên). Mỗi lịch có workload đối chứng `kv-dN-ctl` (cùng
//! lịch, KHÔNG đột biến) chạy sạch: chứng minh bản đúng chịu được chính lịch đó.
//!
//! - **D5** `Sched::LockedLogsRestart`: master gen kế vừa qua bước 2 (log đã bị khoá) thì crash CẢ BA log của gen chốt và dựng
//!   lại ngay. Proxy gen cũ còn sống gửi lại `Append`; bản đúng nhận `Locked` (khoá bền), D5 quên khoá và ack 3/3 một commit
//!   mà `RV` đã tính xong không chứa.
//! - **D8** `Sched::TornShort`: với ba log A, X, B: tắt máy của B, ghi rác vào cuối file A (A đáng ngờ nhưng đủ dữ liệu), cắt
//!   đuôi đã ack của X ở ranh giới record (X trông sạch mà thiếu). `RV = max` gồm cả A nên đủ; D8 loại A và mất commit.
//! - **D9, D19, D20** `Sched::TailLoss`: crash proxy và một log, cắt đuôi đã ack của log đó, dựng lại. D9 (`min`) và D19 (chốt
//!   từ log trả lời đầu tiên) lấy `end` thấp làm `RV`; D20 giữ log thiếu đuôi mà không chép bù.
//! - **D13** `Sched::CutAck`: cắt proxy khỏi log B một lúc, crash proxy, tắt máy của A, cắt đuôi X về đúng `end` của B. Bản đúng
//!   chưa ack gì quá `end` của B; D13 (ack 2/3) thì có.
//! - **D6** `Sched::LostTail`: proxy và storage bị cắt khỏi A, B; batch đang bay chỉ tới X và storage kéo từ X; rồi proxy chết
//!   và máy X tắt. Recovery chốt `RV` trên A, B nên bỏ batch đó; D6 đã giao nó cho storage.
//! - **D32** `Sched::PrefixHole`: cắt proxy khỏi hai log để log X còn lại nhận batch chưa ack, rồi cắt đuôi segment TIỀN TỐ của X.
//!   D32 khai `Seg::end()` nên `RV` vượt mốc mọi log giao được.
//! - **D33** `Sched::Respread` (liveness): tắt cả một AZ tới khi gen mới mở (bộ log dồn vào 2 AZ), bật lại, chờ, rồi chôn log ở
//!   AZ chỉ có một log. Bản đúng đã trải lại 3 AZ; D33 thì chỉ còn log ở 1 AZ.
//! - **D10** `Sched::HalfWrite`: master vào bước 5 hoặc 6 thì cắt nó khỏi hai trong ba coordinator, nên `write(g)` chỉ tới đúng một
//!   coordinator; `peek` của client trúng coordinator đó thấy gen chưa chốt. Sau một lúc master bị crash. Bản đúng: proxy gen
//!   đó chưa mở nên không commit nào đi qua; D10 mở proxy trước `write` nên commit được ack rồi mất khi gen kế đọc đa số.
//! - **D11** `Sched::StaleCommit`: lấy GRV ở gen cũ rồi gửi `Commit` THÔ tới proxy gen mới (client thật gắn chặt đường với GRV
//!   nên không bao giờ làm vậy). Bản đúng nhận `TooOld`; D11 chấp nhận commit có `rv < RV`. Transaction ghi vào history như
//!   mọi transaction khác, nên cả phía từ chối lẫn phía commit của witness mục (d) đều được dùng.
use std::rc::Rc;

use vanta_kv::RPC_TIMEOUT;
use vanta_kv::core_state::CoreState;
use vanta_kv::fd;
use vanta_kv::msg::{PxReq, PxResp};
use vanta_kv::rpc::RpcClient;
use vanta_kv::types::Mutation;
use vanta_rt::sim::{self, Cut, Domain, FaultConfig, Link};
use vanta_rt::{Addr, Duration, Instant, IoBuf, disk, now, process_alive, sleep};

use crate::history::{Op, Outcome};
use crate::kv_fleet::Fleet;
use crate::kv_harness::{Cluster, Scenario, below, on_machine, seal};
use crate::witness::MARKER;

/// Lịch tường minh của một fixture (`Scenario::SCHED`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sched {
    None,
    LockedLogsRestart,
    TornShort,
    TailLoss,
    CutAck,
    PrefixHole,
    LostTail,
    Respread,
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
            Sched::TornShort => torn_short(&c).await,
            Sched::TailLoss => tail_loss(&c).await,
            Sched::CutAck => cut_ack(&c).await,
            Sched::PrefixHole => prefix_hole(&c).await,
            Sched::LostTail => lost_tail(&c).await,
            Sched::Respread => respread(&c).await,
            Sched::HalfWrite if faults.partition_every.as_nanos() > 0 => half_write(&c).await,
            Sched::HalfWrite => return,
            Sched::StaleCommit => stale_commit(&c).await,
            Sched::SlowCopy => slow_copy(&c).await,
        };
        // Lịch giữ miền lỗi tới hết seed thì chạy đúng một lần.
        if done
            && matches!(
                S::SCHED,
                Sched::SlowCopy | Sched::PrefixHole | Sched::Respread
            )
        {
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

/// Số record cắt khỏi đuôi: đủ để gồm vài commit đã ack giữa các batch rỗng (heartbeat).
const TAIL: usize = 30;

/// Phẫu thuật file log của segment `generation` (file `inc` cao nhất).
#[derive(Clone, Copy)]
enum Surgery {
    /// Cắt `n` record cuối (ranh giới record: log trông SẠCH, `end` thấp hơn). `Drop(0)` chỉ đọc.
    Drop(usize),
    /// Cắt mọi record có `v` lớn hơn mốc.
    After(u64),
    /// Nối byte rác (đuôi xé: log đáng ngờ, dữ liệu còn đủ).
    Junk,
    /// `Drop(n)` trên segment tiền tố của `generation`.
    Prefix(usize),
}

fn le64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().expect("8 byte"))
}

async fn newest(generation: u64) -> Option<(vanta_rt::File, Vec<u8>)> {
    let prefix = format!("log-{generation:010}-");
    let name = disk::list()
        .ok()?
        .into_iter()
        .filter(|n| n.starts_with(&prefix))
        .max()?;
    let f = disk::open(&name, false).ok()?;
    let len = usize::try_from(f.len().ok()?).ok()?;
    let (r, buf) = f.read_at(IoBuf::zeroed(len), 0).await;
    (r.ok()? == len).then(|| (f, buf.to_vec()))
}

/// Chạy trên máy của log (đã tắt process log). Định dạng file ở `vanta_kv::log::format`: header 60 + 16n byte (`prev_gen` ở
/// offset 24, `n` ở 48), record `[magic][len][prev][v]..`. Trả `v` cuối còn lại.
async fn operate(mut generation: u64, mut op: Surgery) -> Option<u64> {
    let (mut f, mut buf) = newest(generation).await?;
    if let Surgery::Prefix(n) = op {
        generation = le64(&buf, 24);
        if generation == 0 {
            return None;
        }
        (f, buf) = newest(generation).await?;
        op = Surgery::Drop(n);
    }
    // `(offset, v)` của từng record trọn vẹn.
    let mut recs = Vec::new();
    let mut pos = 60 + 16 * usize::try_from(le64(&buf, 48)).ok()?;
    while pos + 36 <= buf.len() && buf[pos..pos + 4] == 0x4C52_4543_u32.to_le_bytes() {
        let len = u32::from_le_bytes(buf[pos + 4..pos + 8].try_into().expect("4 byte")) as usize;
        if len < 36 || pos + len > buf.len() {
            break;
        }
        recs.push((pos, le64(&buf, pos + 16)));
        pos += len;
    }
    let keep = match op {
        Surgery::Drop(n) => recs.len().saturating_sub(n),
        Surgery::After(v) => recs.partition_point(|r| r.1 <= v),
        Surgery::Junk | Surgery::Prefix(_) => recs.len(),
    };
    if let Surgery::Junk = op {
        let junk: Vec<u8> = (0..32u8).map(|i| 0xA5 ^ i).collect();
        let (r, _) = f.write_at(IoBuf::from_slice(&junk), pos as u64).await;
        r.ok()?;
    } else if let Some(cut) = recs.get(keep) {
        f.set_len(cut.0 as u64).ok()?;
    }
    f.sync().await.ok()?;
    Some(keep.checked_sub(1).map_or(0, |i| recs[i].1))
}

async fn surgery(log: Addr, generation: u64, op: Surgery) -> Option<u64> {
    on_machine(log.0, operate(generation, op)).await.flatten()
}

/// Tắt process log, phẫu thuật file của nó, dựng lại.
async fn damage(f: &Fleet, log: Addr, generation: u64, op: Surgery) -> bool {
    let Some(pid) = f.pid_of(log).filter(|p| process_alive(*p)) else {
        return false;
    };
    if sim::crash_process(pid).is_err() {
        return false;
    }
    let done = surgery(log, generation, op).await.is_some();
    if let Some(row) = f.row_of(pid) {
        f.respawn_log(&row);
    }
    done
}

/// `CoreState` ổn định và không recovery nào đang chạy: hỏng đĩa sau khi master đã khoá log là ngoài mô hình (log đã khai `end`).
fn quiet_core(f: &Fleet) -> Option<CoreState> {
    let core = f.stable_core()?;
    (!f.probe()
        .running()
        .iter()
        .any(|(g, _)| *g > core.generation))
    .then_some(core)
}

/// Chờ tới khi một gen lớn hơn `after` mở.
async fn wait_opened(f: &Fleet, after: u64, limit: Duration) -> bool {
    let until = now() + limit;
    while f.probe().opened_gen.get() <= after {
        if now() >= until {
            return false;
        }
        sleep(Duration::from_millis(5)).await;
    }
    true
}

/// Ba log theo thứ tự ngẫu nhiên.
fn shuffled(mut logs: [Addr; 3]) -> [Addr; 3] {
    logs.swap(0, usize::try_from(below(3)).expect("small"));
    logs.swap(1, 1 + usize::try_from(below(2)).expect("small"));
    logs
}

async fn tail_loss<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let f = &c.fleet;
    if !f.may_crash_core() {
        return false;
    }
    let Some(core) = quiet_core(f) else {
        return false;
    };
    let Some(px) = role_pid(c, core.proxy) else {
        return false;
    };
    // Proxy chết trước: nó không gửi `Append` vào log đã mất đuôi (`Gap` là panic của proxy, ngoài phạm vi).
    f.crash_core(px, false);
    let log = shuffled(core.logs)[0];
    damage(f, log, core.generation, Surgery::Drop(TAIL)).await;
    true
}

async fn torn_short<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let f = &c.fleet;
    let Some(core) = quiet_core(f) else {
        return false;
    };
    let storage = f.storage_row().map(|r| r.addr.0);
    let mut logs = shuffled(core.logs);
    // Máy tắt (`logs[2]`) không mang storage.
    if Some(logs[2].0) == storage {
        logs.swap(0, 2);
    }
    let [a, x, b] = logs;
    let Some(px) = role_pid(c, core.proxy) else {
        return false;
    };
    if !f.try_open_domain() {
        return false;
    }
    f.crash_core(px, false);
    if f.lose(None, &[b.0]) {
        damage(f, a, core.generation, Surgery::Junk).await;
        damage(f, x, core.generation, Surgery::Drop(TAIL)).await;
        wait_opened(f, core.generation, Duration::from_millis(3000)).await;
        f.restore(&[b.0]);
    }
    f.close_domain();
    true
}

async fn cut_ack<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let f = &c.fleet;
    let Some(core) = quiet_core(f) else {
        return false;
    };
    let mut logs = shuffled(core.logs);
    // B (`logs[2]`) ở máy khác proxy, A (`logs[0]`, sẽ tắt) không mang storage.
    if logs[2].0 == core.proxy.0 {
        logs.swap(1, 2);
    }
    if f.storage_row().is_some_and(|r| r.addr.0 == logs[0].0) {
        logs.swap(0, 1);
    }
    let [a, x, b] = logs;
    let Some(px) = role_pid(c, core.proxy) else {
        return false;
    };
    if b.0 == core.proxy.0 || !f.try_open_domain() {
        return false;
    }
    let (pm, bm) = (Domain::Machine(core.proxy.0), Domain::Machine(b.0));
    let _ = sim::partition(pm, bm, Cut::Both);
    sleep(Duration::from_millis(60)).await;
    f.crash_core(px, false);
    // Khởi động lại B TRƯỚC khi nối lại: byte proxy đã gửi trong lúc cắt không được đáp xuống sau khi nối.
    damage(f, b, core.generation, Surgery::Drop(0)).await;
    let _ = sim::heal(pm, bm);
    if f.lose(None, &[a.0]) {
        // Đọc `end` của B (không sửa); B không có segment thì thôi cắt.
        if let Some(end_b) = surgery(b, core.generation, Surgery::Drop(0)).await {
            damage(f, x, core.generation, Surgery::After(end_b)).await;
        }
        wait_opened(f, core.generation, Duration::from_millis(3000)).await;
        f.restore(&[a.0]);
    }
    f.close_domain();
    true
}

async fn prefix_hole<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let f = &c.fleet;
    // Cần một segment có tiền tố: gen 1 thì đẩy sang gen kế trước, rồi chờ client nối lại để có batch trong gen mới.
    if f.stable_core().is_some_and(|x| x.generation < 2) && f.crash_master() {
        wait_opened(f, 1, Duration::from_millis(3000)).await;
        sleep(Duration::from_millis(600)).await;
    }
    let Some(core) = quiet_core(f).filter(|x| x.generation >= 2) else {
        return false;
    };
    let mut logs = shuffled(core.logs);
    if let Some(i) = logs.iter().position(|l| l.0 == core.proxy.0) {
        logs.swap(0, i);
    }
    let [x, a, b] = logs;
    let Some(px) = role_pid(c, core.proxy) else {
        return false;
    };
    // Gen này phải đang có batch: proxy chưa gửi gì thì cắt nó khỏi hai log không để lại đuôi nào trên X.
    let until = now() + Duration::from_millis(2000);
    while surgery(x, core.generation, Surgery::Drop(0))
        .await
        .is_none_or(|v| v == 0)
    {
        if now() >= until {
            return false;
        }
        sleep(Duration::from_millis(20)).await;
    }
    // X phải là log được GIỮ (segment có tiền tố), không phải log thay.
    let has_prefix = surgery(x, core.generation, Surgery::Prefix(0))
        .await
        .is_some();
    if !has_prefix || !f.try_open_domain() {
        return false;
    }
    let pm = Domain::Machine(core.proxy.0);
    for l in [a, b] {
        let _ = sim::partition(pm, Domain::Machine(l.0), Cut::Both);
    }
    sleep(Duration::from_millis(60)).await;
    f.crash_core(px, false);
    // Như `cut_ack`: A, B khởi động lại trước khi nối lại, nên đuôi chỉ X có.
    for l in [a, b] {
        damage(f, l, core.generation, Surgery::Drop(0)).await;
        let _ = sim::heal(pm, Domain::Machine(l.0));
    }
    damage(f, x, core.generation, Surgery::Prefix(5)).await;
    true
}

async fn lost_tail<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let f = &c.fleet;
    let Some(core) = quiet_core(f) else {
        return false;
    };
    let Some(sm) = f.storage_row().map(|r| r.addr.0) else {
        return false;
    };
    let mut logs = shuffled(core.logs);
    if let Some(i) = logs.iter().position(|l| l.0 == core.proxy.0) {
        logs.swap(0, i);
    }
    let [x, a, b] = logs;
    let Some(px) = role_pid(c, core.proxy) else {
        return false;
    };
    // Storage ở máy không mang log nào: cắt được nó khỏi A, B và tắt X không kéo theo nó (phần đã nhận còn trong RAM).
    if core.logs.iter().any(|l| l.0 == sm) || !f.try_open_domain() {
        return false;
    }
    let pm = core.proxy.0;
    let cuts = [(pm, a.0), (pm, b.0), (sm, a.0), (sm, b.0)];
    let cut = |(from, to)| {
        let _ = sim::partition(Domain::Machine(from), Domain::Machine(to), Cut::Both);
    };
    // Storage trước, đủ lâu để nó bỏ log đang kéo (A/B) và xoay tới X; proxy sau, chỉ đủ cho một batch tới X rồi tới storage.
    // Cắt proxy lâu thì master khoá được X và `RV` gồm cả batch đó.
    cuts.into_iter().skip(2).for_each(cut);
    sleep(Duration::from_millis(500)).await;
    cuts.into_iter().take(2).for_each(cut);
    sleep(Duration::from_millis(30)).await;
    f.crash_core(px, false);
    if f.lose(None, &[x.0]) {
        // Như `cut_ack`: A, B khởi động lại trước khi nối lại.
        for l in [a, b] {
            damage(f, l, core.generation, Surgery::Drop(0)).await;
        }
        for (from, to) in cuts {
            let _ = sim::heal(Domain::Machine(from), Domain::Machine(to));
        }
        wait_opened(f, core.generation, Duration::from_millis(3000)).await;
        f.restore(&[x.0]);
    } else {
        for (from, to) in cuts {
            let _ = sim::heal(Domain::Machine(from), Domain::Machine(to));
        }
    }
    f.close_domain();
    true
}

async fn respread<S: Scenario>(c: &Rc<Cluster<S>>) -> bool {
    let f = &c.fleet;
    let Some(core) = quiet_core(f) else {
        return false;
    };
    let workers = f.env.workers.clone();
    let az = |a: Addr| {
        workers
            .iter()
            .position(|w| w.0 == a.0)
            .expect("log chạy trên worker")
            / 3
    };
    let lost = az(shuffled(core.logs)[0]);
    let machines: Vec<_> = workers.iter().skip(lost * 3).take(3).map(|w| w.0).collect();
    if !f.try_open_domain() {
        return false;
    }
    for m in &machines {
        f.lose(None, &[*m]);
    }
    let opened = wait_opened(f, core.generation, Duration::from_millis(3000)).await;
    // AZ chỉ có một log khi bộ log đang dồn vào hai AZ.
    let lone = f.probe().confirmed().and_then(|now_| {
        let azs = now_.logs.map(az);
        azs.into_iter()
            .find(|z| azs.iter().filter(|y| *y == z).count() == 1)
    });
    f.restore(&machines);
    let Some(lone) = lone.filter(|_| opened) else {
        f.close_domain();
        return false;
    };
    // Đủ cho candidate của AZ vừa về ack liền 3 s, master trải lại và gen mới mở.
    sleep(Duration::from_millis(5500)).await;
    let log = f
        .probe()
        .confirmed()
        .and_then(|x| x.logs.into_iter().find(|l| az(*l) == lone));
    // Miền không đóng nữa: không chồng lỗi máy/AZ lên lúc đã mất hẳn một log.
    log.is_some_and(|l| f.bury_log(l))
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
