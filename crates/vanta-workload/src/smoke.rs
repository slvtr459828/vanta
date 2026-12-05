//! Workload khói: 2 machine, mỗi machine một process chạy một task ghi đĩa (ghi + `sync` định kỳ, `buggify!()`)
//! và một task mạng (server echo / client gửi-nhận có timeout). Mục đích: chạm đủ đĩa + mạng + mọi loại fault để
//! kiểm harness (swarm, coverage, digest, repro). KHÔNG phải workload kiểm lỗi thật: các bất biến chỉ là tính toàn
//! vẹn echo, dữ liệu vừa `sync` đọc lại được, và liveness sau heal.
//!
//! `Smoke<true>` (`smoke-bug`) là fixture: khi `buggify!()` nổ ở điểm ghi nó ghi marker 9000 và `check` báo
//! `SafetyViolation`; dùng để có seed fail tất định cho test của harness. Không phải bug của catalog (phase 07).
use std::cell::RefCell;
use std::rc::Rc;

use vanta_rt::sim::{self, AzId, FaultEvent, Targets, create_machine, spawn_process_on};
use vanta_rt::sync::{Either, oneshot, select2};
use vanta_rt::{
    Duration, Instant, IoBuf, MachineId, Port, ProcessId, Stream, buggify, disk, net, sleep,
};
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, Workload};

use crate::wire::FrameConn;

const PORT: Port = 7000;
const MARK_BUG: u64 = 9000;
const MARK_ECHO_BAD: u64 = 9100;

type Log = Rc<RefCell<Vec<u64>>>;

pub struct Smoke<const BUG: bool>;

pub struct History {
    log: Vec<u64>,
    /// Kết quả kiểm sau heal: `(echo ok, đĩa đọc lại đúng)`; `None` = quá hạn heal.
    heal: Option<(bool, bool)>,
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        self.log.feed(h);
        match self.heal {
            None => h.write_u64(0),
            Some((e, d)) => h.write_u64(1 + u64::from(e) + 2 * u64::from(d)),
        }
    }
}

fn pat(len: usize, b: u8) -> Vec<u8> {
    vec![b; len]
}

async fn writer(role: u8, log: Log, end: Instant) {
    let Ok(f) = disk::open("f", true) else { return };
    let _ = disk::sync_dir();
    let _ = disk::open("tmp", true); // chưa sync_dir: mồi cho MetaLost
    let mut i = 0u64;
    while vanta_rt::now() < end {
        let off = vanta_rt::with_rng(Stream::App, |r| r.below(8)) * 512;
        let b = u8::try_from(i % 250).expect("<250") + 1;
        if f.write_at(IoBuf::from_slice(&pat(2048, b)), off)
            .await
            .0
            .is_err()
        {
            return;
        }
        // sync mỗi 4 write: giữ nhiều extent pending cho chính sách crash
        if i % 4 == 3 {
            if buggify!() {
                log.borrow_mut().push(MARK_BUG + u64::from(role));
            } else if f.sync().await.is_err() {
                log.borrow_mut().push(2000 + u64::from(role)); // sync lỗi => dừng (như process crash)
                return;
            }
        }
        sleep(Duration::from_millis(1)).await;
        i += 1;
    }
}

/// Mỗi kết nối một task: server một-kết-nối-một-lúc sẽ kẹt mãi khi client chết im lặng (đó là bug B8 của phase 07,
/// không phải việc của workload khói).
async fn server(log: Log) {
    let Ok(lis) = net::listen(PORT) else { return };
    while let Ok(c) = lis.accept().await {
        let log = Rc::clone(&log);
        let _ = vanta_rt::spawn(async move {
            let mut c = FrameConn::new(c);
            while let Ok(m) = c.recv().await {
                if !uniform(&m) {
                    log.borrow_mut().push(MARK_ECHO_BAD);
                }
                if c.send(&m).await.is_err() {
                    break;
                }
            }
        });
    }
}

async fn client(server: MachineId, log: Log, end: Instant) {
    let mut round = 0u64;
    while vanta_rt::now() < end {
        let conn = select2(
            Box::pin(net::connect((server, PORT))),
            Box::pin(sleep(Duration::from_millis(3))),
        )
        .await;
        let Either::Left(Ok(c)) = conn else {
            log.borrow_mut().push(3000 + round);
            sleep(Duration::from_millis(2)).await;
            round += 1;
            continue;
        };
        let mut c = FrameConn::new(c);
        for k in 0..6u8 {
            if c.send(&pat(64, k)).await.is_err() {
                break;
            }
            let rx = select2(
                Box::pin(c.recv()),
                Box::pin(sleep(Duration::from_millis(1))),
            )
            .await;
            let mut l = log.borrow_mut();
            match rx {
                Either::Left(Ok(m)) => {
                    l.push(if uniform(&m) { 4001 } else { MARK_ECHO_BAD });
                }
                _ => l.push(4000),
            }
        }
        sleep(Duration::from_millis(2)).await;
        round += 1;
    }
}

/// Echo nguyên vẹn: mọi byte bằng nhau (mỗi tin là 64 byte cùng giá trị; độ dài không được dựa vào).
fn uniform(m: &[u8]) -> bool {
    m.first().is_none_or(|f| m.iter().all(|b| b == f))
}

fn start(p: ProcessId, role: u8, server_m: MachineId, log: &Log, end: Instant) {
    let l = Rc::clone(log);
    vanta_rt::spawn_in(p, writer(role, l, end)).expect("process alive");
    let l = Rc::clone(log);
    if role == 0 {
        vanta_rt::spawn_in(p, server(l)).expect("process alive");
    } else {
        vanta_rt::spawn_in(p, client(server_m, l, end)).expect("process alive");
    }
}

/// Giai đoạn heal: một vòng echo từ ROOT tới server và một vòng ghi + sync + đọc lại trên đĩa của machine `a`.
async fn heal_check(a: MachineId) -> (bool, bool) {
    let echo = async {
        let mut c = loop {
            match net::connect((a, PORT)).await {
                Ok(c) => break FrameConn::new(c),
                Err(_) => sleep(Duration::from_millis(1)).await,
            }
        };
        c.send(&pat(64, 7)).await.is_ok() && c.recv().await.is_ok_and(|m| uniform(&m))
    };
    let (tx, rx) = oneshot::channel();
    let p = spawn_process_on(a).expect("machine a is up after heal");
    vanta_rt::spawn_in(p, async move {
        let ok = async {
            let f = disk::open("heal", true).ok()?;
            f.write_at(IoBuf::from_slice(&pat(512, 0xAB)), 0)
                .await
                .0
                .ok()?;
            f.sync().await.ok()?;
            let (r, b) = f.read_at(IoBuf::zeroed(512), 0).await;
            Some(r.ok()? == 512 && b.iter().all(|&x| x == 0xAB))
        }
        .await;
        let _ = tx.send(ok == Some(true));
    })
    .expect("fresh process alive");
    let disk_ok = rx.await.unwrap_or(false);
    (echo.await, disk_ok)
}

impl<const BUG: bool> Workload for Smoke<BUG> {
    type History = History;
    const NAME: &'static str = if BUG { "smoke-bug" } else { "smoke" };
    const FAULT_WINDOW: Duration = Duration::from_millis(120);
    // Hiệu chỉnh từ `vsim run --workload smoke --faults off --seeds 0..10000`: heal lớn nhất ~2.4ms; T = 10 x 3ms = 30ms.
    const HEAL_BASE: Duration = Duration::from_millis(3);

    async fn run(ctx: Ctx) -> History {
        let log: Log = Rc::default();
        let end = vanta_rt::now() + ctx.fault_window;
        let a = create_machine(AzId(0)).expect("root alive");
        let b = create_machine(AzId(0)).expect("root alive");
        let pa = spawn_process_on(a).expect("up");
        let pb = spawn_process_on(b).expect("up");
        start(pa, 0, a, &log, end);
        start(pb, 1, a, &log, end);
        let l = Rc::clone(&log);
        ctx.fault_phase(
            Targets {
                machines: vec![a, b],
                processes: vec![pa, pb],
            },
            move |ev| {
                let (m, p) = match ev {
                    FaultEvent::MachineCrash(m) => {
                        let _ = sim::restart_machine(m);
                        (m, if m == a { pa } else { pb })
                    }
                    FaultEvent::ProcessCrash(p) => (if p == pa { a } else { b }, p),
                    FaultEvent::Partition { .. } | FaultEvent::Heal { .. } => return,
                };
                let _ = vanta_rt::restart(p);
                start(p, u8::from(m == b), a, &l, end);
            },
        )
        .await;
        let heal = ctx.heal_phase(Box::pin(heal_check(a))).await;
        let log = log.borrow().clone();
        History { log, heal }
    }

    fn check(h: &History) -> Verdict {
        if BUG && h.log.iter().any(|&x| (MARK_BUG..MARK_BUG + 2).contains(&x)) {
            return Verdict::SafetyViolation("buggify marker hit (smoke-bug fixture)".into());
        }
        if h.log.contains(&MARK_ECHO_BAD) {
            return Verdict::SafetyViolation("echo payload corrupted".into());
        }
        match h.heal {
            None => Verdict::LivenessViolation("heal phase did not finish within T".into()),
            Some((false, _)) => Verdict::SafetyViolation("echo after heal failed".into()),
            Some((_, false)) => {
                Verdict::SafetyViolation("synced write not readable after heal".into())
            }
            Some((true, true)) => Verdict::Pass,
        }
    }
}
