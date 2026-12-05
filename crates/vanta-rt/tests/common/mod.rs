//! Workload dùng chung cho test: nhiều process, task, kênh, timer, RNG; trả về log thứ tự sự kiện.
#![cfg(vanta_sim)]
#![allow(
    dead_code,
    reason = "mỗi tệp test dùng một phần; module này được include nhiều lần"
)]

use std::cell::RefCell;
use std::rc::Rc;

use vanta_rt::sync::mpsc;
use vanta_rt::{Config, Duration, Outcome, ProcessId, Runtime, Stream};

pub type Log = Rc<RefCell<Vec<u32>>>;

pub fn run_cfg<T: 'static>(
    seed: u64,
    cfg: Config,
    f: impl std::future::Future<Output = T> + 'static,
) -> Outcome<T> {
    Runtime::new(seed, cfg)
        .run(f)
        .expect("no liveness violation")
}

/// 3 process x 4 task; mỗi task lặp 5 lần: rút RNG, ngủ hoặc nhường, ghi log, gửi một tin. Với seed % 3 == 0
/// còn có một process thứ 4 bị kill giữa chừng rồi restart. Trả log thứ tự sự kiện.
pub async fn workload(seed: u64) -> Vec<u32> {
    let log: Log = Rc::default();
    let (tx, mut rx) = mpsc::channel::<u32>(2);
    let mut pids = Vec::new();
    for _ in 0..3 {
        pids.push(vanta_rt::spawn_process().unwrap());
    }
    for (pi, pid) in pids.iter().enumerate() {
        for ti in 0..4u32 {
            let (log, tx) = (Rc::clone(&log), tx.clone());
            vanta_rt::spawn_in(*pid, async move {
                let who = (pi as u32) * 100 + ti;
                for it in 0..5u32 {
                    let r = vanta_rt::with_rng(Stream::App, |r| r.below(10));
                    if r < 5 {
                        vanta_rt::sleep(Duration::from_millis(r + 1)).await;
                    } else {
                        vanta_rt::yield_now().await;
                    }
                    log.borrow_mut().push(who * 10 + it);
                }
                let _ = tx.send(who).await;
            })
            .unwrap();
        }
    }
    drop(tx);
    if seed.is_multiple_of(3) {
        let victim = vanta_rt::spawn_process().unwrap();
        for k in 0..8u32 {
            let log = Rc::clone(&log);
            vanta_rt::spawn_in(victim, async move {
                loop {
                    vanta_rt::sleep(Duration::from_millis(u64::from(k) + 1)).await;
                    log.borrow_mut().push(900_000 + k);
                }
            })
            .unwrap();
        }
        vanta_rt::sleep(Duration::from_millis(7)).await;
        vanta_rt::kill(victim).unwrap();
        vanta_rt::restart(victim).unwrap();
    }
    let mut done = 0;
    while let Some(who) = rx.recv().await {
        log.borrow_mut().push(1_000_000 + who);
        done += 1;
    }
    assert_eq!(done, 12);
    let _: ProcessId = pids[0];
    log.borrow().clone()
}

/// Chạy `f` như một task trong `pid` NGAY (spawn lúc gọi, không chờ poll), trả future chờ kết quả.
/// `None` nếu task bị kill (hoặc process chết) trước khi xong.
pub fn on<T: 'static>(
    pid: ProcessId,
    f: impl std::future::Future<Output = T> + 'static,
) -> impl std::future::Future<Output = Option<T>> {
    let (tx, rx) = vanta_rt::sync::oneshot::channel();
    let spawned = vanta_rt::spawn_in(pid, async move {
        let _ = tx.send(f.await);
    })
    .is_ok();
    async move { if spawned { rx.await.ok() } else { None } }
}

/// Hai machine trong AZ 0, mỗi machine một process.
pub fn two_machines() -> (
    vanta_rt::MachineId,
    ProcessId,
    vanta_rt::MachineId,
    ProcessId,
) {
    use vanta_rt::sim::{AzId, create_machine, spawn_process_on};
    let m1 = create_machine(AzId(0)).unwrap();
    let p1 = spawn_process_on(m1).unwrap();
    let m2 = create_machine(AzId(0)).unwrap();
    let p2 = spawn_process_on(m2).unwrap();
    (m1, p1, m2, p2)
}
