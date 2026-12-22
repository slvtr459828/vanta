//! Pause process (`docs/fault-model.md`, mục Pause): đồng hồ chạy, task không được poll, wake chỉ đặt cờ, timer dồn
//! lại nổ hết theo khoá `(hạn, nguồn, seq)` khi resume, I/O đang bay vẫn hoàn tất, kill hợp lệ.
#![cfg(vanta_sim)]

mod common;

use std::cell::RefCell;
use std::rc::Rc;

use common::{on, run_cfg};
use vanta_rt::sim::{self, AzId, FaultKind, create_machine, spawn_process_on};
use vanta_rt::sync::oneshot;
use vanta_rt::{
    Config, Duration, IoBuf, MachineId, ProcState, ProcessId, Runtime, SchedMode, disk, sleep,
    spawn_in,
};

type Log = Rc<RefCell<Vec<&'static str>>>;

fn fifo() -> Config {
    Config {
        sched: Some(SchedMode::Fifo),
        ..Config::default()
    }
}

fn machine() -> (MachineId, ProcessId) {
    let m = create_machine(AzId(0)).unwrap();
    (m, spawn_process_on(m).unwrap())
}

fn sleeper(p: ProcessId, log: &Log, name: &'static str, ms: u64) {
    let log = Rc::clone(log);
    spawn_in(p, async move {
        sleep(Duration::from_millis(ms)).await;
        log.borrow_mut().push(name);
    })
    .unwrap();
}

#[test]
fn timers_due_during_pause_fire_in_key_order_on_resume() {
    let log: Log = Rc::default();
    let l = Rc::clone(&log);
    run_cfg(1, fifo(), async move {
        let (_, p) = machine();
        // Tạo hạn 10, 5, 10 (seq tăng theo thứ tự poll): khoá `(hạn, nguồn, seq)` cho B, A, C.
        sleeper(p, &l, "A", 10);
        sleeper(p, &l, "B", 5);
        sleeper(p, &l, "C", 10);
        // D chờ kênh: bị đánh thức ngay trong lúc pause, phải chạy SAU các task do timer đánh thức.
        let (tx, rx) = oneshot::channel::<()>();
        let ld = Rc::clone(&l);
        spawn_in(p, async move {
            let _ = rx.await;
            ld.borrow_mut().push("D");
        })
        .unwrap();
        sleep(Duration::from_millis(1)).await; // mọi task đã chạy tới chỗ chờ
        sim::pause_process(p).unwrap();
        sim::pause_process(p).unwrap(); // pause lần hai: không làm gì, không đếm
        assert_eq!(sim::fault_counts().get(FaultKind::Pause), 1);
        let t0 = vanta_rt::now();
        tx.send(()).unwrap();
        sleep(Duration::from_millis(50)).await;
        assert!(
            vanta_rt::now().duration_since(t0) >= Duration::from_millis(50),
            "đồng hồ vẫn chạy trong lúc pause"
        );
        assert!(l.borrow().is_empty(), "không task nào được poll khi pause");
        sim::resume_process(p).unwrap();
        sleep(Duration::from_millis(1)).await;
        sim::resume_process(p).unwrap(); // không còn pause: không làm gì
    });
    assert_eq!(*log.borrow(), ["B", "A", "C", "D"]);
}

#[test]
fn timer_not_yet_due_at_resume_still_fires_on_time() {
    let log: Log = Rc::default();
    let l = Rc::clone(&log);
    run_cfg(2, fifo(), async move {
        let (_, p) = machine();
        sleeper(p, &l, "late", 30);
        sleep(Duration::from_millis(1)).await;
        sim::pause_process(p).unwrap();
        sleep(Duration::from_millis(5)).await;
        sim::resume_process(p).unwrap();
        sleep(Duration::from_millis(5)).await;
        assert!(l.borrow().is_empty(), "chưa tới hạn thì chưa nổ");
        sleep(Duration::from_millis(30)).await;
    });
    assert_eq!(*log.borrow(), ["late"]);
}

#[test]
fn kill_while_paused_drops_tasks_and_restart_runs_again() {
    let rt = Runtime::new(3, fifo());
    let log: Log = Rc::default();
    let l = Rc::clone(&log);
    rt.run(async move {
        let (_, p) = machine();
        sleeper(p, &l, "old", 5);
        sleep(Duration::from_millis(1)).await;
        sim::pause_process(p).unwrap();
        sleep(Duration::from_millis(20)).await; // timer của "old" đến hạn và bị giữ
        sim::crash_process(p).unwrap();
        assert_eq!(sim::fault_counts().get(FaultKind::ProcessCrash), 1);
        sim::resume_process(p).unwrap(); // không còn pause: không làm gì
        assert_eq!(vanta_rt::restart(p).unwrap(), 1);
        sleeper(p, &l, "new", 1); // incarnation mới không bị pause
        sleep(Duration::from_millis(5)).await;
    })
    .unwrap();
    assert_eq!(*log.borrow(), ["new"], "task cũ bị drop, không chạy lại");
    assert_eq!(rt.stats().pending_timers, 0, "timer dồn lại không rò");
    let (state, inc) = rt.process_state(ProcessId::ROOT).unwrap();
    assert_eq!((state, inc), (ProcState::Alive, 0));
}

#[test]
fn in_flight_io_completes_during_pause_and_task_resumes_after() {
    let log: Log = Rc::default();
    let l = Rc::clone(&log);
    run_cfg(4, fifo(), async move {
        let (m, p) = machine();
        let ld = Rc::clone(&l);
        spawn_in(p, async move {
            let f = disk::open("a", true).unwrap();
            let (r, _) = f.write_at(IoBuf::from_slice(&[9u8; 512]), 0).await;
            r.unwrap();
            ld.borrow_mut().push("write done");
        })
        .unwrap();
        sleep(Duration::from_micros(1)).await; // write đang bay
        assert!(sim::disk_pending_writers(m, "a").is_empty());
        sim::pause_process(p).unwrap();
        sleep(Duration::from_millis(5)).await;
        assert_eq!(
            sim::disk_pending_writers(m, "a").len(),
            1,
            "đĩa không biết process bị pause: write đã đáp xuống"
        );
        assert!(l.borrow().is_empty(), "task chưa được poll để nhận kết quả");
        sim::resume_process(p).unwrap();
        sleep(Duration::from_millis(1)).await;
    });
    assert_eq!(*log.borrow(), ["write done"]);
}

#[test]
fn paused_process_keeps_its_socket_open() {
    use vanta_rt::net;
    run_cfg(5, fifo(), async {
        let (ms, ps) = machine();
        let (_, pc) = machine();
        let server = on(ps, async {
            let l = net::listen(80).unwrap();
            let c = l.accept().await.unwrap();
            let b = c.recv().await.expect("tin tới sau khi resume, không RST");
            assert_eq!(&b[..4], b"ping");
        });
        let client = on(pc, async move {
            let c = net::connect((ms, 80)).await.unwrap();
            sleep(Duration::from_millis(10)).await;
            let (r, _) = c.send(IoBuf::from_slice(b"ping")).await;
            r.unwrap();
            sleep(Duration::from_millis(1)).await;
        });
        sleep(Duration::from_millis(3)).await;
        sim::pause_process(ps).unwrap();
        sleep(Duration::from_millis(30)).await;
        sim::resume_process(ps).unwrap();
        client.await.unwrap();
        server.await.unwrap();
    });
}

/// `Driver` với `pause_every`: pause thật xảy ra, tự resume, không đụng process của máy 0, và sau `stop_scheduling` không
/// còn process nào bị pause.
#[test]
fn driver_pauses_targets_resumes_them_and_never_touches_machine_zero() {
    use vanta_rt::sim::{Driver, FaultConfig, Targets};
    use vanta_rt::sync::{Either, select2};
    let f = FaultConfig {
        enabled: true,
        pause_every: Duration::from_millis(10),
        pause_len_max: Duration::from_millis(8),
        ..FaultConfig::none()
    };
    let run = |seed| {
        run_cfg(seed, Config::default(), async move {
            sim::set_faults(f).unwrap();
            let (_, p1) = machine();
            let (_, p2) = machine();
            let zero = vanta_rt::spawn_process().unwrap(); // máy 0: không bao giờ là đích
            let ticks: Rc<RefCell<Vec<(ProcessId, u64)>>> = Rc::default();
            for p in [p1, p2, zero] {
                let t = Rc::clone(&ticks);
                spawn_in(p, async move {
                    loop {
                        sleep(Duration::from_millis(1)).await;
                        t.borrow_mut().push((p, vanta_rt::now().as_nanos()));
                    }
                })
                .unwrap();
            }
            let mut d = Driver::new(
                f,
                Targets {
                    machines: Vec::new(),
                    processes: vec![p1, p2, zero],
                },
            );
            // `next()` không trả gì cho pause (Driver tự resume): chạy tới hết giai đoạn lỗi.
            let r = select2(
                Box::pin(d.next()),
                Box::pin(sleep(Duration::from_millis(400))),
            )
            .await;
            assert!(matches!(r, Either::Right(())));
            d.stop_scheduling();
            let mark = ticks.borrow().len();
            sleep(Duration::from_millis(5)).await;
            let t = ticks.borrow();
            let gaps = |p: ProcessId| {
                let v: Vec<u64> = t.iter().filter(|x| x.0 == p).map(|x| x.1).collect();
                v.windows(2).map(|w| w[1] - w[0]).max().unwrap_or(0)
            };
            for p in [p1, p2] {
                assert!(
                    t[mark..].iter().any(|x| x.0 == p),
                    "sau stop_scheduling process vẫn chạy: không còn pause"
                );
            }
            (
                sim::fault_counts().get(FaultKind::Pause),
                gaps(p1).max(gaps(p2)),
                gaps(zero),
            )
        })
        .value
    };
    let (pauses, gap, gap_zero) = run(7);
    assert!(pauses > 5, "pause = {pauses}");
    assert!(gap > 2_000_000, "process bị pause phải im lặng quá 1ms");
    assert_eq!(gap_zero, 1_000_000, "máy 0 không bao giờ bị pause");
    assert_eq!(run(7), (pauses, gap, gap_zero), "tất định");
}
