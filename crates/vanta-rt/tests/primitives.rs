//! Primitive M1: thứ tự wake theo seed + kill khi đang chờ, cho từng primitive.
#![cfg(vanta_sim)]

mod common;

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use common::{Log, run_cfg};
use vanta_rt::sync::{Either, Notify, join, mpsc, oneshot, select2};
use vanta_rt::{Config, Dead, Duration, ProcState, Runtime, SchedMode};

fn fifo() -> Config {
    Config {
        sched: Some(SchedMode::Fifo),
        ..Config::default()
    }
}

/// Chạy kịch bản hai lần cho 200 seed (mọi chế độ lập lịch): log phải giống hệt.
fn same_per_seed<F, Fut>(scenario: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Vec<u32>> + 'static,
{
    for seed in 0..200 {
        let a = run_cfg(seed, Config::default(), scenario());
        let b = run_cfg(seed, Config::default(), scenario());
        assert_eq!((a.digest, a.value), (b.digest, b.value), "seed {seed}");
    }
}

// ------------------------------------------------------------ oneshot

async fn oneshot_order() -> Vec<u32> {
    let log: Log = Rc::default();
    let mut txs: Vec<Option<oneshot::Sender<u32>>> = Vec::new();
    for i in 0..4u32 {
        let (tx, rx) = oneshot::channel::<u32>();
        txs.push(Some(tx));
        let log = Rc::clone(&log);
        vanta_rt::spawn(async move {
            let v = rx.await.unwrap();
            log.borrow_mut().push(i * 10 + v);
        })
        .unwrap();
    }
    vanta_rt::yield_now().await; // mọi receiver đã đăng ký
    for i in [3usize, 1, 0, 2] {
        txs[i].take().unwrap().send(7).unwrap();
    }
    for _ in 0..3 {
        vanta_rt::yield_now().await;
    }
    log.borrow().clone()
}

#[test]
fn oneshot_wake_order_is_send_order_in_fifo() {
    let r = run_cfg(1, fifo(), oneshot_order());
    assert_eq!(r.value, vec![37, 17, 7, 27]);
    same_per_seed(oneshot_order);
}

#[test]
fn oneshot_kill_while_waiting() {
    let rt = Runtime::new(2, fifo());
    let p = rt.spawn_process();
    let (tx, rx) = oneshot::channel::<u32>();
    let (tx2, rx2) = oneshot::channel::<u32>();
    rt.spawn_in(p, async move {
        let _ = rx.await; // receiver chờ trong process bị kill
    })
    .unwrap();
    let held = Rc::new(Cell::new(false));
    let h = Rc::clone(&held);
    rt.spawn_in(p, async move {
        let _tx2 = tx2; // sender nằm trong process bị kill, không bao giờ gửi
        std::future::pending::<()>().await;
    })
    .unwrap();
    let outcome = Rc::new(Cell::new((None, None)));
    let o = Rc::clone(&outcome);
    rt.run(async move {
        vanta_rt::yield_now().await;
        vanta_rt::kill(p).unwrap();
        // receiver chết => send trả lại giá trị
        o.set((Some(tx.send(5)), None));
        // sender chết => lần poll tới thấy Closed (không được đánh thức lúc chết, nhưng không treo vĩnh viễn)
        let r = rx2.await;
        o.set((o.get().0, Some(r.is_err())));
        h.set(true);
    })
    .unwrap();
    assert_eq!(outcome.get(), (Some(Err(5)), Some(true)));
    assert_eq!(rt.process_state(p), Some((ProcState::Dead, 0)));
    assert_eq!(rt.stats().live_tasks, 0);
}

// ------------------------------------------------------------ mpsc

async fn mpsc_order() -> Vec<u32> {
    let (tx, mut rx) = mpsc::channel::<u32>(1);
    for s in 0..3u32 {
        let tx = tx.clone();
        vanta_rt::spawn(async move {
            for k in 0..3u32 {
                tx.send(s * 10 + k).await.unwrap();
            }
        })
        .unwrap();
    }
    drop(tx);
    let mut got = Vec::new();
    while let Some(v) = rx.recv().await {
        got.push(v);
    }
    got
}

#[test]
fn mpsc_order_and_backpressure() {
    // Bất biến cho mọi seed: đủ 9 tin, thứ tự từng sender được giữ.
    for seed in 0..200 {
        let got = run_cfg(seed, Config::default(), mpsc_order()).value;
        assert_eq!(got.len(), 9);
        for s in 0..3u32 {
            let mine: Vec<u32> = got.iter().copied().filter(|v| v / 10 == s).collect();
            assert_eq!(mine, vec![s * 10, s * 10 + 1, s * 10 + 2], "seed {seed}");
        }
    }
    // Fifo: thứ tự cụ thể, cố định.
    let fifo_got = run_cfg(1, fifo(), mpsc_order()).value;
    assert_eq!(fifo_got, run_cfg(99, fifo(), mpsc_order()).value);
    assert_eq!(fifo_got, vec![0, 1, 10, 20, 2, 11, 21, 12, 22]);
    same_per_seed(mpsc_order);
}

#[test]
fn mpsc_kill_receiver_and_blocked_sender() {
    let rt = Runtime::new(3, fifo());
    let p = rt.spawn_process();
    // kênh A: receiver trong p (chờ), sender ở ROOT. Kênh B: sender trong p bị chặn vì đầy, receiver ở ROOT.
    let (tx_a, mut rx_a) = mpsc::channel::<u32>(1);
    let (tx_b, mut rx_b) = mpsc::channel::<u32>(1);
    rt.spawn_in(p, async move {
        let _ = rx_a.recv().await;
    })
    .unwrap();
    rt.spawn_in(p, async move {
        for k in 0..10 {
            if tx_b.send(k).await.is_err() {
                break;
            }
        }
    })
    .unwrap();
    let res = Rc::new(RefCell::new(Vec::new()));
    let r = Rc::clone(&res);
    rt.run(async move {
        vanta_rt::yield_now().await;
        vanta_rt::kill(p).unwrap();
        let send_a = tx_a.send(1).await.is_err();
        r.borrow_mut().push(format!("send_a={send_a}"));
        // item 0 đã nằm trong hàng đợi từ trước khi chết; sender bị chặn (item 1) bị drop mất
        let b0 = rx_b.recv().await;
        let b1 = rx_b.recv().await;
        r.borrow_mut().push(format!("b0={b0:?}"));
        r.borrow_mut().push(format!("b1={b1:?}"));
    })
    .unwrap();
    assert_eq!(*res.borrow(), ["send_a=true", "b0=Some(0)", "b1=None"]);
    assert_eq!(rt.stats().live_tasks, 0);
}

// ------------------------------------------------------------ Notify

async fn notify_order() -> Vec<u32> {
    let n = Notify::new();
    let log: Log = Rc::default();
    for i in 0..5u32 {
        let (n, log) = (n.clone(), Rc::clone(&log));
        vanta_rt::spawn(async move {
            n.notified().await;
            log.borrow_mut().push(i);
        })
        .unwrap();
    }
    vanta_rt::sleep(Duration::from_millis(1)).await; // ready rỗng => mọi task đã đăng ký
    n.notify_one();
    n.notify_one();
    vanta_rt::sleep(Duration::from_millis(1)).await; // ready rỗng => mọi task đã đăng ký
    n.notify_waiters();
    vanta_rt::sleep(Duration::from_millis(1)).await; // ready rỗng => mọi task đã đăng ký
    vanta_rt::sleep(Duration::from_millis(1)).await; // ready rỗng => mọi task đã đăng ký
    n.notify_one(); // permit không ai nhận
    n.notified().await; // nhận permit ngay
    log.borrow().clone()
}

#[test]
fn notify_wake_order() {
    // Waiter đăng ký theo thứ tự spawn (Fifo): notify_one đánh thức 0 rồi 1, notify_waiters đánh thức 2,3,4.
    let v = run_cfg(1, fifo(), notify_order()).value;
    assert_eq!(v, vec![0, 1, 2, 3, 4]);
    same_per_seed(notify_order);
}

#[test]
fn notify_kill_waiter_does_not_swallow_notification() {
    let rt = Runtime::new(4, fifo());
    let p = rt.spawn_process();
    let n = Notify::new();
    let n1 = n.clone();
    rt.spawn_in(p, async move { n1.notified().await }).unwrap(); // đăng ký trước
    let got = Rc::new(Cell::new(false));
    let (g, n2) = (Rc::clone(&got), n.clone());
    rt.spawn_in(vanta_rt::ProcessId::ROOT, async move {
        n2.notified().await;
        g.set(true);
    })
    .unwrap();
    rt.run(async move {
        vanta_rt::yield_now().await;
        vanta_rt::yield_now().await;
        vanta_rt::kill(p).unwrap();
        n.notify_one(); // phải tới waiter còn sống, không bị waiter đã chết nuốt
        vanta_rt::yield_now().await;
        vanta_rt::yield_now().await;
    })
    .unwrap();
    assert!(got.get());
    assert_eq!(rt.stats().live_tasks, 0);
}

// ------------------------------------------------------------ select2 / join

async fn select_join() -> Vec<u32> {
    let t = |ms| Box::pin(vanta_rt::sleep(Duration::from_millis(ms)));
    let mut out = Vec::new();
    // thắng bởi thời gian
    out.push(match select2(t(5), t(3)).await {
        Either::Left(()) => 0,
        Either::Right(()) => 1,
    });
    // hoà thời điểm: Left thắng (poll a trước)
    out.push(match select2(t(4), t(4)).await {
        Either::Left(()) => 0,
        Either::Right(()) => 1,
    });
    let before = vanta_rt::now();
    let ((), ()) = join(t(2), t(9)).await;
    out.push(u32::try_from((vanta_rt::now() - before).as_nanos() / 1_000_000).unwrap());
    out
}

#[test]
fn select2_and_join() {
    assert_eq!(run_cfg(1, fifo(), select_join()).value, vec![1, 0, 9]);
    same_per_seed(select_join);
}

#[test]
fn select2_and_join_kill_while_waiting() {
    let rt = Runtime::new(5, fifo());
    let p = rt.spawn_process();
    struct D(Rc<Cell<u32>>);
    impl Drop for D {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }
    let drops = Rc::new(Cell::new(0));
    let (_tx1, rx1) = oneshot::channel::<()>();
    let (d1, d2) = (D(Rc::clone(&drops)), D(Rc::clone(&drops)));
    rt.spawn_in(p, async move {
        let _d = d1;
        let _ = select2(rx1, Box::pin(vanta_rt::sleep(Duration::from_secs(50)))).await;
    })
    .unwrap();
    rt.spawn_in(p, async move {
        let _d = d2;
        let n = Notify::new();
        let _ = join(
            Box::pin(n.notified()),
            Box::pin(vanta_rt::sleep(Duration::from_secs(50))),
        )
        .await;
    })
    .unwrap();
    rt.run(async move {
        vanta_rt::yield_now().await;
        assert!(vanta_rt::spawn_in(p, async {}).is_ok());
        vanta_rt::kill(p).unwrap();
        assert_eq!(vanta_rt::spawn_in(p, async {}), Err(Dead));
        vanta_rt::sleep(Duration::from_secs(100)).await;
    })
    .unwrap();
    assert_eq!(drops.get(), 2);
    let st = rt.stats();
    assert_eq!((st.live_tasks, st.pending_timers), (0, 0));
}
