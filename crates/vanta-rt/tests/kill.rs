//! Mô hình kill: Dying -> API bị từ chối -> drop theo TaskId tăng dần -> Dead; waker cũ; panic; cô lập giữa các seed.
#![cfg(vanta_sim)]

mod common;

use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::task::{Poll, Waker};

use common::{run_cfg, workload};
use vanta_rt::sync::{Notify, oneshot};
use vanta_rt::{Config, Dead, Duration, ProcState, ProcessId, Runtime, SchedMode, Stream};

fn fifo() -> Config {
    Config {
        sched: Some(SchedMode::Fifo),
        ..Config::default()
    }
}

#[derive(Default)]
struct Probe {
    drops: Cell<u32>,
    /// Lời gọi API từ Drop lúc Dying mà lại thành công (phải = 0).
    effects: Cell<u32>,
    /// Lời gọi API từ Drop bị từ chối đúng cách.
    refused: Cell<u32>,
    ran_after_kill: Cell<u32>,
    order: RefCell<Vec<u32>>,
}

/// Giữ trong future của task; Drop thử mọi API có hiệu ứng.
struct Guard {
    probe: Rc<Probe>,
    waker: Option<Waker>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        let p = &self.probe;
        p.drops.set(p.drops.get() + 1);
        let probe = Rc::clone(p);
        match vanta_rt::spawn(
            async move { probe.ran_after_kill.set(probe.ran_after_kill.get() + 1) },
        ) {
            Ok(_) => p.effects.set(p.effects.get() + 1),
            Err(Dead) => p.refused.set(p.refused.get() + 1),
        }
        if vanta_rt::check_alive().is_ok() {
            p.effects.set(p.effects.get() + 1);
        } else {
            p.refused.set(p.refused.get() + 1);
        }
        if let Some(w) = &self.waker {
            w.wake_by_ref(); // wake bị nuốt và đếm; không được xếp lịch
        }
    }
}

#[test]
fn kill_process_with_ten_thousand_waiting_tasks() {
    const N: u32 = 10_000;
    let probe = Rc::new(Probe::default());
    let rt = Runtime::new(1, Config::default());
    let victim = rt.spawn_process();
    let notify = Notify::new();
    let mut keep = Vec::new();
    for i in 0..N {
        let probe = Rc::clone(&probe);
        let n = notify.clone();
        // Ba kiểu chờ: sleep, Notify, oneshot.
        let (tx, rx) = oneshot::channel::<u8>();
        keep.push(tx); // sender sống ở phía harness
        rt.spawn_in(victim, async move {
            let mut g = Guard {
                probe: Rc::clone(&probe),
                waker: None,
            };
            poll_fn(|cx| {
                g.waker = Some(cx.waker().clone());
                Poll::Ready(())
            })
            .await;
            match i % 3 {
                0 => vanta_rt::sleep(Duration::from_secs(100)).await,
                1 => n.notified().await,
                _ => {
                    let _ = rx.await;
                }
            }
            probe.order.borrow_mut().push(u32::MAX); // không bao giờ chạy tới
        })
        .unwrap();
    }
    let v = victim;
    let pr = Rc::clone(&probe);
    let before = Rc::new(Cell::new(None));
    let b2 = Rc::clone(&before);
    rt.run(async move {
        vanta_rt::sleep(Duration::from_millis(1)).await; // mọi task đã vào trạng thái chờ
        b2.set(Some(vanta_rt::check_alive().is_ok()));
        vanta_rt::kill(v).unwrap();
        vanta_rt::sleep(Duration::from_secs(200)).await; // chạy qua mọi timer cũ
        assert_eq!(pr.ran_after_kill.get(), 0);
    })
    .unwrap();
    assert_eq!(before.get(), Some(true));
    let st = rt.stats();
    assert_eq!(st.live_tasks, 0, "task rò rỉ trong slab");
    assert_eq!(st.pending_timers, 0, "timer rò rỉ");
    assert_eq!(probe.drops.get(), N);
    assert_eq!(probe.effects.get(), 0, "Drop gây ra hiệu ứng sau Dying");
    assert_eq!(probe.ran_after_kill.get(), 0);
    // mỗi Guard: spawn + check_alive + wake bị từ chối
    assert_eq!(probe.refused.get(), 2 * N);
    assert_eq!(st.rejected_calls, u64::from(3 * N));
    assert_eq!(rt.process_state(victim), Some((ProcState::Dead, 0)));
    assert_eq!(probe.order.borrow().len(), 0);
    drop(keep);
}

#[test]
fn tasks_dropped_in_ascending_task_id_and_restart_bumps_incarnation() {
    struct Order(u32, Rc<RefCell<Vec<u32>>>);
    impl Drop for Order {
        fn drop(&mut self) {
            self.1.borrow_mut().push(self.0);
        }
    }
    let order = Rc::new(RefCell::new(Vec::new()));
    let rt = Runtime::new(2, fifo());
    let p = rt.spawn_process();
    let mut ids = Vec::new();
    for i in 0..50u32 {
        let o = Order(i, Rc::clone(&order));
        ids.push(
            rt.spawn_in(p, async move {
                let _o = o;
                std::future::pending::<()>().await;
            })
            .unwrap(),
        );
    }
    rt.run(vanta_rt::yield_now()).unwrap();
    rt.kill(p);
    assert_eq!(*order.borrow(), (0..50).collect::<Vec<_>>());
    assert!(ids.windows(2).all(|w| w[0] < w[1]));
    // sau Dead: spawn bị từ chối; restart bump incarnation và spawn lại được
    assert_eq!(rt.spawn_in(p, async {}), Err(Dead));
    assert_eq!(rt.restart(p), 1);
    assert_eq!(rt.process_state(p), Some((ProcState::Alive, 1)));
    let hit = Rc::new(Cell::new(false));
    let h = Rc::clone(&hit);
    rt.spawn_in(p, async move { h.set(true) }).unwrap();
    rt.run(vanta_rt::yield_now()).unwrap();
    assert!(hit.get());
}

#[test]
fn process_can_kill_itself_mid_poll() {
    let rt = Runtime::new(3, fifo());
    let p = rt.spawn_process();
    let tail = Rc::new(Cell::new(0u32));
    let t = Rc::clone(&tail);
    let rejected_after = Rc::new(Cell::new(None));
    let r = Rc::clone(&rejected_after);
    // task A chờ mãi; task B tự kill process của mình rồi gọi tiếp API trong cùng lần poll
    rt.spawn_in(p, std::future::pending::<()>()).unwrap();
    rt.spawn_in(p, async move {
        vanta_rt::kill(p).unwrap();
        r.set(Some(vanta_rt::spawn(async {}).is_err()));
        t.set(1);
    })
    .unwrap();
    rt.run(vanta_rt::yield_now()).unwrap();
    assert_eq!(rejected_after.get(), Some(true));
    assert_eq!(tail.get(), 1);
    let st = rt.stats();
    assert_eq!(st.live_tasks, 0);
    assert_eq!(rt.process_state(p), Some((ProcState::Dead, 0)));
}

#[test]
fn stale_waker_after_slot_reuse_does_not_wake_new_task() {
    let rt = Runtime::new(4, fifo());
    let polls_b = Rc::new(Cell::new(0u32));
    let pb = Rc::clone(&polls_b);
    rt.run(async move {
        let slot: Rc<RefCell<Option<Waker>>> = Rc::default();
        let s = Rc::clone(&slot);
        let a = vanta_rt::spawn(async move {
            poll_fn(|cx| {
                *s.borrow_mut() = Some(cx.waker().clone());
                Poll::Ready(())
            })
            .await;
        })
        .unwrap();
        while slot.borrow().is_none() {
            vanta_rt::yield_now().await;
        }
        vanta_rt::yield_now().await; // A kết thúc, slot được giải phóng
        let b = vanta_rt::spawn(poll_fn(move |_| {
            pb.set(pb.get() + 1);
            Poll::<()>::Pending
        }))
        .unwrap();
        assert_eq!(a.index(), b.index(), "slot phải được tái dùng");
        assert_ne!(a.generation(), b.generation());
        vanta_rt::yield_now().await;
        assert_eq!(polls_b.get(), 1);
        let stale = slot.borrow_mut().take().unwrap();
        stale.wake_by_ref();
        stale.wake();
        for _ in 0..5 {
            vanta_rt::yield_now().await;
        }
        assert_eq!(polls_b.get(), 1, "waker cũ đã đánh thức task mới");
    })
    .unwrap();
}

#[test]
fn stale_waker_from_killed_task_does_not_wake_reused_slot() {
    let rt = Runtime::new(5, fifo());
    let p = rt.spawn_process();
    let slot: Rc<RefCell<Option<Waker>>> = Rc::default();
    let s = Rc::clone(&slot);
    let a = rt
        .spawn_in(p, async move {
            poll_fn(|cx| {
                *s.borrow_mut() = Some(cx.waker().clone());
                Poll::<()>::Pending
            })
            .await;
        })
        .unwrap();
    rt.run(vanta_rt::yield_now()).unwrap();
    rt.kill(p);
    let polls = Rc::new(Cell::new(0u32));
    let pc = Rc::clone(&polls);
    let b = rt
        .spawn_in(
            ProcessId::ROOT,
            poll_fn(move |_| {
                pc.set(pc.get() + 1);
                Poll::<()>::Pending
            }),
        )
        .unwrap();
    assert_eq!(a.index(), b.index());
    let stale = slot.borrow_mut().take().unwrap();
    let pc = Rc::clone(&polls);
    rt.run(async move {
        vanta_rt::yield_now().await;
        stale.wake();
        for _ in 0..5 {
            vanta_rt::yield_now().await;
        }
        assert_eq!(pc.get(), 1);
    })
    .unwrap();
}

#[test]
fn panic_in_run_resets_current_and_runtime_is_reusable() {
    assert!(!vanta_rt::in_executor());
    let r = catch_unwind(AssertUnwindSafe(|| {
        let _ = Runtime::new(6, Config::default()).run(async {
            assert!(vanta_rt::in_executor());
            vanta_rt::spawn(async { std::future::pending::<()>().await }).unwrap();
            vanta_rt::yield_now().await;
            panic!("boom");
        });
    }));
    assert!(r.is_err());
    assert!(
        !vanta_rt::in_executor(),
        "CURRENT không được reset sau panic"
    );
    let a = run_cfg(7, Config::default(), workload(7));
    assert!(!vanta_rt::in_executor());
    let b = run_cfg(7, Config::default(), workload(7));
    assert_eq!(a.digest, b.digest);
}

#[test]
#[should_panic(expected = "waker woken outside")]
fn waker_woken_outside_its_run_is_a_hard_error() {
    let slot: Rc<RefCell<Option<Waker>>> = Rc::default();
    let s = Rc::clone(&slot);
    let rt = Runtime::new(8, Config::default());
    rt.run(async move {
        poll_fn(|cx| {
            *s.borrow_mut() = Some(cx.waker().clone());
            Poll::Ready(())
        })
        .await;
    })
    .unwrap();
    let w = slot.borrow_mut().take().unwrap();
    w.wake(); // ngoài run(): phải assert, kể cả release
}

#[test]
fn sequential_seeds_on_one_thread_match_fresh_runs() {
    // Digest chuẩn lấy từ lần chạy đầu của chính test này trên thread test mới; chạy lần lượt nhiều seed trên
    // cùng thread (đan xen) phải cho đúng các giá trị đó: không có gì static rò giữa các seed.
    let fresh: Vec<(u64, u64)> = [11u64, 12, 13]
        .iter()
        .map(|&s| (s, run_cfg(s, Config::default(), workload(s)).digest))
        .collect();
    for &(s, d) in fresh.iter().rev().chain(fresh.iter()) {
        let rt = Runtime::new(s, Config::default());
        assert_eq!(rt.run(workload(s)).unwrap().digest, d);
        let _ = rt.with_rng(Stream::App, |r| r.next_u64()); // rút sau run không ảnh hưởng seed khác
    }
}
