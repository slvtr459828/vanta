//! I/O từ process không còn `Alive`: `Err(Dead)`, buffer trả lại, KHÔNG có hiệu ứng nào.
#![cfg(vanta_sim)]

mod common;

use std::cell::Cell;
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use common::{on, run_cfg, two_machines};
use vanta_rt::sim::{self, AzId, create_machine, spawn_process_on};
use vanta_rt::{Config, Duration, File, IoBuf, IoError, disk, net, sleep};

/// Poll một lần với waker rỗng. Gọi từ `Drop` lúc process `Dying`.
fn poll_once<F: Future>(f: F) -> Poll<F::Output> {
    pin!(f).poll(&mut Context::from_waker(Waker::noop()))
}

#[derive(Default)]
struct Seen {
    checked: Cell<u32>,
    bad: Cell<u32>,
}

/// Thử MỌI api I/O từ Drop (chạy lúc `Dying`); mỗi cái phải `Err(Dead)` ngay, không treo, không hiệu ứng.
struct Probe {
    file: Option<Rc<File>>,
    peer: vanta_rt::Addr,
    seen: Rc<Seen>,
}

impl Probe {
    fn expect_dead<T: std::fmt::Debug>(&self, r: Result<T, IoError>) {
        self.seen.checked.set(self.seen.checked.get() + 1);
        if r.as_ref().err() != Some(&IoError::Dead) {
            self.seen.bad.set(self.seen.bad.get() + 1);
        }
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        // đồng bộ
        self.expect_dead(disk::open("ghost", true).map(|_| ()));
        self.expect_dead(disk::sync_dir());
        self.expect_dead(disk::remove("a"));
        self.expect_dead(disk::rename("a", "b"));
        self.expect_dead(disk::list());
        self.expect_dead(net::listen(77).map(|_| ()));
        let f = self.file.as_ref().unwrap();
        self.expect_dead(f.set_len(1 << 20));
        self.expect_dead(f.len());
        // bất đồng bộ: phải xong NGAY ở lần poll đầu, trả lại buffer nguyên vẹn
        let Poll::Ready((r, b)) = poll_once(f.write_at(IoBuf::from_slice(&[9; 512]), 0)) else {
            self.seen.bad.set(self.seen.bad.get() + 1);
            return;
        };
        assert_eq!(b.len(), 512);
        self.expect_dead(r);
        let Poll::Ready((r, b)) = poll_once(f.read_at(IoBuf::zeroed(64), 0)) else {
            self.seen.bad.set(self.seen.bad.get() + 1);
            return;
        };
        assert_eq!(b.len(), 64);
        self.expect_dead(r);
        match poll_once(f.sync()) {
            Poll::Ready(r) => self.expect_dead(r),
            Poll::Pending => self.seen.bad.set(self.seen.bad.get() + 1),
        }
        match poll_once(net::connect(self.peer)) {
            Poll::Ready(r) => self.expect_dead(r.map(|_| ())),
            Poll::Pending => self.seen.bad.set(self.seen.bad.get() + 1),
        }
    }
}

#[test]
fn io_after_kill_is_dead_and_has_no_effect() {
    run_cfg(1, Config::default(), async {
        let (m1, p1, _, p2) = two_machines();
        let victim_m = create_machine(AzId(0)).unwrap();
        let victim = spawn_process_on(victim_m).unwrap();
        let _ = p2;
        // trạng thái đĩa của machine nạn nhân trước khi chết
        let file = on(victim, async {
            let f = disk::open("a", true).unwrap();
            disk::sync_dir().unwrap();
            f.write_at(IoBuf::from_slice(&[1; 512]), 0).await.0.unwrap();
            f.sync().await.unwrap();
            Rc::new(f)
        })
        .await
        .unwrap();
        let seen = Rc::new(Seen::default());
        let (f, s) = (Rc::clone(&file), Rc::clone(&seen));
        vanta_rt::spawn_in(victim, async move {
            let _probe = Probe {
                file: Some(f),
                peer: (m1, 1),
                seen: s,
            };
            sleep(Duration::from_secs(100)).await;
        })
        .unwrap();
        drop(file);
        sleep(Duration::from_millis(1)).await;
        sim::crash_process(victim).unwrap();
        assert_eq!(seen.checked.get(), 12);
        assert_eq!(
            seen.bad.get(),
            0,
            "mọi lời gọi từ Dying phải là Err(Dead) ngay"
        );
        sleep(Duration::from_millis(5)).await;
        assert_eq!(sim::io_ops_live(), 0, "không op nào được tạo");
        // zero effects: đĩa y nguyên, không file ma, không listener 77
        vanta_rt::restart(victim).unwrap();
        on(victim, async {
            assert_eq!(disk::list().unwrap(), vec!["a".to_owned()]);
            let f = disk::open("a", false).unwrap();
            assert_eq!(
                f.len().unwrap(),
                512,
                "set_len/write từ Dying không có hiệu ứng"
            );
            let (r, b) = f.read_at(IoBuf::zeroed(512), 0).await;
            assert_eq!(r, Ok(512));
            assert!(b.iter().all(|&x| x == 1));
            net::listen(77).expect("cổng 77 chưa bị chiếm");
        })
        .await
        .unwrap();
        let _ = p1;
    });
}
