//! Hợp đồng đĩa của sim không lỗi (docs/disk-contract.md).
#![cfg(vanta_sim)]

mod common;

use std::rc::Rc;

use common::{on, run_cfg};
use vanta_rt::sim::{self, AzId, create_machine, spawn_process_on};
use vanta_rt::sync::{Either, select2};
use vanta_rt::{Config, Duration, IoBuf, IoError, MachineId, ProcessId, Runtime, disk, sleep};

fn pat(len: usize, b: u8) -> IoBuf {
    IoBuf::from_slice(&vec![b; len])
}

fn machine() -> (MachineId, ProcessId) {
    let m = create_machine(AzId(0)).unwrap();
    (m, spawn_process_on(m).unwrap())
}

/// Sau mất điện: bật lại machine và process, trả incarnation mới.
fn power_cycle(m: MachineId, p: ProcessId) -> u32 {
    sim::crash_machine(m).unwrap();
    sim::restart_machine(m).unwrap();
    vanta_rt::restart(p).unwrap()
}

#[test]
fn read_your_writes_after_completion() {
    let out = run_cfg(1, Config::default(), async {
        let (_, p) = machine();
        on(p, async {
            let f = disk::open("a", true).unwrap();
            let (r, b) = f.write_at(pat(4096, 7), 100).await;
            assert_eq!((r, b.len()), (Ok(4096), 4096));
            assert_eq!(f.len().unwrap(), 4196);
            let (r, b) = f.read_at(IoBuf::zeroed(4096), 100).await;
            assert_eq!(r, Ok(4096));
            assert!(b.iter().all(|&x| x == 7));
            // vùng trước offset ghi đọc ra 0; đọc quá cuối file thì ngắn
            let (r, b) = f.read_at(IoBuf::zeroed(200), 0).await;
            assert_eq!(r, Ok(200));
            assert!(b[..100].iter().all(|&x| x == 0) && b[100..].iter().all(|&x| x == 7));
            let (r, _) = f.read_at(IoBuf::zeroed(512), 4100).await;
            assert_eq!(r, Ok(96));
        })
        .await
        .expect("task finished");
    });
    assert!(out.polls > 0);
}

#[test]
fn durable_only_after_sync() {
    run_cfg(2, Config::default(), async {
        let (m, p) = machine();
        on(p, async {
            let f = disk::open("a", true).unwrap();
            disk::sync_dir().unwrap();
            f.write_at(pat(1024, 1), 0).await.0.unwrap();
            f.sync().await.unwrap(); // [0,1024) bền vững, size 1024
            f.write_at(pat(512, 2), 1024).await.0.unwrap(); // nối dài, KHÔNG sync
            f.write_at(pat(512, 9), 0).await.0.unwrap(); // ghi đè, KHÔNG sync
        })
        .await
        .unwrap();
        let inc = power_cycle(m, p);
        assert_eq!(inc, 1);
        on(p, async {
            let f = disk::open("a", false).expect("tạo đã sync_dir");
            assert_eq!(f.len().unwrap(), 1024, "size mới chưa sync");
            let (r, b) = f.read_at(IoBuf::zeroed(2048), 0).await;
            assert_eq!(r, Ok(1024));
            assert!(b[..1024].iter().all(|&x| x == 1), "ghi đè chưa sync đã mất");
        })
        .await
        .unwrap();
    });
}

#[test]
fn sync_covers_only_writes_completed_before_it_started() {
    run_cfg(3, Config::default(), async {
        let (m, p) = machine();
        let f = on(p, async {
            let f = disk::open("a", true).unwrap();
            disk::sync_dir().unwrap();
            f.write_at(pat(512, 1), 0).await.0.unwrap();
            Rc::new(f)
        })
        .await
        .unwrap();
        let (f1, f2) = (Rc::clone(&f), Rc::clone(&f));
        // A: sync bắt đầu ngay; B: write hoàn tất (>= 100us) trong lúc sync còn bay (>= 500us).
        let sync_done = on(p, async move { f1.sync().await });
        let write_done = on(p, async move {
            sleep(Duration::from_micros(1)).await;
            f2.write_at(pat(512, 2), 512).await.0
        });
        let (a, b) = vanta_rt::sync::join(Box::pin(sync_done), Box::pin(write_done)).await;
        assert_eq!((a.unwrap(), b.unwrap()), (Ok(()), Ok(512)));
        drop(f);
        power_cycle(m, p);
        on(p, async {
            let f = disk::open("a", false).unwrap();
            assert_eq!(
                f.len().unwrap(),
                512,
                "write hoàn tất sau khi sync bắt đầu không được chốt"
            );
        })
        .await
        .unwrap();
    });
}

#[test]
fn crash_machine_drops_unsynced_metadata() {
    run_cfg(4, Config::default(), async {
        let (m, p) = machine();
        on(p, async {
            disk::open("durable", true).unwrap();
            disk::open("renamed", true).unwrap();
            disk::open("removed", true).unwrap();
            disk::sync_dir().unwrap();
            disk::open("created", true).unwrap(); // chưa sync_dir
            disk::rename("renamed", "new-name").unwrap();
            disk::remove("removed").unwrap();
            assert_eq!(
                disk::list().unwrap(),
                ["created", "durable", "new-name"].map(String::from)
            );
        })
        .await
        .unwrap();
        power_cycle(m, p);
        on(p, async {
            assert_eq!(
                disk::list().unwrap(),
                ["durable", "removed", "renamed"].map(String::from)
            );
            assert_eq!(disk::open("created", false).err(), Some(IoError::NotFound));
        })
        .await
        .unwrap();
    });
}

#[test]
fn crash_machine_loses_in_flight_writes() {
    run_cfg(5, Config::default(), async {
        let (m, p) = machine();
        let f = on(p, async {
            let f = disk::open("a", true).unwrap();
            disk::sync_dir().unwrap();
            f
        })
        .await
        .unwrap();
        let f = Rc::new(f);
        let f1 = Rc::clone(&f);
        vanta_rt::spawn_in(p, async move {
            let _ = f1.write_at(pat(512, 5), 0).await; // đang bay khi mất điện
        })
        .unwrap();
        sleep(Duration::from_micros(10)).await; // < trễ ghi tối thiểu (100us)
        assert_eq!(sim::io_ops_live(), 1);
        drop(f);
        power_cycle(m, p);
        sleep(Duration::from_millis(5)).await; // quá hạn hoàn tất của op cũ
        assert_eq!(sim::io_ops_live(), 0);
        assert!(sim::disk_pending_writers(m, "a").is_empty());
        on(p, async {
            let f = disk::open("a", false).unwrap();
            assert_eq!(
                f.len().unwrap(),
                0,
                "write đang bay lúc mất điện không được đáp xuống"
            );
        })
        .await
        .unwrap();
    });
}

#[test]
fn crash_process_keeps_disk_and_in_flight_write_lands_with_old_incarnation() {
    let rt = Runtime::new(6, Config::default());
    rt.run(async {
        let (m, p) = machine();
        let f = on(p, async {
            let f = disk::open("a", true).unwrap();
            disk::sync_dir().unwrap();
            f.write_at(pat(512, 1), 0).await.0.unwrap(); // đã hoàn tất, pending
            f
        })
        .await
        .unwrap();
        let f = Rc::new(f);
        let f1 = Rc::clone(&f);
        vanta_rt::spawn_in(p, async move {
            let _ = f1.write_at(pat(512, 2), 512).await; // đang bay
        })
        .unwrap();
        sleep(Duration::from_micros(10)).await;
        drop(f);
        sim::crash_process(p).unwrap();
        assert_eq!(vanta_rt::restart(p).unwrap(), 1);
        sleep(Duration::from_millis(5)).await;
        // đĩa còn nguyên; write đang bay đã đáp xuống, mang incarnation 0
        assert_eq!(sim::disk_pending_writers(m, "a"), vec![(p, 0), (p, 0)]);
        on(p, async {
            let f = disk::open("a", false).unwrap();
            let (r, b) = f.read_at(IoBuf::zeroed(1024), 0).await;
            assert_eq!(r, Ok(1024));
            assert!(b[..512].iter().all(|&x| x == 1) && b[512..].iter().all(|&x| x == 2));
            f.write_at(pat(512, 3), 0).await.0.unwrap();
        })
        .await
        .unwrap();
        let w = sim::disk_pending_writers(m, "a");
        assert_eq!(w.last(), Some(&(p, 1)));
    })
    .unwrap();
    assert_eq!(rt.stats().rejected_calls, 0);
}

#[test]
fn dropped_write_future_completes_and_buffer_is_released() {
    run_cfg(7, Config::default(), async {
        let (_, p) = machine();
        on(p, async {
            let f = disk::open("a", true).unwrap();
            // Future bị drop khi write đang bay: select2 thắng bằng sleep.
            let w = Box::pin(f.write_at(pat(4096, 4), 0));
            let t = Box::pin(sleep(Duration::from_micros(1)));
            match select2(w, t).await {
                Either::Right(()) => {}
                Either::Left(_) => panic!("write không thể xong trong 1us"),
            }
            assert_eq!(sim::io_ops_live(), 1, "runtime vẫn giữ op và buffer của nó");
            assert_eq!(f.len().unwrap(), 0, "chưa hoàn tất thì chưa nhìn thấy");
            sleep(Duration::from_millis(1)).await;
            assert_eq!(
                sim::io_ops_live(),
                0,
                "hoàn tất xong thì buffer được thu hồi"
            );
            let (r, b) = f.read_at(IoBuf::zeroed(4096), 0).await;
            assert_eq!(r, Ok(4096));
            assert!(b.iter().all(|&x| x == 4), "write bị drop vẫn đáp xuống");
        })
        .await
        .unwrap();
        assert_eq!(sim::io_ops_live(), 0);
    });
}
