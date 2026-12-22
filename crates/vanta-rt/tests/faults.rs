//! Fault injection của sim (phase 05, `docs/fault-model.md`): mỗi fault M0 có test cho thấy nó THẬT SỰ xảy ra
//! (bộ đếm tăng, hiệu ứng quan sát được), cộng tất định với fault bật và đường không-lỗi giữ nguyên digest.
#![cfg(vanta_sim)]

mod common;

use std::cell::RefCell;
use std::rc::Rc;

use common::{on, run_cfg, two_machines};
use vanta_rt::sim::{
    self, AzId, Cut, Domain, Driver, FaultConfig, FaultEvent, FaultKind, Targets, create_machine,
    spawn_process_on,
};
use vanta_rt::sync::{Either, select2};
use vanta_rt::{
    Config, Duration, IoBuf, IoError, MachineId, ProcessId, Stream, buggify, disk, net, sleep,
};

fn pat(len: usize, b: u8) -> IoBuf {
    IoBuf::from_slice(&vec![b; len])
}

fn machine() -> (MachineId, ProcessId) {
    let m = create_machine(AzId(0)).unwrap();
    (m, spawn_process_on(m).unwrap())
}

fn power_cycle(m: MachineId, p: ProcessId) -> u32 {
    sim::crash_machine(m).unwrap();
    sim::restart_machine(m).unwrap();
    vanta_rt::restart(p).unwrap()
}

fn on_cfg() -> FaultConfig {
    FaultConfig {
        enabled: true,
        ..FaultConfig::none()
    }
}

fn count(k: FaultKind) -> u64 {
    sim::fault_counts().get(k)
}

async fn read_all(f: &disk::File, n: usize) -> Vec<u8> {
    let (r, b) = f.read_at(IoBuf::zeroed(n), 0).await;
    assert_eq!(r, Ok(n));
    b.to_vec()
}

// ---------------------------------------------------------------- đĩa: crash máy

/// File `a` dài `blocks` sector, KÍCH THƯỚC đã bền vững (nền toàn số 0), tên đã `sync_dir`.
async fn durable_file(blocks: u64) -> disk::File {
    let f = disk::open("a", true).unwrap();
    disk::sync_dir().unwrap();
    f.set_len(blocks * 512).unwrap();
    f.sync().await.unwrap();
    f
}

#[test]
fn crash_keeps_a_random_subset_of_pending_sectors() {
    let mut mixed_seeds = 0;
    for seed in 0..30 {
        let (kept, counts) = run_cfg(seed, Config::default(), async {
            sim::set_faults(FaultConfig {
                survive_ppm: 500_000,
                ..on_cfg()
            })
            .unwrap();
            let (m, p) = machine();
            on(p, async {
                let f = durable_file(32).await;
                for i in 0..32u64 {
                    let b = u8::try_from(i).unwrap() + 1;
                    f.write_at(pat(512, b), i * 512).await.0.unwrap();
                }
            })
            .await
            .unwrap();
            power_cycle(m, p);
            let data = on(p, async {
                let f = disk::open("a", false).unwrap();
                read_all(&f, 32 * 512).await
            })
            .await
            .unwrap();
            let mut kept = 0;
            for (i, s) in data.chunks(512).enumerate() {
                let want = u8::try_from(i).unwrap() + 1;
                assert!(s.iter().all(|&x| x == s[0]), "sector {i} không đồng nhất");
                assert!(s[0] == 0 || s[0] == want, "sector {i} có byte lạ");
                kept += usize::from(s[0] != 0);
            }
            (kept, sim::fault_counts())
        })
        .value;
        assert_eq!(counts.get(FaultKind::MachineCrash), 1);
        let mixed = kept > 0 && kept < 32;
        assert_eq!(counts.get(FaultKind::SubsetLoss), u64::from(mixed));
        mixed_seeds += usize::from(mixed);
    }
    assert!(mixed_seeds >= 25, "tập con thật sự: {mixed_seeds}/30");
}

/// Ghi 3000 byte 0xAB ở offset 100 (không căn lề) lên nền số 0; trả, cho từng sector tuyệt đối, `Some(true)` nếu
/// phần của write trong sector đó còn nguyên, `Some(false)` nếu mất hẳn, `None` nếu sector bị xé NGAY TRONG nó.
fn torn_run(seed: u64, torn_ppm: u32) -> (Vec<Option<bool>>, u64) {
    run_cfg(seed, Config::default(), async move {
        sim::set_faults(FaultConfig {
            survive_ppm: 500_000,
            torn_ppm,
            ..on_cfg()
        })
        .unwrap();
        let (m, p) = machine();
        on(p, async {
            let f = durable_file(16).await;
            f.write_at(pat(3000, 0xAB), 100).await.0.unwrap();
        })
        .await
        .unwrap();
        power_cycle(m, p);
        let data = on(p, async {
            let f = disk::open("a", false).unwrap();
            read_all(&f, 16 * 512).await
        })
        .await
        .unwrap();
        let mut out = Vec::new();
        for (i, s) in data.chunks(512).enumerate() {
            let (lo, hi) = (i * 512, (i + 1) * 512);
            let (w_lo, w_hi) = (lo.max(100), hi.min(3100));
            if w_lo >= w_hi {
                assert!(s.iter().all(|&x| x == 0), "ngoài write phải còn số 0");
                continue;
            }
            let inside = &s[w_lo - lo..w_hi - lo];
            out.push(if inside.iter().all(|&x| x == 0xAB) {
                Some(true)
            } else if inside.iter().all(|&x| x == 0) {
                Some(false)
            } else {
                None
            });
            assert!(
                s[..w_lo - lo].iter().all(|&x| x == 0) && s[w_hi - lo..].iter().all(|&x| x == 0),
                "byte ngoài vùng ghi bị đổi"
            );
        }
        (out, sim::fault_counts().get(FaultKind::TornWrite))
    })
    .value
}

#[test]
fn torn_write_tears_only_at_atomic_unit_boundaries() {
    let mut torn_seeds = 0;
    for seed in 0..40 {
        let (sectors, torn) = torn_run(seed, 1_000_000);
        assert_eq!(sectors.len(), 7, "3000 byte từ offset 100 trải 7 sector");
        assert!(sectors.iter().all(Option::is_some), "xé trong một sector");
        let mixed = sectors.contains(&Some(true)) && sectors.contains(&Some(false));
        assert_eq!(torn, u64::from(mixed));
        torn_seeds += usize::from(mixed);
    }
    assert!(torn_seeds >= 20, "xé thật sự: {torn_seeds}/40");
}

#[test]
fn write_is_atomic_when_torn_is_off() {
    let (mut kept, mut lost) = (0, 0);
    for seed in 0..60 {
        let (sectors, torn) = torn_run(seed, 0);
        assert_eq!(torn, 0);
        assert!(
            sectors.iter().all(|s| *s == sectors[0]) && sectors[0].is_some(),
            "torn_ppm = 0: cả write sống hoặc mất cùng nhau: {sectors:?}"
        );
        if sectors[0] == Some(true) {
            kept += 1;
        } else {
            lost += 1;
        }
    }
    assert!(kept > 10 && lost > 10, "kept {kept} lost {lost}");
}

#[test]
fn unsynced_directory_changes_survive_independently() {
    run_cfg(1, Config::default(), async {
        sim::set_faults(FaultConfig {
            dir_survive_ppm: 500_000,
            ..on_cfg()
        })
        .unwrap();
        let (m, p) = machine();
        on(p, async {
            disk::open("synced", true).unwrap();
            disk::sync_dir().unwrap();
            for i in 0..20 {
                disk::open(&format!("f{i:02}"), true).unwrap(); // chưa sync_dir
            }
        })
        .await
        .unwrap();
        power_cycle(m, p);
        let names = on(p, async { disk::list().unwrap() }).await.unwrap();
        assert!(names.contains(&"synced".to_owned()), "đã sync_dir thì còn");
        let survived = names.len() - 1;
        assert!(survived > 0 && survived < 20, "survived {survived}/20");
        assert_eq!(count(FaultKind::MetaLost), (20 - survived) as u64);
    });
}

#[test]
fn unsynced_directory_changes_all_lost_when_off() {
    run_cfg(1, Config::default(), async {
        sim::set_faults(on_cfg()).unwrap(); // bật nhưng dir_survive_ppm = 0
        let (m, p) = machine();
        on(p, async {
            for i in 0..5 {
                disk::open(&format!("f{i}"), true).unwrap();
            }
        })
        .await
        .unwrap();
        power_cycle(m, p);
        assert!(
            on(p, async { disk::list().unwrap() })
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(count(FaultKind::MetaLost), 5);
    });
}

// ---------------------------------------------------------------- đĩa: sync lỗi, bit flip, zombie

#[test]
fn sync_error_surfaces_and_pending_data_is_gone_even_if_retry_succeeds() {
    run_cfg(1, Config::default(), async {
        let (m, p) = machine();
        on(p, async {
            let f = disk::open("a", true).unwrap();
            disk::sync_dir().unwrap();
            f.write_at(pat(512, 7), 0).await.0.unwrap();
            sim::set_faults(FaultConfig {
                sync_error_ppm: 1_000_000,
                ..on_cfg()
            })
            .unwrap();
            assert_eq!(
                f.sync().await,
                Err(IoError::Io(5)),
                "sync lỗi hiện ra là Err"
            );
            assert_eq!(count(FaultKind::SyncError), 1);
            assert_eq!(
                f.len().unwrap(),
                0,
                "write chưa bền vững đã mất khỏi tầm nhìn"
            );
            sim::set_faults(on_cfg()).unwrap(); // hết lỗi
            // B5: retry sync "thành công" mà không chốt gì.
            f.sync().await.unwrap();
        })
        .await
        .unwrap();
        power_cycle(m, p);
        let len = on(p, async { disk::open("a", false).unwrap().len().unwrap() })
            .await
            .unwrap();
        assert_eq!(len, 0, "dữ liệu không bao giờ bền vững");
    });
}

#[test]
fn bit_flip_at_rest_is_detectable() {
    run_cfg(1, Config::default(), async {
        sim::set_faults(FaultConfig {
            bitflip_ppm: 1_000_000,
            ..on_cfg()
        })
        .unwrap();
        let (m, p) = machine();
        on(p, async {
            let f = disk::open("a", true).unwrap();
            disk::sync_dir().unwrap();
            f.write_at(pat(4096, 0x5A), 0).await.0.unwrap();
            f.sync().await.unwrap();
            // Chưa mất điện: chưa có bit flip (thời điểm lật = lúc crash máy).
            assert!(read_all(&f, 4096).await.iter().all(|&x| x == 0x5A));
        })
        .await
        .unwrap();
        assert_eq!(count(FaultKind::BitFlip), 0);
        assert!(!sim::disk_flipped(m, "a"));
        power_cycle(m, p);
        assert!(sim::disk_flipped(m, "a"));
        assert!(!sim::disk_flipped(m, "nope"));
        let data = on(p, async {
            let f = disk::open("a", false).unwrap();
            read_all(&f, 4096).await
        })
        .await
        .unwrap();
        let bits: u32 = data.iter().map(|b| (b ^ 0x5A).count_ones()).sum();
        assert_eq!(bits, 1, "đúng một bit đổi");
        assert_eq!(count(FaultKind::BitFlip), 1);
    });
}

/// Write phát ra từ incarnation 0, process crash rồi restart ngay; incarnation 1 ghi đè cùng chỗ rồi sync sau 1ms.
/// Trả (byte cuối cùng đọc được, ai đang pending, số ZombieWrite).
fn zombie_run(seed: u64, zombie_ppm: u32) -> (u8, Vec<(ProcessId, u32)>, u64) {
    run_cfg(seed, Config::default(), async move {
        sim::set_faults(FaultConfig {
            zombie_ppm,
            zombie_delay_max: Duration::from_millis(50),
            ..on_cfg()
        })
        .unwrap();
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
            let _ = f1.write_at(pat(512, 0xAA), 0).await; // đang bay khi process chết
        })
        .unwrap();
        sleep(Duration::from_micros(10)).await;
        drop(f);
        sim::crash_process(p).unwrap();
        assert_eq!(vanta_rt::restart(p).unwrap(), 1);
        on(p, async {
            sleep(Duration::from_millis(1)).await; // "recovery" của incarnation mới
            let f = disk::open("a", false).unwrap();
            f.write_at(pat(512, 0xBB), 0).await.0.unwrap();
            f.sync().await.unwrap();
        })
        .await
        .unwrap();
        sleep(Duration::from_millis(100)).await; // quá hạn mọi zombie
        let last = on(p, async {
            let f = disk::open("a", false).unwrap();
            read_all(&f, 512).await[0]
        })
        .await
        .unwrap();
        (
            last,
            sim::disk_pending_writers(m, "a"),
            count(FaultKind::ZombieWrite),
        )
    })
    .value
}

#[test]
fn zombie_write_lands_after_restart_and_clobbers_recovery() {
    // Không bật zombie: write mồ côi đáp xuống trong vài trăm us, trước recovery của incarnation 1.
    for seed in 0..40 {
        let (last, pending, zombies) = zombie_run(seed, 0);
        assert_eq!(last, 0xBB, "seed {seed}: recovery thắng");
        assert!(pending.is_empty());
        assert_eq!(
            zombies, 1,
            "vẫn là write của incarnation cũ đáp xuống sau restart"
        );
    }
    // Bật zombie: write bị hoãn đến vài chục ms, đáp xuống SAU khi recovery đã sync, đè lên nó, và quan sát được.
    let mut clobbered = 0;
    for seed in 0..40 {
        let (last, pending, zombies) = zombie_run(seed, 1_000_000);
        assert_eq!(zombies, 1);
        if last == 0xAA {
            clobbered += 1;
            let p = ProcessId::ROOT; // chỉ cần: thẻ cũ là incarnation 0
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].1, 0, "extent pending mang incarnation cũ");
            let _ = p;
        }
    }
    assert!(clobbered >= 15, "zombie đè recovery: {clobbered}/40");
}

#[test]
fn process_crash_is_counted_and_keeps_the_disk() {
    run_cfg(1, Config::default(), async {
        let (m, p) = machine();
        on(p, async {
            let f = disk::open("a", true).unwrap();
            disk::sync_dir().unwrap();
            f.write_at(pat(512, 3), 0).await.0.unwrap();
        })
        .await
        .unwrap();
        for _ in 0..2 {
            sim::crash_process(p).unwrap();
            vanta_rt::restart(p).unwrap();
        }
        assert_eq!(count(FaultKind::ProcessCrash), 2);
        assert_eq!(count(FaultKind::MachineCrash), 0);
        assert_eq!(
            sim::disk_pending_writers(m, "a").len(),
            1,
            "pending còn nguyên"
        );
        let d = on(p, async {
            read_all(&disk::open("a", false).unwrap(), 512).await
        })
        .await
        .unwrap();
        assert!(d.iter().all(|&x| x == 3));
    });
}

// ---------------------------------------------------------------- trễ đuôi dài, rớt kết nối

#[test]
fn long_tail_latency_multiplies_disk_ops_by_table_factor() {
    let run = |tail_ppm: u32| {
        run_cfg(1, Config::default(), async move {
            sim::set_faults(FaultConfig {
                tail_ppm,
                ..on_cfg()
            })
            .unwrap();
            let f = disk::open("a", true).unwrap();
            let mut lat = Vec::new();
            for _ in 0..200 {
                let t0 = vanta_rt::now();
                f.write_at(pat(512, 1), 0).await.0.unwrap();
                lat.push(vanta_rt::now().duration_since(t0).as_nanos());
            }
            (lat, count(FaultKind::LatencyTail))
        })
        .value
    };
    let (base, n) = run(0);
    assert_eq!(n, 0);
    assert!(base.iter().all(|&l| l < 200_000), "nền < 200us");
    let (tail, n) = run(1_000_000);
    assert_eq!(n, 200);
    // hệ số nhỏ nhất của bảng (520/256 = 2.03x) áp lên nền >= 100us
    assert!(
        tail.iter().all(|&l| l >= 203_000),
        "{:?}",
        tail.iter().min()
    );
    assert!(
        tail.iter().max().unwrap() > &1_000_000,
        "đuôi thật sự dài: {:?}",
        tail.iter().max()
    );
}

#[test]
fn long_tail_latency_on_the_wire_keeps_connection_order() {
    run_cfg(1, Config::default(), async {
        sim::set_faults(FaultConfig {
            tail_ppm: 500_000,
            ..on_cfg()
        })
        .unwrap();
        let (m1, p1, _, p2) = two_machines();
        let srv = on(p1, async {
            let c = net::listen(5).unwrap().accept().await.unwrap();
            let mut got = Vec::new();
            for _ in 0..50 {
                got.push(c.recv().await.unwrap()[0]);
            }
            got
        });
        drop(on(p2, async move {
            let c = net::connect((m1, 5)).await.unwrap();
            for i in 0..50u8 {
                c.send(pat(8, i)).await.0.unwrap();
            }
            sleep(Duration::from_secs(1)).await;
        }));
        assert_eq!(srv.await.unwrap(), (0..50).collect::<Vec<u8>>());
        assert!(count(FaultKind::LatencyTail) >= 10);
    });
}

/// Chia/gộp khúc chỉ đổi ranh giới `recv`: dòng byte nhận được bằng đúng dòng byte đã gửi, và cả hai chế độ đều xảy ra.
#[test]
fn rechunk_keeps_the_byte_stream_and_changes_the_boundaries() {
    const MSGS: u8 = 100;
    const LEN: usize = 40;
    let (mut splits, mut merges) = (0, 0);
    for seed in 0..20 {
        let chunks = run_cfg(seed, Config::default(), async {
            sim::set_faults(FaultConfig {
                rechunk_ppm: 500_000,
                ..on_cfg()
            })
            .unwrap();
            let (m1, p1, _, p2) = two_machines();
            let srv = on(p1, async {
                let c = net::listen(5).unwrap().accept().await.unwrap();
                // Chậm đọc để `recv_q` có thời gian dồn lại (cho chế độ gộp).
                sleep(Duration::from_millis(5)).await;
                let mut chunks = Vec::new();
                let mut got = 0;
                while got < usize::from(MSGS) * LEN {
                    let b = c.recv().await.unwrap();
                    got += b.len();
                    chunks.push(b.to_vec());
                }
                chunks
            });
            drop(on(p2, async move {
                let c = net::connect((m1, 5)).await.unwrap();
                for i in 0..MSGS {
                    c.send(pat(LEN, i)).await.0.unwrap();
                }
                sleep(Duration::from_secs(1)).await;
            }));
            srv.await.unwrap()
        })
        .value;
        let stream: Vec<u8> = chunks.concat();
        let want: Vec<u8> = (0..MSGS).flat_map(|i| vec![i; LEN]).collect();
        assert_eq!(stream, want, "seed {seed}: byte bị đổi thứ tự hoặc mất");
        splits += chunks
            .iter()
            .filter(|c| c.len() % LEN != 0 || c.len() < LEN)
            .count();
        merges += chunks.iter().filter(|c| c.len() > LEN).count();
    }
    assert!(splits > 0 && merges > 0, "splits={splits} merges={merges}");
}

#[test]
fn rechunk_is_off_when_disabled_or_zero() {
    for cfg in [
        FaultConfig {
            rechunk_ppm: 1_000_000,
            ..FaultConfig::none()
        },
        on_cfg(),
    ] {
        run_cfg(1, Config::default(), async move {
            sim::set_faults(cfg).unwrap();
            let (m1, p1, _, p2) = two_machines();
            let srv = on(p1, async {
                let c = net::listen(5).unwrap().accept().await.unwrap();
                let mut lens = Vec::new();
                for _ in 0..20 {
                    lens.push(c.recv().await.unwrap().len());
                }
                lens
            });
            drop(on(p2, async move {
                let c = net::connect((m1, 5)).await.unwrap();
                for _ in 0..20 {
                    c.send(pat(40, 1)).await.0.unwrap();
                }
                sleep(Duration::from_secs(1)).await;
            }));
            assert_eq!(srv.await.unwrap(), vec![40; 20]);
            assert_eq!(count(FaultKind::Rechunk), 0);
        });
    }
}

#[test]
fn connection_drop_resets_both_ends() {
    run_cfg(1, Config::default(), async {
        let (m1, p1, _, p2) = two_machines();
        let srv = on(p1, async {
            let c = net::listen(5).unwrap().accept().await.unwrap();
            c.recv().await.err()
        });
        let cli = on(p2, async move {
            let c = net::connect((m1, 5)).await.unwrap();
            sim::set_faults(FaultConfig {
                conn_drop_ppm: 1_000_000,
                ..on_cfg()
            })
            .unwrap();
            let first = c.send(pat(8, 1)).await.0;
            let again = c.send(pat(8, 2)).await.0;
            (first, again)
        });
        let (first, again) = cli.await.unwrap();
        assert_eq!(first, Err(IoError::Reset), "send bị rớt báo Reset");
        assert_eq!(again, Err(IoError::Reset), "kết nối đã chết");
        assert_eq!(
            srv.await.unwrap(),
            Some(IoError::Reset),
            "peer cũng thấy Reset"
        );
        assert_eq!(count(FaultKind::ConnDrop), 1);
    });
}

// ---------------------------------------------------------------- partition, heal, peer chết im lặng

const PORT: u16 = 7;

fn id(b: &IoBuf) -> u32 {
    u32::from_le_bytes(b[..4].try_into().unwrap())
}
fn msg(i: u32) -> IoBuf {
    let mut b = IoBuf::zeroed(8);
    b[..4].copy_from_slice(&i.to_le_bytes());
    b
}

#[test]
fn partition_blocks_then_heal_releases_in_order() {
    run_cfg(1, Config::default(), async {
        let (m1, p1, m2, p2) = two_machines();
        let (go_tx, go_rx) = vanta_rt::sync::oneshot::channel::<()>();
        let srv = on(p1, async {
            let c = net::listen(PORT).unwrap().accept().await.unwrap();
            let mut got = Vec::new();
            got.push(id(&c.recv().await.unwrap())); // trước partition
            // trong partition: không tới
            let r = select2(
                Box::pin(c.recv()),
                Box::pin(sleep(Duration::from_millis(20))),
            )
            .await;
            assert!(matches!(r, Either::Right(())), "bị giữ lại");
            go_rx.await.unwrap();
            for _ in 0..4 {
                got.push(id(&c.recv().await.unwrap())); // heal: 1,2,3 theo thứ tự, rồi 4 gửi sau heal
            }
            got
        });
        let cli = on(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            c.send(msg(0)).await.0.unwrap();
            sleep(Duration::from_millis(5)).await;
            for i in 1..=3 {
                c.send(msg(i)).await.0.unwrap();
            }
            sleep(Duration::from_millis(40)).await;
            c.send(msg(4)).await.0.unwrap();
            sleep(Duration::from_millis(5)).await;
        });
        sleep(Duration::from_millis(2)).await;
        sim::partition(Domain::Machine(m1), Domain::Machine(m2), Cut::Both).unwrap();
        sleep(Duration::from_millis(30)).await;
        assert_eq!(count(FaultKind::PartitionBlocked), 3);
        assert_eq!(count(FaultKind::PartitionSym), 1);
        sim::heal(Domain::Machine(m1), Domain::Machine(m2)).unwrap();
        assert_eq!(count(FaultKind::Heal), 1);
        go_tx.send(()).unwrap();
        assert_eq!(srv.await.unwrap(), vec![0, 1, 2, 3, 4]);
        cli.await.unwrap();
    });
}

#[test]
fn partition_heal_via_set_link_also_releases() {
    run_cfg(2, Config::default(), async {
        let (m1, p1, m2, p2) = two_machines();
        let srv = on(p1, async {
            let c = net::listen(PORT).unwrap().accept().await.unwrap();
            id(&c.recv().await.unwrap())
        });
        drop(on(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            sleep(Duration::from_millis(1)).await;
            c.send(msg(9)).await.0.unwrap();
            sleep(Duration::from_secs(1)).await;
        }));
        sleep(Duration::from_micros(500)).await;
        let cut = sim::Link {
            partitioned: true,
            ..sim::DEFAULT_LINK
        };
        sim::set_link(Domain::Machine(m2), Domain::Machine(m1), cut).unwrap();
        sleep(Duration::from_millis(10)).await;
        sim::set_link(Domain::Machine(m2), Domain::Machine(m1), sim::DEFAULT_LINK).unwrap();
        assert_eq!(srv.await.unwrap(), 9);
    });
}

#[test]
fn asymmetric_partition_cuts_one_direction_only() {
    run_cfg(1, Config::default(), async {
        let (m1, p1, m2, p2) = two_machines();
        let (go_tx, go_rx) = vanta_rt::sync::oneshot::channel::<()>();
        // Server (m1) nhận yêu cầu rồi trả lời. Cắt m1 -> m2: yêu cầu (m2 -> m1) tới nơi, trả lời bị giữ.
        let srv = on(p1, async {
            let c = net::listen(PORT).unwrap().accept().await.unwrap();
            let req = id(&c.recv().await.unwrap());
            c.send(msg(req + 100)).await.0.unwrap();
            req
        });
        let cli = on(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            go_rx.await.unwrap();
            c.send(msg(1)).await.0.unwrap();
            let r = select2(
                Box::pin(c.recv()),
                Box::pin(sleep(Duration::from_millis(20))),
            )
            .await;
            let blocked = matches!(r, Either::Right(()));
            let reply = c.recv().await.map(|b| id(&b)); // sau heal
            (blocked, reply)
        });
        sleep(Duration::from_millis(2)).await;
        sim::partition(Domain::Machine(m1), Domain::Machine(m2), Cut::AtoB).unwrap();
        assert!(sim::link_between(m1, m2).partitioned && !sim::link_between(m2, m1).partitioned);
        assert_eq!(count(FaultKind::PartitionAsym), 1);
        go_tx.send(()).unwrap();
        assert_eq!(srv.await.unwrap(), 1, "chiều m2 -> m1 vẫn đi được");
        sleep(Duration::from_millis(40)).await;
        sim::heal(Domain::Machine(m1), Domain::Machine(m2)).unwrap();
        assert_eq!(
            cli.await.unwrap(),
            (true, Ok(101)),
            "trả lời bị giữ tới heal"
        );
        // connect cần cả hai chiều: bị cắt một chiều thì không xong, heal thì xong.
        sim::partition(Domain::Machine(m2), Domain::Machine(m1), Cut::AtoB).unwrap();
        let conn = on(p1, async move {
            net::listen(PORT + 1).unwrap();
            select2(
                Box::pin(net::connect((m2, PORT + 1))),
                Box::pin(sleep(Duration::from_millis(10))),
            )
            .await
            .is_right()
        });
        let _ = conn.await;
    });
}

trait IsRight {
    fn is_right(&self) -> bool;
}
impl<A, B> IsRight for Either<A, B> {
    fn is_right(&self) -> bool {
        matches!(self, Either::Right(_))
    }
}

#[test]
fn connect_waits_through_partition_and_completes_after_heal() {
    run_cfg(3, Config::default(), async {
        let (m1, p1, m2, p2) = two_machines();
        drop(on(p1, async {
            let l = net::listen(PORT).unwrap();
            let _c = l.accept().await.unwrap();
            sleep(Duration::from_secs(1)).await;
        }));
        sim::partition(Domain::Machine(m1), Domain::Machine(m2), Cut::AtoB).unwrap(); // chỉ chiều m1 -> m2
        let cli = on(p2, async move {
            let t0 = vanta_rt::now();
            net::connect((m1, PORT))
                .await
                .map(|_| vanta_rt::now().duration_since(t0))
        });
        sleep(Duration::from_millis(50)).await;
        sim::heal(Domain::Machine(m1), Domain::Machine(m2)).unwrap();
        let waited = cli.await.unwrap().unwrap();
        assert!(waited >= Duration::from_millis(50), "{waited:?}");
    });
}

#[test]
fn silent_peer_death_gives_no_signal() {
    run_cfg(1, Config::default(), async {
        let (m1, p1, _, p2) = two_machines();
        let (up_tx, up_rx) = vanta_rt::sync::oneshot::channel::<()>();
        drop(on(p1, async move {
            let c = net::listen(PORT).unwrap().accept().await.unwrap();
            up_tx.send(()).unwrap();
            let _ = c.recv().await;
        }));
        let cli = on(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            sleep(Duration::from_millis(5)).await;
            // máy m1 mất điện (ROOT làm); client chỉ thấy im lặng
            let r = select2(Box::pin(c.recv()), Box::pin(sleep(Duration::from_secs(2)))).await;
            r.is_right()
        });
        up_rx.await.unwrap();
        sim::crash_machine(m1).unwrap();
        assert_eq!(
            count(FaultKind::SilentPeerDeath),
            1,
            "một socket của m1 có peer còn sống"
        );
        assert!(
            cli.await.unwrap(),
            "recv chỉ kết thúc nhờ timeout: không FIN, không RST"
        );
    });
}

// ---------------------------------------------------------------- mất AZ, partition AZ

/// AZ1 có hai máy, AZ2 một máy; mỗi máy một process.
fn two_azs() -> ([MachineId; 3], [ProcessId; 3]) {
    let (a1, a2) = (sim::create_az().unwrap(), sim::create_az().unwrap());
    let ms = [
        create_machine(a1).unwrap(),
        create_machine(a1).unwrap(),
        create_machine(a2).unwrap(),
    ];
    (ms, ms.map(|m| spawn_process_on(m).unwrap()))
}

#[test]
fn az_loss_crashes_every_machine_of_the_az_and_only_it() {
    run_cfg(1, Config::default(), async {
        let (ms, ps) = two_azs();
        sim::lose_az(AzId(1)).unwrap();
        assert_eq!(count(FaultKind::AzLoss), 1);
        assert_eq!(count(FaultKind::MachineCrash), 2, "hai máy của AZ1");
        assert!(!vanta_rt::process_alive(ps[0]) && !vanta_rt::process_alive(ps[1]));
        assert!(vanta_rt::process_alive(ps[2]), "AZ2 không đụng tới");
        // dựng lại từng máy rồi từng process
        for (m, p) in ms.iter().zip(ps).take(2) {
            sim::restart_machine(*m).unwrap();
            vanta_rt::restart(p).unwrap();
        }
        assert!(vanta_rt::process_alive(ps[0]) && vanta_rt::process_alive(ps[1]));
    });
}

#[test]
#[should_panic(expected = "az 0")]
fn az_loss_refuses_the_harness_az() {
    run_cfg(1, Config::default(), async {
        let _ = sim::lose_az(AzId(0));
    });
}

#[test]
fn az_partition_cuts_across_azs_and_counts_as_az_partition() {
    run_cfg(1, Config::default(), async {
        let (ms, _) = two_azs();
        let (a, b) = (AzId(1), AzId(2));
        sim::partition(Domain::Az(a), Domain::Az(b), Cut::Both).unwrap();
        assert_eq!(count(FaultKind::AzPartition), 1);
        assert_eq!(
            count(FaultKind::PartitionSym),
            0,
            "đếm riêng, không đếm đôi"
        );
        assert!(sim::link_between(ms[0], ms[2]).partitioned);
        assert!(sim::link_between(ms[2], ms[1]).partitioned);
        assert!(!sim::link_between(ms[0], ms[1]).partitioned, "cùng AZ");
        // heal cặp machine không mở partition AZ
        sim::partition(Domain::Machine(ms[0]), Domain::Machine(ms[2]), Cut::Both).unwrap();
        sim::heal(Domain::Machine(ms[0]), Domain::Machine(ms[2])).unwrap();
        assert!(sim::link_between(ms[0], ms[2]).partitioned);
        sim::heal(Domain::Az(a), Domain::Az(b)).unwrap();
        assert!(!sim::link_between(ms[0], ms[2]).partitioned);
        assert!(!sim::link_between(ms[2], ms[1]).partitioned);
    });
}

#[test]
fn az_partition_holds_packets_until_heal_even_after_a_healed_pair_record() {
    run_cfg(1, Config::default(), async {
        let (ms, ps) = two_azs();
        // bản ghi cặp machine đã heal TRƯỚC khi partition AZ bật: không được che nó
        sim::partition(Domain::Machine(ms[0]), Domain::Machine(ms[2]), Cut::Both).unwrap();
        sim::heal(Domain::Machine(ms[0]), Domain::Machine(ms[2])).unwrap();
        let (got_tx, got_rx) = vanta_rt::sync::oneshot::channel::<()>();
        drop(on(ps[2], async move {
            let c = net::listen(PORT).unwrap().accept().await.unwrap();
            let _ = c.recv().await;
            let _ = got_tx.send(());
        }));
        let m2 = ms[2];
        let cli = on(ps[0], async move {
            let c = net::connect((m2, PORT)).await.unwrap();
            sleep(Duration::from_millis(10)).await;
            c.send(IoBuf::from_slice(b"x")).await.0.unwrap();
        });
        sleep(Duration::from_millis(5)).await;
        sim::partition(Domain::Az(AzId(1)), Domain::Az(AzId(2)), Cut::Both).unwrap();
        sleep(Duration::from_millis(50)).await;
        assert!(
            matches!(
                select2(Box::pin(got_rx), Box::pin(sleep(Duration::from_millis(1)))).await,
                Either::Right(())
            ),
            "gói bị giữ lại trong lúc AZ bị cắt"
        );
        sim::heal(Domain::Az(AzId(1)), Domain::Az(AzId(2))).unwrap();
        cli.await.unwrap();
    });
}

// ---------------------------------------------------------------- driver

fn driver_cfg() -> FaultConfig {
    FaultConfig {
        enabled: true,
        crash_machine_every: Duration::from_millis(30),
        crash_process_every: Duration::from_millis(20),
        partition_every: Duration::from_millis(10),
        partition_len_min: Duration::from_millis(1),
        partition_len_max: Duration::from_millis(5),
        partition_asym_ppm: 500_000,
        ..FaultConfig::none()
    }
}

/// Chạy driver 500ms ảo, ghi `(giờ, sự kiện)`. `noise`: thêm tải rút App/Disk song song để chứng minh lịch của
/// driver không dịch theo workload.
fn driver_events(seed: u64, noise: bool) -> (Vec<(u64, FaultEvent)>, sim::FaultCounts) {
    run_cfg(seed, Config::default(), async move {
        let (m1, p1) = machine();
        let (m2, p2) = machine();
        let (m3, p3) = machine();
        sim::set_faults(driver_cfg()).unwrap();
        if noise {
            vanta_rt::spawn(async {
                let f = disk::open("n", true).unwrap();
                loop {
                    let _ = vanta_rt::with_rng(Stream::App, |r| r.next_u64());
                    let _ = f.write_at(pat(512, 1), 0).await;
                }
            })
            .unwrap();
        }
        let mut d = Driver::new(
            driver_cfg(),
            Targets {
                machines: vec![m1, m2, m3],
                processes: vec![p1, p2, p3],
            },
        );
        let mut evs = Vec::new();
        let end = vanta_rt::now() + Duration::from_millis(500);
        loop {
            let left = end.duration_since(vanta_rt::now());
            match select2(Box::pin(d.next()), Box::pin(sleep(left))).await {
                Either::Left(ev) => {
                    let ev = ev.unwrap();
                    evs.push((vanta_rt::now().as_nanos(), ev));
                    // phục hồi như một harness thật
                    match ev {
                        FaultEvent::MachineCrash(m) => {
                            sim::restart_machine(m).unwrap();
                            let p = [(m1, p1), (m2, p2), (m3, p3)]
                                .iter()
                                .find(|x| x.0 == m)
                                .unwrap()
                                .1;
                            vanta_rt::restart(p).unwrap();
                        }
                        FaultEvent::ProcessCrash(p) => {
                            vanta_rt::restart(p).unwrap();
                        }
                        _ => {}
                    }
                }
                Either::Right(()) => break,
            }
        }
        (evs, sim::fault_counts())
    })
    .value
}

#[test]
fn driver_schedules_every_control_fault_deterministically() {
    let (evs, counts) = driver_events(11, false);
    let n = |f: fn(&FaultEvent) -> bool| evs.iter().filter(|(_, e)| f(e)).count() as u64;
    let crashes = n(|e| matches!(e, FaultEvent::MachineCrash(_)));
    let pcrashes = n(|e| matches!(e, FaultEvent::ProcessCrash(_)));
    let parts = n(|e| matches!(e, FaultEvent::Partition { .. }));
    let heals = n(|e| matches!(e, FaultEvent::Heal { .. }));
    assert!(crashes > 3 && pcrashes > 3 && parts > 10, "{evs:?}");
    assert_eq!(counts.get(FaultKind::MachineCrash), crashes);
    assert_eq!(counts.get(FaultKind::ProcessCrash), pcrashes);
    assert_eq!(
        counts.get(FaultKind::PartitionSym) + counts.get(FaultKind::PartitionAsym),
        parts
    );
    assert!(counts.get(FaultKind::PartitionAsym) > 0 && counts.get(FaultKind::PartitionSym) > 0);
    assert_eq!(counts.get(FaultKind::Heal), heals);
    assert!(
        heals + 1 >= parts && heals <= parts,
        "mỗi partition được heal (trừ cái đang chờ)"
    );
    assert!(evs.windows(2).all(|w| w[0].0 <= w[1].0), "theo thời gian");
    assert_eq!(driver_events(11, false).0, evs, "cùng seed, cùng lịch");
    assert_ne!(driver_events(12, false).0, evs);
}

#[test]
fn driver_schedule_does_not_shift_with_workload() {
    // Chỉ so các fault thuần thời gian (partition/heal): crash chọn mục tiêu theo trạng thái nên cũng giống, nhưng
    // tải ghi đĩa làm trễ phục hồi... không: phục hồi ở ROOT đồng bộ. Cả lịch phải y hệt.
    assert_eq!(driver_events(5, false).0, driver_events(5, true).0);
}

// ---------------------------------------------------------------- buggify

fn site_a() -> bool {
    buggify!()
}
fn site_b() -> bool {
    buggify!()
}

#[test]
fn buggify_sites_are_enabled_per_seed_then_fire_probabilistically() {
    let (mut a_on, mut a_off, mut fired_some) = (0, 0, 0);
    for seed in 0..200u64 {
        let (hits_a, fired_a, hits_b, fired_b, sites) = run_cfg(seed, Config::default(), async {
            sim::set_faults(FaultConfig {
                buggify_site_ppm: 500_000,
                buggify_fire_ppm: 500_000,
                ..on_cfg()
            })
            .unwrap();
            let (mut fa, mut fb) = (0, 0);
            for _ in 0..200 {
                fa += u32::from(site_a());
                fb += u32::from(site_b());
            }
            let s = vanta_rt::sim::fault_counts(); // API de bộ đếm vẫn gọi được
            let _ = s;
            (200, fa, 200, fb, ())
        })
        .value;
        let _ = (hits_a, hits_b, sites);
        // enabled <=> nổ ít nhất một lần trong 200 lần chạm (xác suất lọt lưới 2^-200)
        if fired_a > 0 {
            a_on += 1;
            assert!(
                (60..=140).contains(&fired_a),
                "seed {seed}: nổ {fired_a}/200"
            );
        } else {
            a_off += 1;
        }
        fired_some += u32::from(fired_b > 0);
    }
    assert!(
        (60..=140).contains(&a_on) && a_off > 0,
        "bật theo seed ~50%: {a_on}/{a_off}"
    );
    assert!((60..=140).contains(&fired_some));
}

#[test]
fn buggify_state_lives_in_ctx_keyed_by_call_site() {
    let rt = vanta_rt::Runtime::new(7, Config::default());
    rt.run(async {
        sim::set_faults(FaultConfig {
            buggify_site_ppm: 1_000_000,
            buggify_fire_ppm: 500_000,
            ..on_cfg()
        })
        .unwrap();
        for _ in 0..100 {
            site_a();
        }
        for _ in 0..10 {
            site_b();
        }
    })
    .unwrap();
    let sites = rt.buggify_sites();
    assert_eq!(sites.len(), 2);
    assert!(
        sites
            .iter()
            .all(|((f, l, c), _)| f.ends_with("faults.rs") && *l > 0 && *c > 0)
    );
    assert_ne!(sites[0].0, sites[1].0, "khoá theo (file, line, col)");
    let (a, b) = (&sites[0].1, &sites[1].1);
    assert_eq!((a.hits, b.hits), (100, 10));
    assert_eq!((a.enabled, b.enabled), (Some(true), Some(true)));
    assert!(a.fired > 20 && a.fired < 80 && b.fired <= 10);
    // Seed khác, runtime khác: không rò rỉ trạng thái.
    let rt2 = vanta_rt::Runtime::new(7, Config::default());
    rt2.run(async {
        sim::set_faults(on_cfg()).unwrap();
        site_a();
    })
    .unwrap();
    assert!(
        rt2.buggify_sites().is_empty(),
        "buggify tắt: không đụng ctx"
    );
}

// ---------------------------------------------------------------- workload tổng hợp

const NET_PORT: u16 = 11;

fn heavy_cfg() -> FaultConfig {
    FaultConfig {
        enabled: true,
        survive_ppm: 500_000,
        torn_ppm: 500_000,
        dir_survive_ppm: 500_000,
        bitflip_ppm: 300_000,
        sync_error_ppm: 50_000,
        zombie_ppm: 400_000,
        zombie_delay_max: Duration::from_millis(5),
        tail_ppm: 100_000,
        conn_drop_ppm: 20_000,
        rechunk_ppm: 300_000,
        buggify_site_ppm: 500_000,
        buggify_fire_ppm: 250_000,
        crash_machine_every: Duration::from_millis(40),
        crash_process_every: Duration::from_millis(30),
        partition_every: Duration::from_millis(25),
        partition_len_min: Duration::from_millis(2),
        partition_len_max: Duration::from_millis(10),
        partition_asym_ppm: 500_000,
        ..FaultConfig::none()
    }
}

type Log = Rc<RefCell<Vec<u64>>>;

/// Hai machine; mỗi cái một process chạy một task đĩa (ghi, sync, có điểm buggify) và một task mạng (server echo /
/// client có timeout). Harness (ROOT) chạy driver (nếu `cfg` bật), phục hồi sau mỗi crash, tới 200ms ảo.
/// Seed % 3 == 0: thêm một crash máy tường minh lúc 20ms (đường mất-hết khi fault tắt).
async fn heavy(seed: u64, cfg: Option<FaultConfig>, bug_calls: bool) -> Vec<u64> {
    if let Some(c) = cfg {
        sim::set_faults(c).unwrap();
    }
    let (a, pa) = machine();
    let (b, pb) = machine();
    let log: Log = Rc::default();
    let start = move |p: ProcessId, role: u8, log: Log| {
        let l = Rc::clone(&log);
        vanta_rt::spawn_in(p, async move {
            let Ok(f) = disk::open("f", true) else { return };
            let _ = disk::sync_dir();
            let _ = disk::open("tmp", true); // nhật ký thư mục chưa sync_dir: mồi cho MetaLost
            for i in 0..30u64 {
                let off = vanta_rt::with_rng(Stream::App, |r| r.below(8)) * 512;
                let (r, _) = f
                    .write_at(pat(2048, u8::try_from(i).unwrap() + 1), off)
                    .await;
                if r.is_err() {
                    return;
                }
                if i % 4 != 3 {
                    // chỉ sync mỗi 4 write: giữ nhiều extent pending cho chính sách crash
                } else if bug_calls && buggify!() {
                    l.borrow_mut().push(1000 + u64::from(role));
                } else if f.sync().await.is_err() {
                    l.borrow_mut().push(2000 + u64::from(role)); // sync lỗi => "crash": dừng task
                    return;
                }
                sleep(Duration::from_micros(400)).await;
            }
        })
        .unwrap();
        let l = Rc::clone(&log);
        vanta_rt::spawn_in(p, async move {
            if role == 0 {
                let Ok(lis) = net::listen(NET_PORT) else {
                    return;
                };
                while let Ok(c) = lis.accept().await {
                    while let Ok(m) = c.recv().await {
                        if c.send(m).await.0.is_err() {
                            break;
                        }
                    }
                }
            } else {
                for round in 0..8u64 {
                    let conn = select2(
                        Box::pin(net::connect((a, NET_PORT))),
                        Box::pin(sleep(Duration::from_millis(3))),
                    )
                    .await;
                    let Either::Left(Ok(c)) = conn else {
                        l.borrow_mut().push(3000 + round);
                        sleep(Duration::from_millis(2)).await;
                        continue;
                    };
                    for k in 0..6u64 {
                        if c.send(pat(64, u8::try_from(k).unwrap())).await.0.is_err() {
                            break;
                        }
                        let rx = select2(
                            Box::pin(c.recv()),
                            Box::pin(sleep(Duration::from_millis(1))),
                        )
                        .await;
                        l.borrow_mut()
                            .push(4000 + u64::from(matches!(rx, Either::Left(Ok(_)))));
                    }
                    sleep(Duration::from_millis(2)).await;
                }
            }
        })
        .unwrap();
    };
    start(pa, 0, Rc::clone(&log));
    start(pb, 1, Rc::clone(&log));
    let recover = |m: MachineId| {
        sim::restart_machine(m).unwrap();
        let (p, role) = if m == a { (pa, 0) } else { (pb, 1) };
        vanta_rt::restart(p).unwrap();
        (p, role)
    };
    if seed.is_multiple_of(3) {
        sleep(Duration::from_millis(20)).await;
        sim::crash_machine(a).unwrap();
        sleep(Duration::from_millis(1)).await;
        let (p, role) = recover(a);
        start(p, role, Rc::clone(&log));
    }
    let mut d = Driver::new(
        cfg.unwrap_or(FaultConfig::none()),
        Targets {
            machines: vec![a, b],
            processes: vec![pa, pb],
        },
    );
    let end = vanta_rt::now() + Duration::from_millis(200);
    loop {
        let left = end.duration_since(vanta_rt::now());
        let ev = match select2(Box::pin(d.next()), Box::pin(sleep(left))).await {
            Either::Left(ev) => ev.unwrap(),
            Either::Right(()) => break,
        };
        log.borrow_mut()
            .push(5000 + vanta_rt::now().as_nanos() % 997);
        match ev {
            FaultEvent::MachineCrash(m) => {
                sleep(Duration::from_millis(1)).await;
                let (p, role) = recover(m);
                start(p, role, Rc::clone(&log));
            }
            FaultEvent::ProcessCrash(p) => {
                sleep(Duration::from_micros(100)).await;
                vanta_rt::restart(p).unwrap();
                start(p, u8::from(p == pb), Rc::clone(&log));
            }
            FaultEvent::Partition { .. } | FaultEvent::Heal { .. } => {}
        }
    }
    let mut out = log.borrow().clone();
    out.extend(sim::fault_counts().iter().map(|(_, n)| n));
    out
}

#[test]
fn every_fault_kind_fires_in_an_integrated_run() {
    let mut total = [0u64; sim::FAULT_KINDS];
    for seed in 0..200 {
        let rt = vanta_rt::Runtime::new(seed, Config::default());
        rt.run(heavy(seed, Some(heavy_cfg()), true)).unwrap();
        for (i, (_, n)) in rt.fault_counts().iter().enumerate() {
            total[i] += n;
        }
    }
    for (k, n) in FaultKind::ALL.iter().zip(total) {
        // Hai loại AZ không có Driver: chỉ harness điều khiển (xem `az_loss_*` và `az_partition_*` bên dưới).
        // Fault đĩa của M3a chỉ có với file trong `disk_fault_prefix`: test ở `disk_faults.rs`.
        if matches!(
            k,
            FaultKind::AzLoss
                | FaultKind::AzPartition
                | FaultKind::Lse
                | FaultKind::MisdirectedWrite
                | FaultKind::DiskFull
                | FaultKind::Pause
        ) {
            continue;
        }
        assert!(n >= 100, "{}: chỉ {n} lần trong 200 seed", k.name());
    }
}

#[test]
fn determinism_with_faults_on_1000_seeds() {
    for seed in 0..1000u64 {
        let a = run_cfg(
            seed,
            Config::default(),
            heavy(seed, Some(heavy_cfg()), true),
        );
        let b = run_cfg(
            seed,
            Config::default(),
            heavy(seed, Some(heavy_cfg()), true),
        );
        assert_eq!(a.digest, b.digest, "seed {seed}: digest lệch");
        assert_eq!(a.value, b.value, "seed {seed}: log/bộ đếm lệch");
        assert_eq!((a.polls, a.end), (b.polls, b.end));
    }
}

#[test]
fn faults_off_leaves_the_digest_untouched() {
    for seed in 0..60u64 {
        let digest = |cfg: Option<FaultConfig>, bug: bool| {
            run_cfg(seed, Config::default(), heavy(seed, cfg, bug)).digest
        };
        let plain = digest(None, false);
        assert_eq!(
            plain,
            digest(Some(FaultConfig::none()), false),
            "seed {seed}: set_faults(none)"
        );
        assert_eq!(
            plain,
            digest(None, true),
            "seed {seed}: buggify!() khi tắt không rút gì"
        );
        assert_eq!(plain, digest(Some(FaultConfig::none()), true));
        assert_ne!(
            plain,
            digest(Some(heavy_cfg()), false),
            "bật fault phải đổi lịch sử"
        );
    }
}
