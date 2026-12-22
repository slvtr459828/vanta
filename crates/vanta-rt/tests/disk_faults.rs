//! Fault đĩa của M3a (`docs/fault-model.md`): sổ fault theo sector, lỗi sector tiềm ẩn, write chuyển hướng, đĩa đầy.
//! Chỉ file có tên bắt đầu `disk_fault_prefix` bị ảnh hưởng và được ghi vào sổ.
#![cfg(vanta_sim)]

mod common;

use common::{on, run_cfg};
use vanta_rt::sim::{
    self, AzId, BadReason, Driver, FaultConfig, FaultKind, Targets, create_machine,
    spawn_process_on,
};
use vanta_rt::{Config, Duration, IoBuf, IoError, MachineId, ProcessId, disk, now, sleep};

const SECTOR: u64 = 512;

fn machine() -> (MachineId, ProcessId) {
    let m = create_machine(AzId(0)).unwrap();
    (m, spawn_process_on(m).unwrap())
}

fn pat(len: usize, b: u8) -> IoBuf {
    IoBuf::from_slice(&vec![b; len])
}

fn count(k: FaultKind) -> u64 {
    sim::fault_counts().get(k)
}

/// Mở `name`, đặt kích thước `blocks` sector và sync (nền toàn số 0 bền vững), tên đã `sync_dir`.
async fn durable_file(name: &str, blocks: u64) -> disk::File {
    let f = disk::open(name, true).unwrap();
    disk::sync_dir().unwrap();
    f.set_len(blocks * SECTOR).unwrap();
    f.sync().await.unwrap();
    f
}

#[test]
fn ledger_records_bit_flip_and_torn_writes_of_scoped_files_only() {
    let mut torn_seeds = 0;
    for seed in 0..40 {
        let torn = run_cfg(seed, Config::default(), async move {
            sim::set_faults(FaultConfig {
                enabled: true,
                survive_ppm: 500_000,
                torn_ppm: 1_000_000,
                bitflip_ppm: 1_000_000,
                disk_fault_prefix: "eng-",
                ..FaultConfig::none()
            })
            .unwrap();
            let (m, p) = machine();
            on(p, async {
                let eng = durable_file("eng-a", 8).await;
                let log = durable_file("log-a", 8).await;
                let _ = log;
                eng.write_at(pat(8 * SECTOR as usize, 5), 0)
                    .await
                    .0
                    .unwrap();
            })
            .await
            .unwrap();
            sim::crash_machine(m).unwrap();

            let eng = sim::disk_bad_sectors(m, "eng-a");
            let torn: Vec<u64> = eng
                .iter()
                .filter(|b| b.reason == BadReason::Torn)
                .map(|b| b.sector)
                .collect();
            let flips: Vec<_> = eng
                .iter()
                .filter(|b| b.reason == BadReason::BitFlip)
                .collect();
            if count(FaultKind::TornWrite) > 0 {
                assert_eq!(torn, (0..8).collect::<Vec<_>>(), "seed {seed}");
                assert!(sim::disk_damaged(m, "eng-a", 0, 8 * SECTOR));
            } else {
                assert!(torn.is_empty(), "seed {seed}");
            }
            // Mỗi file có dữ liệu bền vững bị lật đúng một bit (ppm = 100%): sổ có đúng một sector, offset thật.
            assert_eq!(flips.len(), 1, "seed {seed}");
            assert!(flips[0].sector < 8 && flips[0].off == flips[0].sector * SECTOR);
            assert!(sim::disk_flipped(m, "eng-a"));
            assert!(sim::disk_damaged(
                m,
                "eng-a",
                flips[0].off,
                flips[0].off + 1
            ));
            // log-a: cùng fault xảy ra nhưng ngoài phạm vi nên sổ không ghi
            assert!(sim::disk_flipped(m, "log-a"));
            assert!(sim::disk_bad_sectors(m, "log-a").is_empty());
            assert!(!sim::disk_damaged(m, "log-a", 0, 8 * SECTOR));
            assert!(sim::disk_bad_sectors(m, "chua-co").is_empty());
            count(FaultKind::TornWrite) > 0
        })
        .value;
        torn_seeds += u32::from(torn);
    }
    assert!(torn_seeds > 5, "chỉ {torn_seeds}/40 seed có write bị xé");
}

// ---------------------------------------------------------------- lỗi sector tiềm ẩn

fn lse_cfg(prefix: &'static str) -> FaultConfig {
    FaultConfig {
        enabled: true,
        lse_ppm: 1_000_000,
        disk_fault_prefix: prefix,
        ..FaultConfig::none()
    }
}

#[test]
fn lse_appears_at_crash_fails_reads_with_eio_and_heals_on_full_overwrite() {
    for seed in 0..20 {
        run_cfg(seed, Config::default(), async move {
            sim::set_faults(lse_cfg("eng-")).unwrap();
            let (m, p) = machine();
            on(p, async move {
                let eng = disk::open("eng-a", true).unwrap();
                let log = disk::open("log-a", true).unwrap();
                disk::sync_dir().unwrap();
                for f in [&eng, &log] {
                    f.write_at(pat(8 * SECTOR as usize, 5), 0).await.0.unwrap();
                    f.sync().await.unwrap();
                }
                // Không có LSE tự phát lúc máy chạy.
                assert_eq!(count(FaultKind::Lse), 0);
                let (r, _) = eng.read_at(IoBuf::zeroed(8 * SECTOR as usize), 0).await;
                assert_eq!(r, Ok(8 * SECTOR as usize));
            })
            .await
            .unwrap();
            sim::crash_machine(m).unwrap();
            sim::restart_machine(m).unwrap();
            let p = spawn_process_on(m).unwrap();
            on(p, async move {
                assert_eq!(count(FaultKind::Lse), 1, "chỉ eng-a trong phạm vi");
                let bad = sim::disk_bad_sectors(m, "eng-a");
                assert_eq!(bad.len(), 1);
                assert_eq!(bad[0].reason, BadReason::Lse);
                assert!(sim::disk_bad_sectors(m, "log-a").is_empty());
                let s = bad[0].sector;
                let eng = disk::open("eng-a", false).unwrap();
                let log = disk::open("log-a", false).unwrap();
                // đọc trùm sector hỏng: lỗi, không phải số byte
                let (r, _) = eng.read_at(IoBuf::zeroed(8 * SECTOR as usize), 0).await;
                assert_eq!(r, Err(IoError::Io(5)), "seed {seed}");
                let (r, _) = eng.read_at(IoBuf::zeroed(1), s * SECTOR + 7).await;
                assert_eq!(r, Err(IoError::Io(5)));
                // vùng không chạm sector hỏng đọc bình thường
                let other = (s + 1) % 8;
                let (r, b) = eng
                    .read_at(IoBuf::zeroed(SECTOR as usize), other * SECTOR)
                    .await;
                assert_eq!(r, Ok(SECTOR as usize));
                assert!(b.iter().all(|&x| x == 5));
                // file ngoài phạm vi: đọc được
                let (r, _) = log.read_at(IoBuf::zeroed(8 * SECTOR as usize), 0).await;
                assert_eq!(r, Ok(8 * SECTOR as usize));
                // ghi một phần: vẫn hỏng. ghi trọn sector: hết
                eng.write_at(pat(100, 9), s * SECTOR).await.0.unwrap();
                let (r, _) = eng.read_at(IoBuf::zeroed(1), s * SECTOR).await;
                assert_eq!(r, Err(IoError::Io(5)));
                eng.write_at(pat(SECTOR as usize, 9), s * SECTOR)
                    .await
                    .0
                    .unwrap();
                let (r, b) = eng
                    .read_at(IoBuf::zeroed(SECTOR as usize), s * SECTOR)
                    .await;
                assert_eq!(r, Ok(SECTOR as usize));
                assert!(b.iter().all(|&x| x == 9));
                assert!(sim::disk_bad_sectors(m, "eng-a").is_empty());
            })
            .await
            .unwrap();
        });
    }
}

#[test]
fn lse_needs_enabled_a_prefix_and_a_crash() {
    for (cfg, name) in [
        (lse_cfg(""), "không tiền tố"),
        (
            FaultConfig {
                enabled: false,
                ..lse_cfg("eng-")
            },
            "tắt fault",
        ),
    ] {
        run_cfg(1, Config::default(), async move {
            sim::set_faults(cfg).unwrap();
            let (m, p) = machine();
            on(p, async {
                let f = disk::open("eng-a", true).unwrap();
                disk::sync_dir().unwrap();
                f.write_at(pat(4096, 5), 0).await.0.unwrap();
                f.sync().await.unwrap();
            })
            .await
            .unwrap();
            sim::crash_machine(m).unwrap();
            assert_eq!(count(FaultKind::Lse), 0, "{name}");
            assert!(sim::disk_bad_sectors(m, "eng-a").is_empty(), "{name}");
        });
    }
}

// ---------------------------------------------------------------- write chuyển hướng

#[test]
fn misdirected_page_write_lands_on_another_page_and_is_recorded() {
    const PAGE: usize = 4096;
    let mut hit = 0;
    for seed in 0..30 {
        let hit_here = run_cfg(seed, Config::default(), async move {
            let cfg = FaultConfig {
                enabled: true,
                misdirect_ppm: 1_000_000,
                disk_fault_prefix: "eng-",
                ..FaultConfig::none()
            };
            sim::set_faults(cfg).unwrap();
            let (m, p) = machine();
            on(p, async move {
                let eng = disk::open("eng-a", true).unwrap();
                let log = disk::open("log-a", true).unwrap();
                eng.set_len(8 * PAGE as u64).unwrap();
                log.set_len(8 * PAGE as u64).unwrap();
                // file ngoài phạm vi: không bao giờ chuyển hướng
                log.write_at(pat(PAGE, 7), 3 * PAGE as u64).await.0.unwrap();
                assert_eq!(count(FaultKind::MisdirectedWrite), 0);
                let (_, b) = log.read_at(IoBuf::zeroed(PAGE), 3 * PAGE as u64).await;
                assert!(b.iter().all(|&x| x == 7));
                // page chuyển hướng: nạn nhân là một page khác (căn 4096), đích giữ số 0
                eng.write_at(pat(PAGE, 9), 3 * PAGE as u64).await.0.unwrap();
                assert_eq!(count(FaultKind::MisdirectedWrite), 1);
                let mut landed = Vec::new();
                for i in 0..8u64 {
                    let (r, b) = eng.read_at(IoBuf::zeroed(PAGE), i * PAGE as u64).await;
                    assert_eq!(r, Ok(PAGE));
                    if b.iter().all(|&x| x == 9) {
                        landed.push(i);
                    } else {
                        assert!(b.iter().all(|&x| x == 0));
                    }
                }
                assert_eq!(landed.len(), 1, "seed {seed}");
                assert_ne!(landed[0], 3, "lost write: đích giữ dữ liệu cũ");
                let bad = sim::disk_bad_sectors(m, "eng-a");
                let of = |r| {
                    bad.iter()
                        .filter(|b| b.reason == r)
                        .map(|b| b.off)
                        .collect::<Vec<_>>()
                };
                let per_page = PAGE as u64 / SECTOR;
                let victim = of(BadReason::MisdirectVictim);
                let target = of(BadReason::MisdirectTarget);
                assert_eq!(victim.len() as u64, per_page);
                assert_eq!(victim[0], landed[0] * PAGE as u64);
                assert_eq!(target.len() as u64, per_page);
                assert_eq!(target[0], 3 * PAGE as u64);
                assert!(sim::disk_damaged(
                    m,
                    "eng-a",
                    3 * PAGE as u64,
                    3 * PAGE as u64 + 1
                ));
                // ghi lại đúng chỗ đích (tắt chuyển hướng): đích hết hỏng, nạn nhân còn
                let off = FaultConfig {
                    misdirect_ppm: 0,
                    ..cfg
                };
                sim::set_faults(off).unwrap();
                eng.write_at(pat(PAGE, 9), 3 * PAGE as u64).await.0.unwrap();
                assert_eq!(count(FaultKind::MisdirectedWrite), 1);
                assert!(!sim::disk_damaged(
                    m,
                    "eng-a",
                    3 * PAGE as u64,
                    4 * PAGE as u64
                ));
                assert!(sim::disk_damaged(
                    m,
                    "eng-a",
                    landed[0] * PAGE as u64,
                    (landed[0] + 1) * PAGE as u64
                ));
                // write không căn page: đích căn sector, khác chỗ đúng
                sim::set_faults(cfg).unwrap();
                eng.write_at(pat(1000, 3), 700).await.0.unwrap();
                assert_eq!(count(FaultKind::MisdirectedWrite), 2);
                true
            })
            .await
            .unwrap()
        })
        .value;
        hit += u32::from(hit_here);
    }
    assert_eq!(hit, 30);
}

#[test]
fn misdirected_write_with_no_room_elsewhere_is_left_alone() {
    run_cfg(1, Config::default(), async {
        sim::set_faults(FaultConfig {
            enabled: true,
            misdirect_ppm: 1_000_000,
            disk_fault_prefix: "eng-",
            ..FaultConfig::none()
        })
        .unwrap();
        let (_, p) = machine();
        on(p, async {
            let f = disk::open("eng-a", true).unwrap();
            // file mới dài đúng một page: chỉ có một ô căn page, chính là chỗ đúng
            f.set_len(4096).unwrap();
            f.write_at(pat(4096, 4), 0).await.0.unwrap();
            // write dài hơn file (nối dài): không có chỗ nào trong [0, len)
            f.write_at(pat(8192, 4), 0).await.0.unwrap();
            assert_eq!(count(FaultKind::MisdirectedWrite), 0);
        })
        .await
        .unwrap();
    });
}

// ---------------------------------------------------------------- đĩa đầy

fn full_cfg() -> FaultConfig {
    FaultConfig {
        enabled: true,
        disk_fault_prefix: "eng-",
        disk_full_every: Duration::from_millis(2),
        disk_full_len: Duration::from_millis(3),
        ..FaultConfig::none()
    }
}

#[test]
fn disk_full_rejects_growth_synchronously_inside_logged_spans_only() {
    let mut rejected_seeds = 0;
    for seed in 0..12 {
        let (nospace, ok_after) = run_cfg(seed, Config::default(), async move {
            sim::set_faults(full_cfg()).unwrap();
            let (m, p) = machine();
            let mut drv = Driver::new(
                full_cfg(),
                Targets {
                    machines: vec![m],
                    processes: vec![],
                },
            );
            vanta_rt::spawn(async move {
                let _ = drv.next().await; // Driver tự phục hồi đĩa đầy: không trả sự kiện nào
            })
            .unwrap();
            on(p, async move {
                let eng = disk::open("eng-a", true).unwrap();
                let log = disk::open("log-a", true).unwrap();
                let (mut nospace, mut ok_after) = (0, false);
                let mut rejects = Vec::new();
                for i in 0..300 {
                    let len = eng.len().unwrap();
                    let t0 = now();
                    let (r, buf) = eng.write_at(pat(4096, 1), len).await;
                    assert_eq!(buf.len(), 4096);
                    match r {
                        Err(IoError::NoSpace) => {
                            // từ chối đồng bộ: không byte nào được ghi, file không dài ra
                            assert_eq!(eng.len().unwrap(), len);
                            assert_eq!(eng.set_len(len + 4096), Err(IoError::NoSpace));
                            assert_eq!(eng.len().unwrap(), len);
                            rejects.push((t0, now()));
                            nospace += 1;
                        }
                        Ok(n) => {
                            assert_eq!(n, 4096);
                            ok_after |= nospace > 0;
                        }
                        Err(e) => panic!("seed {seed}: {e:?}"),
                    }
                    // file ngoài phạm vi và thu nhỏ luôn được
                    log.write_at(pat(4096, 2), i * 4096).await.0.unwrap();
                    eng.set_len(eng.len().unwrap()).unwrap();
                    sleep(Duration::from_micros(150)).await;
                }
                // mọi lần NoSpace nằm trong một khoảng đầy đã ghi sổ
                let log = sim::disk_full_log(m);
                for (a, b) in rejects {
                    assert!(
                        log.iter()
                            .any(|s| s.start <= b && s.end.is_none_or(|e| a <= e)),
                        "seed {seed}: NoSpace ngoài khoảng đầy"
                    );
                }
                assert!(log.iter().all(|s| s.end.is_none_or(|e| s.start <= e)));
                (nospace, ok_after)
            })
            .await
            .unwrap()
        })
        .value;
        rejected_seeds += u32::from(nospace > 0);
        assert!(
            nospace == 0 || ok_after,
            "seed {seed}: đĩa không có chỗ lại sau khoảng đầy"
        );
    }
    assert!(
        rejected_seeds >= 8,
        "chỉ {rejected_seeds}/12 seed gặp NoSpace"
    );
}

#[test]
fn stop_scheduling_gives_the_space_back_at_once() {
    run_cfg(3, Config::default(), async {
        let cfg = FaultConfig {
            disk_full_every: Duration::from_micros(10),
            disk_full_len: Duration::from_secs(1),
            ..full_cfg()
        };
        sim::set_faults(cfg).unwrap();
        let (m, p) = machine();
        let mut drv = Driver::new(
            cfg,
            Targets {
                machines: vec![m],
                processes: vec![],
            },
        );
        let f = on(p, async { disk::open("eng-a", true).unwrap() });
        let drv_task = async {
            // chạy driver tới khi đĩa đầy
            let _ = vanta_rt::sync::select2(
                Box::pin(drv.next()),
                Box::pin(sleep(Duration::from_millis(1))),
            )
            .await;
        };
        drv_task.await;
        assert_eq!(count(FaultKind::DiskFull), 1);
        assert!(sim::disk_full_log(m)[0].end.is_none());
        drv.stop_scheduling();
        assert!(sim::disk_full_log(m)[0].end.is_some());
        let f = f.await.unwrap();
        f.set_len(1 << 20).unwrap(); // có chỗ lại
    });
}

// ---------------------------------------------------------------- sổ chỉ quan sát

/// Bật sổ (`disk_fault_prefix`) với mọi núm mới bằng 0 không đổi digest: sổ không rút số ngẫu nhiên và không băm gì.
#[test]
fn ledger_does_not_change_the_digest() {
    for seed in 0..20 {
        let digest = |prefix: &'static str| {
            run_cfg(seed, Config::default(), async move {
                sim::set_faults(FaultConfig {
                    enabled: true,
                    survive_ppm: 500_000,
                    torn_ppm: 700_000,
                    bitflip_ppm: 600_000,
                    sync_error_ppm: 50_000,
                    disk_fault_prefix: prefix,
                    ..FaultConfig::none()
                })
                .unwrap();
                let (m, p) = machine();
                for round in 0..3u8 {
                    let _ = on(p, async move {
                        let f = disk::open("eng-a", true).unwrap();
                        disk::sync_dir().unwrap();
                        for i in 0..6u64 {
                            let _ = f.write_at(pat(2048, round), i * 1024).await;
                        }
                        let _ = f.sync().await;
                        let _ = f.write_at(pat(4096, 9), 512).await;
                    })
                    .await;
                    sim::crash_machine(m).unwrap();
                    sim::restart_machine(m).unwrap();
                    vanta_rt::restart(p).unwrap();
                }
            })
            .digest
        };
        assert_eq!(digest(""), digest("eng-"), "seed {seed}");
    }
}
