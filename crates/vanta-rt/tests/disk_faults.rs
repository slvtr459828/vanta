//! Fault đĩa của M3a (`docs/fault-model.md`): sổ fault theo sector, lỗi sector tiềm ẩn, write chuyển hướng, đĩa đầy.
//! Chỉ file có tên bắt đầu `disk_fault_prefix` bị ảnh hưởng và được ghi vào sổ.
#![cfg(vanta_sim)]

mod common;

use common::{on, run_cfg};
use vanta_rt::sim::{
    self, AzId, BadReason, FaultConfig, FaultKind, create_machine, spawn_process_on,
};
use vanta_rt::{Config, IoBuf, MachineId, ProcessId, disk};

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
