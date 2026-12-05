//! Cùng seed => cùng digest và cùng kết quả, trên workload trộn đĩa + mạng + crash + đồng hồ lệch.
#![cfg(vanta_sim)]

mod common;

use common::{on, run_cfg};
use vanta_rt::sim::{self, AzId, create_machine, spawn_process_on};
use vanta_rt::sync::{Either, select2};
use vanta_rt::{Config, Duration, IoBuf, Stream, disk, net, sleep};

const PORT: u16 = 9;

/// Server (machine A): nhận tin, ghi vào file, sync mỗi 3 tin, trả ack. Client (machine B): gửi 10 tin có nội
/// dung theo seed, đợi ack có timeout. Seed % 3 == 0: mất điện machine A giữa chừng, bật lại, đọc file bền vững.
/// Seed % 3 == 1: crash process client giữa chừng. Trả bản tóm tắt để so sánh giữa hai lần chạy.
async fn workload(seed: u64) -> Vec<u64> {
    let a = create_machine(AzId(0)).unwrap();
    let srv = spawn_process_on(a).unwrap();
    let b = create_machine(AzId(0)).unwrap();
    let cli = spawn_process_on(b).unwrap();
    sim::set_clock(cli, 12_345, i32::try_from(seed % 2000).unwrap() - 1000).unwrap();

    vanta_rt::spawn_in(srv, async {
        let f = disk::open("log", true).unwrap();
        disk::sync_dir().unwrap();
        let l = net::listen(PORT).unwrap();
        let c = l.accept().await.unwrap();
        let mut n = 0u64;
        while let Ok(m) = c.recv().await {
            f.write_at(m, n * 512).await.0.unwrap();
            n += 1;
            if n.is_multiple_of(3) {
                f.sync().await.unwrap();
            }
            c.send(IoBuf::from_slice(&n.to_le_bytes())).await.0.unwrap();
        }
    })
    .unwrap();
    let acks = on(cli, async move {
        let c = net::connect((a, PORT)).await.unwrap();
        let mut acks = 0u64;
        for i in 0..10u64 {
            let r = vanta_rt::with_rng(Stream::App, |r| r.next_u64());
            let mut buf = IoBuf::zeroed(512);
            buf[..8].copy_from_slice(&(r ^ i).to_le_bytes());
            if c.send(buf).await.0.is_err() {
                break;
            }
            let rx = select2(
                Box::pin(c.recv()),
                Box::pin(sleep(Duration::from_millis(3))),
            )
            .await;
            if matches!(rx, Either::Left(Ok(_))) {
                acks += 1;
            }
        }
        acks
    });
    let mut out = Vec::new();
    match seed % 3 {
        0 => {
            sleep(Duration::from_micros(3000 + seed % 3000)).await;
            sim::crash_machine(a).unwrap();
            sim::restart_machine(a).unwrap();
            vanta_rt::restart(srv).unwrap();
            let durable = on(srv, async {
                let f = disk::open("log", false).unwrap();
                let (r, b) = f.read_at(IoBuf::zeroed(10 * 512), 0).await;
                let n = r.unwrap();
                let mut h = n as u64;
                for x in b[..n].iter() {
                    h = h.wrapping_mul(31).wrapping_add(u64::from(*x));
                }
                (f.len().unwrap(), h)
            })
            .await;
            let (len, h) = durable.unwrap();
            out.extend([len, h]);
        }
        1 => {
            sleep(Duration::from_micros(2000 + seed % 2500)).await;
            sim::crash_process(cli).unwrap();
        }
        _ => {}
    }
    out.push(acks.await.unwrap_or(u64::MAX));
    out.push(vanta_rt::now().as_nanos());
    out
}

#[test]
fn same_seed_same_digest_mixed_disk_net_workload() {
    for seed in 0..1000u64 {
        let a = run_cfg(seed, Config::default(), workload(seed));
        let b = run_cfg(seed, Config::default(), workload(seed));
        assert_eq!(a.digest, b.digest, "seed {seed}");
        assert_eq!(a.value, b.value, "seed {seed}");
        assert_eq!((a.polls, a.end), (b.polls, b.end), "seed {seed}");
    }
    // seed khác => digest khác (digest không suy biến)
    let d0 = run_cfg(0, Config::default(), workload(0)).digest;
    let d3 = run_cfg(3, Config::default(), workload(3)).digest;
    assert_ne!(d0, d3);
}

#[test]
fn mixed_workload_exercises_the_interesting_paths() {
    // Bằng chứng workload không tầm thường: có seed mà dữ liệu bền vững bị cắt (sync mỗi 3 tin) và có seed
    // client bị crash giữa chừng (task bị kill, acks = u64::MAX).
    let (mut partial, mut cut_client) = (false, false);
    for seed in 0..60u64 {
        let v = run_cfg(seed, Config::default(), workload(seed)).value;
        match seed % 3 {
            0 => partial |= v[0] < 10 * 512 && v[0] > 0,
            1 => cut_client |= v[0] == u64::MAX,
            _ => {}
        }
    }
    assert!(partial, "không seed nào để lại file bền vững bị cắt");
    assert!(cut_client, "không seed nào crash client giữa chừng");
}
