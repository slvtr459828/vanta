//! Đồng hồ cục bộ: offset + trôi (ppm nguyên); timer nằm trên đồng hồ toàn cục.
#![cfg(vanta_sim)]

mod common;

use common::{on, run_cfg};
use vanta_rt::sim::{self, AzId, create_machine, spawn_process_on};
use vanta_rt::{Clock, Config, Duration, now, sleep};

#[test]
fn offset_and_drift_apply_to_now_and_sleep() {
    run_cfg(1, Config::default(), async {
        let m = create_machine(AzId(0)).unwrap();
        let p = spawn_process_on(m).unwrap();
        let q = spawn_process_on(m).unwrap(); // đồng hồ mặc định
        let clock = Clock::new(1_000_000, 100_000); // +1ms, nhanh 10%
        sim::set_clock(p, clock.offset_ns, clock.drift_ppm).unwrap();
        let g0 = now(); // ROOT: đồng hồ định danh = toàn cục
        let (l0, l1) = on(p, async {
            let l0 = now();
            sleep(Duration::from_millis(11)).await; // 11ms cục bộ
            (l0, now())
        })
        .await
        .unwrap();
        let g1 = now();
        // đồng hồ cục bộ = offset + 1.1 * toàn cục
        assert_eq!(l0, clock.local(g0));
        // 11ms cục bộ = 10ms toàn cục (timer ở thời gian toàn cục); cục bộ trôi đúng 11ms
        assert_eq!((g1 - g0).as_nanos(), 10_000_000);
        assert_eq!((l1 - l0).as_nanos(), 11_000_000);
        // process khác trên cùng machine không bị ảnh hưởng
        assert_eq!(on(q, async { now() }).await.unwrap(), g1);
    });
}

#[test]
fn negative_offset_saturates_at_zero() {
    run_cfg(2, Config::default(), async {
        let m = create_machine(AzId(0)).unwrap();
        let p = spawn_process_on(m).unwrap();
        sim::set_clock(p, -5_000_000_000, 0).unwrap();
        let t = on(p, async { now() }).await.unwrap();
        assert_eq!(t.as_nanos(), 0);
    });
}
