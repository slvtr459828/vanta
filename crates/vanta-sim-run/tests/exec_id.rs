//! `exec_id` phải duy nhất giữa các thread (vsim chạy một thread mỗi seed). Nằm ở crate miễn trừ vì vanta-rt cấm thread
//! (và không có `cfg(vanta_sim)` ở đây: `Runtime` chạy ở cả hai cấu hình).

use std::future::poll_fn;
use std::task::{Poll, Waker};
use std::thread;

use vanta_rt::{Config, Runtime};

/// Waker của executor ở thread 1, đánh thức từ TRONG một `run()` ở thread 2: phải dính `assert!` cứng. Nếu id đếm
/// theo thread, hai executor cùng id 1 và lời đánh thức này lọt qua, đánh thức nhầm task của executor thread 2.
#[test]
fn waker_from_another_threads_executor_hits_the_hard_assert() {
    let w: Waker = thread::spawn(|| {
        Runtime::new(1, Config::default())
            .run(poll_fn(|cx| Poll::Ready(cx.waker().clone())))
            .expect("run 1")
            .value
    })
    .join()
    .expect("thread 1");
    let r = thread::spawn(move || {
        let _ = Runtime::new(2, Config::default()).run(async move {
            w.wake_by_ref();
        });
    })
    .join();
    let msg = r.expect_err("wake chéo thread phải panic");
    let msg = msg
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| msg.downcast_ref::<&str>().copied())
        .unwrap_or("");
    assert!(msg.contains("waker woken outside"), "panic lạ: {msg}");
}
