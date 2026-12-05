//! Kiểm RPC (`vanta_kv::rpc`). `framing_survives_any_chunking` chạy ở CẢ HAI backend (sim với fault `Rechunk` ép cao;
//! real: TCP chia/gộp tuỳ ý); CI chạy nó ở build thường bằng `cargo test -p vanta-kv --test rpc`. Các test còn lại
//! cần fault/crash của sim: ở build thường mỗi test tự bỏ qua (cùng cách của `vanta-workload/tests`, vì `vanta-kv`
//! không được chứa `cfg(vanta_sim)`).
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::rc::Rc;

use vanta_io::codec::{DecodeError, Reader, Writer};
use vanta_kv::rpc::{BACKOFF_CAP, Message, RpcClient, RpcError, serve};
use vanta_rt::sim::{self, AzId, FaultConfig, FaultKind, create_machine, spawn_process_on};
use vanta_rt::sync::{Either, oneshot, select2};
use vanta_rt::{
    Config, Duration, IoError, Listener, MachineId, ProcessId, Runtime, SIM_BACKEND, Stream, net,
    sleep, spawn, spawn_in,
};

// ---------------------------------------------------------------- message thử

/// Request và response cùng một kiểu: `delay_ms` là thời gian handler ngủ trước khi echo.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Msg {
    id: u64,
    delay_ms: u32,
    body: Vec<u8>,
}

const KIND_MSG: u16 = 7;

impl Message for Msg {
    fn kind(&self) -> u16 {
        KIND_MSG
    }
    fn encode(&self, w: &mut Writer) {
        w.u64(self.id).u32(self.delay_ms).bytes(&self.body);
    }
    fn decode(kind: u16, r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        if kind != KIND_MSG {
            return Err(DecodeError::BadKind(kind));
        }
        Ok(Msg {
            id: r.u64()?,
            delay_ms: r.u32()?,
            body: r.bytes()?.to_vec(),
        })
    }
}

fn msg(id: u64, len: usize) -> Msg {
    // Nội dung phụ thuộc id: một reply ghép nhầm request sẽ lệch cả id lẫn body.
    let b = u8::try_from(id % 251).expect("< 251");
    Msg {
        id,
        delay_ms: 0,
        body: vec![b; len],
    }
}

async fn echo(m: Msg) -> Msg {
    if m.delay_ms > 0 {
        sleep(Duration::from_millis(u64::from(m.delay_ms))).await;
    }
    Msg { delay_ms: 0, ..m }
}

// ---------------------------------------------------------------- dàn dựng

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// `(machine server, process server, process client)`. Sim: hai machine riêng. Real: mọi thứ là `127.0.0.1`, cùng
/// process.
fn topo() -> (MachineId, ProcessId, ProcessId) {
    if SIM_BACKEND {
        let m = create_machine(AzId(0)).expect("root alive");
        let sp = spawn_process_on(m).expect("up");
        let cp = spawn_process_on(create_machine(AzId(0)).expect("root alive")).expect("up");
        (m, sp, cp)
    } else {
        let p = vanta_rt::current_process().0;
        (MachineId(0), p, p)
    }
}

/// Cổng đầu tiên còn trống từ 38000 (real: trên cả host; sim: cổng riêng từng machine nên luôn là 38000).
fn listen_any() -> (Listener, u16) {
    for port in 38000..=60000 {
        match net::listen(port) {
            Ok(l) => return (l, port),
            Err(IoError::AddrInUse) => {}
            Err(e) => panic!("listen {port}: {e}"),
        }
    }
    panic!("hết cổng");
}

/// Chạy `serve` với handler `echo` trong `sp`; trả cổng.
fn start_server(sp: ProcessId) -> oneshot::Receiver<u16> {
    let (tx, rx) = oneshot::channel();
    spawn_in(sp, async move {
        let (l, port) = listen_any();
        let _ = tx.send(port);
        serve(l, echo).await;
    })
    .expect("process alive");
    rx
}

/// Chạy `f` như một task trong `pid`, trả future chờ kết quả.
fn on<T: 'static>(pid: ProcessId, f: impl Future<Output = T> + 'static) -> oneshot::Receiver<T> {
    let (tx, rx) = oneshot::channel();
    spawn_in(pid, async move {
        let _ = tx.send(f.await);
    })
    .expect("process alive");
    rx
}

fn run<T: 'static>(seed: u64, f: impl Future<Output = T> + 'static) -> vanta_rt::Outcome<T> {
    Runtime::new(seed, Config::default())
        .run(f)
        .expect("no liveness violation")
}

fn faults(f: impl FnOnce(&mut FaultConfig)) {
    let mut c = FaultConfig {
        enabled: true,
        ..FaultConfig::none()
    };
    f(&mut c);
    sim::set_faults(c).expect("root alive");
}

/// `n` call đồng thời (mỗi cái một task trong process hiện tại) trên `c`; kết quả theo thứ tự id.
async fn call_all(
    c: &Rc<RpcClient<Msg, Msg>>,
    reqs: Vec<Msg>,
    timeout: Duration,
) -> Vec<Result<Msg, RpcError>> {
    let mut rxs = Vec::new();
    for m in reqs {
        let (tx, rx) = oneshot::channel();
        let c = Rc::clone(c);
        spawn(async move {
            let _ = tx.send(c.call(&m, timeout).await);
        })
        .expect("process alive");
        rxs.push(rx);
    }
    let mut out = Vec::new();
    for rx in rxs {
        out.push(rx.await.expect("task done"));
    }
    out
}

// ---------------------------------------------------------------- semantics (sim và real)

/// Gửi N frame (kích thước từ rỗng tới > 64 KiB) đồng thời, nhận đúng N reply nguyên vẹn dù khúc bị chia/gộp.
#[test]
fn framing_survives_any_chunking() {
    let sizes = [0usize, 1, 17, 1000, 5000, 70_000];
    for seed in 0..if SIM_BACKEND { 20 } else { 1 } {
        let out = run(seed, async move {
            let (m, sp, cp) = topo();
            if SIM_BACKEND {
                faults(|c| c.rechunk_ppm = 700_000);
            }
            let port = start_server(sp).await.expect("server up");
            let reqs: Vec<Msg> = (0..48).map(|i| msg(i, sizes[i as usize % 6])).collect();
            let want = reqs.clone();
            let got = on(cp, async move {
                let c = Rc::new(RpcClient::<Msg, Msg>::new((m, port)));
                call_all(&c, reqs, Duration::from_secs(5)).await
            })
            .await
            .expect("client done");
            let rechunks = if SIM_BACKEND {
                sim::fault_counts().get(FaultKind::Rechunk)
            } else {
                1
            };
            (want, got, rechunks)
        });
        let (want, got, rechunks) = out.value;
        assert_eq!(got.len(), want.len());
        for (w, g) in want.iter().zip(&got) {
            assert_eq!(g.as_ref(), Ok(w), "seed {seed}");
        }
        assert!(rechunks > 0, "seed {seed}: fault Rechunk không nổ lần nào");
    }
}

// ---------------------------------------------------------------- sim: ba test của plan

/// (1) N frame lớn hai chiều đồng thời qua MỘT kết nối, `SEND_BUF` 64 KiB: không treo. Request và reply đều > 64 KiB,
/// nên cả hai chiều cùng chờ tín dụng; nếu server dispatch inline hoặc reader/writer chung một task thì kẹt.
#[test]
fn big_frames_both_ways_through_one_connection_do_not_hang() {
    if !SIM_BACKEND {
        return;
    }
    const BIG: usize = 100 * 1024; // > SEND_BUF_BYTES (64 KiB)
    for seed in 0..20 {
        let out = run(seed, async move {
            let (m, sp, cp) = topo();
            faults(|c| c.rechunk_ppm = 300_000);
            let port = start_server(sp).await.expect("server up");
            let reqs: Vec<Msg> = (0..32).map(|i| msg(i, BIG)).collect();
            let want = reqs.clone();
            let (got, conns) = on(cp, async move {
                let c = Rc::new(RpcClient::<Msg, Msg>::new((m, port)));
                let got = call_all(&c, reqs, Duration::from_secs(10)).await;
                (got, c.stats().connections)
            })
            .await
            .expect("client done");
            (want, got, conns)
        });
        let (want, got, conns) = out.value;
        for (w, g) in want.iter().zip(&got) {
            assert_eq!(g.as_ref(), Ok(w), "seed {seed}");
        }
        assert_eq!(conns, 1, "seed {seed}: đúng một kết nối cho cả hai chiều");
    }
}

/// (2) Reset giữa chừng rồi reconnect: không reply nào của thế hệ cũ khớp vào request của thế hệ mới. Mỗi request mang
/// id riêng và body suy từ id; một reply ghép nhầm sẽ lệch. Kết nối bị rớt ngẫu nhiên (`conn_drop`), handler chậm ngẫu
/// nhiên để reply bay qua cả lúc reset.
#[test]
fn reset_then_reconnect_never_matches_an_old_reply() {
    if !SIM_BACKEND {
        return;
    }
    let (mut ok, mut gens_total) = (0u64, 0u64);
    for seed in 0..30 {
        let out = run(seed, async move {
            let (m, sp, cp) = topo();
            faults(|c| {
                c.conn_drop_ppm = 30_000;
                c.rechunk_ppm = 300_000;
            });
            let port = start_server(sp).await.expect("server up");
            let (results, conns) = on(cp, async move {
                let c = Rc::new(RpcClient::<Msg, Msg>::new((m, port)));
                let mut workers = Vec::new();
                for w in 0..6u64 {
                    let (tx, rx) = oneshot::channel();
                    let c = Rc::clone(&c);
                    spawn(async move {
                        let mut v = Vec::new();
                        for i in 0..25 {
                            let mut req = msg(w * 1000 + i, 64);
                            req.delay_ms =
                                u32::try_from(vanta_rt::with_rng(Stream::App, |r| r.below(4)))
                                    .expect("< 4");
                            v.push((req.clone(), c.call(&req, ms(100)).await));
                        }
                        let _ = tx.send(v);
                    })
                    .expect("alive");
                    workers.push(rx);
                }
                let mut all = Vec::new();
                for rx in workers {
                    all.extend(rx.await.expect("worker done"));
                }
                // Hết lỗi: tái kết nối phải đưa lại một call thành công.
                sim::set_faults(FaultConfig::none()).expect("root alive");
                sleep(ms(60)).await;
                let last = c.call(&msg(999_999, 8), ms(500)).await;
                all.push((msg(999_999, 8), last));
                (all, c.stats().connections)
            })
            .await
            .expect("client done");
            (results, conns)
        });
        let (results, conns) = out.value;
        gens_total += conns;
        for (req, res) in &results {
            match res {
                Ok(resp) => {
                    assert_eq!(resp.id, req.id, "seed {seed}: reply của request khác");
                    assert_eq!(resp.body, req.body, "seed {seed}");
                    ok += 1;
                }
                Err(RpcError::Unknown | RpcError::NotSent) => {}
            }
        }
        let (last_req, last) = results.last().expect("có kết quả");
        assert_eq!(
            last.as_ref(),
            Ok(last_req),
            "seed {seed}: sau reset + heal phải thành công"
        );
    }
    assert!(ok > 500, "quá ít call thành công: {ok}");
    assert!(
        gens_total > 30 + 30,
        "conn_drop không ép tái kết nối: {gens_total} kết nối cho 30 seed"
    );
}

/// (2b) Crash process server rồi restart (cùng cổng): client tái kết nối, call sau restart thành công, không call nào
/// nhận reply của request khác.
#[test]
fn server_crash_and_restart_reconnects() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..10 {
        let out = run(seed, async move {
            let (m, sp, cp) = topo();
            let port = start_server(sp).await.expect("server up");
            let log = Rc::new(RefCell::new(Vec::new()));
            let l = Rc::clone(&log);
            let client = on(cp, async move {
                let c = RpcClient::<Msg, Msg>::new((m, port));
                for i in 0..120u64 {
                    let mut req = msg(i, 32);
                    req.delay_ms = 2;
                    let r = c.call(&req, ms(80)).await;
                    l.borrow_mut().push((i, r, vanta_rt::now()));
                    sleep(ms(2)).await;
                }
                c.stats()
            });
            sleep(ms(80)).await;
            sim::crash_process(sp).expect("root alive");
            sleep(ms(120)).await; // dài hơn timeout của call: call trong lúc chết phải hết hạn
            vanta_rt::restart(sp).expect("root alive");
            assert_eq!(start_server(sp).await.expect("server back"), port);
            let stats = client.await.expect("client done");
            (log.borrow().clone(), stats)
        });
        let (log, stats) = out.value;
        let mut after_restart_ok = 0;
        for (i, r, _) in &log {
            if let Ok(resp) = r {
                assert_eq!(resp.id, *i, "seed {seed}");
            }
        }
        for (i, r, _) in log.iter().rev().take(20) {
            if r.as_ref().is_ok_and(|x| x.id == *i) {
                after_restart_ok += 1;
            }
        }
        assert!(
            after_restart_ok >= 10,
            "seed {seed}: chỉ {after_restart_ok}/20 call cuối thành công sau restart"
        );
        assert!(stats.connections >= 2, "seed {seed}: {stats:?}");
        assert!(log.iter().any(|(_, r, _)| r.is_err()), "seed {seed}");
    }
}

/// (3) Peer chưa `listen`: `connect` trả `Refused` liên tục. Mọi vòng reconnect đều `sleep(backoff)`: thời gian giả
/// lập tiến, số lần thử và số poll bị chặn trên. Sau đó peer `listen` thì call thành công.
#[test]
fn refused_forever_is_bounded_and_time_advances() {
    if !SIM_BACKEND {
        return;
    }
    let out = run(1, async move {
        let (m, sp, cp) = topo();
        let t0 = vanta_rt::now();
        let (outcomes, attempts, t1) = on(cp, async move {
            let c = RpcClient::<Msg, Msg>::new((m, 38000));
            let mut v = Vec::new();
            for i in 0..20 {
                v.push(c.call(&msg(i, 8), ms(100)).await);
            }
            (v, c.stats().connect_attempts, vanta_rt::now())
        })
        .await
        .expect("client done");
        let port = start_server(sp).await.expect("server up");
        assert_eq!(port, 38000);
        let after = on(cp, async move {
            let c = RpcClient::<Msg, Msg>::new((m, port));
            c.call(&msg(7, 8), ms(500)).await
        })
        .await
        .expect("client done");
        (outcomes, attempts, t1.duration_since(t0), after)
    });
    let (outcomes, attempts, elapsed, after) = out.value;
    assert!(outcomes.iter().all(|r| *r == Err(RpcError::NotSent)));
    assert!(
        elapsed >= Duration::from_secs(2),
        "thời gian giả lập phải tiến: {elapsed:?}"
    );
    // 2 s: ~10 lần đầu tăng dần tới trần, rồi mỗi lần cách nhau [cap/2, cap]; không có chuỗi thử không ngủ.
    let cap = BACKOFF_CAP.as_nanos();
    let (lo, hi) = (
        elapsed.as_nanos() / cap,
        elapsed.as_nanos() / (cap / 2) + 12,
    );
    assert!(
        (lo..=hi).contains(&attempts),
        "{attempts} lần thử trong {elapsed:?}, kỳ vọng {lo}..={hi}"
    );
    assert!(
        out.polls <= 200 * attempts + 2000,
        "{} poll cho {attempts} lần thử",
        out.polls
    );
    assert_eq!(after, Ok(msg(7, 8)));
}

// ---------------------------------------------------------------- sim: outcome

/// `NotSent` chỉ khi chưa byte nào được giao cho `send`; timeout khi `send` đang chờ tín dụng là `Unknown`.
/// Server nhận kết nối nhưng không bao giờ đọc: call 1 (100 KiB) vào buffer gửi, call 2 (100 KiB) kẹt chờ tín dụng,
/// call 3 xếp hàng sau call 2 chưa tới `send`.
#[test]
fn timeout_while_send_waits_for_credit_is_unknown_and_queued_is_not_sent() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..10 {
        let out = run(seed, async move {
            let (m, sp, cp) = topo();
            spawn_in(sp, async {
                let (l, _) = listen_any();
                let c = l.accept().await.expect("accept");
                sleep(Duration::from_secs(60)).await; // giữ kết nối, không đọc
                drop(c);
            })
            .expect("alive");
            sleep(ms(1)).await;
            on(cp, async move {
                let c = Rc::new(RpcClient::<Msg, Msg>::new((m, 38000)));
                while c.stats().connections == 0 {
                    sleep(ms(1)).await;
                }
                let mut rxs = Vec::new();
                for (i, (len, t)) in [(100 * 1024, 500), (100 * 1024, 100), (8, 100)]
                    .into_iter()
                    .enumerate()
                {
                    let (tx, rx) = oneshot::channel();
                    let c = Rc::clone(&c);
                    spawn(async move {
                        let _ = tx.send(c.call(&msg(i as u64, len), ms(t)).await);
                    })
                    .expect("alive");
                    rxs.push(rx);
                    sleep(ms(1)).await; // thứ tự vào hàng đợi: 1, 2, 3
                }
                let mut v = Vec::new();
                for rx in rxs {
                    v.push(rx.await.expect("done"));
                }
                v
            })
            .await
            .expect("client done")
        });
        let r = out.value;
        assert_eq!(
            r[1],
            Err(RpcError::Unknown),
            "seed {seed}: kẹt tín dụng dở dang"
        );
        assert_eq!(r[2], Err(RpcError::NotSent), "seed {seed}: chưa tới send");
        assert_eq!(
            r[0],
            Err(RpcError::Unknown),
            "seed {seed}: đã vào buffer gửi"
        );
    }
}

/// Reply muộn sau timeout bị bỏ và đếm; kết nối vẫn sống vì các call khác vẫn có reply.
#[test]
fn late_reply_after_timeout_is_dropped_and_counted() {
    if !SIM_BACKEND {
        return;
    }
    for seed in 0..10 {
        let out = run(seed, async move {
            let (m, sp, cp) = topo();
            let port = start_server(sp).await.expect("server up");
            on(cp, async move {
                let c = Rc::new(RpcClient::<Msg, Msg>::new((m, port)));
                let slow = {
                    let c = Rc::clone(&c);
                    let (tx, rx) = oneshot::channel();
                    spawn(async move {
                        let mut req = msg(1_000, 8);
                        req.delay_ms = 120;
                        let _ = tx.send(c.call(&req, ms(80)).await);
                    })
                    .expect("alive");
                    rx
                };
                let mut fast_ok = 0;
                for i in 0..20 {
                    if c.call(&msg(i, 8), ms(100)).await == Ok(msg(i, 8)) {
                        fast_ok += 1;
                    }
                    sleep(ms(5)).await;
                }
                let slow = slow.await.expect("done");
                sleep(ms(100)).await; // reply muộn (120 ms) tới trước khi đọc số liệu
                (slow, fast_ok, c.stats())
            })
            .await
            .expect("client done")
        });
        let (slow, fast_ok, stats) = out.value;
        assert_eq!(slow, Err(RpcError::Unknown), "seed {seed}");
        assert_eq!(fast_ok, 20, "seed {seed}");
        assert_eq!(stats.late_replies, 1, "seed {seed}: {stats:?}");
        assert_eq!(stats.connections, 1, "seed {seed}: kết nối không được bỏ");
    }
}

// ---------------------------------------------------------------- sim: sống/chết của kết nối (review M1 phase 02)

/// Server nhận kết nối rồi không bao giờ đọc. Call A vào buffer gửi, call B kẹt chờ tín dụng rồi bị HUỶ (drop future,
/// không phải timeout của `call`): writer vẫn kẹt trong `send`. Không call nào còn sống để phát hiện; watchdog của
/// kết nối phải bỏ nó và tái kết nối, nếu không mọi call sau đó là `NotSent` mãi mãi.
#[test]
fn connection_stuck_after_cancelled_call_is_dropped_and_replaced() {
    if !SIM_BACKEND {
        return;
    }
    let out = run(1, async move {
        let (m, sp, cp) = topo();
        spawn_in(sp, async {
            let (l, _) = listen_any();
            let c = l.accept().await.expect("accept");
            sleep(Duration::from_secs(60)).await; // giữ kết nối, không đọc
            drop(c);
        })
        .expect("alive");
        sleep(ms(1)).await;
        on(cp, async move {
            let c = Rc::new(RpcClient::<Msg, Msg>::new((m, 38000)));
            while c.stats().connections == 0 {
                sleep(ms(1)).await;
            }
            let a = Rc::clone(&c);
            spawn(async move {
                let _ = a.call(&msg(1, 100 * 1024), Duration::from_secs(5)).await;
            })
            .expect("alive");
            sleep(ms(1)).await;
            let cancelled = select2(
                Box::pin(c.call(&msg(2, 100 * 1024), Duration::from_secs(5))),
                Box::pin(sleep(ms(30))),
            )
            .await;
            assert!(matches!(cancelled, Either::Right(())));
            sleep(Duration::from_secs(1)).await;
            c.stats().connections
        })
        .await
        .expect("client done")
    });
    assert!(
        out.value >= 2,
        "kết nối kẹt không bị bỏ: {} kết nối",
        out.value
    );
}

/// Drop `RpcClient` khi `net::connect` còn đang bay: kết nối vừa xong không được rò (server phải thấy nó đóng).
#[test]
fn dropping_client_while_connect_is_in_flight_closes_the_connection() {
    if !SIM_BACKEND {
        return;
    }
    let out = run(1, async move {
        let (m, sp, cp) = topo();
        let seen = on(sp, async {
            let (l, _) = listen_any();
            let c = l.accept().await.expect("accept");
            match select2(Box::pin(c.recv()), Box::pin(sleep(ms(200)))).await {
                Either::Left(r) => r.is_err(),
                Either::Right(()) => false,
            }
        });
        sleep(ms(1)).await;
        on(cp, async move {
            let c = RpcClient::<Msg, Msg>::new((m, 38000));
            sleep(Duration::from_micros(50)).await;
            drop(c);
        })
        .await
        .expect("client done");
        seen.await.expect("server done")
    });
    assert!(out.value, "kết nối của client đã bị drop vẫn mở");
}

/// Long-poll: một call chờ reply lâu (server giữ reply) trong khi nhiều call ngắn hết hạn trên cùng client. Call dài
/// vẫn nhận reply trên đúng kết nối đó: timeout của call ngắn không được giết kết nối.
#[test]
fn long_call_survives_many_short_calls_timing_out() {
    if !SIM_BACKEND {
        return;
    }
    let out = run(1, async move {
        let (m, sp, cp) = topo();
        let port = start_server(sp).await.expect("server up");
        on(cp, async move {
            let c = Rc::new(RpcClient::<Msg, Msg>::new((m, port)));
            let long = {
                let c = Rc::clone(&c);
                let (tx, rx) = oneshot::channel();
                spawn(async move {
                    let mut req = msg(1_000, 8);
                    req.delay_ms = 1500;
                    let _ = tx.send(c.call(&req, Duration::from_secs(3)).await);
                })
                .expect("alive");
                rx
            };
            for i in 0..18 {
                let mut req = msg(i, 8);
                req.delay_ms = 2000;
                let r = c.call(&req, ms(80)).await;
                assert_eq!(r, Err(RpcError::Unknown));
            }
            (long.await.expect("done"), c.stats().connections)
        })
        .await
        .expect("client done")
    });
    let (long, conns) = out.value;
    assert_eq!(
        long,
        Ok(Msg {
            delay_ms: 0,
            ..msg(1_000, 8)
        })
    );
    assert_eq!(conns, 1, "call ngắn hết hạn đã giết kết nối");
}

/// Trần handler đang chạy tính cho CẢ `serve`, không mỗi kết nối: client chết rồi tái kết nối không làm tổng handler
/// vượt trần. Sáu client lần lượt gửi 64 request chậm rồi bị crash; handler của kết nối đã chết vẫn đang chạy.
#[test]
fn server_inflight_cap_is_shared_across_connections() {
    if !SIM_BACKEND {
        return;
    }
    // Trần toàn `serve` ghi cứng ở đây để test không đi theo hằng số của code.
    const CAP: u32 = 256;
    let out = run(1, async move {
        let (m, sp, _) = topo();
        let (cur, peak) = (Rc::new(Cell::new(0u32)), Rc::new(Cell::new(0u32)));
        let (tx, rx) = oneshot::channel();
        let (c2, p2) = (Rc::clone(&cur), Rc::clone(&peak));
        spawn_in(sp, async move {
            let (l, port) = listen_any();
            let _ = tx.send(port);
            serve(l, move |q: Msg| {
                let (cur, peak) = (Rc::clone(&c2), Rc::clone(&p2));
                async move {
                    cur.set(cur.get() + 1);
                    peak.set(peak.get().max(cur.get()));
                    sleep(ms(400)).await;
                    cur.set(cur.get() - 1);
                    q
                }
            })
            .await;
        })
        .expect("alive");
        let port = rx.await.expect("server up");
        for round in 0..6u64 {
            let cp = spawn_process_on(create_machine(AzId(0)).expect("root alive")).expect("up");
            let reqs: Vec<Msg> = (0..64).map(|i| msg(round * 100 + i, 8)).collect();
            let _client = on(cp, async move {
                let c = Rc::new(RpcClient::<Msg, Msg>::new((m, port)));
                call_all(&c, reqs, Duration::from_secs(5)).await
            });
            sleep(ms(30)).await;
            sim::crash_process(cp).expect("root alive");
        }
        sleep(Duration::from_secs(1)).await;
        peak.get()
    });
    assert!(
        out.value <= CAP,
        "{} handler cùng lúc, trần toàn serve là {CAP}",
        out.value
    );
}

/// Peer nhận rồi đóng ngay: không tái kết nối mỗi ~1 ms. Backoff chỉ về 0 sau khi nhận một frame hợp lệ.
#[test]
fn peer_that_accepts_then_closes_does_not_reset_backoff() {
    if !SIM_BACKEND {
        return;
    }
    let out = run(1, async move {
        let (m, sp, cp) = topo();
        spawn_in(sp, async {
            let (l, _) = listen_any();
            while let Ok(c) = l.accept().await {
                drop(c);
            }
        })
        .expect("alive");
        sleep(ms(1)).await;
        on(cp, async move {
            let c = RpcClient::<Msg, Msg>::new((m, 38000));
            sleep(Duration::from_secs(1)).await;
            c.stats().connect_attempts
        })
        .await
        .expect("client done")
    });
    // Trần backoff 20 ms, jitter [10, 20] ms: ~70 lần/giây; 150 chừa dư. Không về 0 thì ~600.
    assert!(out.value <= 150, "{} lần kết nối trong 1 s", out.value);
}

/// Timeout phải lớn hơn `BACKOFF_CAP + CONNECT_TIMEOUT`, nếu không một `call` có thể hết hạn giữa chừng một lần
/// `connect` treo mà chưa thấy lần tái kết nối nào.
#[test]
#[should_panic(expected = "BACKOFF_CAP + CONNECT_TIMEOUT")]
fn call_timeout_not_above_backoff_plus_connect_is_rejected() {
    run(1, async move {
        let c = RpcClient::<Msg, Msg>::new((MachineId(0), 38000));
        let _ = c.call(&msg(1, 1), ms(60)).await;
    });
}
