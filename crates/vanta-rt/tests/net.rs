//! Hợp đồng mạng của sim không lỗi (docs/net-contract.md).
#![cfg(vanta_sim)]

mod common;

use std::cell::Cell;
use std::rc::Rc;

use common::{on, run_cfg, two_machines};
use vanta_rt::sim::{self, DEFAULT_LINK, Domain, LOOPBACK, Link, SEND_BUF_BYTES, set_link};
use vanta_rt::sync::{Either, select2};
use vanta_rt::{Config, Duration, IoBuf, IoError, net, sleep};

const PORT: u16 = 7;

fn msg(i: u32, len: usize) -> IoBuf {
    let mut b = IoBuf::zeroed(len);
    b[..4].copy_from_slice(&i.to_le_bytes());
    b
}
fn id(b: &IoBuf) -> u32 {
    u32::from_le_bytes(b[..4].try_into().unwrap())
}

#[test]
fn per_connection_order_and_send_ok_is_not_received() {
    for seed in 0..50 {
        run_cfg(seed, Config::default(), async {
            let (m1, p1, _, p2) = two_machines();
            let server = on(p1, async {
                let l = net::listen(PORT).unwrap();
                let c = l.accept().await.unwrap();
                let mut got = Vec::new();
                for _ in 0..100 {
                    got.push(id(&c.recv().await.unwrap()));
                }
                got
            });
            let client = on(p2, async move {
                let c = net::connect((m1, PORT)).await.unwrap();
                for i in 0..100 {
                    let (r, b) = c.send(msg(i, 64)).await;
                    r.unwrap();
                    assert_eq!(b.len(), 64, "buffer trả lại nguyên vẹn");
                }
                // `send` Ok mà bên kia chưa nhận: chưa có gì được giao ngay lúc này
                sleep(Duration::from_millis(1)).await;
            });
            let (got, _) = vanta_rt::sync::join(Box::pin(server), Box::pin(client)).await;
            assert_eq!(got.unwrap(), (0..100).collect::<Vec<_>>());
        });
    }
}

#[test]
fn backpressure_blocks_send_until_peer_reads() {
    run_cfg(1, Config::default(), async {
        let (m1, p1, _, p2) = two_machines();
        let sent = Rc::new(Cell::new(0u32));
        let (tx_go, rx_go) = vanta_rt::sync::oneshot::channel::<()>();
        vanta_rt::spawn_in(p1, async move {
            let l = net::listen(PORT).unwrap();
            let c = l.accept().await.unwrap();
            let _ = rx_go.await; // không đọc cho tới khi được phép (cùng executor, kênh nội bộ cho test)
            for _ in 0..8 {
                let _ = c.recv().await;
            }
            sleep(Duration::from_millis(50)).await;
        })
        .unwrap();
        let s = Rc::clone(&sent);
        vanta_rt::spawn_in(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            for i in 0..8 {
                c.send(msg(i, 16 * 1024)).await.0.unwrap();
                s.set(s.get() + 1);
            }
            sleep(Duration::from_millis(50)).await;
        })
        .unwrap();
        sleep(Duration::from_millis(20)).await;
        assert_eq!(
            sent.get() as usize,
            SEND_BUF_BYTES / (16 * 1024),
            "send phải kẹt khi buffer đầy"
        );
        tx_go.send(()).unwrap();
        sleep(Duration::from_millis(20)).await;
        assert_eq!(sent.get(), 8, "peer đọc thì send chạy tiếp");
    });
}

#[test]
fn process_crash_resets_the_peer() {
    run_cfg(2, Config::default(), async {
        let (m1, p1, _, p2) = two_machines();
        vanta_rt::spawn_in(p1, async {
            let l = net::listen(PORT).unwrap();
            let c = l.accept().await.unwrap();
            let _ = c.recv().await; // nhận một tin rồi bị kill
            sleep(Duration::from_secs(10)).await;
        })
        .unwrap();
        let r = on(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            c.send(msg(1, 64)).await.0.unwrap();
            c.send(msg(2, 64)).await.0.unwrap(); // tin này nằm trong buffer lúc peer chết
            let first = c.recv().await; // chờ reset
            let send_after = c.send(msg(3, 64)).await.0;
            (first.map(|_| ()), send_after)
        });
        sleep(Duration::from_millis(5)).await;
        sim::crash_process(p1).unwrap();
        let (recv, send) = r.await.unwrap();
        assert_eq!(recv, Err(IoError::Reset));
        assert_eq!(send, Err(IoError::Reset));
        // cổng listen được giải phóng: process khởi động lại listen lại được
        vanta_rt::restart(p1).unwrap();
        on(p1, async { net::listen(PORT).map(|_| ()) })
            .await
            .unwrap()
            .unwrap();
    });
}

#[test]
fn graceful_close_delivers_buffered_data_then_closed() {
    run_cfg(3, Config::default(), async {
        let (m1, p1, _, p2) = two_machines();
        vanta_rt::spawn_in(p1, async {
            let l = net::listen(PORT).unwrap();
            let c = l.accept().await.unwrap();
            assert_eq!(c.recv().await.map(|b| id(&b)), Ok(10)); // đọc hết trước khi đóng => Fin, không Rst
            c.send(msg(11, 8)).await.0.unwrap();
        })
        .unwrap();
        let (a, b) = on(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            c.send(msg(10, 8)).await.0.unwrap();
            let a = c.recv().await.map(|b| id(&b));
            let b = c.recv().await.map(|_| ());
            (a, b)
        })
        .await
        .unwrap();
        assert_eq!((a, b), (Ok(11), Err(IoError::Closed)));
    });
}

#[test]
fn connect_refused_when_nobody_listens() {
    run_cfg(4, Config::default(), async {
        let (m1, _, _, p2) = two_machines();
        let r = on(p2, async move { net::connect((m1, 99)).await.map(|_| ()) })
            .await
            .unwrap();
        assert_eq!(r, Err(IoError::Refused));
    });
}

#[test]
fn machine_crash_is_silent_recv_ends_only_by_timeout() {
    run_cfg(5, Config::default(), async {
        let (m1, p1, _, p2) = two_machines();
        vanta_rt::spawn_in(p1, async {
            let l = net::listen(PORT).unwrap();
            let c = l.accept().await.unwrap();
            sleep(Duration::from_secs(100)).await;
            drop(c);
        })
        .unwrap();
        let r = on(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            c.send(msg(1, 64)).await.0.unwrap();
            // chờ lâu hơn mọi trễ của hạ tầng: im lặng tuyệt đối, không reset, không đóng
            let first = select2(Box::pin(c.recv()), Box::pin(sleep(Duration::from_secs(5)))).await;
            let timed_out = matches!(first, Either::Right(()));
            // send vẫn Ok (vào buffer), không lỗi, cho tới khi buffer đầy
            let send_ok = c.send(msg(2, 64)).await.0.is_ok();
            // connect mới tới machine mất điện cũng không bao giờ xong
            let c2 = select2(
                Box::pin(net::connect((m1, PORT))),
                Box::pin(sleep(Duration::from_secs(5))),
            )
            .await;
            (timed_out, send_ok, matches!(c2, Either::Right(())))
        });
        sleep(Duration::from_millis(5)).await;
        sim::crash_machine(m1).unwrap();
        assert_eq!(r.await.unwrap(), (true, true, true));
    });
}

#[test]
fn machine_crash_backpressure_fills_then_send_blocks() {
    run_cfg(6, Config::default(), async {
        let (m1, p1, _, p2) = two_machines();
        vanta_rt::spawn_in(p1, async {
            let l = net::listen(PORT).unwrap();
            let _c = l.accept().await.unwrap();
            sleep(Duration::from_secs(100)).await;
        })
        .unwrap();
        let blocked = on(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            sleep(Duration::from_millis(5)).await; // sau khi machine kia mất điện
            let mut n = 0;
            loop {
                let step = select2(
                    Box::pin(c.send(msg(n, 16 * 1024))),
                    Box::pin(sleep(Duration::from_secs(1))),
                )
                .await;
                match step {
                    Either::Left((r, _)) => {
                        r.unwrap();
                        n += 1;
                    }
                    Either::Right(()) => return n,
                }
            }
        });
        sleep(Duration::from_millis(2)).await;
        sim::crash_machine(m1).unwrap();
        // tín dụng không bao giờ được trả => send kẹt đúng ở giới hạn buffer
        assert_eq!(
            blocked.await.unwrap() as usize,
            SEND_BUF_BYTES / (16 * 1024)
        );
    });
}

#[test]
fn partition_default_none_loopback_never_partitioned() {
    run_cfg(7, Config::default(), async {
        let (m1, p1, m2, p2) = two_machines();
        assert_eq!(sim::link_between(m1, m2), DEFAULT_LINK);
        assert!(!sim::link_between(m1, m2).partitioned);
        assert_eq!(sim::link_between(m1, m1), LOOPBACK);
        let cut = Link {
            partitioned: true,
            ..DEFAULT_LINK
        };
        set_link(Domain::Machine(m1), Domain::Machine(m2), cut).unwrap();
        set_link(Domain::Machine(m1), Domain::Machine(m1), cut).unwrap(); // bị bỏ qua: loopback
        assert!(sim::link_between(m1, m2).partitioned);
        assert!(
            !sim::link_between(m2, m1).partitioned,
            "định nghĩa theo từng chiều"
        );
        assert_eq!(sim::link_between(m1, m1), LOOPBACK);
        // loopback trong m1 vẫn chạy bình thường dù đã "cắt" (m1, m1)
        let ok = on(p1, async move {
            let l = net::listen(PORT).unwrap();
            let srv = vanta_rt::spawn(async move {
                let c = l.accept().await.unwrap();
                let b = c.recv().await.unwrap();
                c.send(b).await.0.unwrap();
                sleep(Duration::from_millis(1)).await;
            });
            srv.unwrap();
            let c = net::connect((m1, PORT)).await.unwrap();
            c.send(msg(5, 8)).await.0.unwrap();
            c.recv().await.map(|b| id(&b))
        })
        .await
        .unwrap();
        assert_eq!(ok, Ok(5));
        // m2 -> m1 đi được; m1 -> m2 bị cắt: connect không bao giờ xong
        let r = on(p1, async move {
            select2(
                Box::pin(net::connect((m2, PORT))),
                Box::pin(sleep(Duration::from_secs(1))),
            )
            .await
        })
        .await
        .unwrap();
        assert!(matches!(r, Either::Right(())));
        let _ = p2;
    });
}

#[test]
fn partitioned_data_never_arrives() {
    run_cfg(8, Config::default(), async {
        let (m1, p1, m2, p2) = two_machines();
        vanta_rt::spawn_in(p1, async {
            let l = net::listen(PORT).unwrap();
            let c = l.accept().await.unwrap();
            while let Ok(b) = c.recv().await {
                let _ = c.send(b).await; // echo
            }
        })
        .unwrap();
        let r = on(p2, async move {
            let c = net::connect((m1, PORT)).await.unwrap();
            c.send(msg(1, 8)).await.0.unwrap();
            let first = c.recv().await.map(|b| id(&b)); // chưa cắt: về bình thường
            sleep(Duration::from_millis(10)).await; // ROOT cắt m1 -> m2 ở mốc 5ms
            c.send(msg(2, 8)).await.0.unwrap();
            let second = select2(Box::pin(c.recv()), Box::pin(sleep(Duration::from_secs(1)))).await;
            (first, matches!(second, Either::Right(())))
        });
        sleep(Duration::from_millis(5)).await;
        let cut = Link {
            partitioned: true,
            ..DEFAULT_LINK
        };
        set_link(Domain::Machine(m1), Domain::Machine(m2), cut).unwrap();
        assert_eq!(
            r.await.unwrap(),
            (Ok(1), true),
            "echo thứ hai bị partition chặn, recv chỉ kết thúc nhờ timeout"
        );
    });
}
