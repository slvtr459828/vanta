//! Bộ test semantics CHUNG: một file, hai backend (sim không lỗi với `--cfg vanta_sim`, real ở build thường).
//! Chỉ dùng API facade; phần phụ thuộc backend gói trong module `h`. Hợp đồng: docs/disk-contract.md, net-contract.md.
//! Không dựa vào ranh giới `recv` (TCP chia/gộp tuỳ ý) và không dựa vào việc write đã bị drop có đáp xuống hay không.
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

use vanta_rt::sync::{Either, oneshot, select2};
use vanta_rt::{Config, Conn, Duration, IoBuf, IoError, Runtime, disk, net, now, sleep, spawn};

#[cfg(vanta_sim)]
mod h {
    use super::*;

    pub struct Env;
    pub fn env(_tag: &str) -> Env {
        Env
    }
    pub fn port() -> u16 {
        7000
    }
    pub fn ops_live() -> usize {
        vanta_rt::sim::io_ops_live()
    }
    pub fn run<T: 'static>(_e: Env, f: impl Future<Output = T> + 'static) -> T {
        Runtime::new(1, Config::default())
            .run(f)
            .expect("no liveness violation")
            .value
    }
}

#[cfg(not(vanta_sim))]
mod h {
    use super::*;

    pub struct Env(std::path::PathBuf);
    impl Drop for Env {
        fn drop(&mut self) {
            vanta_rt_real::testkit::remove_dir(&self.0);
        }
    }
    pub fn env(tag: &str) -> Env {
        Env(vanta_rt_real::testkit::fresh_disk(
            env!("CARGO_TARGET_TMPDIR"),
            tag,
        ))
    }
    pub fn port() -> u16 {
        vanta_rt_real::testkit::free_port()
    }
    /// Thư mục đĩa có tên `full` trỏ tới `/dev/full`: mọi write trả ENOSPC.
    pub fn dev_full(e: &Env) {
        std::os::unix::fs::symlink("/dev/full", e.0.join("full")).expect("symlink /dev/full");
    }
    pub fn ops_live() -> usize {
        vanta_rt_real::ops_live()
    }
    pub fn run<T: 'static>(_e: Env, f: impl Future<Output = T> + 'static) -> T {
        Runtime::new(1, Config::default())
            .run(f)
            .expect("no liveness violation")
            .value
    }
}

fn buf(len: usize, b: u8) -> IoBuf {
    IoBuf::from_slice(&vec![b; len])
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

async fn recv_exact(c: &Conn, n: usize) -> Vec<u8> {
    let mut v = Vec::new();
    while v.len() < n {
        v.extend_from_slice(&c.recv().await.expect("recv"));
    }
    v
}

/// Poll `f` đúng một lần (op được nộp ở lần poll đầu) rồi drop nó. Trả `true` nếu nó đã xong ngay.
async fn poll_once_then_drop<F: Future>(f: F) -> bool {
    let mut f = pin!(f);
    poll_fn(|cx| Poll::Ready(f.as_mut().poll(cx).is_ready())).await
}

/// Chờ để completion của op đã huỷ/đã drop về, rồi khẳng định backend không còn giữ op nào (buffer đã thu hồi).
async fn settle_and_expect_no_ops() {
    sleep(ms(100)).await;
    assert_eq!(h::ops_live(), 0, "op còn bị giữ sau khi settle");
}

/// Hai đầu của một kết nối trên cổng mới: (client, server).
async fn pair() -> (Conn, Conn) {
    let port = h::port();
    let l = net::listen(port).unwrap();
    let (tx, rx) = oneshot::channel();
    spawn(async move {
        let _ = tx.send(l.accept().await);
    })
    .unwrap();
    let c = net::connect((vanta_rt::MachineId(0), port)).await.unwrap();
    (c, rx.await.unwrap().unwrap())
}

// ---------------------------------------------------------------- disk

/// Hợp đồng lỗi đĩa: write hết chỗ trả `NoSpace` (không phải `Io(errno)` chung), buffer trả về nguyên vẹn. Sim sinh
/// `NoSpace` bằng `FaultKind::DiskFull` (`vanta-rt/tests/faults.rs`); ở đây là phía backend thật (ENOSPC).
#[cfg(not(vanta_sim))]
#[test]
fn real_write_enospc_is_nospace() {
    let env = h::env("disk-enospc");
    h::dev_full(&env);
    h::run(env, async {
        let f = disk::open("full", false).unwrap();
        let (r, b) = f.write_at(buf(512, 7), 0).await;
        assert_eq!(r, Err(IoError::NoSpace));
        assert!(b.iter().all(|&x| x == 7));
    });
}

#[test]
fn disk_success_paths() {
    h::run(h::env("disk-ok"), async {
        assert_eq!(disk::open("a", false).err(), Some(IoError::NotFound));
        let f = disk::open("a", true).unwrap();
        assert!(f.is_empty().unwrap());
        let (r, b) = f.write_at(buf(4096, 7), 100).await;
        assert_eq!((r, b.len()), (Ok(4096), 4096));
        assert_eq!(f.len().unwrap(), 4196);
        f.sync().await.unwrap();
        let (r, b) = f.read_at(IoBuf::zeroed(4096), 100).await;
        assert_eq!(r, Ok(4096));
        assert!(b.iter().all(|&x| x == 7));
        f.set_len(10).unwrap();
        assert_eq!(f.len().unwrap(), 10);

        disk::rename("a", "b").unwrap();
        assert_eq!(disk::open("a", false).err(), Some(IoError::NotFound));
        disk::sync_dir().unwrap();
        assert_eq!(disk::list().unwrap(), vec!["b".to_string()]);
        // handle mở trước rename vẫn dùng được
        assert_eq!(f.len().unwrap(), 10);
        let g = disk::open("b", false).unwrap();
        assert_eq!(g.len().unwrap(), 10);
        disk::remove("b").unwrap();
        disk::sync_dir().unwrap();
        assert!(disk::list().unwrap().is_empty());
    });
}

#[test]
fn disk_read_at_eof_is_short_then_zero() {
    h::run(h::env("disk-eof"), async {
        let f = disk::open("e", true).unwrap();
        let (r, _) = f.write_at(buf(10, 1), 0).await;
        assert_eq!(r, Ok(10));
        let (r, b) = f.read_at(IoBuf::zeroed(100), 0).await;
        assert_eq!(r, Ok(10));
        assert!(b[..10].iter().all(|&x| x == 1));
        let (r, _) = f.read_at(IoBuf::zeroed(100), 10).await;
        assert_eq!(r, Ok(0), "EOF: 0 byte, không phải lỗi");
    });
}

#[test]
fn drop_disk_future_after_submit_reclaims_buffer() {
    h::run(h::env("disk-drop"), async {
        let f = disk::open("d", true).unwrap();
        // xong ngay hay còn bay đều hợp lệ; điều cần khẳng định là không UAF, không rò, file vẫn dùng được
        let _ = poll_once_then_drop(f.write_at(buf(1 << 20, 3), 0)).await;
        let _ = poll_once_then_drop(f.read_at(IoBuf::zeroed(1 << 20), 0)).await;
        let _ = poll_once_then_drop(f.sync()).await;
        settle_and_expect_no_ops().await;
        let (r, _) = f.write_at(buf(512, 9), 0).await;
        assert_eq!(r, Ok(512));
        f.sync().await.unwrap();
    });
}

// ---------------------------------------------------------------- time

#[test]
fn sleep_waits_at_least_the_duration() {
    h::run(h::env("sleep"), async {
        let t0 = now();
        sleep(ms(30)).await;
        assert!(now() - t0 >= ms(30));
    });
}

// ---------------------------------------------------------------- net

#[test]
fn tcp_connect_send_recv_roundtrip() {
    h::run(h::env("tcp-ok"), async {
        let (c, s) = pair().await;
        let (r, b) = c.send(IoBuf::from_slice(b"hello")).await;
        r.unwrap();
        assert_eq!(&*b, b"hello", "buffer trả lại nguyên vẹn");
        assert_eq!(recv_exact(&s, 5).await, b"hello");
        // hai chiều, tin lớn hơn bộ đệm gửi: phải có backpressure rồi vẫn nhận đủ, đúng thứ tự
        const N: usize = 1 << 20;
        let data: Vec<u8> = (0..N).map(|i| (i % 251) as u8).collect();
        let want = data.clone();
        let (tx, rx) = oneshot::channel();
        spawn(async move {
            let (r, _) = s.send(IoBuf::from_slice(b"pong")).await;
            r.unwrap();
            let _ = tx.send(recv_exact(&s, N).await);
        })
        .unwrap();
        let (r, _) = c.send(IoBuf::from_slice(&data)).await;
        r.unwrap();
        assert_eq!(recv_exact(&c, 4).await, b"pong");
        assert_eq!(rx.await.unwrap(), want);
    });
}

#[test]
fn tcp_connect_refused_and_addr_in_use() {
    h::run(h::env("tcp-err"), async {
        let port = h::port();
        assert_eq!(
            net::connect((vanta_rt::MachineId(0), port)).await.err(),
            Some(IoError::Refused)
        );
        let _l = net::listen(port).unwrap();
        assert_eq!(net::listen(port).err(), Some(IoError::AddrInUse));
    });
}

#[test]
fn tcp_peer_close_is_eof_after_data() {
    h::run(h::env("tcp-fin"), async {
        let (c, s) = pair().await;
        c.send(IoBuf::from_slice(b"bye")).await.0.unwrap();
        drop(c);
        assert_eq!(recv_exact(&s, 3).await, b"bye");
        assert_eq!(s.recv().await.err(), Some(IoError::Closed));
        assert_eq!(s.recv().await.err(), Some(IoError::Closed), "EOF là bền");
    });
}

#[test]
fn tcp_close_with_unread_data_is_reset() {
    h::run(h::env("tcp-rst"), async {
        let (c, s) = pair().await;
        c.send(IoBuf::from_slice(b"unread")).await.0.unwrap();
        sleep(ms(30)).await; // để dữ liệu tới `s` rồi mới đóng: đóng khi còn dữ liệu chưa đọc ⇒ RST
        drop(s);
        sleep(ms(30)).await;
        assert_eq!(c.recv().await.err(), Some(IoError::Reset));
        assert_eq!(
            c.send(IoBuf::from_slice(b"x")).await.0.err(),
            Some(IoError::Reset)
        );
    });
}

#[test]
fn timeout_cancels_in_flight_recv_and_conn_stays_usable() {
    h::run(h::env("tcp-timeout"), async {
        let (c, s) = pair().await;
        for _ in 0..3 {
            let r = select2(Box::pin(s.recv()), Box::pin(sleep(ms(20)))).await;
            assert!(
                matches!(r, Either::Right(())),
                "recv không có dữ liệu phải thua timeout"
            );
        }
        settle_and_expect_no_ops().await;
        c.send(IoBuf::from_slice(b"late")).await.0.unwrap();
        assert_eq!(
            recv_exact(&s, 4).await,
            b"late",
            "huỷ recv không làm mất/xáo byte sau đó"
        );
    });
}

#[test]
fn timeout_cancels_in_flight_accept_and_listener_is_reusable() {
    h::run(h::env("tcp-accept-timeout"), async {
        let port = h::port();
        let l = net::listen(port).unwrap();
        let r = select2(Box::pin(l.accept()), Box::pin(sleep(ms(20)))).await;
        assert!(matches!(r, Either::Right(())));
        settle_and_expect_no_ops().await;
        let (tx, rx) = oneshot::channel();
        spawn(async move {
            let _ = tx.send(l.accept().await.is_ok());
        })
        .unwrap();
        let _c = net::connect((vanta_rt::MachineId(0), port)).await.unwrap();
        assert!(rx.await.unwrap());
    });
}

#[test]
fn drop_in_flight_net_futures_reclaims_everything() {
    h::run(h::env("tcp-drop"), async {
        let (c, s) = pair().await;
        // recv và send(buffer lớn không ai đọc) bay rồi bị drop
        assert!(
            !poll_once_then_drop(s.recv()).await,
            "không có dữ liệu: phải còn bay"
        );
        let _ = poll_once_then_drop(c.send(buf(8 << 20, 5))).await;
        // listener có accept đang bay bị drop cả listener lẫn future
        let l = net::listen(h::port()).unwrap();
        assert!(!poll_once_then_drop(l.accept()).await);
        drop(l);
        // connect đang bay bị drop
        let port = h::port();
        let _l2 = net::listen(port).unwrap();
        let _ = poll_once_then_drop(net::connect((vanta_rt::MachineId(0), port))).await;
        drop(c);
        drop(s);
        settle_and_expect_no_ops().await;
    });
}

// Chỉ real: accept của kernel hoàn tất ngay khi kết nối tới (sim chỉ lấy kết nối khỏi hàng đợi lúc poll, nên drop
// future ở sim không tiêu thụ gì và không có gì để đóng). Khác biệt này ghi ở docs/net-contract.md.
#[cfg(not(vanta_sim))]
#[test]
fn drop_accept_future_after_completion_closes_the_accepted_socket() {
    // CQE của accept về khi future chưa được poll lại, rồi future bị drop: socket đã accept không ai nhận, phải bị
    // đóng (peer thấy EOF). Real: fd rò nếu `abandon` thả slot đã xong mà không đóng fd.
    h::run(h::env("tcp-accept-drop-late"), async {
        let port = h::port();
        let l = net::listen(port).unwrap();
        let mut acc = Box::pin(l.accept());
        assert!(
            !poll_fn(|cx| Poll::Ready(acc.as_mut().poll(cx).is_ready())).await,
            "chưa có ai connect: accept phải còn bay"
        );
        let c = net::connect((vanta_rt::MachineId(0), port)).await.unwrap();
        sleep(ms(30)).await; // kết nối tới, accept hoàn tất, nhưng `acc` không được poll
        drop(acc);
        let r = select2(Box::pin(c.recv()), Box::pin(sleep(ms(500)))).await;
        assert!(
            matches!(r, Either::Left(Err(IoError::Closed))),
            "peer của socket bị bỏ phải thấy EOF"
        );
        drop(l);
        settle_and_expect_no_ops().await;
    });
}

#[test]
fn drop_conn_while_recv_task_in_flight_via_task_end() {
    // Task bị bỏ (kết thúc runtime) khi recv còn bay: Runtime drop ⇒ future drop ⇒ cancel; không panic, không UAF.
    h::run(h::env("tcp-task-drop"), async {
        let (c, s) = pair().await;
        spawn(async move {
            let _ = s.recv().await;
        })
        .unwrap();
        sleep(ms(10)).await;
        drop(c); // peer đóng ⇒ task kia nhận Closed và thoát bình thường
        settle_and_expect_no_ops().await;
    });
}

#[cfg(vanta_sim)]
#[test]
fn sim_crash_self_kills_only_the_calling_process() {
    use vanta_rt::{ProcState, spawn_in, spawn_process};
    let rt = Runtime::new(1, Config::default());
    let out = rt
        .run(async {
            let p = spawn_process().unwrap();
            spawn_in(p, async move {
                let _ = vanta_rt::crash_self("boom").await;
                unreachable!("crash_self không trả về");
            })
            .unwrap();
            sleep(ms(1)).await; // drop trong lúc Dying không đánh thức ai (hợp đồng kill): chờ bằng thời gian
            p
        })
        .unwrap();
    assert_eq!(rt.process_state(out.value).unwrap().0, ProcState::Dead);
}
