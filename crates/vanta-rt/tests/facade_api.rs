//! Biên dịch ở CẢ HAI cfg (sim và không-sim): bề mặt I/O của facade phải cùng chữ ký ở hai backend.
//! Không chạy gì; chỉ type-check. Lệch chữ ký giữa `vanta-rt/src/sim` và `vanta-rt-real` làm file này không biên dịch.
use vanta_rt::{Addr, Conn, File, IoBuf, IoError, IoResult, Listener, disk, net};

#[allow(dead_code, reason = "chỉ để type-check chữ ký của facade")]
async fn api_shape(f: &File, c: &Conn, l: &Listener, addr: Addr) {
    let _: (IoResult<usize>, IoBuf) = f.read_at(IoBuf::zeroed(4096), 0).await;
    let _: (IoResult<usize>, IoBuf) = f.write_at(IoBuf::zeroed(4096), 0).await;
    let _: IoResult<()> = f.sync().await;
    let _: IoResult<()> = f.set_len(0);
    let _: IoResult<u64> = f.len();
    let _: IoResult<bool> = f.is_empty();
    let _: IoResult<File> = disk::open("x", true);
    let _: IoResult<()> = disk::rename("a", "b");
    let _: IoResult<()> = disk::remove("a");
    let _: IoResult<Vec<String>> = disk::list();
    let _: IoResult<()> = disk::sync_dir();
    let _: (IoResult<()>, IoBuf) = c.send(IoBuf::zeroed(8)).await;
    let _: IoResult<IoBuf> = c.recv().await;
    let _: IoResult<Conn> = l.accept().await;
    let _: IoResult<Listener> = net::listen(1);
    let _: IoResult<Conn> = net::connect(addr).await;
    let _: IoError = IoError::Dead;
    let _: std::convert::Infallible = vanta_rt::crash_self("x").await;
}

#[test]
fn facade_api_type_checks() {}
