//! Backend thật: một thread, một ring io_uring. Cùng chữ ký với `vanta-rt/src/sim` (facade `vanta_rt::{File, Conn,
//! Listener, disk, net}` trỏ vào đây khi không có `--cfg vanta_sim`; `vanta-rt/tests/facade_api.rs` bắt lệch).
//! Hợp đồng ngữ nghĩa: `docs/disk-contract.md`, `docs/net-contract.md`. Cancel/ownership: `reactor.rs`.
//!
//! Crate này không phụ thuộc `vanta-rt`: nó là một reactor lưu `std::task::Waker`. Vòng lặp non-sim của executor
//! (`vanta-rt/src/exec/real.rs`) gọi `turn()` mỗi vòng và `park()` khi hết việc. Chỉ crate này (và vanta-sim-run)
//! được dùng std::fs/net/thread, libc, io-uring.
//!
//! Async: `read_at`, `write_at`, `sync`, `accept`, `connect`, `send`, `recv`. Đồng bộ (syscall thẳng, trade-off ghi ở
//! phase-04): `open`, `rename`, `remove`, `list`, `sync_dir`, `set_len`, `len`, `listen`, đóng fd, tạo socket.
//! Địa chỉ: mọi `MachineId` ánh xạ về 127.0.0.1 (một host; topology thật là việc của M1). Thư mục đĩa phẳng:
//! `set_disk_root` (mặc định `.`).
use std::cell::RefCell;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::rc::Rc;

use io_uring::{opcode, types};

mod reactor;
pub mod testkit;

pub use reactor::{ops_live, park, turn};
pub use vanta_io::{Addr, IoBuf, IoError, IoResult, MachineId, Port};

use reactor::{Keep, cvt, errno_to_err, op};

/// Đồng hồ `CLOCK_MONOTONIC`, nano giây. Executor trừ mốc của `run()` để ra `Instant`.
pub fn mono_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts là con trỏ hợp lệ; CLOCK_MONOTONIC luôn có.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut ts) };
    ts.tv_sec.unsigned_abs() * 1_000_000_000 + ts.tv_nsec.unsigned_abs()
}

/// Crash process (abort, không unwind, không chạy Drop). Hợp đồng: lỗi `sync` ⇒ caller phải crash.
pub fn crash_self(why: &str) -> ! {
    eprintln!("vanta: crash_self: {why}");
    std::process::abort()
}

fn io_err(e: &std::io::Error) -> IoError {
    errno_to_err(e.raw_os_error().unwrap_or(libc::EIO))
}

fn clamp(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

/// File trên đĩa (thư mục phẳng đặt bởi `set_disk_root`).
pub struct File {
    fd: Rc<std::fs::File>,
}

impl File {
    /// Đọc tối đa `buf.len()` byte tại `off`; trả số byte đọc được (ngắn hơn ở cuối file).
    pub async fn read_at(&self, buf: IoBuf, off: u64) -> (IoResult<usize>, IoBuf) {
        let raw = self.fd.as_raw_fd();
        let keep = Keep {
            buf: Some(buf),
            _fd: Some(self.fd.clone()),
            ..Keep::default()
        };
        let (res, mut k) = op(keep, move |k| {
            let b = k.buf.as_mut().expect("buf");
            opcode::Read::new(types::Fd(raw), b.as_mut_ptr(), clamp(b.len()))
                .offset(off)
                .build()
        })
        .await;
        (cvt(res), k.buf.take().expect("buf"))
    }

    pub async fn write_at(&self, buf: IoBuf, off: u64) -> (IoResult<usize>, IoBuf) {
        let raw = self.fd.as_raw_fd();
        let keep = Keep {
            buf: Some(buf),
            _fd: Some(self.fd.clone()),
            ..Keep::default()
        };
        let (res, mut k) = op(keep, move |k| {
            let b = k.buf.as_ref().expect("buf");
            opcode::Write::new(types::Fd(raw), b.as_ptr(), clamp(b.len()))
                .offset(off)
                .build()
        })
        .await;
        (cvt(res), k.buf.take().expect("buf"))
    }

    /// `fdatasync`. Lỗi ⇒ `abort()` (hợp đồng: caller phải crash; real ép luôn, fsyncgate).
    pub async fn sync(&self) -> IoResult<()> {
        let raw = self.fd.as_raw_fd();
        let keep = Keep {
            _fd: Some(self.fd.clone()),
            ..Keep::default()
        };
        let (res, _) = op(keep, move |_| {
            opcode::Fsync::new(types::Fd(raw))
                .flags(types::FsyncFlags::DATASYNC)
                .build()
        })
        .await;
        match cvt(res) {
            Ok(_) => Ok(()),
            Err(e) => crash_self(&format!("fdatasync failed: {e}")),
        }
    }

    pub fn set_len(&self, len: u64) -> IoResult<()> {
        self.fd.set_len(len).map_err(|e| io_err(&e))
    }
    pub fn len(&self) -> IoResult<u64> {
        self.fd.metadata().map(|m| m.len()).map_err(|e| io_err(&e))
    }
    pub fn is_empty(&self) -> IoResult<bool> {
        self.len().map(|n| n == 0)
    }
}

thread_local! {
    static DISK_ROOT: RefCell<PathBuf> = RefCell::new(PathBuf::from("."));
}

/// Đặt thư mục đĩa của thread này (thư mục phải tồn tại). Mặc định `.`.
pub fn set_disk_root(dir: &Path) {
    DISK_ROOT.with(|r| *r.borrow_mut() = dir.to_path_buf());
}

pub mod disk {
    use super::{DISK_ROOT, File, IoResult, Rc, errno_to_err, io_err};
    use libc::EINVAL;

    /// Thư mục phẳng: tên không được chứa `/`, rỗng, `.`, `..`.
    fn path(name: &str) -> IoResult<std::path::PathBuf> {
        if name.is_empty() || name == "." || name == ".." || name.contains('/') {
            return Err(errno_to_err(EINVAL));
        }
        Ok(DISK_ROOT.with(|r| r.borrow().join(name)))
    }

    /// `create`: tạo nếu chưa có. Metadata: bền vững sau `sync_dir`.
    pub fn open(name: &str, create: bool) -> IoResult<File> {
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(create)
            .open(path(name)?)
            .map_err(|e| io_err(&e))?;
        Ok(File { fd: Rc::new(f) })
    }
    pub fn rename(from: &str, to: &str) -> IoResult<()> {
        std::fs::rename(path(from)?, path(to)?).map_err(|e| io_err(&e))
    }
    pub fn remove(name: &str) -> IoResult<()> {
        std::fs::remove_file(path(name)?).map_err(|e| io_err(&e))
    }
    /// Tên đang nhìn thấy, theo thứ tự từ điển.
    pub fn list() -> IoResult<Vec<String>> {
        let root = DISK_ROOT.with(|r| r.borrow().clone());
        let mut v = Vec::new();
        for e in std::fs::read_dir(root).map_err(|e| io_err(&e))? {
            let e = e.map_err(|e| io_err(&e))?;
            if let Some(n) = e.file_name().to_str() {
                v.push(n.to_owned());
            }
        }
        v.sort();
        Ok(v)
    }
    pub fn sync_dir() -> IoResult<()> {
        let root = DISK_ROOT.with(|r| r.borrow().clone());
        std::fs::File::open(root)
            .and_then(|d| d.sync_all())
            .map_err(|e| io_err(&e))
    }
}

/// Số byte tối đa một `recv` trả về (bằng `SEND_BUF_BYTES` của sim).
const RECV_CHUNK: usize = 64 * 1024;

pub struct Conn {
    fd: Rc<OwnedFd>,
}

impl Conn {
    /// Hoàn tất khi kernel đã nhận TOÀN BỘ `buf` (lặp qua send một phần).
    pub async fn send(&self, buf: IoBuf) -> (IoResult<()>, IoBuf) {
        let raw = self.fd.as_raw_fd();
        let mut buf = buf;
        let mut sent = 0;
        while sent < buf.len() {
            let keep = Keep {
                buf: Some(buf),
                _fd: Some(self.fd.clone()),
                ..Keep::default()
            };
            let off = sent;
            let (res, mut k) = op(keep, move |k| {
                let b = k.buf.as_ref().expect("buf");
                opcode::Send::new(types::Fd(raw), b[off..].as_ptr(), clamp(b.len() - off))
                    .flags(libc::MSG_NOSIGNAL)
                    .build()
            })
            .await;
            buf = k.buf.take().expect("buf");
            match cvt(res) {
                Ok(0) => return (Err(IoError::Io(libc::EIO)), buf),
                Ok(n) => sent += n,
                Err(e) => return (Err(e), buf),
            }
        }
        (Ok(()), buf)
    }

    /// Một khúc dữ liệu (TCP gộp/chia tuỳ ý). FIN sau khi hết dữ liệu ⇒ `Err(Closed)`; RST ⇒ `Err(Reset)`.
    pub async fn recv(&self) -> IoResult<IoBuf> {
        let raw = self.fd.as_raw_fd();
        let keep = Keep {
            buf: Some(IoBuf::zeroed(RECV_CHUNK)),
            _fd: Some(self.fd.clone()),
            ..Keep::default()
        };
        let (res, mut k) = op(keep, move |k| {
            let b = k.buf.as_mut().expect("buf");
            opcode::Recv::new(types::Fd(raw), b.as_mut_ptr(), clamp(b.len())).build()
        })
        .await;
        match cvt(res)? {
            0 => Err(IoError::Closed),
            n => {
                let mut b = k.buf.take().expect("buf");
                b.truncate(n);
                Ok(b)
            }
        }
    }
}

fn nodelay(fd: &OwnedFd) {
    let one: libc::c_int = 1;
    // SAFETY: con trỏ tới c_int hợp lệ, độ dài đúng. Lỗi bỏ qua: chỉ là tối ưu độ trễ.
    unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_NODELAY,
            (&raw const one).cast(),
            size_of::<libc::c_int>() as u32,
        );
    }
}

pub struct Listener {
    fd: Rc<std::net::TcpListener>,
}

impl Listener {
    pub async fn accept(&self) -> IoResult<Conn> {
        let raw = self.fd.as_raw_fd();
        let keep = Keep {
            _fd: Some(self.fd.clone()),
            accept: true,
            ..Keep::default()
        };
        let (res, _) = op(keep, move |_| {
            opcode::Accept::new(types::Fd(raw), std::ptr::null_mut(), std::ptr::null_mut())
                .flags(libc::SOCK_CLOEXEC)
                .build()
        })
        .await;
        let fd = i32::try_from(cvt(res)?).expect("fd fits i32");
        // SAFETY: fd mới do kernel trả cho accept, chưa ai sở hữu.
        let fd = unsafe { OwnedFd::from_raw_fd(fd) };
        nodelay(&fd);
        Ok(Conn { fd: Rc::new(fd) })
    }
}

pub mod net {
    use super::{
        Addr, Conn, FromRawFd, IoResult, Keep, Listener, OwnedFd, Port, Rc, cvt, errno_to_err,
        io_err, nodelay, op, opcode, types,
    };

    pub fn listen(port: Port) -> IoResult<Listener> {
        let l = std::net::TcpListener::bind(("127.0.0.1", port)).map_err(|e| io_err(&e))?;
        Ok(Listener { fd: Rc::new(l) })
    }

    pub async fn connect(addr: Addr) -> IoResult<Conn> {
        let port = addr.1;
        // SAFETY: tham số hợp lệ; fd trả về (nếu >= 0) mới và chưa ai sở hữu.
        let raw = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
        if raw < 0 {
            return Err(io_err(&std::io::Error::last_os_error()));
        }
        // SAFETY: raw vừa tạo, chuyển quyền sở hữu cho OwnedFd.
        let fd = Rc::new(unsafe { OwnedFd::from_raw_fd(raw) });
        // SAFETY: sockaddr_in là POD, zero hợp lệ.
        let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
        sa.sin_family = libc::AF_INET as libc::sa_family_t;
        sa.sin_port = port.to_be();
        sa.sin_addr.s_addr = u32::from_ne_bytes([127, 0, 0, 1]);
        let keep = Keep {
            _fd: Some(fd.clone()),
            addr: Some(Box::new(sa)),
            ..Keep::default()
        };
        let (res, _) = op(keep, move |k| {
            let a: *const libc::sockaddr_in = &raw const **k.addr.as_ref().expect("addr");
            opcode::Connect::new(
                types::Fd(raw),
                a.cast(),
                size_of::<libc::sockaddr_in>() as u32,
            )
            .build()
        })
        .await;
        if res < 0 {
            return Err(errno_to_err(-res));
        }
        let _ = cvt(res);
        nodelay(&fd);
        Ok(Conn { fd })
    }
}
