//! Fixture phủ: chạm MỌI mục trong ../clippy.toml (trừ `rand::thread_rng`, chưa phân giải được khi `rand` chưa là dependency).
//! scripts/ci.sh khẳng định tập lint bắn ra == tập mục trong clippy.toml, nên thêm/sửa mục mà quên ở đây sẽ làm CI đỏ.

pub fn methods() {
    let _ = std::time::Instant::now;
    let _ = std::time::Instant::elapsed;
    let _ = std::time::SystemTime::now;
    let _ = std::time::SystemTime::elapsed;
    let _ = std::thread::spawn::<fn(), ()>;
    let _ = std::thread::sleep;
    let _ = std::thread::current;
    let _ = std::thread::scope::<for<'a> fn(&'a std::thread::Scope<'a, 'static>), ()>;
    let _ = std::thread::park;
    let _ = std::thread::available_parallelism;
    let _ = std::thread::Builder::spawn::<fn(), ()>;
    let _ = std::thread::Builder::spawn_scoped::<fn(), ()>;
    let _: fn(&'static str) -> _ = std::env::var;
    let _: fn(&'static str) -> _ = std::env::var_os;
    let _ = std::env::vars;
    let _ = std::env::vars_os;
    let _ = std::env::args;
    let _ = std::env::args_os;
    let _ = std::env::current_dir;
    let _ = std::env::current_exe;
    let _ = std::process::id;
    let _ = std::process::exit;
    let _ = std::process::abort;
    let _: fn(&'static str) -> _ = std::process::Command::new;
    let _ = std::hash::RandomState::new;
    let _: fn(&'static str) -> _ = std::fs::File::open;
    let _: fn(&'static str) -> _ = std::fs::File::create;
    let _: fn(&'static str) -> _ = std::fs::File::create_new;
    let _ = std::fs::File::options;
    let _ = std::fs::OpenOptions::new;
    let _ = std::fs::OpenOptions::open::<&str>;
    let _: fn(&'static str) -> _ = std::fs::read;
    let _: fn(&'static str) -> _ = std::fs::read_to_string;
    let _: fn(&'static str) -> _ = std::fs::read_dir;
    let _: fn(&'static str) -> _ = std::fs::read_link;
    let _ = std::fs::write::<&str, &str>;
    let _: fn(&'static str, &'static str) -> _ = std::fs::copy;
    let _: fn(&'static str, &'static str) -> _ = std::fs::rename;
    let _: fn(&'static str) -> _ = std::fs::remove_file;
    let _: fn(&'static str) -> _ = std::fs::remove_dir;
    let _: fn(&'static str) -> _ = std::fs::remove_dir_all;
    let _: fn(&'static str) -> _ = std::fs::create_dir;
    let _: fn(&'static str) -> _ = std::fs::create_dir_all;
    let _: fn(&'static str, &'static str) -> _ = std::fs::hard_link;
    let _: fn(&'static str) -> _ = std::fs::canonicalize;
    let _: fn(&'static str) -> _ = std::fs::metadata;
    let _: fn(&'static str) -> _ = std::fs::symlink_metadata;
    let _: fn(&'static str) -> _ = std::fs::exists;
    let _ = std::fs::set_permissions::<&str>;
    let _: fn(&'static str) -> _ = std::net::TcpStream::connect;
    let _ = std::net::TcpStream::connect_timeout;
    let _: fn(&'static str) -> _ = std::net::TcpListener::bind;
    let _: fn(&'static str) -> _ = std::net::UdpSocket::bind;
    let _ = <&str as std::net::ToSocketAddrs>::to_socket_addrs;
    let _: fn(&'static str) -> _ = std::os::unix::net::UnixStream::connect;
    let _: fn(&'static str) -> _ = std::os::unix::net::UnixListener::bind;
    let _: fn(&'static str) -> _ = std::os::unix::net::UnixDatagram::bind;
    let _ = u16::to_ne_bytes;
    let _ = u16::from_ne_bytes;
    let _ = u32::to_ne_bytes;
    let _ = u32::from_ne_bytes;
    let _ = u64::to_ne_bytes;
    let _ = u64::from_ne_bytes;
    let _ = u128::to_ne_bytes;
    let _ = u128::from_ne_bytes;
    let _ = i16::to_ne_bytes;
    let _ = i16::from_ne_bytes;
    let _ = i32::to_ne_bytes;
    let _ = i32::from_ne_bytes;
    let _ = i64::to_ne_bytes;
    let _ = i64::from_ne_bytes;
    let _ = i128::to_ne_bytes;
    let _ = i128::from_ne_bytes;
    let _ = usize::to_le_bytes;
    let _ = usize::from_le_bytes;
    let _ = usize::to_be_bytes;
    let _ = usize::from_be_bytes;
    let _ = usize::to_ne_bytes;
    let _ = usize::from_ne_bytes;
    let _ = isize::to_le_bytes;
    let _ = isize::from_le_bytes;
    let _ = isize::to_be_bytes;
    let _ = isize::from_be_bytes;
    let _ = isize::to_ne_bytes;
    let _ = isize::from_ne_bytes;
}

pub struct Types(
    pub std::collections::HashMap<u8, u8>,
    pub std::collections::HashSet<u8>,
    pub std::hash::RandomState,
    pub std::time::Instant,
    pub std::time::SystemTime,
    pub f32,
    pub f64,
);

thread_local! { pub static TL: std::cell::Cell<u8> = const { std::cell::Cell::new(0) }; }
