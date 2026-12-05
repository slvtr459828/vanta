//! Hỗ trợ cho test/bench trên backend thật (thư mục tạm, cổng rảnh). Không dùng trong code sản xuất.
use std::path::PathBuf;

use crate::Port;

/// Tạo thư mục mới `base/vanta-<pid>-<tag>`, xoá bản cũ nếu có, đặt làm đĩa của thread. Trả đường dẫn để dọn.
pub fn fresh_disk(base: &str, tag: &str) -> PathBuf {
    let dir = PathBuf::from(base).join(format!("vanta-{}-{tag}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create test dir");
    crate::set_disk_root(&dir);
    dir
}

pub fn remove_dir(dir: &std::path::Path) {
    let _ = std::fs::remove_dir_all(dir);
}

/// Một cổng loopback đang rảnh (có đua nếu process khác chiếm giữa chừng: chấp nhận được cho test).
pub fn free_port() -> Port {
    std::net::TcpListener::bind(("127.0.0.1", 0))
        .and_then(|l| l.local_addr())
        .expect("free port")
        .port()
}
