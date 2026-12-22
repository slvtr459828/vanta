//! Kiểu dùng chung của bề mặt I/O: `IoBuf`, `IoError`, `Addr`. Không có logic I/O, không `cfg(vanta_sim)`.
//! Cùng chỗ (ADR-0013 D3, chỉ là byte): `codec` (LE), `crc32c` (vô hướng), `frame` (frame trên dây + `FrameReader`).
//!
//! Vì sao là một crate riêng: `vanta-rt` dưới sim không được link `vanta-rt-real`, còn `vanta-rt-real` không được
//! phụ thuộc `vanta-rt` (docs/guardrails.md). Kiểu xuất hiện trong chữ ký của cả hai backend phải nằm ở chỗ cả
//! hai cùng thấy được. Hợp đồng: `docs/disk-contract.md`, `docs/net-contract.md`.
#![forbid(unsafe_code)]

pub mod codec;
pub mod crc32c;
pub mod frame;

use std::fmt;
use std::ops::{Deref, DerefMut};

/// Căn chỉnh của `IoBuf` (đủ cho O_DIRECT trên block 512B).
pub const IO_ALIGN: usize = 512;

/// Buffer sở hữu, địa chỉ bắt đầu căn 512B, độ dài cố định sau khi tạo (trừ `truncate`).
///
/// Chuyển quyền sở hữu cho runtime trong lúc I/O đang bay và nhận lại khi hoàn tất. Cài đặt: `Vec<u8>` cấp dư
/// `IO_ALIGN - 1` byte, `start` là độ lệch tới địa chỉ căn. Vec không bao giờ realloc nên con trỏ ổn định (io_uring
/// của phase 04 cần điều này). Độ lệch phụ thuộc địa chỉ heap nhưng không bao giờ lộ ra ngoài: chỉ thấy slice.
pub struct IoBuf {
    raw: Vec<u8>,
    start: usize,
    len: usize,
}

impl IoBuf {
    pub fn zeroed(len: usize) -> Self {
        let raw = vec![0u8; len + IO_ALIGN - 1];
        // `as usize` trên con trỏ: chỉ để tính độ lệch căn chỉnh.
        let start = (IO_ALIGN - (raw.as_ptr() as usize % IO_ALIGN)) % IO_ALIGN;
        IoBuf { raw, start, len }
    }

    pub fn from_slice(s: &[u8]) -> Self {
        let mut b = Self::zeroed(s.len());
        b.copy_from_slice(s);
        b
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Cắt ngắn còn `len` byte (không đổi gì nếu `len >= self.len()`).
    pub fn truncate(&mut self, len: usize) {
        self.len = self.len.min(len);
    }
}

impl Deref for IoBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.raw[self.start..self.start + self.len]
    }
}

impl DerefMut for IoBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.raw[self.start..self.start + self.len]
    }
}

impl Clone for IoBuf {
    fn clone(&self) -> Self {
        Self::from_slice(self)
    }
}

impl fmt::Debug for IoBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IoBuf(len={})", self.len)
    }
}

/// Lỗi I/O. Tự định nghĩa thay vì `std::io::Error` để sim không phải mô phỏng errno và để so sánh được (`Eq`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoError {
    /// Process gọi không còn `Alive` (đang/đã bị kill). Không có hiệu ứng nào xảy ra.
    Dead,
    NotFound,
    AlreadyExists,
    /// Net: kết nối bị reset (peer crash process, hoặc reset từ hạ tầng).
    Reset,
    /// Net: peer đóng kết nối đàng hoàng (FIN), và không còn byte nào để đọc.
    Closed,
    /// Net: không có ai listen ở địa chỉ đó.
    Refused,
    AddrInUse,
    /// Đĩa hết chỗ (ENOSPC): thao tác bị từ chối đồng bộ, không byte nào được ghi. Khác `Io(EIO)`: lỗi này hồi phục
    /// được (có chỗ trống lại thì ghi tiếp), không làm hỏng dữ liệu đã có.
    NoSpace,
    /// Lỗi của OS (backend real): errno. Sim không sinh lỗi này ở phase 03 (phase 05: `sync` lỗi).
    Io(i32),
}

impl fmt::Display for IoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IoError::Dead => f.write_str("process is not alive"),
            IoError::NotFound => f.write_str("not found"),
            IoError::AlreadyExists => f.write_str("already exists"),
            IoError::Reset => f.write_str("connection reset"),
            IoError::Closed => f.write_str("connection closed"),
            IoError::Refused => f.write_str("connection refused"),
            IoError::AddrInUse => f.write_str("address in use"),
            IoError::NoSpace => f.write_str("no space left on device"),
            IoError::Io(e) => write!(f, "os error {e}"),
        }
    }
}

impl std::error::Error for IoError {}

pub type IoResult<T> = Result<T, IoError>;

/// Định danh machine. Sim: chỉ số trong bảng topology. Real: ánh xạ sang địa chỉ socket (phase 04).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MachineId(pub u32);

pub type Port = u16;

/// Địa chỉ mạng: `(machine, port)`.
pub type Addr = (MachineId, Port);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_for_every_length() {
        for len in [0usize, 1, 7, 511, 512, 513, 4096, 65536] {
            let b = IoBuf::zeroed(len);
            assert_eq!(b.len(), len);
            assert_eq!(b.as_ptr() as usize % IO_ALIGN, 0, "len {len}");
            assert!(b.iter().all(|&x| x == 0));
        }
    }

    #[test]
    fn clone_is_aligned_and_equal_and_independent() {
        let a = IoBuf::from_slice(b"hello world");
        let mut c = a.clone();
        assert_eq!(&*a, &*c);
        assert_eq!(c.as_ptr() as usize % IO_ALIGN, 0);
        c[0] = b'J';
        assert_eq!(&a[..5], b"hello");
        assert_eq!(&c[..5], b"Jello");
    }

    #[test]
    fn truncate_only_shrinks() {
        let mut a = IoBuf::from_slice(&[1, 2, 3, 4]);
        a.truncate(10);
        assert_eq!(a.len(), 4);
        a.truncate(2);
        assert_eq!(&*a, &[1, 2]);
    }
}
