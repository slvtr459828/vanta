//! Codec nhị phân của Vanta (ADR-0013 A1, D2, D3): little-endian, số nguyên độ rộng cố định, không `usize` trên dây.
//! `Writer` ghi vào `Vec<u8>`; `Reader` đọc từ `&[u8]` và là hàm toàn phần: byte bất kỳ cho `Ok` hoặc `Err`, không
//! bao giờ panic, không đọc quá biên, kiểm độ dài khai báo so với số byte còn lại TRƯỚC khi cấp phát hay cắt.
//!
//! `FORMAT_EPOCH` khoá mọi định dạng trên dây/đĩa: đổi bất kỳ byte nào của một format đã có (frame, message) = tăng
//! epoch, ghi lý do trong commit, và cập nhật golden fixture (đỏ nếu quên). Epoch nằm trong header frame, người nhận
//! epoch lạ trả `Err`, không đoán.
use std::fmt;

pub const FORMAT_EPOCH: u16 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    /// Hết byte trước khi đọc xong một trường (hoặc độ dài khai báo lớn hơn số byte còn lại).
    Truncated,
    /// Còn byte thừa sau khi decode xong.
    Trailing,
    /// `len` của frame ngoài `[FRAME_MIN_LEN, FRAME_MAX_LEN]`.
    BadLen(u32),
    BadCrc,
    /// Epoch của frame khác `FORMAT_EPOCH`.
    BadEpoch(u16),
    /// `kind` của frame không thuộc message nào mà bên nhận hiểu (do `Message::decode` của tầng trên trả).
    BadKind(u16),
    /// Tag của một biến thể/`Option` bên trong payload không hợp lệ (khác `BadKind`: kind nằm ở header frame).
    BadTag(u8),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::Truncated => f.write_str("truncated input"),
            DecodeError::Trailing => f.write_str("trailing bytes"),
            DecodeError::BadLen(n) => write!(f, "frame length {n} out of range"),
            DecodeError::BadCrc => f.write_str("crc mismatch"),
            DecodeError::BadEpoch(e) => write!(f, "format epoch {e}, expected {FORMAT_EPOCH}"),
            DecodeError::BadKind(k) => write!(f, "unknown message kind {k}"),
            DecodeError::BadTag(t) => write!(f, "unknown variant tag {t}"),
        }
    }
}

impl std::error::Error for DecodeError {}

#[derive(Default, Debug)]
pub struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn with_capacity(n: usize) -> Self {
        Writer {
            buf: Vec::with_capacity(n),
        }
    }
    pub fn u8(&mut self, v: u8) -> &mut Self {
        self.buf.push(v);
        self
    }
    pub fn u16(&mut self, v: u16) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }
    pub fn u32(&mut self, v: u32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }
    pub fn u64(&mut self, v: u64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_le_bytes());
        self
    }
    /// Byte thô, không tiền tố độ dài (độ dài do format quy định).
    pub fn raw(&mut self, b: &[u8]) -> &mut Self {
        self.buf.extend_from_slice(b);
        self
    }
    /// `[len: u32][bytes]`. Panic nếu `b` dài hơn `u32::MAX`: người gọi tự hạn chế kích thước (frame đã có trần 4 MiB).
    pub fn bytes(&mut self, b: &[u8]) -> &mut Self {
        self.u32(u32::try_from(b.len()).expect("blob longer than u32::MAX"));
        self.raw(b)
    }
    pub fn len(&self) -> usize {
        self.buf.len()
    }
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
    pub fn finish(self) -> Vec<u8> {
        self.buf
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Reader { buf }
    }
    /// Số byte chưa đọc.
    pub fn remaining(&self) -> usize {
        self.buf.len()
    }
    /// Lấy đúng `n` byte (không cấp phát).
    pub fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        let (head, tail) = self.buf.split_at_checked(n).ok_or(DecodeError::Truncated)?;
        self.buf = tail;
        Ok(head)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        self.take(N)?.try_into().map_err(|_| DecodeError::Truncated)
    }
    pub fn u8(&mut self) -> Result<u8, DecodeError> {
        Ok(self.array::<1>()?[0])
    }
    pub fn u16(&mut self) -> Result<u16, DecodeError> {
        self.array().map(u16::from_le_bytes)
    }
    pub fn u32(&mut self) -> Result<u32, DecodeError> {
        self.array().map(u32::from_le_bytes)
    }
    pub fn u64(&mut self) -> Result<u64, DecodeError> {
        self.array().map(u64::from_le_bytes)
    }
    /// `[len: u32][bytes]`: độ dài khai báo được so với số byte còn lại trước khi cắt; trả slice mượn, không cấp phát.
    pub fn bytes(&mut self) -> Result<&'a [u8], DecodeError> {
        let n = self.u32()?;
        // `u32 -> usize` luôn lossless ở các target hỗ trợ (>= 32 bit); không có trên dây.
        self.take(usize::try_from(n).map_err(|_| DecodeError::Truncated)?)
    }
    /// Kết thúc decode: còn byte thừa là lỗi.
    pub fn finish(self) -> Result<(), DecodeError> {
        if self.buf.is_empty() {
            Ok(())
        } else {
            Err(DecodeError::Trailing)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_little_endian() {
        let mut w = Writer::new();
        w.u8(0xAB)
            .u16(0x0102)
            .u32(0x0304_0506)
            .u64(0x0708_090A_0B0C_0D0E)
            .bytes(b"xyz");
        let b = w.finish();
        assert_eq!(
            b,
            [
                0xAB, 0x02, 0x01, 0x06, 0x05, 0x04, 0x03, 0x0E, 0x0D, 0x0C, 0x0B, 0x0A, 0x09, 0x08,
                0x07, 3, 0, 0, 0, b'x', b'y', b'z'
            ]
        );
        let mut r = Reader::new(&b);
        assert_eq!(r.u8(), Ok(0xAB));
        assert_eq!(r.u16(), Ok(0x0102));
        assert_eq!(r.u32(), Ok(0x0304_0506));
        assert_eq!(r.u64(), Ok(0x0708_090A_0B0C_0D0E));
        assert_eq!(r.bytes(), Ok(&b"xyz"[..]));
        assert_eq!(r.finish(), Ok(()));
    }

    /// Mọi tiền tố cắt cụt của một encode hợp lệ cho `Truncated`, không panic.
    #[test]
    fn every_truncation_is_an_error() {
        let mut w = Writer::new();
        w.u64(7).bytes(b"hello").u16(9);
        let b = w.finish();
        for cut in 0..b.len() {
            let mut r = Reader::new(&b[..cut]);
            let res = (|| {
                r.u64()?;
                r.bytes()?;
                r.u16()
            })();
            assert_eq!(res, Err(DecodeError::Truncated), "cut {cut}");
        }
    }

    #[test]
    fn declared_length_is_checked_before_slicing() {
        let mut r = Reader::new(&[0xFF, 0xFF, 0xFF, 0xFF, 1, 2, 3]);
        assert_eq!(r.bytes(), Err(DecodeError::Truncated));
        let mut r = Reader::new(&[3, 0, 0, 0, 1, 2]);
        assert_eq!(r.bytes(), Err(DecodeError::Truncated));
    }

    #[test]
    fn trailing_bytes_are_an_error() {
        let mut r = Reader::new(&[1, 2]);
        assert_eq!(r.u8(), Ok(1));
        assert_eq!(r.finish(), Err(DecodeError::Trailing));
    }
}
