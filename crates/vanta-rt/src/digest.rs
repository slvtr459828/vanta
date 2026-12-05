//! Trace digest: băm kiểu FxHash64 viết tay, hằng số cố định (spike: +56% so với SipHash +97%).
//! Không phải mật mã; chỉ để so hai lần chạy cùng seed. Mọi quyết định lập lịch và mọi lần rút RNG đi qua đây.

const K: u64 = 0x517c_c1b7_2722_0a95;

/// FxHash64 viết tay, hằng số cố định: hàm băm có tên của digest (và của hash history/verdict ở `vanta-sim`).
#[derive(Clone, Copy, Debug, Default)]
pub struct Fx64(u64);

impl Fx64 {
    #[inline]
    pub fn write_u64(&mut self, w: u64) {
        self.0 = (self.0.rotate_left(5) ^ w).wrapping_mul(K);
    }
    /// 8 byte mỗi vòng; phần đuôi gói vào một từ cùng độ dài. Dành cho payload I/O và chuỗi.
    pub fn write_bytes(&mut self, bytes: &[u8]) {
        let mut chunks = bytes.chunks_exact(8);
        for c in &mut chunks {
            let mut w = [0u8; 8];
            w.copy_from_slice(c);
            self.write_u64(u64::from_le_bytes(w));
        }
        let mut tail = [0u8; 8];
        let rem = chunks.remainder();
        tail[..rem.len()].copy_from_slice(rem);
        self.write_u64(u64::from_le_bytes(tail));
        self.write_u64(bytes.len() as u64);
    }
    pub fn finish(&self) -> u64 {
        self.0
    }
}

/// Digest của một seed + (tuỳ chọn) trace sự kiện. Trace tắt mặc định và KHÔNG ảnh hưởng giá trị digest.
#[derive(Debug, Default)]
pub(crate) struct Digest {
    h: Fx64,
    trace: Option<Vec<[u64; 3]>>,
}

impl Digest {
    #[inline]
    #[cfg(any(test, vanta_sim))]
    pub(crate) fn write_u64(&mut self, w: u64) {
        self.h.write_u64(w);
    }
    /// Một sự kiện: nhãn + hai tham số.
    #[inline]
    pub(crate) fn event(&mut self, tag: u64, a: u64, b: u64) {
        if let Some(t) = &mut self.trace {
            t.push([tag, a, b]);
        }
        self.h.write_u64(tag);
        self.h.write_u64(a);
        self.h.write_u64(b);
    }
    #[cfg(any(test, vanta_sim))]
    pub(crate) fn write_bytes(&mut self, bytes: &[u8]) {
        self.h.write_bytes(bytes);
    }
    pub(crate) fn finish(&self) -> u64 {
        self.h.finish()
    }
    pub(crate) fn enable_trace(&mut self) {
        self.trace = Some(Vec::new());
    }
    pub(crate) fn take_trace(&mut self) -> Vec<[u64; 3]> {
        self.trace.as_mut().map(std::mem::take).unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_and_content_matter() {
        let mut a = Digest::default();
        let mut b = Digest::default();
        a.write_u64(1);
        a.write_u64(2);
        b.write_u64(2);
        b.write_u64(1);
        assert_ne!(a.finish(), b.finish());
        let mut c = Digest::default();
        let mut d = Digest::default();
        c.write_bytes(b"abc");
        d.write_bytes(b"abc\0");
        assert_ne!(c.finish(), d.finish());
    }
}
