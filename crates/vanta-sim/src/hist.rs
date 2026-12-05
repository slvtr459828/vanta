//! Băm history của workload (gộp vào digest cuối của seed). Cùng hàm băm có tên với digest của executor: `Fx64`.
use vanta_rt::Fx64;

pub struct HistHasher(Fx64);

impl HistHasher {
    pub(crate) fn new() -> Self {
        HistHasher(Fx64::default())
    }
    pub fn write_u64(&mut self, w: u64) {
        self.0.write_u64(w);
    }
    pub fn write_bytes(&mut self, b: &[u8]) {
        self.0.write_bytes(b);
    }
    pub(crate) fn finish(&self) -> u64 {
        self.0.finish()
    }
}

/// History băm được. Quy ước: phải phản ánh MỌI thứ checker nhìn thấy (thiếu thì hai lần chạy khác nhau ở đó
/// vẫn cùng digest). Payload lớn thì băm hash của nó, đừng nhét từng byte vào `Vec<u8>`.
pub trait HistoryHash {
    fn feed(&self, h: &mut HistHasher);
}

macro_rules! int_impl {
    ($($t:ty),*) => {$(
        impl HistoryHash for $t {
            fn feed(&self, h: &mut HistHasher) {
                // Cố ý: số nguyên có dấu sang u64 theo bit.
                h.write_u64(*self as u64);
            }
        }
    )*};
}
int_impl!(u8, u16, u32, u64, usize, i64);

impl HistoryHash for bool {
    fn feed(&self, h: &mut HistHasher) {
        h.write_u64(u64::from(*self));
    }
}
impl HistoryHash for () {
    fn feed(&self, _h: &mut HistHasher) {}
}
impl HistoryHash for str {
    fn feed(&self, h: &mut HistHasher) {
        h.write_bytes(self.as_bytes());
    }
}
impl HistoryHash for String {
    fn feed(&self, h: &mut HistHasher) {
        self.as_str().feed(h);
    }
}
impl<T: HistoryHash> HistoryHash for Vec<T> {
    fn feed(&self, h: &mut HistHasher) {
        h.write_u64(self.len() as u64);
        for x in self {
            x.feed(h);
        }
    }
}
impl<T: HistoryHash> HistoryHash for Option<T> {
    fn feed(&self, h: &mut HistHasher) {
        match self {
            None => h.write_u64(0),
            Some(x) => {
                h.write_u64(1);
                x.feed(h);
            }
        }
    }
}
impl<A: HistoryHash, B: HistoryHash> HistoryHash for (A, B) {
    fn feed(&self, h: &mut HistHasher) {
        self.0.feed(h);
        self.1.feed(h);
    }
}
impl<A: HistoryHash, B: HistoryHash, C: HistoryHash> HistoryHash for (A, B, C) {
    fn feed(&self, h: &mut HistHasher) {
        self.0.feed(h);
        self.1.feed(h);
        self.2.feed(h);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash<T: HistoryHash>(x: &T) -> u64 {
        let mut h = HistHasher::new();
        x.feed(&mut h);
        h.finish()
    }

    #[test]
    fn structure_matters() {
        assert_ne!(hash(&vec![1u64, 2]), hash(&vec![2u64, 1]));
        assert_ne!(
            hash(&vec![vec![1u64], vec![]]),
            hash(&vec![vec![], vec![1u64]])
        );
        assert_ne!(hash(&Some(0u64)), hash(&None::<u64>));
        assert_ne!(hash(&"ab".to_string()), hash(&"abc".to_string()));
    }
}
