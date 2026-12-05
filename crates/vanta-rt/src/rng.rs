//! RNG tất định tự viết: SplitMix64 gieo cho xoshiro256**. Chỉ số nguyên.
//! Không export ra ngoài crate: người dùng chỉ thấy `Draw` (qua `with_rng`), để mọi lần rút đều vào digest.

/// SplitMix64 (Vigna). Dùng để gieo và để băm nhẹ seed.
pub(crate) struct SplitMix64(u64);

impl SplitMix64 {
    pub(crate) fn new(seed: u64) -> Self {
        SplitMix64(seed)
    }
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// xoshiro256** (Blackman/Vigna).
pub(crate) struct Xoshiro256 {
    s: [u64; 4],
}

impl Xoshiro256 {
    pub(crate) fn from_seed(seed: u64) -> Self {
        let mut sm = SplitMix64::new(seed);
        Xoshiro256 {
            s: [sm.next(), sm.next(), sm.next(), sm.next()],
        }
    }
    pub(crate) fn next(&mut self) -> u64 {
        let s = &mut self.s;
        let result = s[1].wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = s[1] << 17;
        s[2] ^= s[0];
        s[3] ^= s[1];
        s[1] ^= s[2];
        s[0] ^= s[3];
        s[2] ^= t;
        s[3] = s[3].rotate_left(45);
        result
    }
}

/// Số nguyên đều trong `[0, n)` (Lemire, không chia trên đường nhanh, không thiên lệch). `n > 0`.
pub(crate) fn below(n: u64, mut next: impl FnMut() -> u64) -> u64 {
    assert!(n > 0, "below(0)");
    let mut m = u128::from(next()) * u128::from(n);
    // `m as u64` cố ý cắt lấy nửa thấp của tích 128 bit.
    let mut low = m as u64;
    if low < n {
        let threshold = n.wrapping_neg() % n;
        while low < threshold {
            m = u128::from(next()) * u128::from(n);
            low = m as u64;
        }
    }
    (m >> 64) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitmix_known_vector() {
        // Vector tham chiếu của SplitMix64 với seed 0.
        let mut s = SplitMix64::new(0);
        assert_eq!(s.next(), 0xE220_A839_7B1D_CDAF);
        assert_eq!(s.next(), 0x6E78_9E6A_A1B9_65F4);
    }

    #[test]
    fn xoshiro_is_deterministic_and_streams_differ() {
        let mut a = Xoshiro256::from_seed(7);
        let mut b = Xoshiro256::from_seed(7);
        let mut c = Xoshiro256::from_seed(8);
        let (x, y, z) = (a.next(), b.next(), c.next());
        assert_eq!(x, y);
        assert_ne!(x, z);
    }

    #[test]
    fn below_in_range_and_covers() {
        let mut r = Xoshiro256::from_seed(1);
        let mut seen = [false; 7];
        for _ in 0..1000 {
            let v = below(7, || r.next());
            seen[usize::try_from(v).unwrap()] = true;
        }
        assert!(seen.iter().all(|&b| b));
    }
}
