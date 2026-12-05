//! Resolver (ADR-0006, ADR-0015 V2/V4, plan M1 phase 04).
//!
//! `StepMap` là hàm bậc thang từ key tới version của write cuối cùng. Phần vai trò (nhận batch, verdict, dedupe) nằm
//! bên dưới.
use std::collections::BTreeMap;
use std::ops::Bound;

use crate::types::{Key, KeyRange, Version};

/// Hàm bậc thang `key -> version`: entry `(b, v)` nghĩa là mọi key trong `[b, b_kế)` có write cuối ở version `v`.
/// Biên đầu tiên luôn là key rỗng (không bao giờ bị xoá), nên mọi key đều thuộc đúng một bậc; version `0` là "chưa ai
/// ghi, hoặc đã quá cũ để còn quan trọng".
///
/// Không có hai bậc kề nhau cùng giá trị sau `expire`; `insert` không gộp (gộp lúc đó tốn thêm một lần tra mỗi đầu
/// range mà `expire` chạy định kỳ làm gọn hơn).
pub struct StepMap {
    steps: BTreeMap<Key, Version>,
}

impl Default for StepMap {
    fn default() -> Self {
        StepMap {
            steps: BTreeMap::from([(Key::new(), 0)]),
        }
    }
}

impl StepMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Version của bậc chứa `k`.
    fn at(&self, k: &[u8]) -> Version {
        *self
            .steps
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(k)))
            .next_back()
            .expect("biên key rỗng luôn có")
            .1
    }

    /// Version của các bậc giao `r`, từ bậc chứa `r.begin` tới bậc cuối có biên `< r.end`. `r` PHẢI không rỗng.
    fn over(&self, r: &KeyRange) -> impl Iterator<Item = Version> {
        let first = self
            .steps
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(r.begin.as_slice())))
            .next_back()
            .expect("biên key rỗng luôn có")
            .0;
        self.steps
            .range::<Key, _>((Bound::Included(first), Bound::Excluded(&r.end)))
            .map(|(_, v)| *v)
    }

    /// Version lớn nhất của các bậc giao `r` (0 nếu `r` rỗng).
    pub fn max_version(&self, r: &KeyRange) -> Version {
        if r.is_empty() {
            return 0;
        }
        self.over(r).max().unwrap_or(0)
    }

    /// Có write nào giao `r` ở version `> rv` không (read range của transaction đọc tại `rv`).
    pub fn conflicts(&self, r: &KeyRange, rv: Version) -> bool {
        !r.is_empty() && self.over(r).any(|v| v > rv)
    }

    /// Đặt `[r.begin, r.end)` = `v`; ngoài `r` giữ nguyên. `r` rỗng thì không làm gì.
    pub fn insert(&mut self, r: &KeyRange, v: Version) {
        if r.is_empty() {
            return;
        }
        // Giá trị tại `end` phải đọc TRƯỚC khi xoá biên trong (b, e): có thể nó đến từ một biên sắp bị xoá.
        let at_end = self.at(&r.end);
        self.steps
            .extract_if(
                (Bound::Excluded(&r.begin), Bound::Excluded(&r.end)),
                |_, _| true,
            )
            .for_each(drop);
        self.steps.entry(r.end.clone()).or_insert(at_end);
        self.steps.insert(r.begin.clone(), v);
    }

    /// Version `< oldest` coi như `0` (không transaction hợp lệ nào còn có `rv` thấp hơn `oldest`), rồi gộp các bậc kề
    /// nhau cùng giá trị.
    pub fn expire(&mut self, oldest: Version) {
        let mut prev = None;
        self.steps.retain(|_, v| {
            if *v < oldest {
                *v = 0;
            }
            let keep = prev != Some(*v);
            prev = Some(*v);
            keep
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Không gian key nhỏ: `[k]` với `k` trong `0..KEYS`; `end = KEYS` là "sau key cuối".
    const KEYS: usize = 12;

    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }
    }

    fn key(i: usize) -> Key {
        // `KEYS` là mốc "sau cùng" (vẫn là một key hợp lệ lớn hơn mọi key khác).
        vec![u8::try_from(i).expect("small")]
    }

    fn range(g: &mut Lcg) -> (usize, usize) {
        let n = u64::try_from(KEYS + 1).expect("small");
        (
            usize::try_from(g.next(n)).expect("small"),
            usize::try_from(g.next(n)).expect("small"),
        )
    }

    fn kr((b, e): (usize, usize)) -> KeyRange {
        KeyRange::new(key(b), key(e))
    }

    /// Mô hình brute-force: một version cho mỗi key.
    struct Model([Version; KEYS]);

    impl Model {
        fn insert(&mut self, (b, e): (usize, usize), v: Version) {
            for k in b..e.min(KEYS) {
                self.0[k] = v;
            }
        }
        fn max_version(&self, (b, e): (usize, usize)) -> Version {
            (b..e.min(KEYS)).map(|k| self.0[k]).max().unwrap_or(0)
        }
        fn expire(&mut self, oldest: Version) {
            for v in &mut self.0 {
                if *v < oldest {
                    *v = 0;
                }
            }
        }
    }

    /// Mọi key của không gian có cùng version ở hai bên, và bất biến cấu trúc giữ nguyên.
    fn same(sm: &StepMap, m: &Model, ctx: &str) {
        for k in 0..KEYS {
            assert_eq!(sm.at(&key(k)), m.0[k], "{ctx}: key {k}");
        }
        assert_eq!(sm.steps.keys().next(), Some(&Key::new()), "{ctx}: biên đầu");
    }

    #[test]
    fn matches_brute_force_on_random_op_sequences() {
        for seed in 0..100_000u64 {
            let mut g = Lcg(seed);
            let (mut sm, mut m) = (StepMap::new(), Model([0; KEYS]));
            let mut v = 0;
            for step in 0..1 + g.next(12) {
                let ctx = format!("seed {seed} step {step}");
                match g.next(5) {
                    0..=2 => {
                        let r = range(&mut g);
                        v += 1 + g.next(3);
                        sm.insert(&kr(r), v);
                        m.insert(r, v);
                        same(&sm, &m, &ctx);
                    }
                    3 => {
                        let (r, rv) = (range(&mut g), g.next(v + 2));
                        assert_eq!(sm.max_version(&kr(r)), m.max_version(r), "{ctx}: max");
                        assert_eq!(
                            sm.conflicts(&kr(r), rv),
                            m.max_version(r) > rv,
                            "{ctx}: conflicts r {r:?} rv {rv}"
                        );
                    }
                    _ => {
                        let oldest = g.next(v + 2);
                        let before = sm.steps.len();
                        sm.expire(oldest);
                        m.expire(oldest);
                        same(&sm, &m, &ctx);
                        assert!(sm.steps.len() <= before, "{ctx}: expire không thêm biên");
                        let vals: Vec<_> = sm.steps.values().collect();
                        assert!(vals.windows(2).all(|w| w[0] != w[1]), "{ctx}: bậc kề trùng");
                    }
                }
            }
        }
    }

    #[test]
    fn hand_written_edges() {
        let (a, b, c, d) = (b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec());
        let mut sm = StepMap::new();
        let r = |x: &[u8], y: &[u8]| KeyRange::new(x, y);

        // Range rỗng và ngược: không làm gì.
        sm.insert(&r(b"b", b"b"), 5);
        sm.insert(&r(b"c", b"a"), 5);
        assert_eq!(sm.steps.len(), 1);
        assert!(!sm.conflicts(&r(b"b", b"b"), 0));
        assert!(!sm.conflicts(&r(b"c", b"a"), 0));

        // Range chứa biên đầu (key rỗng): bậc đầu bị ghi đè, biên rỗng vẫn còn.
        sm.insert(&r(b"", b"b"), 7);
        assert_eq!(sm.at(b""), 7);
        assert_eq!(sm.at(b"a"), 7);
        assert_eq!(sm.at(b"b"), 0);
        assert_eq!(sm.steps.keys().next(), Some(&Key::new()));

        // Write ở version đúng bằng rv không xung đột; lớn hơn rv thì có.
        assert!(!sm.conflicts(&r(b"a", b"b"), 7));
        assert!(sm.conflicts(&r(b"a", b"b"), 6));
        // Range đọc chỉ chạm biên phải của bậc: [b, c) không giao [.., b).
        assert!(!sm.conflicts(&r(b"b", b"c"), 0));
        // Giao đúng một key: point read `[a, a\0)`.
        assert!(sm.conflicts(&KeyRange::point(&a), 0));
        assert!(!sm.conflicts(&KeyRange::point(&b), 0));

        // Insert giữa một bậc dài tách nó làm ba, giữ giá trị cũ ở hai đầu.
        sm.insert(&r(b"a", b"b"), 9);
        assert_eq!((sm.at(b""), sm.at(b"a"), sm.at(b"b")), (7, 9, 0));
        // Insert phủ lên nhiều biên: xoá hết biên trong, giữ giá trị cũ ở `end`.
        sm.insert(&r(b"b", b"d"), 11);
        sm.insert(&r(b"", b"c"), 13);
        assert_eq!((sm.at(b""), sm.at(&c), sm.at(&d)), (13, 11, 0));
        assert_eq!(sm.max_version(&r(b"", b"z")), 13);
        assert_eq!(sm.max_version(&r(b"c", b"d")), 11);

        // expire gộp bậc cũ về 0 và bậc kề trùng.
        sm.expire(12);
        assert_eq!((sm.at(b""), sm.at(&c), sm.at(&d)), (13, 0, 0));
        assert_eq!(sm.steps.len(), 2);
        let _ = (a, b);
    }
}
