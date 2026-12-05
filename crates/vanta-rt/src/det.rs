//! Map/set tất định. `BTreeMap`: thứ tự duyệt cố định theo khoá, không có hasher ngẫu nhiên.
//! Không tự viết hash map khi chưa có số đo cho thấy cần (phase 01, mục 6).
use std::collections::{BTreeMap, BTreeSet};

pub type DetMap<K, V> = BTreeMap<K, V>;
pub type DetSet<T> = BTreeSet<T>;
