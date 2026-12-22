//! `vanta-btree`: engine bền một version, B+tree COW trên MỘT file `Disk` (ADR-0018). Commit này chỉ có format byte
//! (`page`, `meta`) và golden fixture; pager, cây, commit, open ở commit sau.
#![forbid(unsafe_code)]
#![allow(dead_code, reason = "pager và cây (commit kế) dùng phần còn lại của page/meta")]

mod meta;
mod page;

/// Chỉ cho workload `btree-engine` (oracle đọc meta thô) và golden fixture: không phải API của engine.
#[doc(hidden)]
pub mod format {
    pub use crate::meta::{Meta, decode as decode_meta, encode as encode_meta};
    pub use crate::page::{
        Child, HDR, KIND_BRANCH, KIND_LEAF, KIND_META, MAGIC, MAX_INLINE_VALUE, MAX_KEY, Node, PAGE,
        PAGE_EPOCH, Page, PageError, decode as decode_page, encode as encode_page,
    };
}

pub use page::{Key, Value};
