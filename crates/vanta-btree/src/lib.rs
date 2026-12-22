//! `vanta-btree`: engine bền một version, B+tree COW trên MỘT file `Disk` (ADR-0018). Engine không biết version của KV:
//! nó lưu `key -> value` và một số mờ `D`. Bề mặt: `Engine::{open, durable_point, get, range, commit}`.
//!
//! - Format: `page` (page cây), `meta` (page 0/1). Mọi trường little-endian, `PAGE_EPOCH` riêng.
//! - Commit (E-6): xây cây mới trong RAM, ghi mọi page COW song song, `sync`, ghi meta `seq % 2`, `sync`, rồi nhả page cũ vào
//!   hàng chờ tới khi không còn vé đọc của root cũ (E-7).
//! - Value > `INLINE_MAX` nằm ở chuỗi page overflow (ADR-0018 E-9); xoá là `None` trong batch (leaf rỗng gỡ khỏi cha, không merge).
//! - `open` (E-4, E-5, E-8): chờ `ZOMBIE_MAX`, chọn meta theo `seq` (có fallback), đi cây (cả chuỗi overflow) dựng tập trống, quét `write_gen` trên đĩa để đặt sàn `seq`.
//!
//! `Engine<const B: u32>`: `B != OK` gài một mutant (E1..E14) cho workload `btree-engine`; bản đúng không có nhánh runtime.
#![forbid(unsafe_code)]

mod commit;
mod meta;
mod open;
mod page;
mod pager;
mod tree;

/// Chỉ cho workload `btree-engine` (oracle đọc meta thô) và golden fixture: không phải API của engine.
#[doc(hidden)]
pub mod format {
    pub use crate::meta::{Meta, decode as decode_meta, encode as encode_meta};
    pub use crate::page::{
        Child, HDR, INLINE_MAX, KIND_BRANCH, KIND_LEAF, KIND_META, KIND_OVERFLOW, MAGIC, MAX_KEY,
        MAX_VALUE, Node, OVF_CAP, Overflow, PAGE, PAGE_EPOCH, Page, PageError, Val,
        decode as decode_page, decode_overflow, encode as encode_page, encode_overflow,
    };
}

use std::rc::Rc;

use vanta_rt::{Duration, IoError, sleep};

pub use page::{Key, Value};

use page::Child;
use pager::{Inner, Ticket};

/// Trần thời gian I/O mồ côi của incarnation đã chết còn hoàn tất được (write đáp xuống, hoặc `sync` lỗi `discard` write).
/// Cùng nguồn với cấu hình fault của sim (`vanta_rt::ZOMBIE_LANDING_MAX` = trần của write chậm nhất ở đuôi 128x cộng
/// `zombie_delay_max` swarm, và `sync` chậm nhất ở đuôi 128x). Trên backend thật là
/// một GIẢ ĐỊNH (ADR-0018 E-4); phase 05 của M3a kiểm.
pub const ZOMBIE_MAX: Duration = vanta_rt::ZOMBIE_LANDING_MAX;

pub const OK: u32 = 0;
/// Bỏ kiểm crc khi đọc page.
pub const E1: u32 = 1;
/// Bỏ `page_no` khỏi phép kiểm tự nhận dạng.
pub const E2: u32 = 2;
/// Cha không kiểm `write_gen` của con.
pub const E3: u32 = 3;
/// Nhả page cũ vào tập trống trước khi meta mới bền.
pub const E4: u32 = 4;
/// Ghi meta mà không `sync` dữ liệu trước.
pub const E5: u32 = 5;
/// Nuốt lỗi I/O khi đọc (EIO coi là page rỗng).
pub const E6: u32 = 6;
/// `NoSpace` giữa commit coi là xong.
pub const E7: u32 = 7;
/// Retry `sync` lỗi thay vì `crash_self`.
pub const E8: u32 = 8;
/// Dùng lại page khi vé đọc còn giữ root cũ.
pub const E9: u32 = 9;
/// `open` chọn meta theo slot (slot 0 trước) thay vì theo `seq`.
pub const E10: u32 = 10;
/// Split leaf làm mất cell biên.
pub const E11: u32 = 11;
/// Nhả chuỗi overflow của value bị đè/xoá ngay, trước khi meta mới bền và khi vé đọc còn giữ root cũ.
pub const E12: u32 = 12;
/// `range` bỏ key đầu của mỗi leaf sau leaf đầu.
pub const E13: u32 = 13;
/// `open` bỏ quiesce.
pub const E14: u32 = 14;

/// Khoảng nửa mở `[begin, end)`; `begin >= end` là khoảng rỗng. Cùng nghĩa với `vanta_kv::types::KeyRange` (crate này ở lớp
/// trên `vanta-kv` trong `layers.txt`, không phụ thuộc được vào nó).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyRange {
    pub begin: Key,
    pub end: Key,
}

impl KeyRange {
    pub fn new(begin: impl Into<Key>, end: impl Into<Key>) -> Self {
        KeyRange {
            begin: begin.into(),
            end: end.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EngineError {
    /// Page `page` không đọc được hoặc không tự nhất quán (crc, `page_no`, `write_gen`, EIO). `page = 0` từ `open`: không
    /// chọn được meta (cả hai slot hoặc cả hai root hỏng). Không retry, không đoán.
    Corrupt {
        page: u64,
    },
    NoSpace,
    Io(IoError),
}

pub struct Engine<const B: u32 = OK> {
    inner: Rc<Inner<B>>,
}

impl<const B: u32> Engine<B> {
    /// Mở (tạo mới nếu file chưa có hoặc chưa từng commit), chờ `ZOMBIE_MAX`, chọn meta, đi cây dựng tập trống, đọc header
    /// mọi page để `seq` kế vượt mọi `write_gen` còn trên đĩa (tốn O(số page trong file)).
    pub async fn open(path: &str) -> Result<Engine<B>, EngineError> {
        open::open::<B>(path).await
    }

    /// `D` của meta đang dùng.
    pub fn durable_point(&self) -> u64 {
        self.inner.meta.get().d
    }

    /// Đọc `key` ở root đã bền **lúc gọi** (không phải lúc poll đầu): vé đọc lấy đồng bộ trước khi trả future, nên người gọi
    /// kiểm `durable_point()` rồi gọi `get` trong cùng một bước đồng bộ là biết chắc root được đọc (storage dựa vào điều này).
    /// Chạy chồng được với `commit`.
    pub fn get<'a>(
        &'a self,
        key: &'a [u8],
    ) -> impl Future<Output = Result<Option<Value>, EngineError>> + 'a {
        let (ticket, cur): (Ticket<B>, _) = self.inner.ticket();
        self.get_at(ticket, cur, key)
    }

    async fn get_at(
        &self,
        _ticket: Ticket<B>,
        mut cur: Child,
        key: &[u8],
    ) -> Result<Option<Value>, EngineError> {
        for _ in 0..=tree::MAX_DEPTH {
            let page = self.inner.read_node(cur.no, cur.wgen).await?;
            match &page.node {
                page::Node::Leaf(es) => {
                    let Ok(i) = es.binary_search_by(|(k, _)| k.as_slice().cmp(key)) else {
                        return Ok(None);
                    };
                    return self.inner.value(&es[i].1).await.map(Some);
                }
                page::Node::Branch { keys, kids } => {
                    cur = kids[keys.partition_point(|k| k.as_slice() <= key)];
                    // Kéo dài đọc qua nhiều bước của commit: bắt E9 (vé đọc phải giữ page của root cũ).
                    if vanta_rt::buggify!() {
                        sleep(Duration::from_micros(300)).await;
                    }
                }
            }
        }
        Err(EngineError::Corrupt { page: cur.no })
    }

    /// Tối đa `limit` cặp `(key, value)` của `r`, tăng dần, ở MỘT root đã bền: vé đọc giữ suốt lượt scan (chạy chồng được với
    /// `commit`). Không có con trỏ anh em: sau mỗi leaf quay lại cha chọn con kế. Kết quả dồn vào một `Vec` (không streaming).
    /// Như `get`: root là root đã bền **lúc gọi**, vé lấy đồng bộ trước khi trả future.
    pub fn range<'a>(
        &'a self,
        r: &'a KeyRange,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(Key, Value)>, EngineError>> + 'a {
        // Khoảng rỗng không lấy vé: vé là trạng thái của pager (giữ page của root), không lấy khi không đọc.
        let at = (limit > 0 && r.begin < r.end).then(|| self.inner.ticket());
        self.range_at(at, r, limit)
    }

    async fn range_at(
        &self,
        at: Option<(Ticket<B>, Child)>,
        r: &KeyRange,
        limit: usize,
    ) -> Result<Vec<(Key, Value)>, EngineError> {
        let mut out = Vec::new();
        let Some((_ticket, root)) = at else {
            return Ok(out);
        };
        // Đường từ root xuống leaf đang đọc: (branch, chỉ số con kế tiếp cần đi).
        let mut path: Vec<(Rc<page::Page>, usize)> = Vec::new();
        let mut next = Some(root);
        let mut first_leaf = true;
        loop {
            while let Some(c) = next.take() {
                if path.len() > tree::MAX_DEPTH as usize {
                    return Err(EngineError::Corrupt { page: c.no });
                }
                let page = self.inner.read_node(c.no, c.wgen).await?;
                match &page.node {
                    page::Node::Branch { keys, kids } => {
                        let i = keys.partition_point(|k| k <= &r.begin);
                        next = Some(kids[i]);
                        path.push((Rc::clone(&page), i + 1));
                    }
                    page::Node::Leaf(es) => {
                        let from = es.partition_point(|(k, _)| k < &r.begin);
                        // E13: key đầu của mỗi leaf sau leaf đầu bị bỏ.
                        let from = if B == E13 && !first_leaf { 1 } else { from };
                        first_leaf = false;
                        for (k, v) in es.iter().skip(from) {
                            if k >= &r.end {
                                return Ok(out);
                            }
                            out.push((k.clone(), self.inner.value(v).await?));
                            if out.len() == limit {
                                return Ok(out);
                            }
                        }
                    }
                }
            }
            // Leaf xong: lên cha gần nhất còn con chưa đi, và còn nằm trong khoảng (khoá dưới của con < `end`).
            loop {
                let Some((page, i)) = path.last_mut() else {
                    return Ok(out);
                };
                let page::Node::Branch { keys, kids } = &page.node else {
                    unreachable!("path chỉ chứa branch")
                };
                if *i < kids.len() && keys[*i - 1] < r.end {
                    next = Some(kids[*i]);
                    *i += 1;
                    break;
                }
                path.pop();
            }
            // Kéo dài scan qua nhiều bước của commit: bắt E9.
            if vanta_rt::buggify!() {
                sleep(Duration::from_micros(300)).await;
            }
        }
    }

    /// Commit một batch (mỗi khoá nhiều nhất một lần) và đặt `D = d`. Hai commit chồng nhau là lỗi lập trình.
    ///
    /// KHÔNG an toàn khi future bị huỷ giữa chừng: các write đã `spawn` vẫn còn bay; page lấy từ tập trống bị rò (không vào lại
    /// tập trống tới lần `open` sau), còn page nối dài thì `page_count` không đổi nên commit kế cấp lại đúng số đó trong khi write
    /// cũ còn bay. Người gọi không được huỷ future này; cờ `committing` được trả lại khi drop chỉ để cờ không kẹt, không phải
    /// để cho phép huỷ.
    /// `None` là xoá (key không có thì không làm gì). Key <= `MAX_KEY`, value <= `MAX_VALUE`: vượt là lỗi lập trình.
    pub async fn commit(&self, batch: &[(Key, Option<Value>)], d: u64) -> Result<(), EngineError> {
        commit::commit(&self.inner, batch, d).await
    }
}
