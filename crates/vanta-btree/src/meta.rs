//! Page meta (ADR-0018 E-2): page 0 và 1, ghi luân phiên theo `seq % 2`. Header như page thường (`kind = META`,
//! `page_no` = số slot, `write_gen` = `seq`), body: `root u64 | root_write_gen u64 | D u64 | seq u64 | page_count u64`.
use vanta_io::IoBuf;
use vanta_io::codec::Reader;

use crate::page::{HDR, KIND_META, PAGE, check_header, put, seal, write_header};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Meta {
    pub root: u64,
    pub root_gen: u64,
    /// Số mờ của người dùng engine (`commit(.., d)`).
    pub d: u64,
    pub seq: u64,
    /// Số page đã cấp (kể cả page 0, 1): page `>= page_count` chưa từng thuộc cây bền.
    pub page_count: u64,
}

pub fn encode(slot: u64, m: &Meta) -> IoBuf {
    assert!(slot < 2);
    let mut b = IoBuf::zeroed(PAGE);
    write_header(&mut b, KIND_META, slot, m.seq);
    for (i, v) in [m.root, m.root_gen, m.d, m.seq, m.page_count]
        .into_iter()
        .enumerate()
    {
        put(&mut b, HDR + 8 * i, &v.to_le_bytes());
    }
    seal(&mut b);
    b
}

/// `None` khi crc/kind/page_no sai (slot không hợp lệ). `slot` là vị trí đã đọc.
pub fn decode(slot: u64, buf: &[u8]) -> Option<Meta> {
    let (kind, no, wgen) = check_header(buf, true).ok()?;
    if kind != KIND_META || no != slot {
        return None;
    }
    let mut r = Reader::new(&buf[HDR..]);
    let m = Meta {
        root: r.u64().ok()?,
        root_gen: r.u64().ok()?,
        d: r.u64().ok()?,
        seq: r.u64().ok()?,
        page_count: r.u64().ok()?,
    };
    (m.seq == wgen).then_some(m)
}
