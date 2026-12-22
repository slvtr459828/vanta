//! Mã hoá page 4096 B (ADR-0018 E-1): little-endian tường minh, `PAGE_EPOCH` riêng, crc32c phủ cả page (trường crc = 0).
//!
//! ```text
//! header (27 B): magic u32 | kind u8 | page_epoch u16 | page_no u64 | write_gen u64 | crc32c u32
//! leaf:   count u16 | slot[count] u16 (offset từ đầu page) | ...trống... | cell từ cuối page: klen u16, vlen u32, key, value
//!         cell overflow: vlen = len | OVF_FLAG (bit 31), body sau key là `page_no u64 | write_gen u64` của page đầu chuỗi
//! branch: count u16 | right_page u64 | right_gen u64 | slot[count] u16 | ...trống... | cell: klen u16, key, page u64, wgen u64
//! overflow: next_no u64 | next_gen u64 (next_no = 0: hết chuỗi) | len u16 | data[len]
//! ```
//! Cell inline giữ nguyên byte như phase 02 (`vlen` không bao giờ có bit 31); cell overflow dùng bit đó nên không đổi format cũ.
//! Branch có `count` khoá và `count + 1` con: con `i` giữ khoá `< key[i]`, con cuối (cực phải) giữ khoá `>= key[count-1]`.
//! Decode là hàm toàn phần: byte bất kỳ cho `Ok` hoặc `Err`, không panic (đọc qua `Reader`, mọi offset kiểm biên).
use vanta_io::IoBuf;
use vanta_io::codec::Reader;
use vanta_io::crc32c::crc32c;

pub type Key = Vec<u8>;
pub type Value = Vec<u8>;

pub const PAGE: usize = 4096;
/// Hằng riêng của `vanta-btree`, không lấy `FORMAT_EPOCH` (ADR-0018 E-1). Đổi format page = tăng nó + sinh lại fixture.
pub const PAGE_EPOCH: u16 = 1;
pub const MAGIC: u32 = 0x4254_5650; // "PVTB"
pub const KIND_META: u8 = 1;
pub const KIND_BRANCH: u8 = 2;
pub const KIND_LEAF: u8 = 3;
pub const KIND_OVERFLOW: u8 = 4;
pub const HDR: usize = 27;
const CRC_OFF: usize = 23;

/// Trần khoá (ADR-0018 E-9).
pub const MAX_KEY: usize = 1024;
/// Trần value (ADR-0018 E-9). Vượt là lỗi lập trình.
pub const MAX_VALUE: usize = 128 * 1024;
/// Value dài hơn nằm ở chuỗi overflow. 320 chọn sao cho ba cell tệ nhất (key `MAX_KEY`, value `INLINE_MAX`:
/// 3 x (8 + 1024 + 320) = 4056 B) vẫn vừa một leaf (`LEAF_CAP` = 4067 B). Bốn cell key tối đa không bao giờ vừa một page
/// 4 KiB (4 x 1032 > 4067) dù value rỗng, nên 3 là mức cao nhất có thể bảo đảm.
pub const INLINE_MAX: usize = 320;
/// Số byte value trong một page overflow.
pub const OVF_CAP: usize = PAGE - HDR - 18;
const OVF_FLAG: u32 = 1 << 31;

const LEAF_CAP: usize = PAGE - HDR - 2;
const BRANCH_CAP: usize = PAGE - HDR - 2 - 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Child {
    pub no: u64,
    pub wgen: u64,
}

/// Value trong cell leaf: nhúng, hoặc con trỏ tới chuỗi overflow dài `len` byte (`len > INLINE_MAX`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Val {
    Inline(Value),
    Overflow { len: u32, head: Child },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Node {
    Leaf(Vec<(Key, Val)>),
    /// `kids.len() == keys.len() + 1`.
    Branch {
        keys: Vec<Key>,
        kids: Vec<Child>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub no: u64,
    pub wgen: u64,
    pub node: Node,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageError {
    Magic,
    Epoch,
    Kind,
    Crc,
    /// Offset/độ dài trong body ra ngoài page, hoặc khoá không tăng.
    Layout,
}

pub(crate) fn leaf_cell(k: &[u8], v: &Val) -> usize {
    2 + 6
        + k.len()
        + match v {
            Val::Inline(v) => v.len(),
            Val::Overflow { .. } => 16,
        }
}
pub(crate) fn branch_cell(k: &[u8]) -> usize {
    2 + 2 + k.len() + 16
}
pub(crate) const fn leaf_cap() -> usize {
    LEAF_CAP
}
pub(crate) const fn branch_cap() -> usize {
    BRANCH_CAP
}

pub(crate) fn put(buf: &mut [u8], off: usize, b: &[u8]) {
    buf[off..off + b.len()].copy_from_slice(b);
}

/// Ghi header (crc để 0, `seal` điền sau).
pub(crate) fn write_header(buf: &mut [u8], kind: u8, no: u64, wgen: u64) {
    put(buf, 0, &MAGIC.to_le_bytes());
    buf[4] = kind;
    put(buf, 5, &PAGE_EPOCH.to_le_bytes());
    put(buf, 7, &no.to_le_bytes());
    put(buf, 15, &wgen.to_le_bytes());
}

/// Tính crc trên page (trường crc đang 0) rồi điền vào.
pub(crate) fn seal(buf: &mut [u8]) {
    let c = crc32c(buf);
    put(buf, CRC_OFF, &c.to_le_bytes());
}

/// Encode. Panic nếu node không vừa một page: người gọi (`tree`) cắt trước khi encode.
pub fn encode(p: &Page) -> IoBuf {
    let mut buf = IoBuf::zeroed(PAGE);
    let mut end = PAGE;
    match &p.node {
        Node::Leaf(es) => {
            write_header(&mut buf, KIND_LEAF, p.no, p.wgen);
            put(
                &mut buf,
                HDR,
                &u16::try_from(es.len()).expect("count").to_le_bytes(),
            );
            for (i, (k, v)) in es.iter().enumerate() {
                end -= leaf_cell(k, v) - 2;
                let slot = HDR + 2 + 2 * i;
                assert!(slot + 2 <= end, "leaf không vừa page");
                put(
                    &mut buf,
                    slot,
                    &u16::try_from(end).expect("off").to_le_bytes(),
                );
                put(
                    &mut buf,
                    end,
                    &u16::try_from(k.len()).expect("klen").to_le_bytes(),
                );
                let body = end + 6 + k.len();
                match v {
                    Val::Inline(v) => {
                        put(
                            &mut buf,
                            end + 2,
                            &u32::try_from(v.len()).expect("vlen").to_le_bytes(),
                        );
                        put(&mut buf, body, v);
                    }
                    Val::Overflow { len, head } => {
                        put(&mut buf, end + 2, &(len | OVF_FLAG).to_le_bytes());
                        put(&mut buf, body, &head.no.to_le_bytes());
                        put(&mut buf, body + 8, &head.wgen.to_le_bytes());
                    }
                }
                put(&mut buf, end + 6, k);
            }
        }
        Node::Branch { keys, kids } => {
            assert_eq!(kids.len(), keys.len() + 1);
            write_header(&mut buf, KIND_BRANCH, p.no, p.wgen);
            put(
                &mut buf,
                HDR,
                &u16::try_from(keys.len()).expect("count").to_le_bytes(),
            );
            let right = kids[keys.len()];
            put(&mut buf, HDR + 2, &right.no.to_le_bytes());
            put(&mut buf, HDR + 10, &right.wgen.to_le_bytes());
            for (i, k) in keys.iter().enumerate() {
                end -= branch_cell(k) - 2;
                let slot = HDR + 18 + 2 * i;
                assert!(slot + 2 <= end, "branch không vừa page");
                put(
                    &mut buf,
                    slot,
                    &u16::try_from(end).expect("off").to_le_bytes(),
                );
                put(
                    &mut buf,
                    end,
                    &u16::try_from(k.len()).expect("klen").to_le_bytes(),
                );
                put(&mut buf, end + 2, k);
                put(&mut buf, end + 2 + k.len(), &kids[i].no.to_le_bytes());
                put(&mut buf, end + 10 + k.len(), &kids[i].wgen.to_le_bytes());
            }
        }
    }
    seal(&mut buf);
    buf
}

fn lay<T>(_: T) -> PageError {
    PageError::Layout
}

/// Header đã kiểm `magic`, `epoch`, (tuỳ chọn) crc. Trả `(kind, page_no, write_gen)`.
pub(crate) fn check_header(buf: &[u8], check_crc: bool) -> Result<(u8, u64, u64), PageError> {
    if buf.len() != PAGE {
        return Err(PageError::Layout);
    }
    let mut r = Reader::new(buf);
    if r.u32().map_err(lay)? != MAGIC {
        return Err(PageError::Magic);
    }
    let kind = r.u8().map_err(lay)?;
    if r.u16().map_err(lay)? != PAGE_EPOCH {
        return Err(PageError::Epoch);
    }
    let no = r.u64().map_err(lay)?;
    let wgen = r.u64().map_err(lay)?;
    let crc = r.u32().map_err(lay)?;
    if check_crc {
        let mut z = buf.to_vec();
        z[CRC_OFF..CRC_OFF + 4].fill(0);
        if crc32c(&z) != crc {
            return Err(PageError::Crc);
        }
    }
    Ok((kind, no, wgen))
}

/// Decode page cây (leaf hoặc branch). `check_crc = false` chỉ cho mutant E1.
pub fn decode(buf: &[u8], check_crc: bool) -> Result<Page, PageError> {
    let (kind, no, wgen) = check_header(buf, check_crc)?;
    let mut r = Reader::new(&buf[HDR..]);
    let count = usize::from(r.u16().map_err(lay)?);
    let node = match kind {
        KIND_LEAF => {
            let slots_end = HDR + 2 + 2 * count;
            let mut es: Vec<(Key, Val)> = Vec::with_capacity(count.min(PAGE));
            for _ in 0..count {
                let off = usize::from(r.u16().map_err(lay)?);
                if off < slots_end {
                    return Err(PageError::Layout);
                }
                let mut c = Reader::new(buf.get(off..).ok_or(PageError::Layout)?);
                let klen = usize::from(c.u16().map_err(lay)?);
                let raw = c.u32().map_err(lay)?;
                let k = c.take(klen).map_err(lay)?;
                let v = if raw & OVF_FLAG == 0 {
                    Val::Inline(
                        c.take(usize::try_from(raw).map_err(lay)?)
                            .map_err(lay)?
                            .to_vec(),
                    )
                } else {
                    let len = raw & !OVF_FLAG;
                    if len as usize > MAX_VALUE {
                        return Err(PageError::Layout);
                    }
                    let head = Child {
                        no: c.u64().map_err(lay)?,
                        wgen: c.u64().map_err(lay)?,
                    };
                    Val::Overflow { len, head }
                };
                if es.last().is_some_and(|(p, _)| p.as_slice() >= k) {
                    return Err(PageError::Layout);
                }
                es.push((k.to_vec(), v));
            }
            Node::Leaf(es)
        }
        KIND_BRANCH => {
            let right = Child {
                no: r.u64().map_err(lay)?,
                wgen: r.u64().map_err(lay)?,
            };
            let slots_end = HDR + 18 + 2 * count;
            let mut keys: Vec<Key> = Vec::with_capacity(count.min(PAGE));
            let mut kids = Vec::with_capacity(count.min(PAGE) + 1);
            for _ in 0..count {
                let off = usize::from(r.u16().map_err(lay)?);
                if off < slots_end {
                    return Err(PageError::Layout);
                }
                let mut c = Reader::new(buf.get(off..).ok_or(PageError::Layout)?);
                let klen = usize::from(c.u16().map_err(lay)?);
                let k = c.take(klen).map_err(lay)?;
                let child = Child {
                    no: c.u64().map_err(lay)?,
                    wgen: c.u64().map_err(lay)?,
                };
                if keys.last().is_some_and(|p| p.as_slice() >= k) {
                    return Err(PageError::Layout);
                }
                keys.push(k.to_vec());
                kids.push(child);
            }
            kids.push(right);
            Node::Branch { keys, kids }
        }
        _ => return Err(PageError::Kind),
    };
    Ok(Page { no, wgen, node })
}

/// Page overflow đã giải mã: `next.no == 0` là hết chuỗi.
pub struct Overflow<'a> {
    pub no: u64,
    pub wgen: u64,
    pub next: Child,
    pub data: &'a [u8],
}

/// Encode một page overflow. Panic nếu `data` dài hơn `OVF_CAP`: người gọi cắt trước.
pub fn encode_overflow(no: u64, wgen: u64, next: Child, data: &[u8]) -> IoBuf {
    assert!(data.len() <= OVF_CAP);
    let mut buf = IoBuf::zeroed(PAGE);
    write_header(&mut buf, KIND_OVERFLOW, no, wgen);
    put(&mut buf, HDR, &next.no.to_le_bytes());
    put(&mut buf, HDR + 8, &next.wgen.to_le_bytes());
    put(
        &mut buf,
        HDR + 16,
        &u16::try_from(data.len()).expect("len").to_le_bytes(),
    );
    put(&mut buf, HDR + 18, data);
    seal(&mut buf);
    buf
}

/// Decode page overflow; hàm toàn phần như `decode`. `check_crc = false` chỉ cho mutant E1.
pub fn decode_overflow(buf: &[u8], check_crc: bool) -> Result<Overflow<'_>, PageError> {
    let (kind, no, wgen) = check_header(buf, check_crc)?;
    if kind != KIND_OVERFLOW {
        return Err(PageError::Kind);
    }
    let mut r = Reader::new(&buf[HDR..]);
    let next = Child {
        no: r.u64().map_err(lay)?,
        wgen: r.u64().map_err(lay)?,
    };
    let len = usize::from(r.u16().map_err(lay)?);
    if len > OVF_CAP {
        return Err(PageError::Layout);
    }
    let data = r.take(len).map_err(lay)?;
    Ok(Overflow {
        no,
        wgen,
        next,
        data,
    })
}
