//! Định dạng trên đĩa của log server và bộ quét (không có chính sách: chính sách recovery ở `recover.rs`).
//!
//! ```text
//! file    = header rồi các record nối nhau, KHÔNG đệm sector
//! header  = [magic u64][gen u64][inc u64][prev_gen u64][prefix_rv u64][susp u64][n u64][(inc_j u64, n_j u64) x n][crc32c u32]
//! record  = [magic u32][len u32][prev u64][v u64][kcv u64][kind u32][payload][crc32c u32]
//!           len = tổng byte của record; crc32c trên mọi byte đứng trước nó (CRC ở CUỐI nên tính trên một slice liền)
//! ```
//! Bảng `(inc_j, n_j)` của header niêm phong các file cũ của cùng gen: chuỗi log của segment = `n_j` record đầu của
//! từng file `j` theo thứ tự bảng, rồi mọi record hợp lệ của chính file này. Write mồ côi của incarnation cũ đáp xuống
//! file cũ nằm ngoài `n_j` nên không bao giờ vào chuỗi (cùng ý với `durablelog`).
use vanta_io::codec::{Reader, Writer};
use vanta_io::crc32c::crc32c;
use vanta_rt::{File, IoBuf, IoError, IoResult};

use crate::msg::{get_slices, put_slices};
use crate::types::{Batch, Gen, TxnSlice, Version};

pub(super) const REC_MAGIC: u32 = 0x4C52_4543;
pub(super) const HDR_MAGIC: u64 = 0x4C4F_4748_4452_0002;
pub(super) const REC_FIXED: usize = 36;
const REC_CRC: usize = 4;
const HDR_FIXED: usize = 56;
/// Trần một record: record lớn hơn bị coi là hỏng (len rác không bắt quét đọc cả đĩa).
pub(super) const MAX_REC: usize = 4 << 20;
const MAX_TABLE: usize = 4096;
const WINDOW: usize = 256 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Append,
    /// Do `Copy` (chép lịch sử): `kcv = 0`, không tính vào `started`.
    Copy,
}

/// Một record đã mã hoá, nối vào `out`; trả số byte.
pub(super) fn encode_rec(
    out: &mut Vec<u8>,
    prev: Version,
    v: Version,
    kcv: Version,
    kind: Kind,
    slices: &[TxnSlice],
) -> usize {
    let mut w = Writer::new();
    w.u32(REC_MAGIC)
        .u32(0)
        .u64(prev)
        .u64(v)
        .u64(kcv)
        .u32(match kind {
            Kind::Append => 0,
            Kind::Copy => 1,
        });
    put_slices(&mut w, slices);
    let mut body = w.finish();
    let total = body.len() + REC_CRC;
    body[4..8].copy_from_slice(&u32::try_from(total).expect("record fits u32").to_le_bytes());
    let crc = crc32c(&body);
    out.extend_from_slice(&body);
    out.extend_from_slice(&crc.to_le_bytes());
    total
}

fn le32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().expect("4 bytes"))
}
fn le64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().expect("8 bytes"))
}

/// Giải mã một record đọc lại theo chỉ mục của log. `None`: đĩa đã đổi dưới chân (sai độ dài hay crc). Payload qua crc mà
/// không giải mã được là bug, không phải input xấu.
pub(super) fn decode_rec(rec: &[u8]) -> Option<Batch> {
    let len = le32(rec, 4) as usize;
    if rec.len() != len || crc32c(&rec[..len - REC_CRC]) != le32(rec, len - REC_CRC) {
        return None;
    }
    let mut r = Reader::new(&rec[REC_FIXED..len - REC_CRC]);
    let slices = get_slices(&mut r).expect("payload hợp lệ");
    r.finish().expect("payload không thừa byte");
    Some((le64(rec, 16), slices))
}

/// Metadata một record đã quét (không giữ payload).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RawEnt {
    pub prev: Version,
    pub v: Version,
    pub kcv: Version,
    pub kind: Kind,
    pub off: u64,
    pub len: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stop {
    /// Hết file đúng ranh giới (hoặc đủ `limit` record), phần còn lại (nếu có) toàn số 0.
    Clean,
    /// Dừng ở record sai (magic, len, CRC, thứ tự `v`), cụt giữa chừng, hoặc có byte khác 0 sau vùng trống.
    Bad,
}

/// Cửa sổ đọc tuần tự: không bao giờ giữ cả file trong RAM.
struct Win<'a> {
    file: &'a File,
    flen: u64,
    base: u64,
    buf: IoBuf,
}

impl<'a> Win<'a> {
    fn new(file: &'a File) -> IoResult<Self> {
        Ok(Win {
            file,
            flen: file.len()?,
            base: 0,
            buf: IoBuf::zeroed(0),
        })
    }

    /// `n` byte tại `pos`, hoặc `None` nếu file không đủ hay chỗ đó đọc lỗi (người gọi coi như record hỏng tại đó).
    async fn at(&mut self, pos: u64, n: usize) -> IoResult<Option<&[u8]>> {
        if pos + n as u64 > self.flen {
            return Ok(None);
        }
        let end = self.base + self.buf.len() as u64;
        if pos < self.base || pos + n as u64 > end {
            let want = n.max(WINDOW).min((self.flen - pos) as usize);
            let (mut r, mut b) = self.file.read_at(IoBuf::zeroed(want), pos).await;
            if r.as_ref().is_err_and(|e| *e != IoError::Dead) && want > n {
                // Đọc lại đúng `n` byte: sector hỏng nằm sau record này không được làm mất nó.
                (r, b) = self.file.read_at(IoBuf::zeroed(n), pos).await;
            }
            let got = match r {
                Ok(got) => got,
                Err(IoError::Dead) => return Err(IoError::Dead),
                Err(_) => return Ok(None),
            };
            b.truncate(got);
            self.base = pos;
            self.buf = b;
            if self.buf.len() < n {
                // Size khai báo vượt phần đọc được: write đang bay của incarnation trước chưa đáp xuống. Phần đó chưa
                // từng được ack (ack chỉ sau write + sync xong), coi file kết thúc ở đây.
                self.flen = self.base + self.buf.len() as u64;
                return Ok(None);
            }
        }
        let at = (pos - self.base) as usize;
        Ok(Some(&self.buf[at..at + n]))
    }

    /// Mọi byte từ `pos` tới hết file đều là 0.
    async fn zeros_from(&mut self, mut pos: u64) -> IoResult<bool> {
        while pos < self.flen {
            let n = WINDOW.min((self.flen - pos) as usize);
            let Some(b) = self.at(pos, n).await? else {
                return Ok(false);
            };
            if b.iter().any(|x| *x != 0) {
                return Ok(false);
            }
            pos += n as u64;
        }
        Ok(true)
    }
}

/// Quét record của `file` bắt đầu ở `start`, tối đa `limit` record. Trả record hợp lệ, offset ngay sau record cuối hợp
/// lệ, và lý do dừng. Không kiểm liên tục `prev` giữa các record (việc của `recover`), chỉ `v > prev` trong từng record.
pub(super) async fn scan(
    file: &File,
    start: u64,
    limit: usize,
) -> IoResult<(Vec<RawEnt>, u64, Stop)> {
    let mut w = Win::new(file)?;
    let mut ents = Vec::new();
    let mut pos = start;
    loop {
        if ents.len() >= limit {
            return Ok((ents, pos, Stop::Clean));
        }
        if pos >= w.flen {
            return Ok((ents, pos, Stop::Clean));
        }
        let Some(h) = w.at(pos, 8.min((w.flen - pos) as usize)).await? else {
            // `at` chỉ thất bại ở đây khi đọc ngắn và đã co `flen`: hết phần đọc được ngay tại ranh giới record.
            return Ok((
                ents,
                pos,
                if pos >= w.flen {
                    Stop::Clean
                } else {
                    Stop::Bad
                },
            ));
        };
        if h.len() < 8 {
            let zero = h.iter().all(|b| *b == 0);
            return Ok((ents, pos, if zero { Stop::Clean } else { Stop::Bad }));
        }
        let (magic, len) = (le32(h, 0), le32(h, 4) as usize);
        if magic == 0 {
            let stop = if w.zeros_from(pos).await? {
                Stop::Clean
            } else {
                Stop::Bad
            };
            return Ok((ents, pos, stop));
        }
        if magic != REC_MAGIC || !(REC_FIXED + REC_CRC..=MAX_REC).contains(&len) {
            return Ok((ents, pos, Stop::Bad));
        }
        let Some(rec) = w.at(pos, len).await? else {
            return Ok((ents, pos, Stop::Bad));
        };
        if crc32c(&rec[..len - REC_CRC]) != le32(rec, len - REC_CRC) {
            return Ok((ents, pos, Stop::Bad));
        }
        let kind = match le32(rec, 32) {
            0 => Kind::Append,
            1 => Kind::Copy,
            _ => return Ok((ents, pos, Stop::Bad)),
        };
        let e = RawEnt {
            prev: le64(rec, 8),
            v: le64(rec, 16),
            kcv: le64(rec, 24),
            kind,
            off: pos,
            len: len as u32,
        };
        if e.v <= e.prev {
            return Ok((ents, pos, Stop::Bad));
        }
        ents.push(e);
        pos += len as u64;
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Hdr {
    pub generation: Gen,
    pub inc: u64,
    pub prev_gen: Gen,
    pub prefix_rv: Version,
    pub susp: bool,
    /// `(inc_j, n_j)` của các file cũ cùng gen, theo thứ tự chuỗi.
    pub table: Vec<(u64, u64)>,
}

impl Hdr {
    pub fn encoded_len(&self) -> u64 {
        (HDR_FIXED + 16 * self.table.len() + REC_CRC) as u64
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.u64(HDR_MAGIC)
            .u64(self.generation)
            .u64(self.inc)
            .u64(self.prev_gen)
            .u64(self.prefix_rv)
            .u64(u64::from(self.susp))
            .u64(self.table.len() as u64);
        for (i, n) in &self.table {
            w.u64(*i).u64(*n);
        }
        let mut b = w.finish();
        let crc = crc32c(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        b
    }
}

pub(super) enum HdrState {
    /// File rỗng hoặc đầu file toàn số 0: header chưa từng tới đĩa, nên chưa có record nào được ack.
    Absent,
    /// Có byte nhưng không phải header hợp lệ (xé, lật bit).
    Bad,
    Valid(Hdr),
}

pub(super) async fn read_header(file: &File) -> IoResult<HdrState> {
    let mut w = Win::new(file)?;
    let flen = w.flen;
    if flen == 0 {
        return Ok(HdrState::Absent);
    }
    let head = w
        .at(0, HDR_FIXED.min(flen as usize))
        .await?
        .map(<[u8]>::to_vec);
    let Some(head) = head else {
        return Ok(HdrState::Bad);
    };
    if head.len() >= 8 && le64(&head, 0) == 0 {
        return Ok(HdrState::Absent);
    }
    if head.len() < HDR_FIXED || le64(&head, 0) != HDR_MAGIC {
        return Ok(HdrState::Bad);
    }
    let n = le64(&head, 48);
    if n > MAX_TABLE as u64 {
        return Ok(HdrState::Bad);
    }
    let total = HDR_FIXED + 16 * n as usize + REC_CRC;
    let Some(all) = w.at(0, total).await? else {
        return Ok(HdrState::Bad);
    };
    if crc32c(&all[..total - REC_CRC]) != le32(all, total - REC_CRC) {
        return Ok(HdrState::Bad);
    }
    let table = (0..n as usize)
        .map(|i| {
            (
                le64(all, HDR_FIXED + 16 * i),
                le64(all, HDR_FIXED + 16 * i + 8),
            )
        })
        .collect();
    Ok(HdrState::Valid(Hdr {
        generation: le64(all, 8),
        inc: le64(all, 16),
        prev_gen: le64(all, 24),
        prefix_rv: le64(all, 32),
        susp: le64(all, 40) != 0,
        table,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Mutation;

    #[test]
    fn record_roundtrips_and_crc_covers_every_byte() {
        let slices = vec![vec![Mutation::Set(b"k".to_vec(), b"v".to_vec())], vec![]];
        let mut out = Vec::new();
        let n = encode_rec(&mut out, 5, 9, 4, Kind::Append, &slices);
        assert_eq!(n, out.len());
        assert_eq!(decode_rec(&out), Some((9, slices)));
        for i in 0..out.len() {
            let mut bad = out.clone();
            bad[i] ^= 1;
            let magic_ok = le32(&bad, 0) == REC_MAGIC;
            let len_ok = le32(&bad, 4) as usize == bad.len();
            let crc_ok = crc32c(&bad[..bad.len() - REC_CRC]) == le32(&bad, bad.len() - REC_CRC);
            assert!(
                !(magic_ok && len_ok && crc_ok),
                "lật bit {i} không bị phát hiện"
            );
        }
    }

    #[test]
    fn header_length_matches_encoding() {
        let h = Hdr {
            generation: 2,
            inc: 3,
            prev_gen: 1,
            prefix_rv: 7,
            susp: true,
            table: vec![(1, 4), (2, 0)],
        };
        assert_eq!(h.encode().len() as u64, h.encoded_len());
    }
}
