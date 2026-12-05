//! Frame trên dây (ADR-0011, ADR-0013 D2) và bộ đệm nhận `FrameReader`. Chỉ là byte nên nằm ở `vanta-io` cùng codec
//! (D3); `vanta-kv::rpc` (lớp 2) dựng lên trên.
//!
//! ```text
//! [len: u32][crc32c: u32][FORMAT_EPOCH: u16][kind: u16][corr_id: u64][payload]
//! ```
//! - `len` = số byte SAU trường `len` (`16 + payload`), tức frame dài `4 + len`. Trần `FRAME_MAX_LEN` (4 MiB): vượt
//!   là lỗi và bên nhận phải đóng kết nối, không chờ đủ byte (một `len` rác không được làm bên nhận đệm vô hạn).
//! - `crc32c` phủ MỌI THỨ sau nó (epoch, kind, corr_id, payload). Epoch khác `FORMAT_EPOCH` là `Err`, không đoán.
//! - Golden fixture ở `tests` bên dưới khoá từng byte. Sửa format = tăng `FORMAT_EPOCH` + sửa bảng hex.
use crate::codec::{DecodeError, FORMAT_EPOCH, Reader, Writer};
use crate::crc32c::crc32c;

/// Phần cố định sau `len`: crc 4 + epoch 2 + kind 2 + corr_id 8.
pub const FRAME_MIN_LEN: u32 = 16;
pub const FRAME_MAX_LEN: u32 = 4 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    pub kind: u16,
    pub corr_id: u64,
    pub payload: &'a [u8],
}

/// Encode một frame. Panic nếu payload làm `len` vượt `FRAME_MAX_LEN`: mọi bên nhận sẽ từ chối frame đó, nên đây là lỗi
/// của người gửi (tự giới hạn kích thước message), không phải input không tin cậy.
pub fn encode_frame(kind: u16, corr_id: u64, payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(payload.len())
        .ok()
        .and_then(|n| n.checked_add(FRAME_MIN_LEN))
        .filter(|&n| n <= FRAME_MAX_LEN)
        .expect("frame payload exceeds FRAME_MAX_LEN");
    let mut w = Writer::with_capacity(4 + len as usize);
    w.u32(len)
        .u32(0)
        .u16(FORMAT_EPOCH)
        .u16(kind)
        .u64(corr_id)
        .raw(payload);
    let mut b = w.finish();
    let crc = crc32c(&b[8..]);
    b[4..8].copy_from_slice(&crc.to_le_bytes());
    b
}

/// Cắt frame đầu tiên của `buf`. `Ok(None)` = chưa đủ byte; `Ok(Some((frame, n)))` = frame chiếm `n` byte đầu.
/// `len` được kiểm ngay khi có 4 byte đầu, trước khi chờ phần còn lại.
fn parse(buf: &[u8]) -> Result<Option<(Frame<'_>, usize)>, DecodeError> {
    let Some(head) = buf.first_chunk::<4>() else {
        return Ok(None);
    };
    let len = u32::from_le_bytes(*head);
    if !(FRAME_MIN_LEN..=FRAME_MAX_LEN).contains(&len) {
        return Err(DecodeError::BadLen(len));
    }
    let total = 4 + len as usize;
    let Some(body) = buf.get(4..total) else {
        return Ok(None);
    };
    let mut r = Reader::new(body);
    let crc = r.u32()?;
    if crc32c(&body[4..]) != crc {
        return Err(DecodeError::BadCrc);
    }
    let epoch = r.u16()?;
    if epoch != FORMAT_EPOCH {
        return Err(DecodeError::BadEpoch(epoch));
    }
    let kind = r.u16()?;
    let corr_id = r.u64()?;
    let payload = r.take(r.remaining())?;
    Ok(Some((
        Frame {
            kind,
            corr_id,
            payload,
        },
        total,
    )))
}

/// Decode đúng một frame nguyên vẹn (không thiếu, không thừa).
pub fn decode_frame(buf: &[u8]) -> Result<Frame<'_>, DecodeError> {
    match parse(buf)? {
        None => Err(DecodeError::Truncated),
        Some((_, n)) if n != buf.len() => Err(DecodeError::Trailing),
        Some((f, _)) => Ok(f),
    }
}

/// Bộ đệm nhận: nối các khúc `recv` (ranh giới tuỳ ý), cắt frame hoàn chỉnh, giữ phần dư. Không dựa vào ranh giới
/// `recv`. Một copy vào bộ đệm liền mạch là chủ ý (ADR-0013 D1: decode một lần từ đây vào kiểu domain). Bộ đệm không
/// vượt `4 + FRAME_MAX_LEN` cộng một khúc, vì `len` được kiểm trước khi đệm tiếp.
///
/// Sau lần `Err` đầu tiên luồng coi như hỏng: mọi `pop` sau đó trả lại cùng lỗi; người dùng phải đóng kết nối.
#[derive(Default, Debug)]
pub struct FrameReader {
    buf: Vec<u8>,
    /// Đầu của phần chưa tiêu thụ trong `buf`.
    pos: usize,
    failed: Option<DecodeError>,
}

impl FrameReader {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, chunk: &[u8]) {
        // Luồng đã hỏng: không đệm thêm, peer xấu không làm bộ nhớ tăng vô hạn khi caller chưa kịp đóng kết nối.
        if self.failed.is_some() {
            return;
        }
        if self.pos > 0 {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
        self.buf.extend_from_slice(chunk);
    }

    /// Frame hoàn chỉnh kế tiếp, hoặc `Ok(None)` nếu cần thêm byte. Frame mượn bộ đệm tới lần `push`/`pop` sau.
    pub fn pop(&mut self) -> Result<Option<Frame<'_>>, DecodeError> {
        if let Some(e) = self.failed {
            return Err(e);
        }
        let base = self.pos;
        match parse(&self.buf[base..]) {
            Ok(None) => Ok(None),
            Ok(Some((f, n))) => {
                self.pos = base + n;
                Ok(Some(f))
            }
            Err(e) => {
                self.failed = Some(e);
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
            .collect()
    }

    /// Golden fixture: `(tên, kind, corr_id, payload, hex)`. Test đỏ in hex mới: chép vào bảng CÓ CHỦ Ý và tăng
    /// `FORMAT_EPOCH` (không có công cụ `--update`). Hex gồm `len`, `crc32c`, epoch, kind, corr_id, payload; crc được
    /// tính độc lập bằng một bản tham chiếu ngoài repo khi tạo bảng.
    const GOLDEN: &[(&str, u16, u64, &[u8], &str)] = &[
        (
            "empty",
            0x0001,
            0x0102_0304_0506_0708,
            &[],
            "100000005eaa967b010001000807060504030201",
        ),
        (
            "payload4",
            0xBEEF,
            0,
            &[0xDE, 0xAD, 0xBE, 0xEF],
            "14000000b39f4c440100efbe0000000000000000deadbeef",
        ),
    ];

    #[test]
    fn golden_fixture_pins_every_byte() {
        for &(name, kind, corr, payload, want) in GOLDEN {
            let got = encode_frame(kind, corr, payload);
            assert_eq!(
                hex(&got),
                want,
                "golden `{name}` đổi: nếu cố ý, tăng FORMAT_EPOCH và chép hex mới ở dòng `got` vào GOLDEN"
            );
            let bytes = unhex(want);
            let f = decode_frame(&bytes).expect("decode golden");
            assert_eq!(
                (f.kind, f.corr_id, f.payload),
                (kind, corr, payload),
                "{name}"
            );
        }
    }

    #[test]
    fn rejects_foreign_epoch_even_with_valid_crc() {
        let mut b = encode_frame(1, 2, b"x");
        b[8..10].copy_from_slice(&(FORMAT_EPOCH + 1).to_le_bytes());
        let crc = crc32c(&b[8..]);
        b[4..8].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            decode_frame(&b),
            Err(DecodeError::BadEpoch(FORMAT_EPOCH + 1))
        );
    }

    #[test]
    fn every_flipped_bit_is_rejected() {
        let good = encode_frame(7, 9, b"payload");
        for i in 0..good.len() * 8 {
            let mut b = good.clone();
            b[i / 8] ^= 1 << (i % 8);
            assert!(decode_frame(&b).is_err(), "bit {i} không bị bắt");
        }
    }

    #[test]
    fn every_truncation_is_rejected_and_extra_bytes_too() {
        let good = encode_frame(7, 9, b"payload");
        for cut in 0..good.len() {
            assert_eq!(
                decode_frame(&good[..cut]),
                Err(DecodeError::Truncated),
                "cut {cut}"
            );
        }
        let mut more = good.clone();
        more.push(0);
        assert_eq!(decode_frame(&more), Err(DecodeError::Trailing));
    }

    #[test]
    fn len_bounds_are_enforced_before_waiting_for_bytes() {
        for len in [0, FRAME_MIN_LEN - 1, FRAME_MAX_LEN + 1, u32::MAX] {
            let mut r = FrameReader::new();
            r.push(&len.to_le_bytes());
            assert_eq!(r.pop().err(), Some(DecodeError::BadLen(len)), "len {len}");
            assert_eq!(r.pop().err(), Some(DecodeError::BadLen(len)), "lỗi là bền");
        }
        // Đúng trần: chưa đủ byte thì chờ, không lỗi.
        let mut r = FrameReader::new();
        r.push(&FRAME_MAX_LEN.to_le_bytes());
        assert!(matches!(r.pop(), Ok(None)));
    }

    #[test]
    fn max_payload_roundtrips() {
        let p = vec![0xA5u8; (FRAME_MAX_LEN - FRAME_MIN_LEN) as usize];
        let b = encode_frame(3, 4, &p);
        assert_eq!(decode_frame(&b).expect("max frame").payload, &p[..]);
    }

    type Msg = (u16, u64, Vec<u8>);

    fn sample_stream() -> (Vec<Msg>, Vec<u8>) {
        let msgs: Vec<Msg> = vec![
            (1, 10, vec![]),
            (2, 11, vec![1, 2, 3]),
            (3, 12, vec![0; 17]),
            (4, 13, vec![]),
            (5, u64::MAX, (0..=40).collect()),
        ];
        let stream = msgs
            .iter()
            .flat_map(|(k, c, p)| encode_frame(*k, *c, p))
            .collect();
        (msgs, stream)
    }

    /// Đẩy `chunks` vào reader, kéo mọi frame có thể sau mỗi khúc, so với danh sách gốc.
    fn drain(chunks: &[&[u8]], want: &[Msg]) {
        let mut r = FrameReader::new();
        let mut got = Vec::new();
        for c in chunks {
            r.push(c);
            while let Some(f) = r.pop().expect("stream hợp lệ") {
                got.push((f.kind, f.corr_id, f.payload.to_vec()));
            }
        }
        assert_eq!(got, want);
    }

    #[test]
    fn reader_is_independent_of_chunk_boundaries() {
        let (msgs, s) = sample_stream();
        drain(&[&s], &msgs); // gộp: một khúc chứa mọi frame
        for i in 0..=s.len() {
            drain(&[&s[..i], &s[i..]], &msgs); // mọi điểm cắt
        }
        for i in 0..=s.len() {
            for j in i..=s.len() {
                drain(&[&s[..i], &s[i..j], &s[j..]], &msgs); // mọi cặp điểm cắt
            }
        }
        let bytes: Vec<&[u8]> = s.chunks(1).collect();
        drain(&bytes, &msgs); // từng byte một
    }

    #[test]
    fn reader_keeps_the_remainder_and_reports_incomplete() {
        let (_, s) = sample_stream();
        let first = encode_frame(1, 10, &[]);
        let mut r = FrameReader::new();
        r.push(&s[..first.len() + 3]);
        assert_eq!(r.pop().expect("ok").map(|f| f.corr_id), Some(10));
        assert!(matches!(r.pop(), Ok(None)));
        r.push(&s[first.len() + 3..]);
        assert_eq!(r.pop().expect("ok").map(|f| f.corr_id), Some(11));
    }

    #[test]
    fn corrupt_stream_fails_and_stays_failed() {
        let (_, mut s) = sample_stream();
        let n = encode_frame(1, 10, &[]).len();
        s[n + 9] ^= 1; // một bit trong frame thứ hai
        let mut r = FrameReader::new();
        r.push(&s);
        assert!(r.pop().expect("frame 1 còn tốt").is_some());
        assert_eq!(r.pop().err(), Some(DecodeError::BadCrc));
        r.push(&encode_frame(9, 9, &[]));
        assert_eq!(r.pop().err(), Some(DecodeError::BadCrc));
    }
}
