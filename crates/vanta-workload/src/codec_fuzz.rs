//! `codec-fuzz` (ADR-0013 D2): decode là hàm toàn phần. Mỗi seed sinh byte THUẦN NGẪU NHIÊN từ `Rng` của sim (luồng
//! `App`) và gọi mọi decoder hiện có: primitive của `Reader`, `decode_frame`, `FrameReader` và decoder của message RPC
//! (`decode_message`). Panic = seed fail (harness bắt `catch_unwind`); treo = watchdog của `vsim`.
//!
//! Ba nguồn byte, mỗi case một nguồn:
//! 1. byte ngẫu nhiên thuần;
//! 2. frame hợp lệ bị lật bit, cắt cụt, đổi `len`, hoặc nối rác: CRC làm hỏng ở hầu hết chỗ, nên phải kèm
//! 3. frame hợp lệ bị sửa payload/kind/epoch rồi TÍNH LẠI CRC, để byte lọt qua CRC và chạm decoder message và kiểm
//!    epoch.
//!
//! Ngoài "không panic", mỗi case kiểm các bất biến mà format hứa (history ghi mã bất biến đầu tiên bị phá, `check` báo
//! `SafetyViolation`):
//! - V1 frame hợp lệ decode lại đúng message gốc.
//! - V2 lật đúng một bit thì `decode_frame` là `Err` (CRC32C bắt mọi lỗi một bit).
//! - V3 cắt cụt thì `Err`.
//! - V4 nối rác thì `Err(Trailing)`.
//! - V5 sửa epoch (CRC tính lại) thì `Err(BadEpoch)`.
//! - V6 `FrameReader` không phụ thuộc ranh giới khúc: luồng hợp lệ cho đúng các frame gốc dù chia khúc ngẫu nhiên.
//! - V7 message decode `Ok(m)` thì encode lại rồi decode ra đúng `m`.
//! - V8 `Reader`: `remaining` không bao giờ tăng; `bytes()` không trả quá số byte còn lại; `finish` `Ok` đúng khi hết.
//! - V9 lỗi của `FrameReader` là bền: sau `Err`, mọi `pop` trả lại cùng lỗi.
use vanta_io::codec::{DecodeError, FORMAT_EPOCH, Reader, Writer};
use vanta_io::crc32c::crc32c;
use vanta_io::frame::{FRAME_MAX_LEN, FrameReader, decode_frame};
use vanta_kv::rpc::{Message, decode_message, encode_message};
use vanta_rt::{Duration, Stream, with_rng};
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, Workload};

const CASES: u32 = 48;

pub struct CodecFuzz;

#[derive(Default)]
pub struct History {
    cases: u64,
    frames_ok: u64,
    frames_err: u64,
    msgs_ok: u64,
    msgs_err: u64,
    /// Mã bất biến (V1..V9) bị phá đầu tiên.
    violation: Option<u64>,
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        for x in [
            self.cases,
            self.frames_ok,
            self.frames_err,
            self.msgs_ok,
            self.msgs_err,
        ] {
            h.write_u64(x);
        }
        self.violation.feed(h);
    }
}

impl History {
    fn require(&mut self, ok: bool, code: u64) {
        if !ok && self.violation.is_none() {
            self.violation = Some(code);
        }
    }
}

// ---------------------------------------------------------------- message mẫu

/// Message có đủ dạng trường mà M1 sẽ dùng: số cố định, blob có độ dài, danh sách có số phần tử khai báo (chỗ dễ cấp
/// phát theo độ dài do kẻ tấn công chọn), và biến thể chọn bằng `kind`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Fuzzy {
    Pair { a: u64, b: u32 },
    Blob(Vec<u8>),
    List { tag: u8, items: Vec<u32> },
}

impl Message for Fuzzy {
    fn kind(&self) -> u16 {
        match self {
            Fuzzy::Pair { .. } => 1,
            Fuzzy::Blob(_) => 2,
            Fuzzy::List { .. } => 3,
        }
    }
    fn encode(&self, w: &mut Writer) {
        match self {
            Fuzzy::Pair { a, b } => {
                w.u64(*a).u32(*b);
            }
            Fuzzy::Blob(v) => {
                w.bytes(v);
            }
            Fuzzy::List { tag, items } => {
                w.u8(*tag)
                    .u32(u32::try_from(items.len()).expect("list fits u32"));
                for x in items {
                    w.u32(*x);
                }
            }
        }
    }
    fn decode(kind: u16, r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match kind {
            1 => Ok(Fuzzy::Pair {
                a: r.u64()?,
                b: r.u32()?,
            }),
            2 => Ok(Fuzzy::Blob(r.bytes()?.to_vec())),
            3 => {
                let tag = r.u8()?;
                let n = usize::try_from(r.u32()?).map_err(|_| DecodeError::Truncated)?;
                // So số phần tử khai báo với số byte còn lại TRƯỚC khi cấp phát.
                if n.checked_mul(4).is_none_or(|need| need > r.remaining()) {
                    return Err(DecodeError::Truncated);
                }
                let mut items = Vec::with_capacity(n);
                for _ in 0..n {
                    items.push(r.u32()?);
                }
                Ok(Fuzzy::List { tag, items })
            }
            k => Err(DecodeError::BadKind(k)),
        }
    }
}

// ---------------------------------------------------------------- nguồn ngẫu nhiên (luồng App)

fn below(n: u64) -> u64 {
    with_rng(Stream::App, |r| r.below(n))
}

fn below_usize(n: usize) -> usize {
    usize::try_from(below(u64::try_from(n).expect("usize fits u64"))).expect("< n")
}

fn word32() -> u32 {
    u32::try_from(below(1 << 32)).expect("< 2^32")
}

fn bytes(n: usize) -> Vec<u8> {
    with_rng(Stream::App, |r| {
        let mut v = Vec::with_capacity(n + 8);
        while v.len() < n {
            v.extend_from_slice(&r.next_u64().to_le_bytes());
        }
        v.truncate(n);
        v
    })
}

fn sample() -> Fuzzy {
    match below(3) {
        0 => Fuzzy::Pair {
            a: with_rng(Stream::App, |r| r.next_u64()),
            b: word32(),
        },
        1 => Fuzzy::Blob(bytes(below_usize(200))),
        _ => Fuzzy::List {
            tag: u8::try_from(below(256)).expect("< 256"),
            items: (0..below(20)).map(|_| word32()).collect(),
        },
    }
}

/// Đặt lại CRC của frame đã bị sửa (phần sau trường crc) để nó lọt qua kiểm CRC.
fn fix_crc(f: &mut [u8]) {
    if f.len() >= 8 {
        let crc = crc32c(&f[8..]);
        f[4..8].copy_from_slice(&crc.to_le_bytes());
    }
}

// ---------------------------------------------------------------- decoder

/// Gọi decoder message trên một frame đã qua `decode_frame`; kiểm V7.
fn probe_message(h: &mut History, frame: &[u8]) {
    let Ok(f) = decode_frame(frame) else {
        return;
    };
    match decode_message::<Fuzzy>(&f) {
        Ok(m) => {
            h.msgs_ok += 1;
            let again = encode_message(&m, f.corr_id);
            let ok = decode_frame(&again)
                .ok()
                .and_then(|g| decode_message::<Fuzzy>(&g).ok())
                == Some(m);
            h.require(ok, 7);
        }
        Err(_) => h.msgs_err += 1,
    }
}

/// `decode_frame` trên byte bất kỳ + decoder message trên payload của nó.
fn probe_frame(h: &mut History, b: &[u8]) -> bool {
    let ok = decode_frame(b).is_ok();
    if ok {
        h.frames_ok += 1;
        probe_message(h, b);
    } else {
        h.frames_err += 1;
    }
    ok
}

/// `FrameReader` trên luồng `b` chia khúc ngẫu nhiên. Trả các frame lấy ra và lỗi (nếu có); kiểm V9.
/// `(kind, corr_id, payload)` của một frame.
type Parsed = (u16, u64, Vec<u8>);

fn probe_reader(h: &mut History, b: &[u8]) -> (Vec<Parsed>, Option<DecodeError>) {
    let mut r = FrameReader::new();
    let mut got = Vec::new();
    let mut rest = b;
    let mut err = None;
    'feed: loop {
        let n = if rest.is_empty() {
            0
        } else {
            1 + below_usize(rest.len().min(64))
        };
        let (chunk, tail) = rest.split_at(n);
        rest = tail;
        r.push(chunk);
        loop {
            match r.pop() {
                Ok(Some(f)) => got.push((f.kind, f.corr_id, f.payload.to_vec())),
                Ok(None) => break,
                Err(e) => {
                    err = Some(e);
                    break 'feed;
                }
            }
        }
        if rest.is_empty() {
            break;
        }
    }
    if let Some(e) = err {
        h.require(r.pop().err() == Some(e) && r.pop().err() == Some(e), 9);
    }
    (got, err)
}

/// Kịch bản ngẫu nhiên các primitive của `Reader` trên `b`; kiểm V8.
fn probe_primitives(h: &mut History, b: &[u8]) {
    let mut r = Reader::new(b);
    for _ in 0..below(12) {
        let before = r.remaining();
        let ok = match below(6) {
            0 => r.u8().is_ok(),
            1 => r.u16().is_ok(),
            2 => r.u32().is_ok(),
            3 => r.u64().is_ok(),
            4 => r.bytes().is_ok_and(|s| s.len() <= before),
            _ => {
                let n = below_usize(40);
                r.take(n).is_ok_and(|s| s.len() == n)
            }
        };
        let _ = ok;
        h.require(r.remaining() <= before, 8);
    }
    h.require(r.finish().is_ok() == (r.remaining() == 0), 8);
}

// ---------------------------------------------------------------- một case

fn one_case(h: &mut History) {
    h.cases += 1;
    match below(8) {
        // 1. byte thuần
        0 => {
            let b = bytes(below_usize(96));
            probe_frame(h, &b);
            probe_reader(h, &b);
            probe_primitives(h, &b);
            let kind = u16::try_from(below(5)).expect("< 5");
            let mut rd = Reader::new(&b);
            if let Ok(m) = Fuzzy::decode(kind, &mut rd) {
                h.msgs_ok += 1;
                let ok = encode_message(&m, 0);
                h.require(
                    decode_frame(&ok)
                        .ok()
                        .and_then(|g| decode_message::<Fuzzy>(&g).ok())
                        == Some(m),
                    7,
                );
            } else {
                h.msgs_err += 1;
            }
        }
        // 2a. frame hợp lệ: roundtrip, và luồng nhiều frame chia khúc ngẫu nhiên
        1 => {
            let msgs: Vec<(Fuzzy, u64)> = (0..1 + below(4))
                .map(|_| (sample(), with_rng(Stream::App, |r| r.next_u64())))
                .collect();
            let stream: Vec<u8> = msgs
                .iter()
                .flat_map(|(m, c)| encode_message(m, *c))
                .collect();
            let single = encode_message(&msgs[0].0, msgs[0].1);
            h.frames_ok += 1;
            let f = decode_frame(&single);
            h.require(
                f.as_ref()
                    .ok()
                    .and_then(|f| decode_message::<Fuzzy>(f).ok())
                    .as_ref()
                    == Some(&msgs[0].0),
                1,
            );
            let (got, err) = probe_reader(h, &stream);
            let want: Vec<Parsed> = msgs
                .iter()
                .map(|(m, c)| {
                    let b = encode_message(m, *c);
                    let f = decode_frame(&b).expect("encode is valid");
                    (f.kind, f.corr_id, f.payload.to_vec())
                })
                .collect();
            h.require(err.is_none() && got == want, 6);
        }
        // 2b. lật bit (1 bit: phải bị bắt; nhiều bit: không panic)
        2 => {
            let mut b = encode_message(&sample(), with_rng(Stream::App, |r| r.next_u64()));
            let flips = 1 + below_usize(3);
            for _ in 0..flips {
                let bit = below_usize(b.len() * 8);
                b[bit / 8] ^= 1 << (bit % 8);
            }
            let ok = probe_frame(h, &b);
            if flips == 1 {
                h.require(!ok, 2);
            }
            probe_reader(h, &b);
        }
        // 2c. cắt cụt
        3 => {
            let b = encode_message(&sample(), 1);
            let cut = &b[..below_usize(b.len())];
            let decoded = probe_frame(h, cut);
            h.require(!decoded, 3);
            probe_reader(h, cut);
            probe_primitives(h, cut);
        }
        // 2d. đổi `len`
        4 => {
            let mut b = encode_message(&sample(), 2);
            let old = u32::from_le_bytes(b[..4].try_into().expect("4 bytes"));
            let len = match below(6) {
                0 => 0,
                1 => old.wrapping_add(1),
                2 => old.wrapping_sub(1),
                3 => FRAME_MAX_LEN + 1,
                4 => u32::MAX,
                _ => word32(),
            };
            b[..4].copy_from_slice(&len.to_le_bytes());
            probe_frame(h, &b);
            probe_reader(h, &b);
        }
        // 2e. nối rác
        5 => {
            let mut b = encode_message(&sample(), 3);
            b.extend_from_slice(&bytes(1 + below_usize(32)));
            h.require(decode_frame(&b).err() == Some(DecodeError::Trailing), 4);
            h.frames_err += 1;
            probe_reader(h, &b);
        }
        // 3a. sửa payload/kind rồi tính lại CRC: byte lọt tới decoder message
        6 => {
            let mut b = encode_message(&sample(), 4);
            for _ in 0..1 + below_usize(3) {
                // sau 8 byte đầu (len, crc): epoch, kind, corr_id, payload; chừa epoch cho case sau
                let i = 10 + below_usize(b.len() - 10);
                b[i] ^= 1 << below_usize(8);
            }
            fix_crc(&mut b);
            probe_frame(h, &b);
            probe_reader(h, &b);
        }
        // 3b. sửa epoch, tính lại CRC
        _ => {
            let mut b = encode_message(&sample(), 5);
            let e = u16::try_from(below(1 << 16)).expect("< 2^16");
            b[8..10].copy_from_slice(&e.to_le_bytes());
            fix_crc(&mut b);
            let r = decode_frame(&b);
            h.require(
                r.is_ok() == (e == FORMAT_EPOCH)
                    && (e == FORMAT_EPOCH || r.err() == Some(DecodeError::BadEpoch(e))),
                5,
            );
            probe_frame(h, &b);
        }
    }
}

impl Workload for CodecFuzz {
    type History = History;
    const NAME: &'static str = "codec-fuzz";
    // Không dùng fault, driver hay heal: chỉ để thỏa trait (swarm vẫn rút cấu hình từ hai hằng này).
    const FAULT_WINDOW: Duration = Duration::from_millis(1);
    const HEAL_BASE: Duration = Duration::from_millis(1);

    async fn run(_ctx: Ctx) -> History {
        let mut h = History::default();
        for _ in 0..CASES {
            one_case(&mut h);
        }
        h
    }

    fn check(h: &History) -> Verdict {
        match h.violation {
            None => Verdict::Pass,
            Some(v) => Verdict::SafetyViolation(format!("codec-fuzz: bất biến V{v} bị phá")),
        }
    }
}

// ================================================================ `codec-fuzz-kv`: message của đường transaction M1
//
// Workload riêng (không chạm `codec-fuzz`: digest của nó giữ nguyên). Với MỖI cặp message của `vanta_kv::msg`:
// - K1 message hợp lệ encode -> frame -> decode ra đúng nó;
// - K2 byte ngẫu nhiên đưa vào decoder của mọi kind (kể cả kind lạ): không panic; `Ok(m)` thì encode lại ra `m`;
// - K3 payload hợp lệ bị lật byte, CRC tính lại, nên byte lọt tới decoder message: không panic, `Ok(m)` thì roundtrip;
// - K4 payload hợp lệ bị cắt cụt thì `Err`; nối rác thì `Err` (`decode_message` kiểm byte thừa).
use std::fmt::Debug;

use vanta_kv::msg::{
    CTL_REQ_KINDS, CTL_RESP_KINDS, CtlReq, CtlResp, LOG_REQ_KINDS, LOG_RESP_KINDS, LogReq, LogResp,
    PX_REQ_KINDS, PX_RESP_KINDS, PxReq, PxResp, RS_REQ_KINDS, RS_RESP_KINDS, RsReq, RsResp,
    SEQ_REQ_KINDS, SEQ_RESP_KINDS, ST_REQ_KINDS, ST_RESP_KINDS, SeqReq, SeqResp, StReq, StResp,
};
use vanta_kv::types::{ConflictTxn, Decision, Key, KeyRange, Mutation, TxnSlice};

pub struct CodecFuzzKv;

fn word64() -> u64 {
    with_rng(Stream::App, |r| r.next_u64())
}

fn rkey() -> Key {
    bytes(below_usize(6))
}

fn rrange() -> KeyRange {
    KeyRange::new(rkey(), rkey())
}

fn rmut() -> Mutation {
    if below(2) == 0 {
        Mutation::Set(rkey(), bytes(below_usize(8)))
    } else {
        Mutation::ClearRange(rrange())
    }
}

fn rslice() -> TxnSlice {
    (0..below(4)).map(|_| rmut()).collect()
}

fn rslices() -> Vec<TxnSlice> {
    (0..below(4)).map(|_| rslice()).collect()
}

fn rranges() -> Vec<KeyRange> {
    (0..below(3)).map(|_| rrange()).collect()
}

fn rdecision() -> Decision {
    match below(3) {
        0 => Decision::Accepted,
        1 => Decision::Conflict,
        _ => Decision::TooOld,
    }
}

/// Message có generator ngẫu nhiên và danh sách kind của nó.
trait Gen: Message + Clone + PartialEq + Debug {
    const KINDS: &'static [u16];
    fn sample() -> Self;
}

impl Gen for SeqReq {
    const KINDS: &'static [u16] = SEQ_REQ_KINDS;
    fn sample() -> Self {
        SeqReq { req_id: word64() }
    }
}
impl Gen for SeqResp {
    const KINDS: &'static [u16] = SEQ_RESP_KINDS;
    fn sample() -> Self {
        SeqResp {
            prev: word64(),
            v: word64(),
        }
    }
}
impl Gen for LogReq {
    const KINDS: &'static [u16] = LOG_REQ_KINDS;
    fn sample() -> Self {
        match below(7) {
            0 => LogReq::Append {
                generation: word64(),
                prev: word64(),
                v: word64(),
                kcv: word64(),
                slices: rslices(),
            },
            1 => LogReq::Pull {
                generation: word64(),
                from: word64(),
                max_bytes: word32(),
            },
            2 => LogReq::Lock {
                generation: word64(),
                of_gen: word64(),
            },
            3 => LogReq::Fetch {
                of_gen: word64(),
                from: word64(),
                to: word64(),
            },
            4 => LogReq::InitSegment {
                generation: word64(),
                prev_gen: word64(),
                prefix_rv: word64(),
            },
            5 => LogReq::Retire {
                generation: word64(),
            },
            _ => LogReq::Copy {
                generation: word64(),
                from: word64(),
                chunk: (0..below(3)).map(|_| (word64(), rslices())).collect(),
                last: below(2) == 0,
            },
        }
    }
}
impl Gen for LogResp {
    const KINDS: &'static [u16] = LOG_RESP_KINDS;
    fn sample() -> Self {
        match below(10) {
            0 => LogResp::Ack {
                generation: word64(),
                v: word64(),
            },
            1 => LogResp::Gap { end: word64() },
            2 => LogResp::Conflict,
            3 => LogResp::Batches {
                generation: word64(),
                last_version: word64(),
                batches: (0..below(3)).map(|_| (word64(), rslices())).collect(),
            },
            4 => LogResp::Locked {
                locked_gen: word64(),
            },
            5 => LogResp::WrongGen {
                generation: word64(),
            },
            6 => LogResp::LockedOk {
                end: word64(),
                suspicious: below(2) == 0,
            },
            7 => LogResp::NotYet,
            8 => LogResp::Ok,
            _ => LogResp::OkEnd { end: word64() },
        }
    }
}
impl Gen for StReq {
    const KINDS: &'static [u16] = ST_REQ_KINDS;
    fn sample() -> Self {
        if below(2) == 0 {
            StReq::Get {
                key: rkey(),
                rv: word64(),
            }
        } else {
            StReq::GetRange {
                range: rrange(),
                rv: word64(),
                limit: word32(),
            }
        }
    }
}
impl Gen for StResp {
    const KINDS: &'static [u16] = ST_RESP_KINDS;
    fn sample() -> Self {
        match below(5) {
            0 => StResp::Value(None),
            1 => StResp::Value(Some(bytes(below_usize(8)))),
            2 => StResp::Range(
                (0..below(4))
                    .map(|_| (rkey(), bytes(below_usize(8))))
                    .collect(),
            ),
            3 => StResp::FutureVersion,
            _ => StResp::TooOld,
        }
    }
}
impl Gen for PxReq {
    const KINDS: &'static [u16] = PX_REQ_KINDS;
    fn sample() -> Self {
        if below(3) == 0 {
            PxReq::Grv
        } else {
            PxReq::Commit {
                rv: word64(),
                reads: rranges(),
                writes: rslice(),
                wranges: rranges(),
            }
        }
    }
}
impl Gen for PxResp {
    const KINDS: &'static [u16] = PX_RESP_KINDS;
    fn sample() -> Self {
        match below(4) {
            0 => PxResp::Grv(word64()),
            1 => PxResp::Committed {
                cv: word64(),
                idx: word32(),
            },
            2 => PxResp::Conflict,
            _ => PxResp::TooOld,
        }
    }
}

impl Gen for RsReq {
    const KINDS: &'static [u16] = RS_REQ_KINDS;
    fn sample() -> Self {
        RsReq::Resolve {
            prev: word64(),
            v: word64(),
            txns: (0..below(3))
                .map(|_| ConflictTxn {
                    rv: word64(),
                    reads: rranges(),
                    writes: rranges(),
                })
                .collect(),
        }
    }
}
impl Gen for RsResp {
    const KINDS: &'static [u16] = RS_RESP_KINDS;
    fn sample() -> Self {
        if below(4) == 0 {
            RsResp::Rejected
        } else {
            RsResp::Resolved((0..below(5)).map(|_| rdecision()).collect())
        }
    }
}

impl Gen for CtlReq {
    const KINDS: &'static [u16] = CTL_REQ_KINDS;
    fn sample() -> Self {
        if below(2) == 0 {
            CtlReq::Hb {
                generation: word64(),
                step: u8::try_from(below(256)).expect("u8"),
                progress: word64(),
            }
        } else {
            CtlReq::LogStuck {
                generation: word64(),
                log: (
                    vanta_rt::MachineId(u32::try_from(below(1 << 16)).expect("u32")),
                    u16::try_from(below(1 << 16)).expect("u16"),
                ),
            }
        }
    }
}
impl Gen for CtlResp {
    const KINDS: &'static [u16] = CTL_RESP_KINDS;
    fn sample() -> Self {
        match below(3) {
            0 => CtlResp::HbAck {
                generation: word64(),
            },
            1 => CtlResp::Ok,
            _ => CtlResp::WrongGen {
                generation: word64(),
            },
        }
    }
}

/// `Ok(m)` từ decoder thì encode lại rồi decode ra đúng `m` (K2/K3).
fn require_roundtrip<M: Gen>(h: &mut History, m: M, code: u64) {
    let again = encode_message(&m, 1);
    let ok = decode_frame(&again)
        .ok()
        .and_then(|g| decode_message::<M>(&g).ok())
        == Some(m);
    h.require(ok, code);
}

fn kv_case<M: Gen>(h: &mut History) {
    // K1
    let m = M::sample();
    let frame = encode_message(&m, 7);
    h.frames_ok += 1;
    let back = decode_frame(&frame)
        .ok()
        .and_then(|f| decode_message::<M>(&f).ok());
    h.require(back.as_ref() == Some(&m), 1);

    // K2: mọi kind (kèm một kind lạ) trên byte thuần.
    let b = bytes(below_usize(64));
    let unknown = u16::try_from(1000 + below(100)).expect("small");
    for &k in M::KINDS.iter().chain(std::iter::once(&unknown)) {
        match M::decode(k, &mut Reader::new(&b)) {
            Ok(m2) => {
                h.msgs_ok += 1;
                require_roundtrip(h, m2, 2);
            }
            Err(_) => h.msgs_err += 1,
        }
    }

    // K3: lật byte payload, CRC tính lại.
    let mut f = encode_message(&m, 8);
    if f.len() > 20 {
        for _ in 0..1 + below_usize(3) {
            let i = 20 + below_usize(f.len() - 20); // sau header 20 byte: payload
            f[i] ^= 1 << below_usize(8);
        }
        fix_crc(&mut f);
        if let Ok(fr) = decode_frame(&f) {
            h.frames_ok += 1;
            match decode_message::<M>(&fr) {
                Ok(m3) => {
                    h.msgs_ok += 1;
                    require_roundtrip(h, m3, 3);
                }
                Err(_) => h.msgs_err += 1,
            }
        }
    }

    // K4: cắt cụt payload, nối rác.
    let payload = &encode_message(&m, 9)[20..];
    if !payload.is_empty() {
        let cut = &payload[..below_usize(payload.len())];
        let fr = encode_frame_of(&m, cut);
        h.require(
            decode_frame(&fr)
                .ok()
                .and_then(|g| decode_message::<M>(&g).ok())
                .is_none(),
            4,
        );
    }
    let mut more = payload.to_vec();
    more.extend_from_slice(&bytes(1 + below_usize(8)));
    let fr = encode_frame_of(&m, &more);
    h.require(
        decode_frame(&fr)
            .ok()
            .and_then(|g| decode_message::<M>(&g).ok())
            .is_none(),
        4,
    );
}

/// Frame mang `kind` của `m` nhưng payload tuỳ ý.
fn encode_frame_of<M: Gen>(m: &M, payload: &[u8]) -> Vec<u8> {
    vanta_io::frame::encode_frame(m.kind(), 9, payload)
}

impl Workload for CodecFuzzKv {
    type History = History;
    const NAME: &'static str = "codec-fuzz-kv";
    // Như `codec-fuzz`: không fault, driver, heal.
    const FAULT_WINDOW: Duration = Duration::from_millis(1);
    const HEAL_BASE: Duration = Duration::from_millis(1);

    async fn run(_ctx: Ctx) -> History {
        let mut h = History::default();
        for _ in 0..CASES {
            h.cases += 1;
            match below(12) {
                0 => kv_case::<SeqReq>(&mut h),
                1 => kv_case::<SeqResp>(&mut h),
                2 => kv_case::<LogReq>(&mut h),
                3 => kv_case::<LogResp>(&mut h),
                4 => kv_case::<StReq>(&mut h),
                5 => kv_case::<StResp>(&mut h),
                6 => kv_case::<PxReq>(&mut h),
                7 => kv_case::<PxResp>(&mut h),
                8 => kv_case::<RsReq>(&mut h),
                9 => kv_case::<RsResp>(&mut h),
                10 => kv_case::<CtlReq>(&mut h),
                _ => kv_case::<CtlResp>(&mut h),
            }
        }
        h
    }

    fn check(h: &History) -> Verdict {
        match h.violation {
            None => Verdict::Pass,
            Some(v) => Verdict::SafetyViolation(format!("codec-fuzz-kv: bất biến K{v} bị phá")),
        }
    }
}
