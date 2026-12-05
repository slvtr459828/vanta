//! DurableLog (phase 07, workload 1): nhật ký chỉ-nối trên đĩa, mỗi record có checksum; client gửi append qua mạng và
//! chờ ack; ack chỉ sau `sync`; sau crash, recovery cắt đuôi hỏng. Một biến thể đúng + các biến thể có bug của catalog
//! (B1, B2, B3, B4, B5, B10, B11, C1), mỗi bug là MỘT chỗ lệch nhỏ khỏi bản đúng, đánh dấu `BUG Bx` ở chỗ đó.
//!
//! # Topology
//! Machine S chạy server (1 process, 1 đĩa), machine C chạy client (1 process). Cả hai là mục tiêu của driver (crash
//! máy, crash process, partition S<->C, rớt kết nối...), nên mọi `FaultKind` đều chạm được. Workload tự phục hồi:
//! `on_event` (sự kiện của driver) và một task giám sát trong ROOT (bắt cả process tự crash vì `sync` lỗi) khởi động
//! lại process rồi chạy lại task của nó.
//!
//! # Định dạng đĩa (một segment mỗi incarnation)
//! Tên `seg-<epoch, 10 chữ số>`. Mỗi incarnation (epoch = max epoch trong tên + 1) tạo segment MỚI và không bao giờ ghi
//! vào segment cũ: đó là cách chống zombie write (bản đúng của B11): write mồ côi của incarnation cũ chỉ đáp xuống
//! file cũ, và quy tắc ghi đè (dưới) làm nó vô hại.
//! ```text
//! segment = header rồi các record nối nhau, mỗi record căn 512B:
//! header  = [magic u64][epoch u64][n u64][(epoch_j u64, n_j u64) x n] đệm 0 tới hết sector, rồi MỘT sector chỉ có crc
//! record  = [magic u32][len u32][epoch u64][gi u64][id u64][crc u64][payload len byte][đệm 0]
//!           crc = Fx64(len, epoch, gi, id, payload). gi = chỉ số toàn cục của record trong log.
//! ```
//! Bảng `(epoch_j, n_j)` của header = log mà recovery của segment này đã THẤY và nhận: `n_j` record đầu của segment `j`,
//! nối theo epoch. Header ghi bằng MỘT write nhiều sector (nên xé được); crc nằm ở sector cuối để header xé thì crc
//! hỏng (trạng thái `Bad`).
//!
//! # Recovery (bản đúng)
//! 1. Liệt kê `seg-*` theo epoch tăng. Mỗi segment: header `Absent` (không có magic: chưa từng thành segment) hoặc
//!    `Bad` (có magic, crc hỏng: header bị xé) thì BỎ QUA: header chỉ `sync` xong rồi server mới phục vụ, nên segment
//!    như vậy chưa từng có record nào được ack. Header `Valid` thì quét record: dừng ở record đầu tiên sai (magic,
//!    epoch, crc, gi không liên tục).
//! 2. Gộp log: lấy segment `Valid` có epoch CAO NHẤT (top); log = các record bảng của top chỉ ra (`n_j` record đầu của
//!    segment `j`) rồi tới record của chính top. Niêm phong nằm ở bảng: write muộn của incarnation cũ (đang bay lúc
//!    crash, đáp xuống SAU khi incarnation mới đã quét) hoặc record thêm vào segment cũ nằm ngoài `n_j` nên không bao giờ
//!    vào log; còn header zombie của segment thấp hơn top thì bị bỏ qua vì top luôn thắng. Nhờ vậy log đã lộ là một hàm
//!    cố định của header top (đã `sync` trước khi lộ), không còn phụ thuộc thứ tự đáp của write mồ côi. (Thiết kế cũ
//!    "segment sau cắt đuôi segment trước tại `gi` đầu của record" sai: record đầu của segment k đang bay lúc crash đáp
//!    xuống sau khi recovery k+1 đã lộ log, cắt mất record đã lộ.) Segment trong bảng thiếu record = lỗ (mất dữ liệu đã
//!    bền vững): dừng, bỏ phần sau.
//! 3. `sync` mọi segment có record vừa đọc: recovery đọc cả dữ liệu CHƯA bền vững (sau crash process, đĩa còn nguyên và
//!    đọc thấy pending), nên phải làm nó bền vững trước khi để ai thấy nó.
//! 4. Tạo segment mới: `open(create)`, `sync_dir`, ghi header (kèm bảng), `sync`. Chỉ sau đó mới "lộ" log (`Ev::Exposed`) và nhận
//!    kết nối.
//!
//! # Checker (`check`, thuần)
//! Với mỗi lần log được lộ (mỗi recovery xong, và lần đọc cuối sau heal):
//! - toàn vẹn (luôn kiểm): không record nào đọc ra có payload khác payload chuẩn của `id`; không trùng `id`;
//! - bền vững: mọi `id` đã được ack TRƯỚC lần lộ đó đều có trong log;
//! - nhất quán tiền tố: log của lần lộ trước là tiền tố của log lần lộ sau (cái đã lộ không biến mất/đổi);
//! - hai kiểm bền vững được miễn CHỈ cho record thuộc segment có epoch >= epoch nhỏ nhất của segment đã bị `BitFlip`
//!   (`sim::disk_flipped`, đo tại lúc lộ). Một server một bản sao: bit rot trên ảnh bền vững làm mất phần đuôi từ chỗ
//!   hỏng (quét dừng ở record hỏng, header hỏng thì cả segment bị bỏ, bảng tham chiếu tới chỗ lỗ thì mọi thứ sau đó
//!   mất) là giới hạn của thiết kế, không phải bug; bản đúng chỉ phải PHÁT HIỆN nó (toàn vẹn luôn bật). Record của
//!   segment cũ hơn mọi segment bị lật không bị ảnh hưởng nên vẫn phải còn, và log lộ trước vẫn phải là tiền tố.
//! - liveness: sau heal, 3 append mới được ack trong ngân sách `T`.
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use vanta_rt::sim::{self, AzId, FaultEvent, Targets, create_machine, spawn_process_on};
use vanta_rt::sync::{Either, mpsc, oneshot, select2};
use vanta_rt::{
    Conn, Duration, File, Fx64, IoBuf, IoError, IoResult, MachineId, Port, ProcessId, crash_self,
    disk, net, process_alive, restart, sleep, spawn, spawn_in,
};
use vanta_sim::{Ctx, HistHasher, HistoryHash, Verdict, Workload};

use crate::wire::FrameConn;

const PORT: Port = 7100;
const SECTOR: usize = 512;
const REC_HDR: usize = 40;
const MAX_PAYLOAD: usize = 3100;
const REC_MAGIC: u32 = 0x5245_4331;
const HDR_MAGIC: u64 = 0x4C4F_4748_4452_0001;
const CONNECT_TIMEOUT: Duration = Duration::from_millis(3);
const ACK_TIMEOUT: Duration = Duration::from_millis(8);

/// Bug của catalog (`Bug::None` = bản đúng). Mỗi chỗ rẽ nhánh theo `Bug` trong code là bug đó.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Bug {
    None,
    /// B1: ack trước khi `sync`.
    B1,
    /// B2: tạo segment nhưng không `sync_dir`.
    B2,
    /// B3: recovery không kiểm checksum.
    B3,
    /// B4: recovery coi dữ liệu segment cũ là đã bền vững (tiền tố), không `sync` trước khi lộ log.
    B4,
    /// B5: `sync` lỗi thì retry thay vì crash.
    B5,
    /// B10: tin vào marker "tắt sạch" do `Drop` ghi; thiếu marker thì coi record cuối là xé và bỏ nó.
    B10,
    /// B11: recovery dùng lại segment cũ, ghi đè vùng đuôi nơi zombie write có thể đáp xuống.
    B11,
    /// C1: header segment bị xé (crash trong lúc recovery + torn) thì dừng đọc các segment sau nó.
    C1,
}

const fn bug_of(n: u8) -> Bug {
    match n {
        0 => Bug::None,
        1 => Bug::B1,
        2 => Bug::B2,
        3 => Bug::B3,
        4 => Bug::B4,
        5 => Bug::B5,
        10 => Bug::B10,
        11 => Bug::B11,
        12 => Bug::C1,
        _ => panic!("bug lạ"),
    }
}

const fn name_of(n: u8) -> &'static str {
    match n {
        0 => "durablelog",
        1 => "durablelog-b1",
        2 => "durablelog-b2",
        3 => "durablelog-b3",
        4 => "durablelog-b4",
        5 => "durablelog-b5",
        10 => "durablelog-b10",
        11 => "durablelog-b11",
        12 => "durablelog-c1",
        _ => panic!("bug lạ"),
    }
}

pub struct DurableLog<const B: u8>;

// ---------------------------------------------------------------- oracle (payload chuẩn của một id)

fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Payload chuẩn của `id`: 64..3063 byte, nội dung là hàm của `id`. Record 1..7 sector (nhiều sector => xé được).
fn payload_of(id: u64) -> Vec<u8> {
    let len = 64 + (mix(id) % 3000) as usize;
    let mut v = Vec::with_capacity(len + 8);
    let mut k = 0u64;
    while v.len() < len {
        v.extend_from_slice(&mix(id ^ (k << 32) ^ 0xD00D_F00D).to_le_bytes());
        k += 1;
    }
    v.truncate(len);
    v
}

// ---------------------------------------------------------------- định dạng đĩa

fn round_up(n: usize) -> usize {
    n.div_ceil(SECTOR) * SECTOR
}

fn rd_u32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().expect("4 byte"))
}

fn rd_u64(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().expect("8 byte"))
}

fn rec_crc(len: u32, epoch: u64, gi: u64, id: u64, payload: &[u8]) -> u64 {
    let mut h = Fx64::default();
    h.write_u64(u64::from(len));
    h.write_u64(epoch);
    h.write_u64(gi);
    h.write_u64(id);
    h.write_bytes(payload);
    h.finish()
}

fn hdr_crc(epoch: u64, table: &[(u64, u64)]) -> u64 {
    let mut h = Fx64::default();
    h.write_u64(HDR_MAGIC);
    h.write_u64(epoch);
    for &(e, n) in table {
        h.write_u64(e);
        h.write_u64(n);
    }
    h.finish()
}

fn encode_rec(epoch: u64, gi: u64, id: u64, payload: &[u8]) -> IoBuf {
    let len = u32::try_from(payload.len()).expect("payload nhỏ");
    let mut b = IoBuf::zeroed(round_up(REC_HDR + payload.len()));
    b[0..4].copy_from_slice(&REC_MAGIC.to_le_bytes());
    b[4..8].copy_from_slice(&len.to_le_bytes());
    b[8..16].copy_from_slice(&epoch.to_le_bytes());
    b[16..24].copy_from_slice(&gi.to_le_bytes());
    b[24..32].copy_from_slice(&id.to_le_bytes());
    b[32..40].copy_from_slice(&rec_crc(len, epoch, gi, id, payload).to_le_bytes());
    b[REC_HDR..REC_HDR + payload.len()].copy_from_slice(payload);
    b
}

const HDR_FIXED: usize = 24;

/// Độ dài header (byte) với bảng `n` mục: phần thân căn sector, cộng một sector crc.
fn hdr_len(n: usize) -> usize {
    round_up(HDR_FIXED + 16 * n) + SECTOR
}

fn encode_hdr(epoch: u64, table: &[(u64, u64)]) -> IoBuf {
    let total = hdr_len(table.len());
    let mut b = IoBuf::zeroed(total);
    b[0..8].copy_from_slice(&HDR_MAGIC.to_le_bytes());
    b[8..16].copy_from_slice(&epoch.to_le_bytes());
    b[16..24].copy_from_slice(&(table.len() as u64).to_le_bytes());
    for (i, &(e, n)) in table.iter().enumerate() {
        let o = HDR_FIXED + 16 * i;
        b[o..o + 8].copy_from_slice(&e.to_le_bytes());
        b[o + 8..o + 16].copy_from_slice(&n.to_le_bytes());
    }
    b[total - SECTOR..total - SECTOR + 8].copy_from_slice(&hdr_crc(epoch, table).to_le_bytes());
    b
}

#[derive(Debug, PartialEq, Eq)]
enum Hdr {
    /// Không có magic: chưa từng thành segment (file rỗng, hoặc ghi header bị mất hẳn).
    Absent,
    /// Có magic nhưng crc hỏng: header bị xé giữa chừng (hoặc bit rot).
    Bad,
    Valid {
        epoch: u64,
        /// `(epoch segment, số record đầu của segment đó)`: phần log mà recovery tạo segment này đã nhận.
        table: Vec<(u64, u64)>,
        /// Offset record đầu tiên.
        len: usize,
    },
}

fn parse_hdr(b: &[u8]) -> Hdr {
    if b.len() < 16 || rd_u64(b, 0) != HDR_MAGIC {
        return Hdr::Absent;
    }
    if b.len() < HDR_FIXED {
        return Hdr::Bad;
    }
    let epoch = rd_u64(b, 8);
    let Ok(n) = usize::try_from(rd_u64(b, 16)) else {
        return Hdr::Bad;
    };
    // `n` có thể là rác (xé, bit rot): chặn theo kích thước file trước khi tính độ dài.
    if n > b.len() / 16 || b.len() < hdr_len(n) {
        return Hdr::Bad;
    }
    let table: Vec<(u64, u64)> = (0..n)
        .map(|i| {
            (
                rd_u64(b, HDR_FIXED + 16 * i),
                rd_u64(b, HDR_FIXED + 16 * i + 8),
            )
        })
        .collect();
    let len = hdr_len(n);
    if rd_u64(b, len - SECTOR) != hdr_crc(epoch, &table) {
        return Hdr::Bad;
    }
    Hdr::Valid { epoch, table, len }
}

#[derive(Clone, Debug)]
struct Rec {
    /// Epoch của segment chứa record.
    epoch: u64,
    gi: u64,
    id: u64,
    payload: Vec<u8>,
}

/// Quét record của một segment tới record sai đầu tiên. Trả `(record, offset cuối của phần hợp lệ)`.
fn scan_records(b: &[u8], epoch: u64, check_crc: bool, start: usize) -> (Vec<Rec>, usize) {
    let mut out: Vec<Rec> = Vec::new();
    let mut off = start;
    while off + REC_HDR <= b.len() {
        if rd_u32(b, off) != REC_MAGIC {
            break;
        }
        let len = rd_u32(b, off + 4) as usize;
        if len > MAX_PAYLOAD || off + REC_HDR + len > b.len() || rd_u64(b, off + 8) != epoch {
            break;
        }
        let (gi, id, crc) = (
            rd_u64(b, off + 16),
            rd_u64(b, off + 24),
            rd_u64(b, off + 32),
        );
        let payload = &b[off + REC_HDR..off + REC_HDR + len];
        // BUG B3: bỏ kiểm checksum khi recovery (record xé hoặc bị lật bit vẫn được nhận).
        if check_crc && crc != rec_crc(len as u32, epoch, gi, id, payload) {
            break;
        }
        if out.last().is_some_and(|p| p.gi + 1 != gi) {
            break;
        }
        out.push(Rec {
            epoch,
            gi,
            id,
            payload: payload.to_vec(),
        });
        off += round_up(REC_HDR + len);
    }
    (out, off)
}

/// Một segment `Valid` đã quét: epoch, bảng của header, record hợp lệ.
struct Scanned {
    epoch: u64,
    table: Vec<(u64, u64)>,
    recs: Vec<Rec>,
}

/// Gộp log theo bảng của segment có epoch cao nhất (`segs` theo epoch tăng). Thiếu record mà bảng đòi = lỗ: dừng.
fn fold(mut segs: Vec<Scanned>) -> Vec<Rec> {
    let Some(top) = segs.pop() else {
        return Vec::new();
    };
    let mut log: Vec<Rec> = Vec::new();
    for &(e, n) in &top.table {
        let Some(s) = segs.iter().find(|s| s.epoch == e) else {
            return log;
        };
        let n = usize::try_from(n).unwrap_or(usize::MAX);
        for r in s.recs.iter().take(n) {
            if r.gi != log.len() as u64 {
                return log;
            }
            log.push(r.clone());
        }
        if s.recs.len() < n {
            return log;
        }
    }
    for r in top.recs {
        if r.gi != log.len() as u64 {
            break;
        }
        log.push(r);
    }
    log
}

/// Bảng `(epoch, số record)` của một log: mỗi segment đóng góp một đoạn liên tiếp.
fn table_of(log: &[Rec]) -> Vec<(u64, u64)> {
    let mut t: Vec<(u64, u64)> = Vec::new();
    for r in log {
        match t.last_mut() {
            Some((e, n)) if *e == r.epoch => *n += 1,
            _ => t.push((r.epoch, 1)),
        }
    }
    t
}

fn seg_name(epoch: u64) -> String {
    format!("seg-{epoch:010}")
}

fn parse_seg_name(n: &str) -> Option<u64> {
    n.strip_prefix("seg-")?.parse().ok()
}

// ---------------------------------------------------------------- recovery

struct Seg {
    file: File,
    epoch: u64,
    /// Offset cuối phần record hợp lệ (nơi record kế tiếp sẽ nằm nếu ghi tiếp vào segment này).
    end: usize,
    nrecs: usize,
}

struct Scan {
    log: Vec<Rec>,
    segs: Vec<Seg>,
    max_epoch: u64,
}

async fn read_all(f: &File) -> IoResult<IoBuf> {
    let len = usize::try_from(f.len()?).expect("file nhỏ");
    let (r, mut buf) = f.read_at(IoBuf::zeroed(len), 0).await;
    let n = r?;
    buf.truncate(n);
    Ok(buf)
}

/// Phần chỉ-đọc của recovery (dùng cả cho lần đọc cuối của checker): quét, phân loại header, gộp.
async fn scan(bug: Bug) -> IoResult<Scan> {
    let names = disk::list()?;
    let clean = names.iter().any(|n| n == "clean");
    let max_epoch = names
        .iter()
        .filter_map(|n| parse_seg_name(n))
        .max()
        .unwrap_or(0);
    let mut segs: Vec<Seg> = Vec::new();
    let mut per_seg: Vec<Scanned> = Vec::new();
    for name in &names {
        let Some(epoch) = parse_seg_name(name) else {
            continue;
        };
        let file = disk::open(name, false)?;
        let buf = read_all(&file).await?;
        match parse_hdr(&buf) {
            Hdr::Valid {
                epoch: e,
                table,
                len,
            } if e == epoch => {
                let (recs, end) = scan_records(&buf, epoch, bug != Bug::B3, len);
                segs.push(Seg {
                    file,
                    epoch,
                    end,
                    nrecs: recs.len(),
                });
                per_seg.push(Scanned { epoch, table, recs });
            }
            // Header xé: segment này chưa từng phục vụ => không có gì đã ack trong đó. Bản đúng bỏ qua.
            // BUG C1: coi header xé là hỏng hóc và dừng đọc MỌI segment sau nó (kể cả segment đã phục vụ và ack).
            Hdr::Bad if bug == Bug::C1 => break,
            _ => {}
        }
    }
    let mut log = fold(per_seg);
    // BUG B10: không có marker "tắt sạch" thì coi record cuối là dở dang và bỏ nó. Marker do `Drop` của server ghi,
    // mà kill không chạy được hiệu ứng của `Drop` (phase 02): sau mọi crash marker không bao giờ có, nên record cuối
    // (đã ack) bị mất.
    if bug == Bug::B10 && !clean {
        log.pop();
    }
    Ok(Scan {
        log,
        segs,
        max_epoch,
    })
}

struct Writer {
    file: File,
    epoch: u64,
    off: u64,
    gi: u64,
    log: Vec<Rec>,
}

/// `sync`; lỗi (không phải Dead) = lỗi chết: crash process (`docs/disk-contract.md`). `Err(())` = process đang chết.
async fn sync_or_crash(f: &File) -> Result<(), ()> {
    match f.sync().await {
        Ok(()) => Ok(()),
        Err(IoError::Dead) => Err(()),
        Err(e) => {
            let _ = crash_self(e).await;
            Err(())
        }
    }
}

/// Quét rồi làm bền vững cái vừa đọc, lặp tới khi hai lần quét quanh `sync` cho cùng một log. Recovery đọc cả dữ liệu
/// CHƯA bền vững (sau crash process đĩa còn nguyên, pending đọc thấy), nên phải làm nó bền vững trước khi lộ. Một lần
/// `sync` xong chưa đủ chứng minh: `sync` lỗi của incarnation cũ còn bay lúc crash có thể hoàn tất SAU lần đọc của ta và
/// vứt đúng các write ta vừa đọc (fsyncgate xuyên incarnation: `sync` của ta sau đó "thành công" mà không chốt gì), và
/// một write mồ côi có thể đáp xuống sau lúc `sync` của ta bắt đầu. Quét lại SAU `sync`: record nào có mặt ở cả hai lần
/// quét đã nằm trong đĩa trước lúc `sync` bắt đầu và còn nguyên sau khi nó xong, nên đã bền vững; khác nhau thì thử lại.
async fn durable_scan(bug: Bug) -> Result<Scan, ()> {
    loop {
        let a = scan(bug).await.map_err(|_| ())?;
        for s in a.segs.iter().filter(|s| s.nrecs > 0) {
            sync_or_crash(&s.file).await?;
        }
        let b = scan(bug).await.map_err(|_| ())?;
        if a.log
            .iter()
            .map(|r| (r.gi, r.id))
            .eq(b.log.iter().map(|r| (r.gi, r.id)))
        {
            return Ok(b);
        }
    }
}

/// Recovery đầy đủ: quét, làm bền vững cái đã đọc, tạo segment mới (hoặc dùng lại, ở B11). `Err(())` = chết/lỗi.
async fn recover(bug: Bug) -> Result<Writer, ()> {
    let sc = if bug == Bug::B4 {
        // BUG B4: bỏ bước làm bền vững, coi dữ liệu segment cũ (cả tiền tố các segment trước segment mới) là đã bền vững.
        scan(bug).await.map_err(|_| ())?
    } else {
        durable_scan(bug).await?
    };
    let gi = sc.log.len() as u64;
    // BUG B11: dùng lại segment cuối, tiếp tục ghi từ cuối phần hợp lệ: ghi đè đúng vùng nơi write mồ côi của
    // incarnation cũ (đang bay lúc crash) có thể đáp xuống.
    if bug == Bug::B11
        && let Some(last) = sc.segs.into_iter().last()
    {
        return Ok(Writer {
            file: last.file,
            epoch: last.epoch,
            off: last.end as u64,
            gi,
            log: sc.log,
        });
    }
    let epoch = sc.max_epoch + 1;
    let file = disk::open(&seg_name(epoch), true).map_err(|_| ())?;
    // BUG B2: bỏ `sync_dir`: tên segment chưa bền vững, mất điện là mất cả file (kể cả record đã ack).
    if bug != Bug::B2 {
        disk::sync_dir().map_err(|_| ())?;
    }
    // "lock-<epoch>": file khoá tư vấn, recovery không đọc, mất cũng không sao => không cần `sync_dir`. Mở SAU `sync_dir`
    // nên thay đổi thư mục này chưa bền vững: cho fault `MetaLost` chỗ để nổ (như `tmp` của smoke). KHÔNG phải B2.
    let _ = disk::open(&format!("lock-{epoch:010}"), true);
    // Bảng của header = log vừa quét và làm bền vững: segment này niêm phong đúng log đó (mục "Recovery" bước 2).
    let hdr = encode_hdr(epoch, &table_of(&sc.log));
    let off = hdr.len() as u64;
    let (r, _) = file.write_at(hdr, 0).await;
    r.map_err(|_| ())?;
    sync_or_crash(&file).await?;
    Ok(Writer {
        file,
        epoch,
        off,
        gi,
        log: sc.log,
    })
}

// ---------------------------------------------------------------- server

struct Req {
    id: u64,
    payload: Vec<u8>,
    reply: oneshot::Sender<u64>,
}

/// Guard của B10: ghi marker "tắt sạch" khi bị drop. Dưới kill, `Drop` chạy với process `Dying` nên `open` trả
/// `Err(Dead)` và marker không bao giờ đáp xuống (quy tắc kill của phase 02). Chỉ có hiệu lực khi server tắt đàng
/// hoàng (task kết thúc khi process còn `Alive`).
struct CleanMarker;

impl Drop for CleanMarker {
    fn drop(&mut self) {
        if disk::open("clean", true).is_ok() {
            let _ = disk::sync_dir();
        }
    }
}

async fn append_loop(sh: Rc<Shared>, mut w: Writer, bug: Bug, mut rx: mpsc::Receiver<Req>) {
    while let Some(req) = rx.recv().await {
        sh.epoch_of.borrow_mut().insert(req.id, w.epoch);
        let buf = encode_rec(w.epoch, w.gi, req.id, &req.payload);
        let n = buf.len() as u64;
        if w.file.write_at(buf, w.off).await.0.is_err() {
            return;
        }
        w.off += n;
        w.gi += 1;
        let mut reply = Some(req.reply);
        if bug == Bug::B1 {
            // BUG B1: ack ngay khi write hoàn tất, trước `sync`.
            if let Some(r) = reply.take() {
                let _ = r.send(req.id);
            }
        }
        if bug == Bug::B5 {
            // BUG B5: `sync` lỗi thì thử lại. Lần thử lại trả Ok mà không chốt gì (fsyncgate): record đã mất coi như bền.
            loop {
                match w.file.sync().await {
                    Ok(()) => break,
                    Err(IoError::Dead) => return,
                    Err(_) => {}
                }
            }
        } else if sync_or_crash(&w.file).await.is_err() {
            return;
        }
        if let Some(r) = reply {
            let _ = r.send(req.id);
        }
    }
}

async fn handle(c: Conn, tx: mpsc::Sender<Req>) {
    let mut c = FrameConn::new(c);
    while let Ok(m) = c.recv().await {
        if m.len() < 8 {
            return;
        }
        let id = rd_u64(&m, 0);
        let (rtx, rrx) = oneshot::channel();
        let req = Req {
            id,
            payload: m[8..].to_vec(),
            reply: rtx,
        };
        if tx.send(req).await.is_err() {
            return;
        }
        let Ok(id) = rrx.await else { return };
        if c.send(&id.to_le_bytes()).await.is_err() {
            return;
        }
    }
}

async fn serve(sh: Rc<Shared>, bug: Bug) {
    let Ok(w) = recover(bug).await else { return };
    sh.expose(&w.log);
    let Ok(lis) = net::listen(PORT) else { return };
    let (tx, rx) = mpsc::channel(8);
    let _ = spawn(append_loop(Rc::clone(&sh), w, bug, rx));
    while let Ok(c) = lis.accept().await {
        let _ = spawn(handle(c, tx.clone()));
    }
}

async fn server(sh: Rc<Shared>, bug: Bug, stop: oneshot::Receiver<()>) {
    let _guard = (bug == Bug::B10).then_some(CleanMarker);
    let _ = select2(Box::pin(serve(sh, bug)), Box::pin(stop)).await;
}

// ---------------------------------------------------------------- client

async fn client(sh: Rc<Shared>, server: MachineId) {
    loop {
        if sh.stop.get() {
            return;
        }
        let conn = select2(
            Box::pin(net::connect((server, PORT))),
            Box::pin(sleep(CONNECT_TIMEOUT)),
        )
        .await;
        let Either::Left(Ok(c)) = conn else {
            sleep(Duration::from_millis(1)).await;
            continue;
        };
        let mut c = FrameConn::new(c);
        while !sh.stop.get() {
            let id = sh.next_id.get();
            sh.next_id.set(id + 1);
            let mut m = id.to_le_bytes().to_vec();
            m.extend_from_slice(&payload_of(id));
            if c.send(&m).await.is_err() {
                break;
            }
            let rx = select2(Box::pin(c.recv()), Box::pin(sleep(ACK_TIMEOUT))).await;
            match rx {
                Either::Left(Ok(a)) if a.len() == 8 && rd_u64(&a, 0) == id => sh.ack(id),
                _ => break,
            }
            // Thời gian nghĩ của client (0..300us theo id): đổi pha giữa các request và thêm một điểm await mà crash đáp vào.
            sleep(Duration::from_micros(mix(id) % 300)).await;
        }
    }
}

// ---------------------------------------------------------------- trạng thái chia sẻ + history

#[derive(Clone, Debug)]
enum Ev {
    /// Client nhận ack cho `id`, record nằm ở segment `epoch`.
    Ack { id: u64, epoch: u64 },
    /// Một lần log được lộ (recovery xong): theo thứ tự log, kèm epoch nhỏ nhất của segment đã bị bit rot lúc đó.
    Exposed {
        recs: Vec<Exposed>,
        flip_from: Option<u64>,
    },
}

/// Một record trong log đã lộ.
#[derive(Clone, Debug)]
struct Exposed {
    id: u64,
    /// Payload khớp payload chuẩn của `id`.
    ok: bool,
    /// Epoch của segment chứa nó.
    epoch: u64,
}

#[derive(Default)]
struct Shared {
    events: RefCell<Vec<Ev>>,
    next_id: Cell<u64>,
    /// `id` -> epoch của segment nó được ghi vào (server ghi, checker đọc: không qua mạng).
    epoch_of: RefCell<BTreeMap<u64, u64>>,
    /// Machine của server, để hỏi sim file nào bị bit rot.
    server: Cell<Option<MachineId>>,
    acks: Cell<u64>,
    stop: Cell<bool>,
    stop_tx: RefCell<Option<oneshot::Sender<()>>>,
}

fn summarize(log: &[Rec]) -> Vec<Exposed> {
    log.iter()
        .map(|r| Exposed {
            id: r.id,
            ok: r.payload == payload_of(r.id),
            epoch: r.epoch,
        })
        .collect()
}

impl Shared {
    fn ack(&self, id: u64) {
        self.acks.set(self.acks.get() + 1);
        let epoch = self.epoch_of.borrow().get(&id).copied().unwrap_or(0);
        self.events.borrow_mut().push(Ev::Ack { id, epoch });
    }
    /// Epoch nhỏ nhất trong các segment (đang thấy trong thư mục của server) có ảnh bền vững bị lật bit.
    fn flip_from(&self) -> Option<u64> {
        let m = self.server.get()?;
        disk::list()
            .ok()?
            .iter()
            .filter(|n| sim::disk_flipped(m, n))
            .filter_map(|n| parse_seg_name(n))
            .min()
    }
    fn expose(&self, log: &[Rec]) {
        self.events.borrow_mut().push(Ev::Exposed {
            recs: summarize(log),
            flip_from: self.flip_from(),
        });
    }
}

pub struct History {
    events: Vec<Ev>,
    /// Lần đọc cuối (sau heal, sau khi server tắt đàng hoàng). `None` nếu heal quá hạn hoặc đọc lỗi.
    fin: Option<(Vec<Exposed>, Option<u64>)>,
    heal_ok: bool,
}

fn feed_exposed(recs: &[Exposed], flip_from: Option<u64>, h: &mut HistHasher) {
    h.write_u64(recs.len() as u64);
    for r in recs {
        h.write_u64(r.id);
        h.write_u64(u64::from(r.ok));
        h.write_u64(r.epoch);
    }
    flip_from.feed(h);
}

impl HistoryHash for History {
    fn feed(&self, h: &mut HistHasher) {
        h.write_u64(self.events.len() as u64);
        for e in &self.events {
            match e {
                Ev::Ack { id, epoch } => {
                    h.write_u64(1);
                    h.write_u64(*id);
                    h.write_u64(*epoch);
                }
                Ev::Exposed { recs, flip_from } => {
                    h.write_u64(2);
                    feed_exposed(recs, *flip_from, h);
                }
            }
        }
        match &self.fin {
            None => h.write_u64(0),
            Some((recs, flip_from)) => {
                h.write_u64(1);
                feed_exposed(recs, *flip_from, h);
            }
        }
        h.write_u64(u64::from(self.heal_ok));
    }
}

// ---------------------------------------------------------------- điều khiển + workload

#[derive(Clone)]
struct Topo {
    s: MachineId,
    ps: ProcessId,
    pc: ProcessId,
}

/// Khởi động lại process nào đang chết rồi chạy lại task của nó. Gọi từ `on_event` và từ task giám sát (ROOT).
/// Machine luôn bật khi tới đây: `on_event` bật lại machine ngay trong cùng lượt poll với crash.
fn revive(sh: &Rc<Shared>, bug: Bug, t: &Topo) {
    if !process_alive(t.ps) {
        let _ = restart(t.ps);
        let (tx, rx) = oneshot::channel();
        *sh.stop_tx.borrow_mut() = Some(tx);
        let _ = spawn_in(t.ps, server(Rc::clone(sh), bug, rx));
    }
    if !process_alive(t.pc) {
        let _ = restart(t.pc);
        let _ = spawn_in(t.pc, client(Rc::clone(sh), t.s));
    }
}

impl<const B: u8> Workload for DurableLog<B> {
    type History = History;
    const NAME: &'static str = name_of(B);
    const FAULT_WINDOW: Duration = Duration::from_millis(60);
    // Hiệu chỉnh từ `vsim run --workload durablelog --faults off --seeds 0..10000` (xem docs/bug-catalog.md).
    const HEAL_BASE: Duration = Duration::from_millis(24);

    async fn run(ctx: Ctx) -> History {
        let bug = bug_of(B);
        let sh = Rc::new(Shared::default());
        let s = create_machine(AzId(0)).expect("root alive");
        let c = create_machine(AzId(0)).expect("root alive");
        let ps = spawn_process_on(s).expect("up");
        let pc = spawn_process_on(c).expect("up");
        sh.server.set(Some(s));
        let topo = Topo { s, ps, pc };
        // Process mới tạo đang Alive nhưng chưa có task: `revive` chỉ chạm process chết, nên khởi động tay lần đầu.
        let (tx, rx) = oneshot::channel();
        *sh.stop_tx.borrow_mut() = Some(tx);
        let _ = spawn_in(ps, server(Rc::clone(&sh), bug, rx));
        let _ = spawn_in(pc, client(Rc::clone(&sh), s));
        // Giám sát: bắt process tự crash (`sync` lỗi => `crash_self`), không có sự kiện driver đi kèm.
        {
            let (sh, topo) = (Rc::clone(&sh), topo.clone());
            let _ = spawn(async move {
                while !sh.stop.get() {
                    sleep(Duration::from_micros(300)).await;
                    revive(&sh, bug, &topo);
                }
            });
        }
        let (sh2, topo2) = (Rc::clone(&sh), topo.clone());
        ctx.fault_phase(
            Targets {
                machines: vec![s, c],
                processes: vec![ps, pc],
            },
            move |ev| {
                if let FaultEvent::MachineCrash(m) = ev {
                    let _ = sim::restart_machine(m);
                }
                revive(&sh2, bug, &topo2);
            },
        )
        .await;

        // Heal: không còn fault; 3 append mới phải được ack trong ngân sách T.
        let n0 = sh.acks.get();
        let shh = Rc::clone(&sh);
        let heal = ctx
            .heal_phase(Box::pin(async move {
                while shh.acks.get() < n0 + 3 {
                    sleep(Duration::from_micros(200)).await;
                }
            }))
            .await;
        let mut fin = None;
        if heal.is_some() {
            // Dừng client, tắt server đàng hoàng (B10: marker đáp xuống vì process còn Alive), rồi đọc log lần cuối
            // từ một process mới trên machine S (đĩa nguyên, không crash thêm: pending vẫn đọc thấy).
            sh.stop.set(true);
            sleep(Duration::from_millis(20)).await;
            if let Some(tx) = sh.stop_tx.borrow_mut().take() {
                let _ = tx.send(());
            }
            sleep(Duration::from_millis(1)).await;
            let (rtx, rrx) = oneshot::channel();
            let pr = spawn_process_on(s).expect("machine S is up");
            let shf = Rc::clone(&sh);
            let _ = spawn_in(pr, async move {
                let r = scan(bug)
                    .await
                    .ok()
                    .map(|sc| (summarize(&sc.log), shf.flip_from()));
                let _ = rtx.send(r);
            });
            fin = rrx.await.ok().flatten();
        }
        sh.stop.set(true);
        let events = sh.events.borrow().clone();
        History {
            events,
            fin,
            heal_ok: heal.is_some(),
        }
    }

    fn check(h: &History) -> Verdict {
        let mut acked: BTreeMap<u64, u64> = BTreeMap::new();
        let mut prev: Option<Vec<Exposed>> = None;
        let mut nexp = 0;
        for e in &h.events {
            match e {
                Ev::Ack { id, epoch } => {
                    acked.insert(*id, *epoch);
                }
                Ev::Exposed { recs, flip_from } => {
                    nexp += 1;
                    if let Some(m) = check_exposure(
                        &format!("recovery #{nexp}"),
                        recs,
                        *flip_from,
                        &acked,
                        &mut prev,
                    ) {
                        return Verdict::SafetyViolation(m);
                    }
                }
            }
        }
        if !h.heal_ok {
            return Verdict::LivenessViolation("heal phase did not finish within T".into());
        }
        match &h.fin {
            None => Verdict::LivenessViolation("final read of the log failed".into()),
            Some((v, flip_from)) => {
                match check_exposure("final read", v, *flip_from, &acked, &mut prev) {
                    Some(m) => Verdict::SafetyViolation(m),
                    None => Verdict::Pass,
                }
            }
        }
    }
}

/// `flip_from` = epoch nhỏ nhất của segment đã bị bit rot: record ở segment >= nó có thể mất hợp lệ.
fn check_exposure(
    what: &str,
    v: &[Exposed],
    flip_from: Option<u64>,
    acked: &BTreeMap<u64, u64>,
    prev: &mut Option<Vec<Exposed>>,
) -> Option<String> {
    if let Some(r) = v.iter().find(|x| !x.ok) {
        return Some(format!("{what}: corrupt record (id {}) read out", r.id));
    }
    let set: BTreeSet<u64> = v.iter().map(|x| x.id).collect();
    if set.len() != v.len() {
        return Some(format!("{what}: duplicate record id in log"));
    }
    let affected = |epoch: u64| flip_from.is_some_and(|f| epoch >= f);
    if let Some((a, _)) = acked
        .iter()
        .find(|(a, e)| !set.contains(a) && !affected(**e))
    {
        return Some(format!(
            "{what}: acked append {a} lost (log has {} records)",
            v.len()
        ));
    }
    if let Some(p) = prev.as_ref() {
        // Log lộ trước phải còn nguyên làm tiền tố, trừ phần đuôi từ segment bị bit rot (epoch tăng dần theo log).
        let keep = p.iter().take_while(|r| !affected(r.epoch)).count();
        if v.len() < keep || p[..keep].iter().zip(v).any(|(a, b)| a.id != b.id) {
            return Some(format!(
                "{what}: log is not an extension of the previously exposed log ({} -> {} records)",
                p.len(),
                v.len()
            ));
        }
    }
    *prev = Some(v.to_vec());
    None
}
