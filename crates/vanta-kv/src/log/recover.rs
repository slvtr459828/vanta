//! `recover()`: dựng `State` từ đĩa lúc boot. KHÔNG CẮT: byte sai ở bất kỳ đâu chỉ đặt cờ nghi ngờ và dừng chuỗi tại đó
//! (ADR-0017 R1: log không phân biệt được bản ghi xé với bit rot, nên không dám bỏ đuôi rồi coi như sạch).
//!
//! Mỗi gen: lấy file có header hợp lệ và `inc` cao nhất (top); chuỗi = `n_j` record đầu của từng file trong bảng của top,
//! rồi mọi record hợp lệ của top. Mọi khe hở (thiếu file, thiếu record so với bảng, `prev` không nối tiếp, record sai
//! ở đuôi top, header hỏng có byte) đặt cờ nghi ngờ. Sau khi quét, `sync` mọi file có trong chuỗi: recovery đọc cả dữ
//! liệu CHƯA bền (sau crash process đĩa còn pending), nên phải làm nó bền trước khi để ai thấy (bài học B4 của `durablelog`;
//! LB4 bỏ bước này), rồi kiểm size từng file còn đủ phần đã quét: `sync` lỗi của incarnation đã chết có thể hoàn tất giữa
//! lúc đọc và lúc `sync` của ta, vứt write chưa bền mà `sync` của ta vẫn trả `Ok` (fsyncgate). Thiếu thì quét lại.
use std::collections::BTreeMap;
use std::rc::Rc;

use vanta_rt::{File, IoError, IoResult, crash_self, disk};

use super::format::{Hdr, HdrState, Kind, Stop, read_header, scan};
use super::{Ent, Seg, SegFile, State};
use crate::BugFlags;
use crate::types::Gen;

pub(super) fn seg_name(generation: Gen, inc: u64) -> String {
    format!("log-{generation:010}-{inc:010}")
}

pub(super) fn lock_name(generation: Gen) -> String {
    format!("lock-{generation:010}")
}

pub(super) fn parse_seg(name: &str) -> Option<(Gen, u64)> {
    let (g, i) = name.strip_prefix("log-")?.split_once('-')?;
    Some((g.parse().ok()?, i.parse().ok()?))
}

fn parse_lock(name: &str) -> Option<Gen> {
    name.strip_prefix("lock-")?.parse().ok()
}

/// `sync` mà lỗi (không phải process đã chết) thì crash process: không có cách nào biết dữ liệu có xuống đĩa không.
pub(super) async fn sync_or_crash(f: &File) -> IoResult<()> {
    match f.sync().await {
        Err(IoError::Dead) => Err(IoError::Dead),
        Err(e) => match crash_self(e).await {},
        Ok(()) => Ok(()),
    }
}

pub(super) async fn recover(bugs: BugFlags) -> IoResult<State> {
    loop {
        if let Some(st) = recover_once(bugs).await? {
            return Ok(st);
        }
    }
}

/// `None`: sau `sync` có header hoặc record đã quét mà không còn trong file. Một `sync` lỗi của incarnation trước (đã chết nhưng op còn
/// bay) hoàn tất SAU lúc ta đọc và vứt write chưa bền; `sync` của ta vẫn trả `Ok` (fsyncgate), nên không được ack record đó.
async fn recover_once(bugs: BugFlags) -> IoResult<Option<State>> {
    let mut files: BTreeMap<Gen, BTreeMap<u64, String>> = BTreeMap::new();
    let (mut locked_gen, mut max_inc) = (0, 0);
    for n in disk::list()? {
        if let Some((g, i)) = parse_seg(&n) {
            files.entry(g).or_default().insert(i, n);
            max_inc = max_inc.max(i);
        } else if let Some(g) = parse_lock(&n) {
            locked_gen = locked_gen.max(g);
        }
    }
    let mut segs = BTreeMap::new();
    // Mỗi file trong chuỗi kèm offset cuối của phần đã quét (header + record hợp lệ).
    let mut to_sync: Vec<(Rc<File>, u64)> = Vec::new();
    // File có header sai, kèm độ dài trước lúc đọc: không vào chuỗi nên không `sync`, nhưng vẫn phải kiểm độ dài không đổi.
    let mut bad_hdr: Vec<(Rc<File>, u64)> = Vec::new();
    for (generation, fs) in files {
        if let Some(seg) = recover_gen(generation, &fs, bugs, &mut to_sync, &mut bad_hdr).await? {
            segs.insert(generation, seg);
        }
    }
    if !bugs.lb4 {
        for (f, _) in &to_sync {
            sync_or_crash(f).await?;
        }
    }
    disk::sync_dir()?;
    if !bugs.lb4 {
        for (f, end) in &to_sync {
            if f.len()? < *end {
                return Ok(None);
            }
        }
        // Header sai vì file đổi kích thước giữa lúc đọc (write chưa bền của incarnation đã chết bị `sync` lỗi vứt, hay
        // đáp xuống muộn) là đọc dở, không phải xé/lật bit: đặt cờ nghi ngờ oan. Đọc lại từ đầu.
        for (f, len) in &bad_hdr {
            if f.len()? != *len {
                return Ok(None);
            }
        }
    }
    Ok(Some(State {
        inc: max_inc + 1,
        locked_gen,
        segs,
    }))
}

async fn recover_gen(
    generation: Gen,
    fs: &BTreeMap<u64, String>,
    bugs: BugFlags,
    to_sync: &mut Vec<(Rc<File>, u64)>,
    bad_hdr: &mut Vec<(Rc<File>, u64)>,
) -> IoResult<Option<Seg>> {
    let mut hdrs: BTreeMap<u64, (Rc<File>, Hdr)> = BTreeMap::new();
    let mut susp = false;
    for (inc, name) in fs {
        let f = Rc::new(disk::open(name, false)?);
        let len0 = f.len()?;
        match read_header(&f).await? {
            HdrState::Valid(h) if h.generation == generation && h.inc == *inc => {
                hdrs.insert(*inc, (f, h));
            }
            // Header có byte mà không hợp lệ: xé hoặc lật bit. File này không vào chuỗi nhưng không được quên.
            HdrState::Valid(_) | HdrState::Bad => {
                bad_hdr.push((f, len0));
                susp = true;
            }
            // Header chưa từng tới đĩa: chưa có record nào được ack trong file này.
            HdrState::Absent => {}
        }
    }
    let Some((&top_inc, (_, top))) = hdrs.iter().next_back() else {
        return Ok(None);
    };
    susp |= top.susp;
    let mut seg = Seg {
        prev_gen: top.prev_gen,
        prefix_rv: top.prefix_rv,
        files: Vec::new(),
        ents: Vec::new(),
        cur: None,
        started: false,
        has_copy: false,
        kcv_max: 0,
        own_susp: false,
    };
    let mut order: Vec<(u64, Option<usize>)> = top
        .table
        .iter()
        .map(|(i, n)| (*i, Some(usize::try_from(*n).unwrap_or(usize::MAX))))
        .collect();
    order.push((top_inc, None));

    let mut last_v = seg.prefix_rv;
    let mut resume = None;
    for (inc, limit) in order {
        let Some((f, h)) = hdrs.get(&inc) else {
            susp = true;
            break;
        };
        let (recs, _, stop) = scan(f, h.encoded_len(), limit.unwrap_or(usize::MAX)).await?;
        let file_idx = u32::try_from(seg.files.len()).expect("few files per generation");
        let mut end_off = h.encoded_len();
        let mut n = 0u64;
        let mut linked = true;
        for r in &recs {
            if r.prev != last_v {
                linked = false;
                break;
            }
            seg.ents.push(Ent {
                v: r.v,
                prev: r.prev,
                file: file_idx,
                off: r.off,
                len: r.len,
            });
            match r.kind {
                Kind::Append => {
                    seg.started = true;
                    seg.kcv_max = seg.kcv_max.max(r.kcv);
                }
                Kind::Copy => seg.has_copy = true,
            }
            last_v = r.v;
            end_off = r.off + u64::from(r.len);
            n += 1;
        }
        seg.files.push(SegFile {
            inc,
            file: Rc::clone(f),
            n,
        });
        to_sync.push((Rc::clone(f), end_off));
        resume = Some((file_idx, end_off));
        if !linked {
            susp = true;
            break;
        }
        match limit {
            // Bảng nói file này có `n_j` record mà quét thấy ít hơn: lỗ trong dữ liệu đã niêm phong.
            Some(l) if recs.len() < l => {
                susp = true;
                break;
            }
            None if stop == Stop::Bad => susp = true,
            _ => {}
        }
    }
    seg.own_susp = susp;
    // LB11 (đột biến): incarnation mới dùng lại file top và ghi từ cuối phần hợp lệ, không niêm phong: write mồ côi của
    // incarnation trước có thể đáp xuống đúng vùng đang ghi đè.
    if bugs.lb11 {
        seg.cur = resume;
    }
    Ok(Some(seg))
}
