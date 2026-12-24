//! Writer task: sở hữu mọi thay đổi của log (`Append`, `Lock`, `InitSegment`, `Copy`, `Retire`), tuần tự với nhau.
//!
//! Append gom nhóm (các `Append` cùng gen đã xếp hàng), kiểm tuần tự theo `end` đang chờ, mã hoá cả nhóm vào một buffer,
//! MỘT `write_at`, MỘT `sync`, rồi mới cập nhật chỉ mục và ack. Ngay trước ack kiểm `gen >= locked_gen`.
//! `Lock` xếp sau nhóm đang bay: nhóm đó sync và ack trước, rồi khoá ghi bản ghi bền và trả `end` đã gồm nhóm ấy.
use std::collections::BTreeSet;
use std::rc::Rc;

use vanta_rt::sync::{Either, mpsc, oneshot, select2};
use vanta_rt::{IoBuf, IoError, IoResult, disk, yield_now};

use super::format::{Hdr, Kind, encode_rec};
use super::recover::{lock_name, parse_seg, seg_name, sync_or_crash};
use super::{Ent, Seg, SegFile, Shared};
use crate::msg::LogResp;
use crate::types::{Batch, Gen, TxnSlice, Version};

/// Một nhóm append không vượt chừng này byte payload ước lượng.
const GROUP_MAX: usize = 1 << 20;

pub(crate) struct Ap {
    pub generation: Gen,
    pub prev: Version,
    pub v: Version,
    pub kcv: Version,
    pub slices: Vec<TxnSlice>,
    pub tx: oneshot::Sender<LogResp>,
}

pub(crate) enum Cmd {
    Append {
        generation: Gen,
        prev: Version,
        v: Version,
        kcv: Version,
        slices: Vec<TxnSlice>,
        tx: oneshot::Sender<LogResp>,
    },
    Lock {
        generation: Gen,
        of_gen: Gen,
        tx: oneshot::Sender<LogResp>,
    },
    Init {
        generation: Gen,
        prev_gen: Gen,
        prefix_rv: Version,
        tx: oneshot::Sender<LogResp>,
    },
    Copy {
        generation: Gen,
        from: Version,
        chunk: Vec<Batch>,
        last: bool,
        tx: oneshot::Sender<LogResp>,
    },
    Retire {
        generation: Gen,
        tx: oneshot::Sender<LogResp>,
    },
}

fn into_ap(c: Cmd) -> Result<Ap, Cmd> {
    match c {
        Cmd::Append {
            generation,
            prev,
            v,
            kcv,
            slices,
            tx,
        } => Ok(Ap {
            generation,
            prev,
            v,
            kcv,
            slices,
            tx,
        }),
        other => Err(other),
    }
}

fn est_bytes(ap: &Ap) -> usize {
    64 + ap
        .slices
        .iter()
        .map(crate::types::slice_wire_len)
        .sum::<usize>()
}

pub(crate) async fn run(sh: Rc<Shared>, mut rx: mpsc::Receiver<Cmd>) {
    let mut held: Option<Cmd> = None;
    loop {
        let cmd = match held.take() {
            Some(c) => c,
            None => match rx.recv().await {
                Some(c) => c,
                None => return,
            },
        };
        let ok = match into_ap(cmd) {
            Ok(first) => {
                let mut size = est_bytes(&first);
                let generation = first.generation;
                let mut group = vec![first];
                while size < GROUP_MAX {
                    match select2(Box::pin(rx.recv()), Box::pin(yield_now())).await {
                        Either::Left(Some(c)) => match into_ap(c) {
                            Ok(ap) if ap.generation == generation => {
                                size += est_bytes(&ap);
                                group.push(ap);
                            }
                            Ok(ap) => {
                                held = Some(ap_cmd(ap));
                                break;
                            }
                            Err(other) => {
                                held = Some(other);
                                break;
                            }
                        },
                        Either::Left(None) | Either::Right(()) => break,
                    }
                }
                append_group(&sh, generation, group).await.is_ok()
            }
            Err(Cmd::Lock {
                generation,
                of_gen,
                tx,
            }) => {
                let _ = tx.send(lock(&sh, generation, of_gen));
                true
            }
            Err(Cmd::Init {
                generation,
                prev_gen,
                prefix_rv,
                tx,
            }) => match init_segment(&sh, generation, prev_gen, prefix_rv).await {
                Ok(r) => {
                    let _ = tx.send(r);
                    true
                }
                Err(_) => false,
            },
            Err(Cmd::Copy {
                generation,
                from,
                chunk,
                last,
                tx,
            }) => match copy(&sh, generation, from, chunk, last).await {
                Ok(r) => {
                    let _ = tx.send(r);
                    true
                }
                Err(_) => false,
            },
            Err(Cmd::Retire { generation, tx }) => {
                let ok = retire(&sh, generation).is_ok();
                if ok {
                    let _ = tx.send(LogResp::Ok);
                }
                ok
            }
            Err(Cmd::Append { .. }) => unreachable!("Append đã tách ở into_ap"),
        };
        if !ok {
            // Lỗi I/O không phải `sync` (process đang chết): writer dừng, handler đang chờ không bao giờ được trả lời.
            return;
        }
    }
}

fn ap_cmd(ap: Ap) -> Cmd {
    Cmd::Append {
        generation: ap.generation,
        prev: ap.prev,
        v: ap.v,
        kcv: ap.kcv,
        slices: ap.slices,
        tx: ap.tx,
    }
}

// ---------------------------------------------------------------- tạo file / sync

/// Tạo file segment: tên bền (`sync_dir`) rồi header bền (`sync`) TRƯỚC khi bất kỳ record nào được ghi vào đó.
async fn new_file(sh: &Shared, hdr: &Hdr) -> IoResult<Rc<vanta_rt::File>> {
    let f = Rc::new(disk::open(&seg_name(hdr.generation, hdr.inc), true)?);
    disk::sync_dir()?;
    // Tên không ai đọc (recovery bỏ qua), mở SAU `sync_dir` nên chưa bền: cho fault `MetaLost` chỗ để nổ, như `hidden_log`.
    let _ = disk::open(
        &format!("scratch-{:010}-{:010}", hdr.generation, hdr.inc),
        true,
    );
    let (r, _) = f.write_at(IoBuf::from_slice(&hdr.encode()), 0).await;
    r?;
    sync_file(sh, &f).await?;
    Ok(f)
}

/// `sync` của đường ghi. Lỗi thì crash process (`docs/disk-contract.md`); LB5 (đột biến) thử lại và coi như xong.
async fn sync_file(sh: &Shared, f: &vanta_rt::File) -> IoResult<()> {
    if sh.bugs.lb5 {
        loop {
            match f.sync().await {
                Err(IoError::Dead) => return Err(IoError::Dead),
                Err(_) => {}
                Ok(()) => return Ok(()),
            }
        }
    }
    sync_or_crash(f).await
}

/// Bảo đảm segment `gen` có file đang ghi trong incarnation này (tạo lười, một lần mỗi incarnation mỗi gen).
async fn ensure_file(sh: &Shared, generation: Gen) -> IoResult<()> {
    let hdr = {
        let st = sh.st.borrow();
        let seg = &st.segs[&generation];
        if seg.cur.is_some() {
            return Ok(());
        }
        header_of(generation, st.inc, seg)
    };
    let f = new_file(sh, &hdr).await?;
    let mut st = sh.st.borrow_mut();
    let seg = st
        .segs
        .get_mut(&generation)
        .expect("segment không bị xoá khi writer đang bận");
    let idx = u32::try_from(seg.files.len()).expect("few files per generation");
    seg.files.push(SegFile {
        inc: hdr.inc,
        file: f,
        n: 0,
    });
    seg.cur = Some((idx, hdr.encoded_len()));
    Ok(())
}

fn header_of(generation: Gen, inc: u64, seg: &Seg) -> Hdr {
    Hdr {
        generation,
        inc,
        prev_gen: seg.prev_gen,
        prefix_rv: seg.prefix_rv,
        susp: seg.own_susp,
        table: seg.files.iter().map(|f| (f.inc, f.n)).collect(),
    }
}

/// Ghi `buf` vào cuối file đang ghi của `gen`, sync, rồi trả `(file, offset đầu)`.
async fn write_sync(sh: &Shared, generation: Gen, buf: &[u8]) -> IoResult<(u32, u64)> {
    ensure_file(sh, generation).await?;
    let (fi, off, f) = {
        let st = sh.st.borrow();
        let seg = &st.segs[&generation];
        let (fi, off) = seg.cur.expect("ensure_file");
        (fi, off, Rc::clone(&seg.files[fi as usize].file))
    };
    let (r, _) = f.write_at(IoBuf::from_slice(buf), off).await;
    r?;
    sync_file(sh, &f).await?;
    Ok((fi, off))
}

// ---------------------------------------------------------------- Append

enum Verdict {
    Accept,
    /// Ack lại một batch đã có; `pending` = batch cùng nhóm chưa sync, phải chờ sync nhóm.
    AckAgain {
        pending: bool,
    },
    Reply(LogResp),
}

fn judge(sh: &Shared, seg: &Seg, acc: &[Ap], pend_end: Version, ap: &Ap) -> Verdict {
    let bugs = sh.bugs;
    // K8 (đột biến): không kiểm `prev`, không khử trùng: mọi append nằm ở cuối.
    if bugs.k8 {
        return Verdict::Accept;
    }
    if ap.v <= pend_end {
        let stored = acc
            .iter()
            .find(|a| a.v == ap.v)
            .map(|a| (a.prev, true))
            .or_else(|| {
                seg.ents
                    .binary_search_by_key(&ap.v, |e| e.v)
                    .ok()
                    .map(|i| (seg.ents[i].prev, false))
            });
        return match stored {
            // D17 (đột biến): ack lại bị thay bằng ghi thêm một record trùng.
            Some((p, _)) if p == ap.prev && bugs.d17 => Verdict::Accept,
            Some((p, pending)) if p == ap.prev => Verdict::AckAgain { pending },
            _ => Verdict::Reply(LogResp::Conflict),
        };
    }
    if ap.prev > pend_end {
        Verdict::Reply(LogResp::Gap { end: pend_end })
    } else if ap.prev == pend_end {
        Verdict::Accept
    } else {
        Verdict::Reply(LogResp::Conflict)
    }
}

async fn append_group(sh: &Rc<Shared>, generation: Gen, group: Vec<Ap>) -> IoResult<()> {
    let mut acc: Vec<Ap> = Vec::new();
    let mut again: Vec<(Version, oneshot::Sender<LogResp>)> = Vec::new();
    {
        let st = sh.st.borrow();
        let locked = st.locked_gen;
        let seg = st.segs.get(&generation);
        let mut pend_end = seg.map_or(0, Seg::end);
        for ap in group {
            let reply = |r: LogResp, ap: Ap| {
                let _ = ap.tx.send(r);
            };
            if generation < locked {
                reply(LogResp::Locked { locked_gen: locked }, ap);
                continue;
            }
            let Some(seg) = seg else {
                reply(
                    LogResp::WrongGen {
                        generation: st.latest(),
                    },
                    ap,
                );
                continue;
            };
            match judge(sh, seg, &acc, pend_end, &ap) {
                Verdict::Accept => {
                    pend_end = ap.v;
                    acc.push(ap);
                }
                Verdict::AckAgain { pending: false } => reply(
                    LogResp::Ack {
                        generation,
                        v: ap.v,
                    },
                    ap,
                ),
                Verdict::AckAgain { pending: true } => again.push((ap.v, ap.tx)),
                Verdict::Reply(r) => reply(r, ap),
            }
        }
    }
    if acc.is_empty() && again.is_empty() {
        return Ok(());
    }
    let mut buf = Vec::new();
    let lens: Vec<usize> = acc
        .iter()
        .map(|a| encode_rec(&mut buf, a.prev, a.v, a.kcv, Kind::Append, &a.slices))
        .collect();
    let at = if buf.is_empty() {
        None
    } else {
        Some(write_sync(sh, generation, &buf).await?)
    };
    let locked = {
        let mut st = sh.st.borrow_mut();
        if let Some((fi, mut off)) = at {
            let seg = st
                .segs
                .get_mut(&generation)
                .expect("segment còn khi writer đang bận");
            for (a, len) in acc.iter().zip(&lens) {
                seg.ents.push(Ent {
                    v: a.v,
                    prev: a.prev,
                    file: fi,
                    off,
                    len: u32::try_from(*len).expect("record fits u32"),
                });
                off += *len as u64;
                seg.started = true;
                seg.kcv_max = seg.kcv_max.max(a.kcv);
            }
            seg.files[fi as usize].n += acc.len() as u64;
            seg.cur = Some((fi, off));
        }
        st.locked_gen
    };
    sh.grew.notify_waiters();
    // Kiểm gen NGAY TRƯỚC ack: khoá có thể đã đáp xuống giữa lúc nhóm đang bay. D4 (nửa thứ hai) bỏ kiểm này.
    let verdict = |v| {
        if generation < locked && !sh.bugs.d4 {
            LogResp::Locked { locked_gen: locked }
        } else {
            LogResp::Ack { generation, v }
        }
    };
    for a in acc {
        let _ = a.tx.send(verdict(a.v));
    }
    for (v, tx) in again {
        let _ = tx.send(verdict(v));
    }
    Ok(())
}

// ---------------------------------------------------------------- Lock / Init / Copy / Retire

/// Đồng bộ (không `await`): chạy trong writer (đúng) hoặc ngay tại handler (D4). Bản ghi khoá là tên file `lock-<gen>`
/// bền bằng `sync_dir`: không có nội dung nên không xé hay bit rot được.
pub(crate) fn lock(sh: &Shared, generation: Gen, of_gen: Gen) -> LogResp {
    let mut st = sh.st.borrow_mut();
    if generation < st.locked_gen {
        return LogResp::Locked {
            locked_gen: st.locked_gen,
        };
    }
    if !st.segs.contains_key(&of_gen) {
        return LogResp::WrongGen {
            generation: st.latest(),
        };
    }
    if generation > st.locked_gen {
        // D5 (đột biến): khoá chỉ nằm trong RAM, không có bản ghi bền.
        if !sh.bugs.d5
            && (disk::open(&lock_name(generation), true).is_err() || disk::sync_dir().is_err())
        {
            return LogResp::WrongGen {
                generation: st.latest(),
            };
        }
        st.locked_gen = generation;
    }
    // D32 (đột biến): khai cuối segment trên cùng dù tiền tố thủng.
    let end = if sh.bugs.d32 {
        st.segs[&of_gen].end()
    } else {
        st.readable_end(of_gen)
    };
    LogResp::LockedOk {
        end,
        suspicious: st.suspicious(of_gen),
    }
}

/// Idempotent với cùng tham số. File (tên + header) bền trước khi trả `Ok`.
pub(crate) async fn init_segment(
    sh: &Rc<Shared>,
    generation: Gen,
    prev_gen: Gen,
    prefix_rv: Version,
) -> IoResult<LogResp> {
    let inc = {
        let st = sh.st.borrow();
        if generation < st.locked_gen {
            return Ok(LogResp::Locked {
                locked_gen: st.locked_gen,
            });
        }
        if let Some(s) = st.segs.get(&generation) {
            return Ok(
                if sh.bugs.d7 || (s.prev_gen, s.prefix_rv) == (prev_gen, prefix_rv) {
                    LogResp::Ok
                } else {
                    LogResp::Conflict
                },
            );
        }
        if prev_gen == 0 {
            if prefix_rv != 0 {
                return Ok(LogResp::Conflict);
            }
        } else if prev_gen >= generation {
            return Ok(LogResp::Conflict);
        } else if st.segs.get(&prev_gen).is_none_or(|p| prefix_rv > p.end()) {
            return Ok(LogResp::WrongGen {
                generation: st.latest(),
            });
        }
        // D7 (đột biến): lấy segment gen trước, cắt tại chỗ về `prefix_rv`, đổi tên thành gen mới (RAM; đĩa giữ nguyên).
        if sh.bugs.d7 && prev_gen != 0 {
            drop(st);
            let mut st = sh.st.borrow_mut();
            let mut seg = st.segs.remove(&prev_gen).expect("kiểm ở trên");
            seg.ents.retain(|e| e.v <= prefix_rv);
            st.segs.insert(generation, seg);
            return Ok(LogResp::Ok);
        }
        st.inc
    };
    let hdr = Hdr {
        generation,
        inc,
        prev_gen,
        prefix_rv,
        susp: false,
        table: Vec::new(),
    };
    let f = new_file(sh, &hdr).await?;
    let mut st = sh.st.borrow_mut();
    st.segs.insert(
        generation,
        Seg {
            prev_gen,
            prefix_rv,
            files: vec![SegFile { inc, file: f, n: 0 }],
            ents: Vec::new(),
            cur: Some((0, hdr.encoded_len())),
            started: false,
            has_copy: false,
            kcv_max: 0,
            own_susp: false,
        },
    );
    Ok(LogResp::Ok)
}

async fn copy(
    sh: &Rc<Shared>,
    generation: Gen,
    from: Version,
    chunk: Vec<Batch>,
    last: bool,
) -> IoResult<LogResp> {
    let end = {
        let st = sh.st.borrow();
        if generation < st.locked_gen {
            return Ok(LogResp::Locked {
                locked_gen: st.locked_gen,
            });
        }
        let Some(seg) = st.segs.get(&generation) else {
            return Ok(LogResp::WrongGen {
                generation: st.latest(),
            });
        };
        if from > seg.end() {
            return Ok(LogResp::Gap { end: seg.end() });
        }
        seg.end()
    };
    // Batch `v <= end` đã có (chunk gửi lại): bỏ. Phần còn lại phải nối đúng vào `end`.
    let mut buf = Vec::new();
    let mut lens = Vec::new();
    let mut vs = Vec::new();
    let (mut prev_in_chunk, mut tail) = (from, end);
    for (v, slices) in &chunk {
        if *v <= end {
            prev_in_chunk = *v;
            continue;
        }
        if prev_in_chunk != tail || *v <= tail {
            return Ok(LogResp::Conflict);
        }
        lens.push(encode_rec(&mut buf, tail, *v, 0, Kind::Copy, slices));
        vs.push((tail, *v));
        prev_in_chunk = *v;
        tail = *v;
    }
    if !buf.is_empty() {
        let (fi, mut off) = write_sync(sh, generation, &buf).await?;
        let mut st = sh.st.borrow_mut();
        let seg = st
            .segs
            .get_mut(&generation)
            .expect("segment còn khi writer đang bận");
        for ((prev, v), len) in vs.iter().zip(&lens) {
            seg.ents.push(Ent {
                v: *v,
                prev: *prev,
                file: fi,
                off,
                len: u32::try_from(*len).expect("record fits u32"),
            });
            off += *len as u64;
        }
        seg.files[fi as usize].n += vs.len() as u64;
        seg.cur = Some((fi, off));
        seg.has_copy = true;
        drop(st);
        sh.grew.notify_waiters();
    }
    let end = sh.st.borrow().segs[&generation].end();
    Ok(if last {
        LogResp::OkEnd { end }
    } else {
        LogResp::Ok
    })
}

/// Giữ mọi gen `>= gen` và bao đóng bắc cầu theo `prev_gen`; xoá phần còn lại. D18 (đột biến): chỉ giữ `prev_gen` trực
/// tiếp, nên tiền tố của tiền tố (g -> g+1 -> g+2) bị xoá.
fn retire(sh: &Shared, generation: Gen) -> IoResult<()> {
    let mut st = sh.st.borrow_mut();
    let mut keep: BTreeSet<Gen> = st.segs.range(generation..).map(|(g, _)| *g).collect();
    let mut stack: Vec<Gen> = keep.iter().copied().collect();
    while let Some(g) = stack.pop() {
        let p = st.segs.get(&g).map_or(0, |s| s.prev_gen);
        if p != 0 && keep.insert(p) && !sh.bugs.d18 {
            stack.push(p);
        }
    }
    st.segs.retain(|g, _| keep.contains(g));
    for n in disk::list()? {
        if parse_seg(&n).is_some_and(|(g, _)| !keep.contains(&g)) {
            disk::remove(&n)?;
        }
    }
    disk::sync_dir()
}
