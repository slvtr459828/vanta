//! `commit` (ADR-0018 E-6): cây mới trong RAM -> write song song -> sync -> meta -> sync -> nhả page cũ.
use std::rc::Rc;

use vanta_io::IoBuf;
use vanta_rt::sync::oneshot;
use vanta_rt::{File, IoError, crash_self, spawn};

use crate::meta::{self, Meta};
use crate::page::{self, Child, INLINE_MAX, MAX_KEY, MAX_VALUE, PAGE, Val};
use crate::pager::{Inner, Plan, io};
use crate::tree::{Edit, apply, grow_root};
use crate::{E5, E7, E8, EngineError};

/// `sync`; lỗi là lỗi chết (không retry, fsyncgate): crash process. E8 retry (ghi `Ok` giả sau khi sim bỏ page bẩn).
pub(crate) async fn sync<const B: u32>(file: &File) -> Result<(), EngineError> {
    match file.sync().await {
        Ok(()) => Ok(()),
        Err(IoError::Dead) => Err(EngineError::Io(IoError::Dead)),
        Err(e) if B == E8 => {
            let _ = e;
            file.sync().await.map_err(io)
        }
        Err(e) => match crash_self(e).await {},
    }
}

/// Reset cờ `committing` khi commit kết thúc. Cũng chạy khi future bị huỷ, nhưng huỷ giữa chừng không được hỗ trợ (xem doc
/// `Engine::commit`: write đã spawn còn bay, page rò); reset ở đây chỉ để cờ không kẹt, không phải để cho phép huỷ.
struct Busy<'a>(&'a std::cell::Cell<bool>);
impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

pub(crate) async fn commit<const B: u32>(
    inner: &Rc<Inner<B>>,
    batch: &[(Vec<u8>, Option<Vec<u8>>)],
    d: u64,
) -> Result<(), EngineError> {
    assert!(!inner.committing.replace(true), "hai commit chồng nhau");
    let _busy = Busy(&inner.committing);
    let mut sorted: Vec<(&[u8], Option<&[u8]>)> = batch
        .iter()
        .map(|(k, v)| {
            assert!(k.len() <= MAX_KEY && v.as_ref().is_none_or(|v| v.len() <= MAX_VALUE));
            (k.as_slice(), v.as_deref())
        })
        .collect();
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    assert!(
        sorted.windows(2).all(|w| w[0].0 < w[1].0),
        "khoá trùng trong batch"
    );

    let old = inner.meta.get();
    // `seq` kế phải khác chẵn lẻ với `old.seq` (slot meta) và lớn hơn mọi `seq` đã từng ghi page.
    let mut seq = old.seq + 1;
    while seq <= inner.burned.get() {
        seq += 2;
    }
    let mut plan = Plan::new(seq, old.page_count);
    // (1) cây mới trong RAM. Value lớn dựng chuỗi overflow mới (value không có trong batch giữ chuỗi cũ: leaf mới trỏ lại).
    // Lỗi đọc: trả page đã cấp (chưa write nào bay).
    let vals: Vec<Option<Val>> = sorted
        .iter()
        .map(|(_, v)| {
            v.map(|v| {
                if v.len() > INLINE_MAX {
                    inner.make_chain(&mut plan, v)
                } else {
                    Val::Inline(v.to_vec())
                }
            })
        })
        .collect();
    let edits: Vec<Edit<'_>> = sorted.iter().map(|(k, _)| *k).zip(&vals).collect();
    let root = if edits.is_empty() {
        Child {
            no: old.root,
            wgen: old.root_gen,
        }
    } else {
        let pieces = match apply(
            inner,
            Child {
                no: old.root,
                wgen: old.root_gen,
            },
            &edits,
            &mut plan,
            0,
        )
        .await
        {
            Ok(p) => p,
            Err(e) => {
                rollback(inner, &plan);
                return Err(e);
            }
        };
        grow_root(inner, &mut plan, pieces)
    };

    // (2) phát mọi write rồi chờ TẤT CẢ (kể cả khi một cái lỗi): write chưa về có thể còn đáp xuống page vừa cấp.
    inner.burned.set(plan.seq);
    let bufs: Vec<(u64, IoBuf)> = plan
        .dirty
        .iter()
        .map(|p| (p.no, page::encode(p)))
        .chain(std::mem::take(&mut plan.ovf))
        .collect();
    let mut waits = Vec::with_capacity(bufs.len());
    for (no, buf) in bufs {
        let off = no * PAGE as u64;
        let (tx, rx) = oneshot::channel();
        let file = Rc::clone(&inner.file);
        spawn(async move {
            let (r, _) = file.write_at(buf, off).await;
            let _ = tx.send(r.map(|_| ()));
        })
        .map_err(|_| EngineError::Io(IoError::Dead))?;
        waits.push(rx);
    }
    let mut err = None;
    for rx in waits {
        match rx.await {
            Ok(Ok(())) => {}
            Ok(Err(IoError::NoSpace)) if B == E7 => {}
            Ok(Err(e)) => err = err.or(Some(io(e))),
            Err(_) => err = err.or(Some(EngineError::Io(IoError::Dead))),
        }
    }
    if let Some(e) = err {
        rollback(inner, &plan);
        return Err(e);
    }

    // (3) barrier: dữ liệu bền trước meta.
    if B != E5 {
        sync::<B>(&inner.file).await?;
    }
    // (4) meta vào slot `seq % 2`.
    let new = Meta {
        root: root.no,
        root_gen: root.wgen,
        d,
        seq: plan.seq,
        page_count: plan.next.max(old.page_count),
    };
    let slot = new.seq % 2;
    if let Err(e) = inner
        .file
        .write_at(meta::encode(slot, &new), slot * PAGE as u64)
        .await
        .0
    {
        rollback(inner, &plan);
        return Err(io(e));
    }
    // (5) barrier: meta bền thì commit có hiệu lực.
    sync::<B>(&inner.file).await?;

    // (6) điểm commit: không `await` từ đây tới hết hàm.
    inner.meta.set(new);
    for p in std::mem::take(&mut plan.dirty) {
        inner.cache_put(p);
    }
    inner.defer_free(old.seq, std::mem::take(&mut plan.freed));
    Ok(())
}

/// Bỏ cây mới: trả page lấy từ tập trống (page nối dài chỉ là `next` cục bộ, tự bỏ). Gọi khi mọi write đã trả về.
fn rollback<const B: u32>(inner: &Inner<B>, plan: &Plan) {
    inner.free.borrow_mut().extend(plan.reused.iter().copied());
}
