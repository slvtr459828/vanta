//! `open` (ADR-0018 E-4, E-5, E-8): quiesce, chọn meta, đi cây dựng tập trống, ghi meta khởi động.
//!
//! Meta khởi động (làm rõ E-2/E-4, ghi ở ADR): mỗi `open` ghi một meta mới (cùng root, cùng `D`) với `seq` lớn hơn mọi `seq`
//! đã thấy. Lý do: `write_gen = seq`, và một commit chết giữa chừng để lại page `wgen = seq_cũ + 1` ở chỗ trống; nếu commit
//! kế của incarnation sau cũng mang `seq` đó, một lost write ở đúng page đó để lại page cũ tự nhất quán và qua được E-3.
use std::collections::BTreeSet;
use std::rc::Rc;

use vanta_io::IoBuf;
use vanta_rt::{IoError, disk, sleep};

use crate::commit::sync;
use crate::meta::{self, Meta};
use crate::page::{self, Child, Node, PAGE, Page};
use crate::pager::{CACHE_PAGES, CACHE_PAGES_TINY, Inner, io};
use crate::{E10, E14, Engine, EngineError, ZOMBIE_MAX};

/// Đọc page thô `slot` (0 hoặc 1). `Ok(None)` khi EIO. Trả cả bản trắng (toàn số 0, kể cả đọc quá cuối file).
async fn read_slot(
    file: &vanta_rt::File,
    slot: u64,
) -> Result<Option<(Option<Meta>, bool)>, EngineError> {
    let (r, buf) = file.read_at(IoBuf::zeroed(PAGE), slot * PAGE as u64).await;
    match r {
        Ok(_) => Ok(Some((
            meta::decode(slot, &buf),
            buf.iter().all(|&b| b == 0),
        ))),
        Err(IoError::Io(_)) => Ok(None),
        Err(e) => Err(io(e)),
    }
}

pub(crate) async fn open<const B: u32>(path: &str) -> Result<Engine<B>, EngineError> {
    // E-4: chờ trước khi đọc BẤT KỲ byte nào. E14 bỏ bước này.
    if B != E14 {
        sleep(ZOMBIE_MAX).await;
    }
    let file = Rc::new(disk::open(path, true).map_err(io)?);
    disk::sync_dir().map_err(io)?;

    let mut slots = [None, None];
    let mut blank = [false; 2];
    for s in 0..2u64 {
        if let Some((m, z)) = read_slot(&file, s).await? {
            slots[s as usize] = m;
            blank[s as usize] = z;
        }
    }
    let cap = if vanta_rt::buggify!() {
        CACHE_PAGES_TINY
    } else {
        CACHE_PAGES
    };

    // Chưa từng commit (cả hai slot trắng, vd file mới hoặc crash lúc khởi tạo): khởi tạo cây rỗng.
    if blank == [true, true] {
        let root = Page {
            no: 2,
            wgen: 0,
            node: Node::Leaf(Vec::new()),
        };
        file.write_at(page::encode(&root), 2 * PAGE as u64)
            .await
            .0
            .map_err(io)?;
        sync::<B>(&file).await?;
        let m = Meta {
            root: 2,
            root_gen: 0,
            d: 0,
            seq: 0,
            page_count: 3,
        };
        file.write_at(meta::encode(0, &m), 0).await.0.map_err(io)?;
        sync::<B>(&file).await?;
        slots = [Some(m), None];
    }

    // E-5: slot hợp lệ có `seq` lớn nhất trước (E10: slot 0 trước), root của nó phải đọc được, không thì lùi.
    let mut cands: Vec<(u64, Meta)> = (0..2u64)
        .filter_map(|s| slots[s as usize].map(|m| (s, m)))
        .collect();
    if B != E10 {
        cands.sort_by_key(|(_, m)| std::cmp::Reverse(m.seq));
    }
    let max_seen = cands.iter().map(|(_, m)| m.seq).max().unwrap_or(0);
    let Some(&(_, first)) = cands.first() else {
        return Err(EngineError::Corrupt { page: 0 });
    };
    let inner = Rc::new(Inner::<B>::new(Rc::clone(&file), first, cap));
    let mut chosen = None;
    for (i, (slot, m)) in cands.iter().enumerate() {
        inner.meta.set(*m);
        match inner.read_node(m.root, m.root_gen).await {
            Ok(_) => {
                // Lùi, hoặc có slot không giải mã được mà không trắng (có thể là meta mới hơn đã hỏng): `seq` kế phải nhảy
                // qua mọi wgen còn dở dang của slot đó.
                let hurt = slots.iter().zip(blank).any(|(s, z)| s.is_none() && !z);
                chosen = Some((*slot, *m, i > 0 || hurt));
                break;
            }
            Err(EngineError::Corrupt { .. }) => {}
            Err(e) => return Err(e),
        }
    }
    let Some((_, m, fell_back)) = chosen else {
        return Err(EngineError::Corrupt { page: 0 });
    };

    // E-8: đi cây, đánh dấu page sống; page `< page_count` không sống là trống.
    let mut live = BTreeSet::new();
    let mut stack = vec![Child {
        no: m.root,
        wgen: m.root_gen,
    }];
    while let Some(c) = stack.pop() {
        if c.no < 2 || c.no >= m.page_count || !live.insert(c.no) {
            return Err(EngineError::Corrupt { page: c.no });
        }
        if let Node::Branch { kids, .. } = &inner.read_node(c.no, c.wgen).await?.node {
            stack.extend(kids.iter().copied());
        }
    }
    *inner.free.borrow_mut() = (2..m.page_count).filter(|p| !live.contains(p)).collect();

    // Meta khởi động.
    let mut seq = max_seen.max(m.seq) + 1 + if fell_back { 2 } else { 0 };
    if seq % 2 == m.seq % 2 {
        seq += 1;
    }
    let boot = Meta { seq, ..m };
    file.write_at(meta::encode(seq % 2, &boot), (seq % 2) * PAGE as u64)
        .await
        .0
        .map_err(io)?;
    sync::<B>(&file).await?;
    inner.meta.set(boot);
    Ok(Engine { inner })
}
