//! `open` (ADR-0018 E-4, E-5, E-5b, E-8): quiesce, chọn meta, đi cây dựng tập trống, quét `write_gen` đã có trên đĩa.
//!
//! `open` không ghi meta (trừ khi tạo file mới) mà chỉ `sync` để trạng thái đã chọn bền. `seq` kế của commit phải lớn hơn mọi `write_gen` có thể còn trên đĩa: một
//! commit chết giữa chừng (hoặc hỏng `NoSpace`) để lại page `wgen = seq` của nó ở chỗ chưa thuộc cây nào, kể cả ngoài
//! `page_count`; nếu commit sau dùng lại đúng `seq` đó và write của nó vào page trùng số bị lost, page cũ tự nhất quán
//! cùng `write_gen` lọt qua kiểm E-3. Nên `open` đọc header mọi page và đặt sàn `seq` qua `max_wgen`, không dựa vào meta
//! (meta chỉ nhớ `seq` của commit ĐÃ xong).
use std::collections::BTreeSet;
use std::rc::Rc;

use vanta_io::IoBuf;
use vanta_rt::{File, IoError, disk, sleep};

use crate::commit::sync;
use crate::meta::{self, Meta};
use crate::page::{self, Child, Node, PAGE, Page, Val, check_header};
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

/// `write_gen` lớn nhất của page có crc hợp lệ trong `[2, len / PAGE)` (mọi `kind`, mọi `page_no`: page lạc chỗ vẫn mang
/// `wgen` thật). Page EIO hoặc hỏng crc bỏ qua: nếu sau này nó được cấp lại mà write bị lost thì đọc lại vẫn hỏng, ra
/// `Corrupt` chứ không lọt. Gọi sau quiesce: không còn write mồ côi nào đáp xuống sau lần quét.
async fn max_wgen(file: &File) -> Result<u64, EngineError> {
    let pages = file.len().map_err(io)? / PAGE as u64;
    let mut max = 0;
    for no in 2..pages {
        let (r, buf) = file.read_at(IoBuf::zeroed(PAGE), no * PAGE as u64).await;
        match r {
            Ok(PAGE) => {
                if let Ok((_, _, wgen)) = check_header(&buf, true) {
                    max = max.max(wgen);
                }
            }
            Ok(_) | Err(IoError::Io(_)) => {}
            Err(e) => return Err(io(e)),
        }
    }
    Ok(max)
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
    let mut cands: Vec<Meta> = slots.into_iter().flatten().collect();
    if B != E10 {
        cands.sort_by_key(|m| std::cmp::Reverse(m.seq));
    }
    let max_seen = cands.iter().map(|m| m.seq).max().unwrap_or(0);
    let Some(&first) = cands.first() else {
        return Err(EngineError::Corrupt { page: 0 });
    };
    let inner = Rc::new(Inner::<B>::new(Rc::clone(&file), first, cap));
    let mut chosen = None;
    for m in cands {
        inner.meta.set(m);
        match inner.read_node(m.root, m.root_gen).await {
            Ok(_) => {
                chosen = Some(m);
                break;
            }
            Err(EngineError::Corrupt { .. }) => {}
            Err(e) => return Err(e),
        }
    }
    let Some(m) = chosen else {
        return Err(EngineError::Corrupt { page: 0 });
    };

    // E-8: đi cây, đánh dấu page sống; page `< page_count` không sống là trống.
    let mut live = BTreeSet::new();
    let mut stack = vec![Child {
        no: m.root,
        wgen: m.root_gen,
    }];
    let mut mark = |no: u64| {
        if no < 2 || no >= m.page_count || !live.insert(no) {
            return Err(EngineError::Corrupt { page: no });
        }
        Ok(())
    };
    while let Some(c) = stack.pop() {
        mark(c.no)?;
        match &inner.read_node(c.no, c.wgen).await?.node {
            Node::Branch { kids, .. } => stack.extend(kids.iter().copied()),
            // Chuỗi overflow cũng sống (và được kiểm như page cây).
            Node::Leaf(es) => {
                for (_, v) in es {
                    if let Val::Overflow { len, head } = v {
                        for no in inner.walk_chain(*head, *len, None).await? {
                            mark(no)?;
                        }
                    }
                }
            }
        }
    }
    *inner.free.borrow_mut() = (2..m.page_count).filter(|p| !live.contains(p)).collect();

    // Trạng thái đã chọn có thể mới chỉ NHÌN THẤY (write của incarnation trước chưa sync): `durable_point()` báo `D` của nó
    // nên nó phải bền trước khi trả, không thì crash máy sau đó làm `D` lùi dù engine đã báo. `sync` lỗi thì `crash_self`.
    sync::<B>(&file).await?;
    // Sàn `seq` cho commit: qua mọi `seq` của meta hợp lệ và mọi `write_gen` còn trên đĩa. Commit chọn `seq` cùng chẵn lẻ
    // với slot đối diện meta đang dùng nên không bao giờ ghi đè bản hợp lệ duy nhất.
    inner.burned.set(max_seen.max(max_wgen(&file).await?));
    Ok(Engine { inner })
}
