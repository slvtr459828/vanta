//! Cây B+ COW: áp một batch đã sắp xếp lên cây, trả các "mảnh" thay thế gốc con. Sửa một leaf thì sinh page mới cho leaf
//! đó và mọi tổ tiên tới root; subtree không có sửa đổi giữ nguyên con trỏ. Xoá: leaf rỗng gỡ khỏi cha, branch còn một con
//! thu về con đó (kể cả root); không merge hay chia lại page thiếu (cây có thể lệch tầng, mọi đường đi theo kind của page).
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use crate::page::{Child, Key, Node, Page, Val, branch_cap, branch_cell, leaf_cap, leaf_cell};
use crate::pager::{Inner, Plan};
use crate::{E11, EngineError};

/// Một sửa đổi của batch (đã sắp xếp, không trùng khoá): `None` là xoá. Value lớn đã được dựng chuỗi overflow.
pub(crate) type Edit<'a> = (&'a [u8], &'a Option<Val>);

/// Kết quả thay một node: một hoặc nhiều page. `low` của mảnh `j >= 1` là khoá phân cách đưa lên cha.
pub(crate) struct Piece {
    pub low: Key,
    pub child: Child,
}

fn emit<const B: u32>(inner: &Inner<B>, plan: &mut Plan, node: Node, low: Key) -> Piece {
    let no = inner.alloc(plan);
    let wgen = plan.seq;
    plan.dirty.push(Rc::new(Page { no, wgen, node }));
    Piece {
        low,
        child: Child { no, wgen },
    }
}

/// Chia danh sách cell thành các leaf, mỗi leaf vừa một page, lấp đều tới `total / n`.
fn emit_leaves<const B: u32>(
    inner: &Inner<B>,
    plan: &mut Plan,
    entries: Vec<(Key, Val)>,
) -> Vec<Piece> {
    let total: usize = entries.iter().map(|(k, v)| leaf_cell(k, v)).sum();
    let n = total.div_ceil(leaf_cap()).max(1);
    let fill = total / n + 1;
    let (mut out, mut cur, mut used) = (Vec::new(), Vec::new(), 0usize);
    let mut low: Key = Vec::new();
    for (k, v) in entries {
        let c = leaf_cell(&k, &v);
        if !cur.is_empty() && (used >= fill || used + c > leaf_cap()) {
            let node = Node::Leaf(std::mem::take(&mut cur));
            out.push(emit(
                inner,
                plan,
                node,
                std::mem::replace(&mut low, k.clone()),
            ));
            used = 0;
            // E11: cell biên của chỗ cắt không vào leaf nào.
            if B == E11 {
                continue;
            }
        }
        used += c;
        cur.push((k, v));
    }
    out.push(emit(inner, plan, Node::Leaf(cur), low));
    out
}

/// Chia branch: khoá đóng nhóm được đẩy lên cha làm `low` của nhóm kế. Nhóm có thể có 0 khoá (một con) khi khoá cuối bị
/// đẩy lên; hợp lệ ở encode/decode.
fn emit_branches<const B: u32>(
    inner: &Inner<B>,
    plan: &mut Plan,
    keys: Vec<Key>,
    kids: Vec<Child>,
) -> Vec<Piece> {
    let total: usize = keys.iter().map(|k| branch_cell(k)).sum();
    let n = total.div_ceil(branch_cap()).max(1);
    let fill = total / n + 1;
    let mut kid_it = kids.into_iter();
    let (mut out, mut ck, mut cc, mut used) = (Vec::new(), Vec::new(), Vec::new(), 0usize);
    cc.push(kid_it.next().expect("branch có ít nhất một con"));
    let mut low: Key = Vec::new();
    for k in keys {
        let kid = kid_it.next().expect("kids = keys + 1");
        let c = branch_cell(&k);
        if used >= fill || used + c > branch_cap() {
            let node = Node::Branch {
                keys: std::mem::take(&mut ck),
                kids: std::mem::take(&mut cc),
            };
            out.push(emit(inner, plan, node, std::mem::replace(&mut low, k)));
            cc.push(kid);
            used = 0;
        } else {
            used += c;
            ck.push(k);
            cc.push(kid);
        }
    }
    out.push(emit(inner, plan, Node::Branch { keys: ck, kids: cc }, low));
    out
}

/// Gộp hai dãy đã sắp xếp: `edits` đè (hoặc xoá, khi `None`) `old` khi trùng khoá. Value overflow của cell bị đè/xoá vào `dead`.
fn merge(old: &[(Key, Val)], edits: &[Edit<'_>], dead: &mut Vec<(Child, u32)>) -> Vec<(Key, Val)> {
    let mut out = Vec::with_capacity(old.len() + edits.len());
    let (mut i, mut j) = (0, 0);
    while i < old.len() || j < edits.len() {
        if j == edits.len() || (i < old.len() && old[i].0.as_slice() < edits[j].0) {
            out.push(old[i].clone());
            i += 1;
        } else {
            if i < old.len() && old[i].0.as_slice() == edits[j].0 {
                if let Val::Overflow { len, head } = old[i].1 {
                    dead.push((head, len));
                }
                i += 1;
            }
            if let Some(v) = edits[j].1 {
                out.push((edits[j].0.to_vec(), v.clone()));
            }
            j += 1;
        }
    }
    out
}

/// Trần số tầng. Cây thật cao vài tầng; vượt trần nghĩa là con trỏ tạo vòng (page tự nhận mình là con của mình), cho
/// `Corrupt` thay vì đệ quy/lặp vô hạn.
pub(crate) const MAX_DEPTH: u32 = 32;

type Fut<'a> = Pin<Box<dyn Future<Output = Result<Vec<Piece>, EngineError>> + 'a>>;

/// Áp `edits` (không rỗng) lên node `node`. Trả các mảnh thay thế nó.
pub(crate) fn apply<'a, const B: u32>(
    inner: &'a Inner<B>,
    node: Child,
    edits: &'a [Edit<'a>],
    plan: &'a mut Plan,
    depth: u32,
) -> Fut<'a> {
    Box::pin(async move {
        if depth > MAX_DEPTH {
            return Err(EngineError::Corrupt { page: node.no });
        }
        let page = inner.read_node(node.no, node.wgen).await?;
        match &page.node {
            Node::Leaf(es) => {
                let mut dead = Vec::new();
                let merged = merge(es, edits, &mut dead);
                for (head, len) in dead {
                    inner.retire_chain(plan, head, len).await?;
                }
                inner.retire(plan, node.no);
                // Leaf rỗng: không còn page nào, cha gỡ con này.
                if merged.is_empty() {
                    return Ok(Vec::new());
                }
                Ok(emit_leaves(inner, plan, merged))
            }
            Node::Branch { keys, kids } => {
                let (mut nk, mut nc) = (Vec::new(), Vec::new());
                let mut rest = edits;
                for (i, kid) in kids.iter().enumerate() {
                    let cut = keys.get(i).map_or(rest.len(), |up| {
                        rest.partition_point(|e| e.0 < up.as_slice())
                    });
                    let (mine, tail) = rest.split_at(cut);
                    rest = tail;
                    if mine.is_empty() {
                        nc.push(*kid);
                    } else {
                        let pieces = apply(inner, *kid, mine, plan, depth + 1).await?;
                        if pieces.is_empty() {
                            // Con bị gỡ: bỏ luôn một khoá phân cách. Con cuối: khoá dưới của nó (đã đẩy sau con trước);
                            // con khác: khoá trên của nó (không đẩy), con kế thừa khoảng của nó.
                            if i + 1 == kids.len() {
                                nk.pop();
                            }
                            continue;
                        }
                        for (j, p) in pieces.into_iter().enumerate() {
                            if j > 0 {
                                nk.push(p.low);
                            }
                            nc.push(p.child);
                        }
                    }
                    if let Some(up) = keys.get(i) {
                        nk.push(up.clone());
                    }
                }
                inner.retire(plan, node.no);
                match nc.len() {
                    0 => Ok(Vec::new()),
                    // Branch còn một con: thu về con đó (không page mới). `low` chỉ dùng cho mảnh thứ hai trở đi.
                    1 => Ok(vec![Piece {
                        low: Key::new(),
                        child: nc[0],
                    }]),
                    _ => Ok(emit_branches(inner, plan, nk, nc)),
                }
            }
        }
    })
}

/// Root mới từ các mảnh của root cũ: thêm tầng cho tới khi còn một page (không có mảnh: leaf rỗng).
pub(crate) fn grow_root<const B: u32>(
    inner: &Inner<B>,
    plan: &mut Plan,
    mut pieces: Vec<Piece>,
) -> Child {
    // Xoá hết: cây rỗng là một leaf rỗng.
    if pieces.is_empty() {
        pieces.push(emit(inner, plan, Node::Leaf(Vec::new()), Key::new()));
    }
    while pieces.len() > 1 {
        let mut keys = Vec::new();
        let mut kids = Vec::new();
        for (j, p) in pieces.into_iter().enumerate() {
            if j > 0 {
                keys.push(p.low);
            }
            kids.push(p.child);
        }
        pieces = emit_branches(inner, plan, keys, kids);
    }
    pieces.pop().expect("ít nhất một mảnh").child
}
