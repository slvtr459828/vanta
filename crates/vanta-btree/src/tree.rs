//! Cây B+ COW: áp một batch đã sắp xếp lên cây, trả các "mảnh" thay thế gốc con. Sửa một leaf thì sinh page mới cho leaf
//! đó và mọi tổ tiên tới root; subtree không có sửa đổi giữ nguyên con trỏ. Chưa có xoá/gộp page (phase 03).
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use crate::EngineError;
use crate::page::{Child, Key, Node, Page, Value, branch_cap, branch_cell, leaf_cap, leaf_cell};
use crate::pager::{Inner, Plan};

/// Một cặp `(key, value)` của batch (đã sắp xếp, không trùng khoá).
pub(crate) type Edit<'a> = (&'a [u8], &'a [u8]);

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
    entries: Vec<(Key, Value)>,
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

/// Gộp hai dãy đã sắp xếp: `edits` đè `old` khi trùng khoá.
fn merge(old: &[(Key, Value)], edits: &[Edit<'_>]) -> Vec<(Key, Value)> {
    let mut out = Vec::with_capacity(old.len() + edits.len());
    let (mut i, mut j) = (0, 0);
    while i < old.len() || j < edits.len() {
        if j == edits.len() || (i < old.len() && old[i].0.as_slice() < edits[j].0) {
            out.push(old[i].clone());
            i += 1;
        } else {
            if i < old.len() && old[i].0.as_slice() == edits[j].0 {
                i += 1;
            }
            out.push((edits[j].0.to_vec(), edits[j].1.to_vec()));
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
                inner.retire(plan, node.no);
                Ok(emit_leaves(inner, plan, merge(es, edits)))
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
                        for (j, p) in apply(inner, *kid, mine, plan, depth + 1)
                            .await?
                            .into_iter()
                            .enumerate()
                        {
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
                Ok(emit_branches(inner, plan, nk, nc))
            }
        }
    })
}

/// Root mới từ các mảnh của root cũ: thêm tầng cho tới khi còn một page.
pub(crate) fn grow_root<const B: u32>(
    inner: &Inner<B>,
    plan: &mut Plan,
    mut pieces: Vec<Piece>,
) -> Child {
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
