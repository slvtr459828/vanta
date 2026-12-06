//! Checker witness của đường transaction M1 (plan M1 phase 03b, ADR-0015 V4-V6): hàm THUẦN trên history và log đã
//! kéo sau barrier. Hệ khai báo thứ tự tuần tự `(cv, idx)` bằng chính log; checker KHÔNG tìm thứ tự mà kiểm đúng thứ
//! tự đó, nên không cần tìm chu trình phụ thuộc (O(n log n) thay vì tìm kiếm).
//!
//! # Bước 0: đối chiếu log với history
//! Mỗi `TxnSlice` mang đúng một marker `\xff/w/<client>` = id transaction (ghi cuối write set, và có trong history
//! như một `Op::Set`). Slice của barrier (`[Set(\xff/barrier, _)]`) là ngoại lệ duy nhất không có marker.
//! - slice không marker, marker hỏng, hai slice cùng marker, hoặc write set của history khác slice: vi phạm;
//! - marker không khớp transaction nào trong history: vi phạm. `kv-random` ghi `invoke` trước RPC đầu tiên và ghi
//!   marker `Op` trước `commit`, nên history không bao giờ mất dấu transaction (client chết giữa chừng thành `Unknown`);
//!   slice không chủ là ghi do hệ bịa ra;
//! - `Committed(cv, idx)` phải nằm đúng `(cv, idx)`; `Aborted` và `ReadOnly` không được có trong log; `Unknown` lấy
//!   `(cv, idx)` từ log nếu có, không có thì chưa commit.
//!
//! Mọi transaction có đọc phải có `rv` (không có thì history hỏng: vi phạm). Transaction đã vào log (ghi) phải có
//! `rv < cv` NGHIÊM NGẶT: ADR-0015 V3, GRV = `committed_version` và version mới cấp luôn lớn hơn mọi version đã cấp,
//! nên `rv == cv` cũng là bịa.
//!
//! Cũng với transaction đã vào log: `cv - rv <= WINDOW` (`resolver::WINDOW`); lâu hơn thì resolver phải trả `TooOld`
//! nên không bao giờ có slice của nó trong log.
//!
//! Log tự nhất quán: version tăng nghiêm ngặt (chuỗi `prev` của `Batch` chính là version đứng trước nên không còn gì
//! để kiểm thêm).
//!
//! # (a) Thời gian thực
//! Mỗi transaction có một điểm tuần tự: `(cv, idx)` nếu đã vào log; `(rv, MAX)` nếu chỉ đọc (sau mọi `idx` của batch
//! `rv`). `ack(T1) < invoke(T2)` với T1 đã `Committed`/`ReadOnly` thì điểm của T1 < điểm của T2 (hai chỉ đọc: <=,
//! cùng `rv` được phép) và `rv(T2) >= cv(T1)` nếu T1 ghi. Sắp T1 theo `response`, T2 theo `invoke`, quét một lượt
//! giữ max điểm của T1 đã ack: O(n log n).
//!
//! Chống đọc từ tương lai, cùng lượt quét: T bất kể outcome đã có `response` (nên `rv(T)` đã được cấp) và W vào log
//! có `invoke(W) > response(T)` thì `cv(W) > rv(T)`; version của W chỉ được cấp sau khi W invoke.
//!
//! # (b) Replay theo `(cv, idx)`
//! Áp từng slice lên `BTreeMap` theo thứ tự tuần tự. Transaction ĐÃ vào log (kể cả `Unknown`): mọi lần đọc khớp trạng
//! thái NGAY TRƯỚC `(cv, idx)` của nó cộng write set của chính nó trước lần đọc đó (serializable; kiểm tại `rv` chỉ
//! chứng minh snapshot isolation). Transaction chưa vào log (`Aborted`, `ReadOnly`, `Unknown` chưa commit): đọc khớp
//! snapshot tại `rv`. `get_range` được tái tính từ range + `limit` đã ghi, trộn write set cục bộ rồi mới cắt (như client).
//!
//! # (c) Abort oan
//! Resolver trả `Conflict` bừa (ví dụ cho mọi transaction có đọc) không làm history sai theo (a)/(b): transaction bị abort
//! không vào log, nên replay không có gì để so. Kiểm riêng: mỗi `Aborted("conflict")` phải có một transaction đã vào log
//! (kể cả `Unknown`) với `cv' > rv` ghi vào read range của nó (tính lại từ op như client: `get` không đọc từ write set
//! cục bộ là điểm, `get_range` là `[begin, key_cuối\0)` nếu chạm `limit`, không thì cả range) VÀ `invoke(T') <=
//! response(T)`: T' không thể là nguyên nhân nếu invoke sau khi T đã nhận trả lời. Đây là cận dưới: history không ghi
//! version `v` của batch chứa T (thêm vào sẽ đổi wire format), nên không chặn được nguyên nhân là một writer muộn hơn
//! batch của T nếu nó vẫn invoke trước `response(T)`.
//!
//! Cùng mục, `Aborted("too_old")`: resolver chỉ trả `TooOld` khi `rv < v - WINDOW`, mà version `v` của batch chứa T được
//! cấp bởi `max(prev + 1, now_µs)` của sequencer trước khi T nhận trả lời, nên `v <= response_µs` (version = µs của giờ
//! sim, ADR-0015 V1; `response` của history tính bằng ns, cắt xuống µs như sequencer). Vậy `rv + WINDOW < v <=
//! response_µs`: `response_µs - rv <= WINDOW` là abort oan. Cận dưới, cùng lý do như `conflict`: không ghi `v` nên không
//! chặn trên được. Giả định `prev + 1 <= now_µs` (sequencer không cấp nhanh hơn 1 version/µs; proxy gom batch 500 µs).
//!
//! Chi phí replay: `ClearRange` duyệt cả trạng thái (`retain`), O(|state|). Workload M1 chỉ có ~20 key nên rẻ; đổi
//! workload sang keyspace lớn thì xét lại (điều kiện xoá: dùng `BTreeMap::extract_if` hoặc range xoá có chỉ mục).
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::ops::Bound;

use vanta_kv::resolver::WINDOW;
use vanta_kv::types::{Batch, Key, KeyRange, Mutation, Value, Version, key_after};
use vanta_sim::Verdict;

use crate::history::{Op, Outcome, Txn};

/// Tiền tố marker: transaction `id` của client `c` ghi `\xff/w/<'0'+c>` = `id` (8 byte big-endian).
pub const MARKER: &[u8] = b"\xff/w/";
/// Key của transaction barrier (V6): slice duy nhất không cần marker.
pub const BARRIER_KEY: &[u8] = b"\xff/barrier";

type Pos = (Version, u32);
type State = BTreeMap<Key, Value>;
/// Điểm lớn nhất đã thấy và chỉ số transaction giữ điểm đó.
type Top = (Pos, usize);

/// `Ok` nếu history khớp log theo thứ tự tuần tự `(cv, idx)`; `SafetyViolation` mang thông điệp tất định.
pub fn check(txns: &[Txn], log: &[Batch]) -> Verdict {
    match verify(txns, log) {
        Ok(()) => Verdict::Pass,
        Err(m) => Verdict::SafetyViolation(m),
    }
}

fn verify(txns: &[Txn], log: &[Batch]) -> Result<(), String> {
    if let Some(w) = log.windows(2).find(|w| w[0].0 >= w[1].0) {
        return Err(format!(
            "log versions are not strictly increasing: {} then {}",
            w[0].0, w[1].0
        ));
    }
    if log.first().is_some_and(|b| b.0 == 0) {
        return Err("log has a batch at version 0".into());
    }
    if let Some(t) = txns
        .iter()
        .find(|t| t.rv.is_none() && t.ops.iter().any(is_read))
    {
        return Err(format!("{} reads but has no read version", label(t)));
    }
    let m = match_log(txns, log)?;
    real_time(txns, &m.at)?;
    replay(txns, log, &m)?;
    justified_aborts(txns, log, &m)
}

fn pos(v: Version, i: usize) -> Pos {
    (
        v,
        u32::try_from(i).expect("chỉ số slice trong batch vừa u32"),
    )
}

fn show(b: &[u8]) -> String {
    b.escape_ascii().to_string()
}

fn show_opt(v: Option<&[u8]>) -> String {
    v.map_or_else(|| "none".into(), show)
}

fn label(t: &Txn) -> String {
    format!("txn {} (client {})", t.id, t.client)
}

/// Marker của slice; `Ok(None)` nếu không có.
fn marker_of(s: &[Mutation]) -> Result<Option<(u8, u64)>, &'static str> {
    let mut found = None;
    for m in s {
        let Mutation::Set(k, v) = m else { continue };
        let Some(c) = k.strip_prefix(MARKER) else {
            continue;
        };
        let (&[c], Ok(id)) = (c, <[u8; 8]>::try_from(&v[..])) else {
            return Err("malformed marker");
        };
        if found
            .replace((c.wrapping_sub(b'0'), u64::from_be_bytes(id)))
            .is_some()
        {
            return Err("more than one marker");
        }
    }
    Ok(found)
}

fn is_barrier(s: &[Mutation]) -> bool {
    matches!(s, [Mutation::Set(k, _)] if k == BARRIER_KEY)
}

fn same(op: &Op, m: &Mutation) -> bool {
    match (op, m) {
        (Op::Set { key, value }, Mutation::Set(k, v)) => key == k && value == v,
        (Op::Clear(r), Mutation::ClearRange(c)) => r == c,
        _ => false,
    }
}

/// Write set của history (các `Set`/`Clear` theo thứ tự chương trình) bằng đúng slice trong log.
fn writes_match(t: &Txn, s: &[Mutation]) -> bool {
    let mut w = t
        .ops
        .iter()
        .filter(|o| matches!(o, Op::Set { .. } | Op::Clear(_)));
    s.iter().all(|m| w.next().is_some_and(|o| same(o, m))) && w.next().is_none()
}

struct Matched {
    /// Vị trí trong log của mỗi transaction của history (nếu có).
    at: Vec<Option<Pos>>,
    /// `(vị trí, chỉ số txn)` theo thứ tự log: replay đi cùng thứ tự nên chỉ cần một con trỏ.
    owners: Vec<(Pos, usize)>,
}

fn match_log(txns: &[Txn], log: &[Batch]) -> Result<Matched, String> {
    let by_marker: BTreeMap<(u8, u64), usize> = txns
        .iter()
        .enumerate()
        .map(|(i, t)| ((t.client, t.id), i))
        .collect();
    let mut at = vec![None; txns.len()];
    let mut owners = Vec::new();
    let mut seen = BTreeSet::new();
    for (v, slices) in log {
        for (i, s) in slices.iter().enumerate() {
            let p = pos(*v, i);
            let mk = marker_of(s).map_err(|e| format!("slice at {p:?}: {e}"))?;
            let Some(mk) = mk else {
                if is_barrier(s) {
                    continue;
                }
                return Err(format!("slice at {p:?} has no marker"));
            };
            if !seen.insert(mk) {
                return Err(format!(
                    "marker (client {}, txn {}) appears twice in the log (again at {p:?})",
                    mk.0, mk.1
                ));
            }
            let Some(&ti) = by_marker.get(&mk) else {
                return Err(format!(
                    "slice at {p:?} has marker (client {}, txn {}) that matches no transaction in the history",
                    mk.0, mk.1
                ));
            };
            if !writes_match(&txns[ti], s) {
                return Err(format!(
                    "{} write set differs from the log slice at {p:?}",
                    label(&txns[ti])
                ));
            }
            at[ti] = Some(p);
            owners.push((p, ti));
        }
    }
    for (t, at) in txns.iter().zip(&at) {
        match (&t.outcome, at) {
            (Outcome::Committed(cv, idx), Some(p)) if (*cv, *idx) == *p => {}
            (Outcome::Committed(cv, idx), at) => {
                return Err(format!(
                    "{} committed at ({cv}, {idx}) but the log has {at:?}",
                    label(t)
                ));
            }
            (Outcome::Aborted(why), Some(p)) => {
                return Err(format!(
                    "{} aborted ({why}) yet is in the log at {p:?}",
                    label(t)
                ));
            }
            (Outcome::ReadOnly, Some(p)) => {
                return Err(format!("read-only {} is in the log at {p:?}", label(t)));
            }
            _ => {}
        }
    }
    for (t, at) in txns.iter().zip(&at) {
        if let (Some(p), Some(rv)) = (at, t.rv) {
            if rv >= p.0 {
                return Err(format!(
                    "{} read version {rv} >= its commit version {}",
                    label(t),
                    p.0
                ));
            }
            // Resolver trả `TooOld` khi `rv < v - WINDOW`: transaction ngủ lâu hơn cửa sổ không được vào log.
            if p.0 - rv > WINDOW {
                return Err(format!(
                    "{} read version {rv} is more than WINDOW ({WINDOW}) behind its commit version {}: the resolver must answer too_old",
                    label(t),
                    p.0
                ));
            }
        }
    }
    Ok(Matched { at, owners })
}

/// Điểm tuần tự và cờ "chỉ đọc" của transaction; `None` nếu chưa có điểm.
fn point(t: &Txn, at: Option<Pos>) -> Option<(Pos, bool)> {
    match (at, &t.outcome, t.rv) {
        (Some(p), _, _) => Some((p, false)),
        (None, Outcome::ReadOnly, Some(rv)) => Some(((rv, u32::MAX), true)),
        _ => None,
    }
}

fn real_time(txns: &[Txn], at: &[Option<Pos>]) -> Result<(), String> {
    let acked = |t: &Txn| matches!(t.outcome, Outcome::Committed(..) | Outcome::ReadOnly);
    let mut firsts: Vec<usize> = (0..txns.len())
        .filter(|&i| {
            acked(&txns[i]) && txns[i].response.is_some() && point(&txns[i], at[i]).is_some()
        })
        .collect();
    firsts.sort_by_key(|&i| txns[i].response);
    let mut seconds: Vec<usize> = (0..txns.len()).collect();
    seconds.sort_by_key(|&i| txns[i].invoke);
    // Mọi transaction đã có `response` và `rv`, bất kể outcome: để chặn writer cấp version <= rv của chúng.
    let mut rvs = Vec::with_capacity(txns.len());
    rvs.extend((0..txns.len()).filter(|&i| txns[i].response.is_some() && txns[i].rv.is_some()));
    rvs.sort_by_key(|&i| txns[i].response);
    let (mut max_rv, mut next_rv): (Option<(Version, usize)>, usize) = (None, 0);

    // Max điểm của T1 đã ack trước `invoke` hiện tại: tách ghi / chỉ đọc vì hai chỉ đọc được phép bằng nhau.
    let (mut max_w, mut max_r): (Option<Top>, Option<Top>) = (None, None);
    let mut next = 0;
    for &j in &seconds {
        let t2 = &txns[j];
        while let Some(&i) = firsts.get(next)
            && txns[i].response.is_some_and(|r| r < t2.invoke)
        {
            let (p, ro) = point(&txns[i], at[i]).expect("đã lọc");
            let slot = if ro { &mut max_r } else { &mut max_w };
            if slot.is_none_or(|(q, _)| p > q) {
                *slot = Some((p, i));
            }
            next += 1;
        }
        while let Some(&i) = rvs.get(next_rv)
            && txns[i].response.is_some_and(|r| r < t2.invoke)
        {
            let rv = txns[i].rv.expect("đã lọc");
            if max_rv.is_none_or(|(q, _)| rv > q) {
                max_rv = Some((rv, i));
            }
            next_rv += 1;
        }
        let why = |a: usize, what: String| {
            format!(
                "real-time: {} acked at {} before {} invoked at {}, but {what}",
                label(&txns[a]),
                txns[a].response.unwrap_or(0),
                label(t2),
                t2.invoke
            )
        };
        if let (Some((rv1, a)), Some((cv2, _))) = (max_rv, at[j])
            && cv2 <= rv1
        {
            return Err(why(
                a,
                format!("it read at version {rv1} >= commit version {cv2} of the later one"),
            ));
        }
        if let (Some((p1, a)), Some(rv2)) = (max_w, t2.rv)
            && rv2 < p1.0
        {
            return Err(why(
                a,
                format!("read version {rv2} < commit version {}", p1.0),
            ));
        }
        if let Some((p2, _)) = point(t2, at[j]) {
            if let Some((p1, a)) = max_w
                && p1 >= p2
            {
                return Err(why(a, format!("its point {p1:?} is not before {p2:?}")));
            }
            if let Some((p1, a)) = max_r
                && p1 > p2
            {
                return Err(why(a, format!("its point {p1:?} is after {p2:?}")));
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Where {
    /// Trạng thái ngay trước `(cv, idx)` của chính transaction.
    Before(Pos),
    Snapshot(Version),
}

impl Display for Where {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Where::Before(p) => write!(f, "in the state just before {p:?}"),
            Where::Snapshot(rv) => write!(f, "in the snapshot at rv {rv}"),
        }
    }
}

fn is_read(o: &Op) -> bool {
    matches!(o, Op::Get { .. } | Op::Range { .. })
}

fn is_write(o: &Op) -> bool {
    matches!(o, Op::Set { .. } | Op::Clear(_))
}

fn apply(state: &mut State, s: &[Mutation]) {
    for m in s {
        match m {
            Mutation::Set(k, v) => {
                state.insert(k.clone(), v.clone());
            }
            Mutation::ClearRange(r) if !r.is_empty() => state.retain(|k, _| !r.contains(k)),
            Mutation::ClearRange(_) => {}
        }
    }
}

fn replay(txns: &[Txn], log: &[Batch], m: &Matched) -> Result<(), String> {
    // Transaction chưa vào log mà có đọc: kiểm tại snapshot `rv`, xử lý khi trạng thái vừa đủ batch `<= rv`.
    let mut snaps: Vec<(Version, usize)> = txns
        .iter()
        .enumerate()
        .filter_map(|(i, t)| (m.at[i].is_none() && t.ops.iter().any(is_read)).then_some((t.rv?, i)))
        .collect();
    snaps.sort_unstable();
    let (mut s, mut o) = (0, 0);
    let mut state = State::new();
    for (v, slices) in log {
        while let Some(&(rv, i)) = snaps.get(s)
            && rv < *v
        {
            check_reads(&txns[i], &state, Where::Snapshot(rv))?;
            s += 1;
        }
        for (i, slice) in slices.iter().enumerate() {
            let p = pos(*v, i);
            if let Some(&(q, ti)) = m.owners.get(o)
                && q == p
            {
                check_reads(&txns[ti], &state, Where::Before(p))?;
                o += 1;
            }
            apply(&mut state, slice);
        }
    }
    for &(rv, i) in &snaps[s..] {
        check_reads(&txns[i], &state, Where::Snapshot(rv))?;
    }
    Ok(())
}

/// Giá trị cục bộ của `key` theo write set đã ghi: `Some(Some(v))` đã `Set`, `Some(None)` đã xoá, `None` chưa đụng tới.
fn local_get<'a>(done: &'a [Op], key: &[u8]) -> Option<Option<&'a Value>> {
    done.iter().rev().find_map(|o| match o {
        Op::Set { key: k, value } if k == key => Some(Some(value)),
        Op::Clear(r) if r.contains(key) => Some(None),
        _ => None,
    })
}

/// Các hàng kỳ vọng của `get_range(r, limit)`: snapshot trộn write set cục bộ rồi cắt `limit`.
fn expected_range<'a>(
    done: &'a [Op],
    state: &'a State,
    r: &KeyRange,
    limit: usize,
) -> Vec<(&'a [u8], &'a [u8])> {
    if r.is_empty() {
        return Vec::new();
    }
    let base = state.range::<[u8], _>((
        Bound::Included(r.begin.as_slice()),
        Bound::Excluded(r.end.as_slice()),
    ));
    if !done.iter().any(is_write) {
        return base
            .take(limit)
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
    }
    let mut keys: BTreeSet<&[u8]> = base.map(|(k, _)| k.as_slice()).collect();
    keys.extend(done.iter().filter_map(|o| match o {
        Op::Set { key, .. } if r.contains(key) => Some(key.as_slice()),
        _ => None,
    }));
    keys.into_iter()
        .filter_map(|k| {
            let v = local_get(done, k).unwrap_or_else(|| state.get(k));
            v.map(|v| (k, v.as_slice()))
        })
        .take(limit)
        .collect()
}

fn show_rows<'a>(rows: impl Iterator<Item = (&'a [u8], &'a [u8])>) -> String {
    let rows: Vec<String> = rows
        .map(|(k, v)| format!("{}={}", show(k), show(v)))
        .collect();
    format!("[{}]", rows.join(", "))
}

fn check_reads(t: &Txn, state: &State, at: Where) -> Result<(), String> {
    for (n, op) in t.ops.iter().enumerate() {
        let done = &t.ops[..n];
        match op {
            Op::Get { key, value } => {
                let want = local_get(done, key).unwrap_or_else(|| state.get(key.as_slice()));
                if want != value.as_ref() {
                    return Err(format!(
                        "{} op {n}: get({}) returned {}, expected {} {at}",
                        label(t),
                        show(key),
                        show_opt(value.as_deref()),
                        show_opt(want.map(Vec::as_slice))
                    ));
                }
            }
            Op::Range { range, limit, rows } => {
                let want = expected_range(done, state, range, *limit);
                let got = rows.iter().map(|(k, v)| (k.as_slice(), v.as_slice()));
                if !got.clone().eq(want.iter().copied()) {
                    return Err(format!(
                        "{} op {n}: get_range({}..{}, limit {limit}) returned {}, expected {} {at}",
                        label(t),
                        show(&range.begin),
                        show(&range.end),
                        show_rows(got),
                        show_rows(want.iter().copied())
                    ));
                }
            }
            Op::Set { .. } | Op::Clear(_) => {}
        }
    }
    Ok(())
}

/// Read range mà client đã gửi cho resolver, tính lại từ op theo đúng quy tắc của `Transaction::get`/`get_range`.
fn read_ranges(t: &Txn) -> Vec<KeyRange> {
    let mut out = Vec::new();
    for (n, op) in t.ops.iter().enumerate() {
        match op {
            Op::Get { key, .. } if local_get(&t.ops[..n], key).is_none() => {
                out.push(KeyRange::point(key));
            }
            Op::Range { range, limit, rows } => out.push(if range.is_empty() {
                range.clone()
            } else if *limit == 0 {
                KeyRange::new(range.begin.clone(), range.begin.clone())
            } else if rows.len() == *limit {
                KeyRange::new(range.begin.clone(), key_after(&rows[rows.len() - 1].0))
            } else {
                range.clone()
            }),
            _ => {}
        }
    }
    out
}

/// Một mutation của slice có giao một trong các read range không.
fn writes_into(s: &[Mutation], reads: &[KeyRange]) -> bool {
    s.iter().any(|m| {
        reads.iter().any(|r| match m {
            Mutation::Set(k, _) => r.contains(k),
            Mutation::ClearRange(c) => {
                !c.is_empty() && !r.is_empty() && c.begin < r.end && r.begin < c.end
            }
        })
    })
}

/// Mục (c) đầu file: mỗi `Aborted("conflict")` phải có nguyên nhân khả dĩ trong log, mỗi `Aborted("too_old")` phải
/// đã đủ già.
fn justified_aborts(txns: &[Txn], log: &[Batch], m: &Matched) -> Result<(), String> {
    for t in txns {
        let why = match t.outcome {
            Outcome::Aborted(w @ ("conflict" | "too_old")) => w,
            _ => continue,
        };
        let (Some(rv), Some(resp)) = (t.rv, t.response) else {
            return Err(format!(
                "{} aborted ({why}) without a read version or response",
                label(t)
            ));
        };
        if why == "too_old" {
            // `response` ns -> µs (cắt như sequencer); bão hoà về 0 nếu `rv` lớn hơn (history hỏng, (a) đã bắt).
            let age = (resp / 1_000).saturating_sub(rv);
            if age <= WINDOW {
                return Err(format!(
                    "{} aborted (too_old) at read version {rv} but its response at {} µs is only {age} µs later, within WINDOW ({WINDOW})",
                    label(t),
                    resp / 1_000
                ));
            }
            continue;
        }
        let reads = read_ranges(t);
        let first = m.owners.partition_point(|((v, _), _)| *v <= rv);
        let cause = m.owners[first..].iter().any(|&((v, i), o)| {
            txns[o].invoke <= resp
                && log
                    .binary_search_by_key(&v, |b| b.0)
                    .is_ok_and(|b| writes_into(&log[b].1[i as usize], &reads))
        });
        if !cause {
            return Err(format!(
                "{} aborted (conflict) at read version {rv} but no transaction that committed after it, and invoked by its response, wrote into its read ranges [{}]",
                label(t),
                reads
                    .iter()
                    .map(|r| format!("{}..{}", show(&r.begin), show(&r.end)))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::linearizability::{self, Call};
    use vanta_kv::types::TxnSlice;

    fn k(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    fn set(key: &str, val: &str) -> Op {
        Op::Set {
            key: k(key),
            value: k(val),
        }
    }

    fn get(key: &str, val: Option<&str>) -> Op {
        Op::Get {
            key: k(key),
            value: val.map(k),
        }
    }

    fn range(begin: &str, end: &str, limit: usize, rows: &[(&str, &str)]) -> Op {
        Op::Range {
            range: KeyRange::new(begin, end),
            limit,
            rows: rows.iter().map(|(a, b)| (k(a), k(b))).collect(),
        }
    }

    fn clear(begin: &str, end: &str) -> Op {
        Op::Clear(KeyRange::new(begin, end))
    }

    fn marker_op(client: u8, id: u64) -> Op {
        Op::Set {
            key: [MARKER, &[b'0' + client]].concat(),
            value: id.to_be_bytes().to_vec(),
        }
    }

    /// Mặc định mọi transaction chồng thời gian nhau (không có cặp `ack < invoke`): điều kiện (a) rỗng.
    fn base(id: u64, rv: Option<Version>, ops: Vec<Op>, outcome: Outcome) -> Txn {
        Txn {
            id,
            client: 0,
            invoke: 0,
            response: Some(1000),
            rv,
            ops,
            outcome,
        }
    }

    /// Transaction ghi (đã thêm marker), `Committed(cv, idx)`.
    fn wr(id: u64, rv: Version, mut ops: Vec<Op>, cv: Version, idx: u32) -> Txn {
        ops.push(marker_op(0, id));
        base(id, Some(rv), ops, Outcome::Committed(cv, idx))
    }

    fn unknown(id: u64, rv: Version, mut ops: Vec<Op>) -> Txn {
        ops.push(marker_op(0, id));
        base(id, Some(rv), ops, Outcome::Unknown)
    }

    fn ro(id: u64, rv: Version, ops: Vec<Op>) -> Txn {
        base(id, Some(rv), ops, Outcome::ReadOnly)
    }

    fn when(mut t: Txn, invoke: u64, response: u64) -> Txn {
        t.invoke = invoke;
        t.response = Some(response);
        t
    }

    fn slice(t: &Txn) -> TxnSlice {
        t.ops
            .iter()
            .filter_map(|o| match o {
                Op::Set { key, value } => Some(Mutation::Set(key.clone(), value.clone())),
                Op::Clear(r) => Some(Mutation::ClearRange(r.clone())),
                _ => None,
            })
            .collect()
    }

    fn batch(v: Version, ts: &[&Txn]) -> Batch {
        (v, ts.iter().map(|t| slice(t)).collect())
    }

    fn pass(txns: &[Txn], log: &[Batch]) {
        assert_eq!(check(txns, log), Verdict::Pass);
    }

    /// Vi phạm và thông điệp chứa `needle`.
    fn fail(txns: &[Txn], log: &[Batch], needle: &str) {
        match check(txns, log) {
            Verdict::SafetyViolation(m) => assert!(m.contains(needle), "{m:?} thiếu {needle:?}"),
            v => panic!("mong SafetyViolation({needle}), được {v:?}"),
        }
    }

    #[test]
    fn real_time_violation_reader_with_stale_rv_after_ack() {
        let w = when(wr(1, 0, vec![set("a", "1")], 10, 0), 0, 100);
        let log = [batch(10, &[&w])];
        // T1 ack lúc 100, T2 invoke lúc 200 mà rv 5 < cv 10: đọc cũ dù đọc khớp snapshot 5.
        let stale = when(ro(2, 5, vec![get("a", None)]), 200, 300);
        fail(&[w.clone(), stale], &log, "real-time");
        // đối xứng: rv 10 thấy ghi thì đúng; rv 5 mà đồng thời (invoke 50 < ack 100) cũng đúng.
        let fresh = when(ro(2, 10, vec![get("a", Some("1"))]), 200, 300);
        pass(&[w.clone(), fresh], &log);
        let concurrent = when(ro(2, 5, vec![get("a", None)]), 50, 300);
        pass(&[w, concurrent], &log);
    }

    #[test]
    fn real_time_violation_writer_order_against_ack_order() {
        let w1 = when(wr(1, 0, vec![set("a", "1")], 10, 0), 0, 100);
        // T2 invoke sau ack của T1 nhưng đứng TRƯỚC T1 trong log.
        let w2 = when(wr(2, 5, vec![set("b", "2")], 7, 0), 200, 300);
        fail(
            &[w1.clone(), w2.clone()],
            &[batch(7, &[&w2]), batch(10, &[&w1])],
            "real-time",
        );
        let w2 = when(wr(2, 10, vec![set("b", "2")], 20, 0), 200, 300);
        pass(
            &[w1.clone(), w2.clone()],
            &[batch(10, &[&w1]), batch(20, &[&w2])],
        );
    }

    #[test]
    fn real_time_read_only_orders_against_writers_and_readers() {
        let r1 = when(ro(1, 10, vec![]), 0, 100);
        let w = when(wr(2, 9, vec![set("a", "1")], 10, 0), 0, 500); // cv 10 = rv của r1; chồng thời gian với mọi txn
        // chỉ đọc T1 (rv 10) ack trước khi T2 ghi invoke: cv(T2) phải > rv(T1) = 10.
        let w_late = when(wr(3, 9, vec![set("b", "2")], 10, 1), 200, 300);
        fail(
            &[r1.clone(), w.clone(), w_late.clone()],
            &[batch(10, &[&w, &w_late])],
            "real-time",
        );
        let w_ok = when(wr(3, 10, vec![set("b", "2")], 11, 0), 200, 300);
        pass(
            &[r1.clone(), w.clone(), w_ok.clone()],
            &[batch(10, &[&w]), batch(11, &[&w_ok])],
        );
        // hai chỉ đọc: rv(T2) >= rv(T1); bằng nhau được phép.
        let r2 = when(ro(4, 10, vec![]), 200, 300);
        let r2_back = when(ro(4, 9, vec![]), 200, 300);
        pass(&[r1.clone(), w.clone(), r2], &[batch(10, &[&w])]);
        fail(&[r1, w.clone(), r2_back], &[batch(10, &[&w])], "real-time");
    }

    #[test]
    fn lost_update_is_a_violation() {
        let t1 = wr(1, 0, vec![get("a", None), set("a", "1")], 10, 0);
        let t2 = wr(2, 0, vec![get("a", None), set("a", "2")], 20, 0);
        let log = [batch(10, &[&t1]), batch(20, &[&t2])];
        fail(&[t1.clone(), t2], &log, "get(a) returned none, expected 1");
        let t2 = wr(2, 10, vec![get("a", Some("1")), set("a", "2")], 20, 0);
        pass(&[t1, t2], &log);
    }

    #[test]
    fn write_skew_is_a_violation() {
        let t1 = wr(1, 0, vec![get("y", None), set("x", "1")], 10, 0);
        let t2 = wr(2, 0, vec![get("x", None), set("y", "1")], 20, 0);
        let log = [batch(10, &[&t1]), batch(20, &[&t2])];
        fail(&[t1.clone(), t2], &log, "get(x) returned none, expected 1");
        let t2 = wr(2, 10, vec![get("x", Some("1")), set("y", "1")], 20, 0);
        pass(&[t1, t2], &log);
    }

    #[test]
    fn read_inside_the_same_batch_must_see_the_earlier_writer() {
        // T2 đọc ở rv 0 (trước batch 10) giá trị a=none, nhưng đứng SAU T1 cùng batch đã ghi a.
        let t1 = wr(1, 0, vec![set("a", "1")], 10, 0);
        let t2 = wr(2, 0, vec![get("a", None), set("b", "1")], 10, 1);
        fail(
            &[t1.clone(), t2.clone()],
            &[batch(10, &[&t1, &t2])],
            "get(a) returned none, expected 1",
        );
        // đối xứng: T2 đứng trước T1 thì đọc none là đúng.
        let t2 = wr(2, 0, vec![get("a", None), set("b", "1")], 10, 0);
        let t1 = wr(1, 0, vec![set("a", "1")], 10, 1);
        pass(&[t1.clone(), t2.clone()], &[batch(10, &[&t2, &t1])]);
    }

    #[test]
    fn marker_missing_duplicated_or_not_matching_the_write_set() {
        let t = wr(1, 0, vec![set("a", "1")], 10, 0);
        pass(std::slice::from_ref(&t), &[batch(10, &[&t])]);
        // slice không marker
        let bare: Batch = (10, vec![vec![Mutation::Set(k("a"), k("1"))]]);
        fail(&[], &[bare], "no marker");
        // hai slice cùng marker
        let t2 = wr(2, 0, vec![set("b", "1")], 11, 0);
        let again: Batch = (11, vec![slice(&t)]);
        fail(&[t.clone(), t2], &[batch(10, &[&t]), again], "twice");
        // marker hỏng
        let bad: Batch = (
            10,
            vec![vec![Mutation::Set([MARKER, b"0"].concat(), vec![1, 2])]],
        );
        fail(&[], &[bad], "malformed marker");
        // slice khác write set của history
        let mut other = batch(10, &[&t]);
        other.1[0][0] = Mutation::Set(k("a"), k("999"));
        fail(&[t], &[other], "write set differs");
    }

    #[test]
    fn barrier_slice_needs_no_marker() {
        let barrier: Batch = (10, vec![vec![Mutation::Set(BARRIER_KEY.to_vec(), vec![1])]]);
        pass(&[], &[barrier]);
    }

    #[test]
    fn orphan_marker_is_a_violation() {
        // client 7 txn 99 không có trong history: history không bao giờ mất dấu transaction (client chết thành
        // `Unknown`), nên slice này là ghi do hệ bịa ra.
        let orphan: Batch = (
            10,
            vec![vec![
                Mutation::Set(k("a"), k("9")),
                Mutation::Set([MARKER, b"7"].concat(), 99u64.to_be_bytes().to_vec()),
            ]],
        );
        let sees = ro(1, 10, vec![get("a", Some("9"))]);
        fail(
            &[sees],
            std::slice::from_ref(&orphan),
            "matches no transaction",
        );
        // đối xứng: cùng slice, nhưng history có `Unknown` của client 7 thì hợp lệ và ghi của nó được áp.
        let mut dead = unknown(99, 0, vec![set("a", "9")]);
        dead.client = 7;
        dead.ops[1] = marker_op(7, 99);
        let sees = ro(1, 10, vec![get("a", Some("9"))]);
        pass(&[dead.clone(), sees], std::slice::from_ref(&orphan));
        let misses = ro(1, 10, vec![get("a", None)]);
        fail(
            &[dead, misses],
            &[orphan],
            "get(a) returned none, expected 9",
        );
    }

    #[test]
    fn future_read_by_any_outcome_is_a_violation() {
        let w = when(wr(1, 0, vec![set("a", "1")], 10, 0), 500, 600);
        let log = [batch(10, &[&w])];
        let aborted = |rv, v| {
            let t = base(
                2,
                Some(rv),
                vec![get("a", v)],
                Outcome::Aborted("future_version"),
            );
            when(t, 0, 100)
        };
        // T trả lời lúc 100, W invoke lúc 500 mà T đã đọc ghi của W (rv 10 >= cv 10): đọc từ tương lai.
        fail(&[w.clone(), aborted(10, Some("1"))], &log, "real-time");
        // Unknown đã trả lời cũng vậy.
        let mut u = when(unknown(3, 10, vec![get("a", Some("1"))]), 0, 100);
        u.client = 1;
        u.ops[1] = marker_op(1, 3);
        fail(&[w.clone(), u], &[batch(10, &[&w])], "real-time");
        // đối xứng: rv 9 đọc none (trước W) đúng; rv 10 mà đồng thời với W (trả lời 600, không < invoke 500) cũng đúng.
        pass(&[w.clone(), aborted(9, None)], &log);
        let overlap = when(aborted(10, Some("1")), 0, 600);
        pass(&[w, overlap], &log);
    }

    #[test]
    fn writer_read_version_must_precede_its_commit_version() {
        let log_of = |t: &Txn| [batch(10, &[t])];
        for rv in [10, 20] {
            let t = wr(1, rv, vec![set("a", "1")], 10, 0);
            fail(std::slice::from_ref(&t), &log_of(&t), "read version");
        }
        // Unknown đã vào log cũng vậy.
        let u = unknown(1, 10, vec![set("a", "1")]);
        fail(std::slice::from_ref(&u), &log_of(&u), "read version");
        // đối xứng: rv < cv thì đúng (GRV = committed_version, version mới luôn lớn hơn).
        let t = wr(1, 9, vec![set("a", "1")], 10, 0);
        pass(std::slice::from_ref(&t), &log_of(&t));
    }

    #[test]
    fn a_read_without_read_version_is_a_violation() {
        let w = wr(1, 0, vec![set("a", "1")], 10, 0);
        let log = [batch(10, &[&w])];
        let rd = || vec![get("a", Some("1"))];
        let no_rv = |t: Txn| Txn { rv: None, ..t };
        for t in [
            no_rv(ro(2, 10, rd())),
            no_rv(base(2, None, rd(), Outcome::Aborted("x"))),
            no_rv(unknown(2, 10, rd())),
        ] {
            fail(&[w.clone(), t], &log, "no read version");
        }
        // đối xứng: không có lần đọc nào thì không cần `rv`; có `rv` thì đúng.
        pass(&[w.clone(), no_rv(ro(2, 10, vec![]))], &log);
        pass(&[w, ro(2, 10, rd())], &log);
    }

    #[test]
    fn unknown_in_the_log_is_checked_at_its_sequential_point() {
        let w = wr(1, 0, vec![set("a", "1")], 10, 0);
        // u nằm ở (10, 1), sau w: đọc a phải thấy 1 dù rv của nó là 0.
        let u = unknown(2, 0, vec![get("a", Some("1"))]);
        let log = [batch(10, &[&w, &u])];
        pass(&[w.clone(), u], &log);
        let u = unknown(2, 0, vec![get("a", None)]);
        fail(&[w, u], &log, "just before (10, 1)");
    }

    #[test]
    fn unknown_not_in_the_log_is_checked_at_rv_and_its_writes_do_not_apply() {
        let w = wr(1, 0, vec![set("a", "1")], 10, 0);
        let log = [batch(10, &[&w])];
        // chưa commit: đọc khớp snapshot tại rv.
        let u = unknown(2, 10, vec![get("a", Some("1")), set("b", "5")]);
        pass(&[w.clone(), u], &log);
        let u = unknown(2, 0, vec![get("a", Some("1")), set("b", "5")]);
        fail(&[w.clone(), u], &log, "snapshot at rv 0");
        // write set của nó không vào log nên không ai được thấy b=5.
        let u = unknown(2, 10, vec![set("b", "5")]);
        let sees = ro(3, 10, vec![get("b", Some("5"))]);
        fail(
            &[w.clone(), u.clone(), sees],
            &log,
            "get(b) returned 5, expected none",
        );
        let sees = ro(3, 10, vec![get("b", None)]);
        pass(&[w, u, sees], &log);
    }

    #[test]
    fn read_your_writes() {
        let ok = wr(
            1,
            0,
            vec![
                set("a", "5"),
                get("a", Some("5")),
                clear("a", "b"),
                get("a", None),
            ],
            10,
            0,
        );
        pass(std::slice::from_ref(&ok), &[batch(10, &[&ok])]);
        let bad = wr(1, 0, vec![set("a", "5"), get("a", None)], 10, 0);
        fail(
            std::slice::from_ref(&bad),
            &[batch(10, &[&bad])],
            "get(a) returned none, expected 5",
        );
        let stale = wr(
            1,
            0,
            vec![set("a", "5"), clear("a", "b"), get("a", Some("5"))],
            10,
            0,
        );
        fail(
            std::slice::from_ref(&stale),
            &[batch(10, &[&stale])],
            "returned 5, expected none",
        );
        // Aborted có ghi cục bộ: vẫn thấy ghi của chính nó, kiểm tại snapshot.
        let ab = base(
            1,
            Some(0),
            vec![set("a", "5"), get("a", Some("5"))],
            Outcome::Aborted("reset"),
        );
        pass(&[ab], &[]);
        let ab = base(
            1,
            Some(0),
            vec![set("a", "5"), get("a", None)],
            Outcome::Aborted("x"),
        );
        fail(&[ab], &[], "snapshot at rv 0");
    }

    fn seeded() -> (Txn, Vec<Batch>) {
        let w = wr(
            1,
            0,
            vec![
                set("k1", "v1"),
                set("k2", "v2"),
                set("k3", "v3"),
                set("k4", "v4"),
            ],
            10,
            0,
        );
        let log = vec![batch(10, &[&w])];
        (w, log)
    }

    #[test]
    fn get_range_applies_limit_after_merging() {
        let (w, log) = seeded();
        let all = |rows: &[(&str, &str)], limit| {
            let r = ro(2, 10, vec![range("k0", "k9", limit, rows)]);
            check(&[w.clone(), r], &log)
        };
        assert_eq!(all(&[("k1", "v1"), ("k2", "v2")], 2), Verdict::Pass);
        assert_eq!(all(&[], 0), Verdict::Pass);
        for rows in [
            &[("k1", "v1"), ("k2", "v2"), ("k3", "v3")][..], // quá limit
            &[("k2", "v2"), ("k3", "v3")][..],               // bỏ sót hàng đầu
            &[("k1", "v1")][..],                             // thiếu hàng
        ] {
            assert!(
                matches!(all(rows, 2), Verdict::SafetyViolation(_)),
                "{rows:?}"
            );
        }
        // range rỗng không có hàng nào.
        let r = ro(2, 10, vec![range("k5", "k5", 3, &[])]);
        pass(&[w, r], &log);
    }

    #[test]
    fn get_range_merges_the_local_write_set_before_cutting() {
        let (w, _) = seeded();
        let run = |ops: Vec<Op>| {
            let t = wr(2, 10, ops, 20, 0);
            let log = [batch(10, &[&w]), batch(20, &[&t])];
            check(&[w.clone(), t], &log)
        };
        // set cục bộ k0 chen lên đầu rồi mới cắt limit 2.
        assert_eq!(
            run(vec![
                set("k0", "x"),
                range("k0", "k9", 2, &[("k0", "x"), ("k1", "v1")])
            ]),
            Verdict::Pass
        );
        assert!(matches!(
            run(vec![
                set("k0", "x"),
                range("k0", "k9", 2, &[("k1", "v1"), ("k2", "v2")])
            ]),
            Verdict::SafetyViolation(_)
        ));
        // clear cục bộ xoá k1,k2 rồi cắt: hai hàng đầu là k3,k4.
        assert_eq!(
            run(vec![
                clear("k1", "k3"),
                range("k0", "k9", 2, &[("k3", "v3"), ("k4", "v4")])
            ]),
            Verdict::Pass
        );
        assert!(matches!(
            run(vec![
                clear("k1", "k3"),
                range("k0", "k9", 2, &[("k1", "v1"), ("k3", "v3")])
            ]),
            Verdict::SafetyViolation(_)
        ));
        // ghi đè cục bộ giá trị của hàng có sẵn.
        assert_eq!(
            run(vec![
                set("k2", "new"),
                range("k0", "k9", 3, &[("k1", "v1"), ("k2", "new"), ("k3", "v3")])
            ]),
            Verdict::Pass
        );
    }

    #[test]
    fn aborted_read_only_and_missing_committed_against_the_log() {
        let t = wr(1, 0, vec![set("a", "1")], 10, 0);
        let log = [batch(10, &[&t])];
        // Aborted mà có trong log.
        let mut ab = t.clone();
        ab.outcome = Outcome::Aborted("reset");
        fail(
            std::slice::from_ref(&ab),
            &log,
            "aborted (reset) yet is in the log",
        );
        pass(&[ab], &[]);
        // ReadOnly mà có trong log.
        let mut r = t.clone();
        r.outcome = Outcome::ReadOnly;
        fail(&[r], &log, "read-only");
        // Committed mà log không có (ack trước khi bền: K5).
        fail(std::slice::from_ref(&t), &[(10, vec![])], "log has None");
        // Committed ở sai chỗ.
        let mut wrong = t.clone();
        wrong.outcome = Outcome::Committed(10, 1);
        fail(&[wrong], &log, "log has Some((10, 0))");
        pass(&[t], &log);
    }

    #[test]
    fn log_versions_must_increase() {
        let a = wr(1, 0, vec![set("a", "1")], 10, 0);
        let b = wr(2, 0, vec![set("b", "1")], 10, 0);
        fail(
            &[a.clone(), b],
            &[batch(10, &[&a]), (10, vec![])],
            "strictly increasing",
        );
        pass(std::slice::from_ref(&a), &[batch(10, &[&a]), (11, vec![])]);
        fail(
            std::slice::from_ref(&a),
            &[(0, vec![]), batch(10, &[&a])],
            "version 0",
        );
    }

    /// Một op của register `k` trong cả hai checker: `(ghi?, invoke, response, giá trị, version)`. Ghi: giá trị `v`
    /// commit ở `(version, 0)`; đọc: chỉ đọc với `rv = version`, thấy `v` (0 = chưa có gì).
    type Rop = (bool, u64, u64, u64, Version);

    fn cross(ops: &[Rop]) -> (bool, Verdict) {
        let wgl_ops: Vec<linearizability::Op> = ops
            .iter()
            .map(|&(w, invoke, response, v, _)| linearizability::Op {
                invoke,
                response: Some(response),
                call: if w { Call::Write(v) } else { Call::Read(v) },
            })
            .collect();
        let lin = linearizability::check_register(0, &wgl_ops, 100_000)
            == linearizability::Outcome::Linearizable;
        let val = |v: u64| (v != 0).then(|| v.to_string());
        let mut txns = Vec::new();
        let mut log: Vec<Batch> = Vec::new();
        for (i, &(w, invoke, response, v, ver)) in ops.iter().enumerate() {
            let id = i as u64 + 1;
            let t = if w {
                let t = wr(id, ver - 1, vec![set("r", &v.to_string())], ver, 0);
                log.push(batch(ver, &[&t]));
                t
            } else {
                ro(id, ver, vec![get("r", val(v).as_deref())])
            };
            txns.push(when(t, invoke, response));
        }
        log.sort_by_key(|b| b.0);
        (lin, check(&txns, &log))
    }

    #[test]
    fn agrees_with_the_wgl_checker_on_single_key_histories() {
        let cases: [(&str, &[Rop]); 8] = [
            (
                "write then read it",
                &[(true, 0, 10, 1, 10), (false, 20, 30, 1, 10)],
            ),
            (
                "stale read after ack, rv ok",
                &[(true, 0, 10, 1, 10), (false, 20, 30, 0, 10)],
            ),
            (
                "stale read after ack, rv old",
                &[(true, 0, 10, 1, 10), (false, 20, 30, 0, 5)],
            ),
            (
                "read old, concurrent with write",
                &[(true, 0, 50, 1, 10), (false, 10, 20, 0, 5)],
            ),
            (
                "read new, concurrent with write",
                &[(true, 0, 50, 1, 10), (false, 10, 20, 1, 10)],
            ),
            (
                "new then old, both reads after one write overlap",
                &[
                    (true, 0, 100, 1, 10),
                    (false, 10, 20, 1, 10),
                    (false, 30, 40, 0, 5),
                ],
            ),
            (
                "read stale after the second write",
                &[
                    (true, 0, 10, 1, 10),
                    (true, 20, 30, 2, 20),
                    (false, 40, 50, 1, 20),
                ],
            ),
            (
                "read the second write",
                &[
                    (true, 0, 10, 1, 10),
                    (true, 20, 30, 2, 20),
                    (false, 40, 50, 2, 20),
                ],
            ),
        ];
        let mut lins = 0;
        for (name, ops) in cases {
            let (lin, v) = cross(ops);
            assert_eq!(lin, v == Verdict::Pass, "{name}: wgl {lin}, witness {v:?}");
            lins += usize::from(lin);
        }
        assert_eq!(lins, 4, "phải có cả ca tuyến tính hoá được lẫn không được");
    }

    // ---- Kiểm chéo `vanta_kv::client::scan_merged` (client) với `expected_range` (checker): hai bản viết độc lập của
    // cùng ngữ nghĩa "trộn write set cục bộ vào snapshot rồi mới cắt limit".

    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }
        fn key(&mut self) -> Vec<u8> {
            vec![b'a' + u8::try_from(self.next(10)).expect("small")]
        }
        fn range(&mut self) -> KeyRange {
            KeyRange::new(self.key(), self.key())
        }
    }

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        let mut f = std::pin::pin!(f);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        loop {
            if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                return v;
            }
        }
    }

    #[test]
    fn client_scan_merged_agrees_with_the_checkers_expected_range() {
        let mut ranges_cut = 0;
        for seed in 0..20_000u64 {
            let mut g = Lcg(seed);
            let snap: State = (0..g.next(10))
                .map(|_| {
                    (
                        g.key(),
                        vec![b's', u8::try_from(g.next(200)).expect("small")],
                    )
                })
                .collect();
            let writes: Vec<Mutation> = (0..g.next(7))
                .map(|_| {
                    if g.next(3) == 0 {
                        Mutation::ClearRange(g.range())
                    } else {
                        Mutation::Set(
                            g.key(),
                            vec![b'w', u8::try_from(g.next(200)).expect("small")],
                        )
                    }
                })
                .collect();
            let done: Vec<Op> = writes
                .iter()
                .map(|m| match m {
                    Mutation::Set(key, value) => Op::Set {
                        key: key.clone(),
                        value: value.clone(),
                    },
                    Mutation::ClearRange(r) => Op::Clear(r.clone()),
                })
                .collect();
            let r = g.range();
            let limit = usize::try_from(g.next(6)).expect("small");

            let (rows, _) = block_on(vanta_kv::client::scan_merged(
                &writes,
                &r,
                limit,
                async |sub: &KeyRange, n: usize| {
                    Ok(snap
                        .iter()
                        .filter(|(k, _)| sub.contains(k))
                        .take(n)
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect())
                },
            ))
            .expect("fetch ok");
            let want = expected_range(&done, &snap, &r, limit);
            let got = rows.iter().map(|(k, v)| (k.as_slice(), v.as_slice()));
            assert!(
                got.clone().eq(want.iter().copied()),
                "seed {seed} r {r:?} limit {limit} writes {writes:?} snap {snap:?}: client {rows:?}, checker {want:?}"
            );
            ranges_cut += usize::from(limit > 0 && rows.len() == limit);
        }
        assert!(
            ranges_cut > 2_000,
            "phải có đủ ca limit cắt giữa: {ranges_cut}"
        );
    }

    fn conflict(mut t: Txn) -> Txn {
        t.outcome = Outcome::Aborted("conflict");
        t
    }

    /// T2 (rv 5) chạy `t2_ops` rồi bị abort `conflict`; T1 ghi `writer_key` ở cv 10 (invoke/response mặc định 0/1000).
    /// `init`: T0 ghi sẵn các key này ở cv 3, để `get_range` của T2 có hàng trả về.
    fn conflict_over(init: &[&str], writer_key: &str, t2_ops: Vec<Op>) -> (Vec<Txn>, Vec<Batch>) {
        let t0 = wr(9, 0, init.iter().map(|k| set(k, "0")).collect(), 3, 0);
        let w = wr(1, 3, vec![set(writer_key, "1")], 10, 0);
        let t2 = conflict(base(2, Some(5), t2_ops, Outcome::Unknown));
        let mut log = vec![batch(3, &[&t0]), batch(10, &[&w])];
        let mut txns = vec![t0, w, t2];
        if init.is_empty() {
            txns.remove(0);
            log.remove(0);
        }
        (txns, log)
    }

    fn conflict_case(writer_key: &str, t2_ops: Vec<Op>) -> (Vec<Txn>, Vec<Batch>) {
        conflict_over(&[], writer_key, t2_ops)
    }

    #[test]
    fn conflict_needs_a_committed_writer_into_its_read_set() {
        let (t, l) = conflict_case("a", vec![get("a", None), set("b", "9")]);
        pass(&t, &l);
        // writer ghi key khác: abort oan.
        let (t, l) = conflict_case("c", vec![get("a", None), set("b", "9")]);
        fail(&t, &l, "aborted (conflict)");
        // không đọc gì thì không thể xung đột.
        let (t, l) = conflict_case("a", vec![set("b", "9")]);
        fail(&t, &l, "aborted (conflict)");
        // không có writer nào sau rv: writer cv 10 <= rv 10.
        let w = wr(1, 0, vec![set("a", "1")], 10, 0);
        let t2 = conflict(base(
            2,
            Some(10),
            vec![get("a", Some("1"))],
            Outcome::Unknown,
        ));
        fail(&[w.clone(), t2], &[batch(10, &[&w])], "aborted (conflict)");
        // đối xứng: rv 9 < cv 10.
        let t2 = conflict(base(2, Some(9), vec![get("a", None)], Outcome::Unknown));
        pass(&[w.clone(), t2], &[batch(10, &[&w])]);
    }

    #[test]
    fn conflict_cause_must_have_been_invoked_before_the_abort_was_answered() {
        // T1 invoke 2000 > response 1000 của T2: không thể là nguyên nhân.
        let w = when(wr(1, 0, vec![set("a", "1")], 10, 0), 2000, 3000);
        let t2 = conflict(base(2, Some(5), vec![get("a", None)], Outcome::Unknown));
        fail(
            &[w.clone(), t2.clone()],
            &[batch(10, &[&w])],
            "aborted (conflict)",
        );
        let w = when(w, 500, 3000);
        pass(&[w.clone(), t2], &[batch(10, &[&w])]);
        // `Unknown` đã vào log vẫn là nguyên nhân hợp lệ.
        let mut u = unknown(1, 0, vec![set("a", "1")]);
        u.invoke = 0;
        let t2 = conflict(base(2, Some(5), vec![get("a", None)], Outcome::Unknown));
        pass(&[u.clone(), t2], &[batch(10, &[&u])]);
    }

    #[test]
    fn conflict_read_range_follows_the_client_rules() {
        // `get_range` chạm limit: read range là [a, b\0), nên ghi `c` ngoài nó không phải nguyên nhân...
        let hit = vec![range("a", "z", 2, &[("a", "0"), ("b", "0")])];
        let (t, l) = conflict_over(&["a", "b"], "c", hit.clone());
        fail(&t, &l, "aborted (conflict)");
        // ... còn ghi `b` (key cuối) thì có.
        let (t, l) = conflict_over(&["a", "b"], "b", hit);
        pass(&t, &l);
        // chưa chạm limit: cả range [a, z).
        let (t, l) = conflict_over(&["a"], "c", vec![range("a", "z", 5, &[("a", "0")])]);
        pass(&t, &l);
        // `get` đọc từ write set cục bộ không thêm read range.
        let (t, l) = conflict_case("a", vec![set("a", "7"), get("a", Some("7"))]);
        fail(&t, &l, "aborted (conflict)");
        // `ClearRange` của writer giao read range.
        let w = wr(1, 0, vec![clear("a", "m")], 10, 0);
        let t2 = conflict(base(2, Some(5), vec![get("f", None)], Outcome::Unknown));
        pass(&[w.clone(), t2], &[batch(10, &[&w])]);
    }

    #[test]
    fn commit_further_than_the_window_behind_its_read_version_is_a_violation() {
        // cv - rv = WINDOW + 1: resolver phải trả TooOld.
        let late = wr(1, 10, vec![set("a", "1")], 11 + WINDOW, 0);
        fail(
            std::slice::from_ref(&late),
            &[batch(11 + WINDOW, &[&late])],
            "more than WINDOW",
        );
        // đối xứng: cv - rv == WINDOW thì `rv >= v - WINDOW`, resolver còn nhận.
        let edge = wr(1, 10, vec![set("a", "1")], 10 + WINDOW, 0);
        pass(std::slice::from_ref(&edge), &[batch(10 + WINDOW, &[&edge])]);
    }

    #[test]
    fn too_old_abort_needs_a_response_more_than_the_window_after_its_read_version() {
        // response tính bằng ns, version bằng µs. rv 10, response = (10 + WINDOW) µs: age == WINDOW, abort oan.
        let old = |resp_us: u64| {
            let mut t = base(
                1,
                Some(10),
                vec![get("a", None)],
                Outcome::Aborted("too_old"),
            );
            t.response = Some(resp_us * 1_000 + 999);
            t
        };
        fail(&[old(10 + WINDOW)], &[], "aborted (too_old)");
        // đối xứng: thêm 1 µs thì resolver có thể đã trả TooOld.
        pass(&[old(11 + WINDOW)], &[]);
        // thiếu response hoặc rv: không chứng minh được gì, vi phạm.
        let mut t = old(11 + WINDOW);
        t.response = None;
        fail(&[t], &[], "without a read version or response");
    }
}
