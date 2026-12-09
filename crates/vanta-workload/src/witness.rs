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
//! # (d) Thế hệ (R6)
//! History mang `GenRecord { gen, RV, at }` của mọi gen đã chốt (`at` = lúc master nhận `Ok` của `write(g)`: sự kiện của
//! master, không phải harness đọc register). `Aborted("too_old")` hợp lệ khi vượt `WINDOW` (mục (c)) HOẶC khi `rv < RV(g)` của
//! một gen đã chốt trước `response`: resolver gen mới chỉ phục vụ sau `write(g)`. Đối xứng, transaction đã vào log tại `cv`
//! thuộc gen chốt lớn nhất có `RV < cv` (RV không giảm theo gen, ADR-0017 R3 bước 3) và phải có `rv >= RV(g)`: không thì
//! resolver mới đã bỏ sót `TooOld` (D11 bắt từ phía commit).
//!
//! Chi phí replay: `ClearRange` duyệt cả trạng thái (`retain`), O(|state|). Workload M1 chỉ có ~20 key nên rẻ; đổi
//! workload sang keyspace lớn thì xét lại (điều kiện xoá: dùng `BTreeMap::extract_if` hoặc range xoá có chỉ mục).
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::ops::Bound;

use vanta_kv::master::GenRecord;
use vanta_kv::resolver::WINDOW;
use vanta_kv::types::{Batch, Key, KeyRange, Mutation, Value, Version, key_after};
use vanta_sim::Verdict;

use crate::history::{Op, Outcome, Txn};

/// Tiền tố marker: transaction `id` của client `c` ghi `\xff/w/<'0'+c>` = `id` (8 byte big-endian).
pub const MARKER: &[u8] = b"\xff/w/";
/// Key của transaction barrier (V6): slice duy nhất không cần marker.
pub const BARRIER_KEY: &[u8] = b"\xff/barrier";
/// Tiền tố key của preload (`--preload-bytes`): commit thô ngoài client, không marker, chỉ để nạp dung lượng.
pub const PRELOAD_PREFIX: &[u8] = b"\xff/preload/";

type Pos = (Version, u32);
type State = BTreeMap<Key, Value>;
/// Điểm lớn nhất đã thấy và chỉ số transaction giữ điểm đó.
type Top = (Pos, usize);

/// `Ok` nếu history khớp log theo thứ tự tuần tự `(cv, idx)`; `SafetyViolation` mang thông điệp tất định. `gens`: các gen
/// đã chốt (mục (d)); rỗng nếu chưa có recovery nào.
pub fn check(txns: &[Txn], gens: &[GenRecord], log: &[Batch]) -> Verdict {
    match verify(txns, gens, log) {
        Ok(()) => Verdict::Pass,
        Err(m) => Verdict::SafetyViolation(m),
    }
}

fn verify(txns: &[Txn], gens: &[GenRecord], log: &[Batch]) -> Result<(), String> {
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
    committed_after_recovery(txns, gens, &m)?;
    real_time(txns, &m.at)?;
    replay(txns, log, &m)?;
    justified_aborts(txns, gens, log, &m)
}

/// Mục (d), phía commit: transaction vào log tại `cv` thuộc gen chốt lớn nhất có `RV < cv`; `rv < RV(g)` là resolver gen đó
/// bỏ sót `TooOld`.
fn committed_after_recovery(txns: &[Txn], gens: &[GenRecord], m: &Matched) -> Result<(), String> {
    for (t, at) in txns.iter().zip(&m.at) {
        let (Some(p), Some(rv)) = (at, t.rv) else {
            continue;
        };
        let Some(g) = gens
            .iter()
            .filter(|g| g.rv < p.0)
            .max_by_key(|g| g.generation)
        else {
            continue;
        };
        if rv < g.rv {
            return Err(format!(
                "{} read version {rv} is below RV {} of generation {} that committed it at version {}: the resolver must answer too_old",
                label(t),
                g.rv,
                g.generation,
                p.0
            ));
        }
    }
    Ok(())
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

fn is_preload(s: &[Mutation]) -> bool {
    !s.is_empty()
        && s.iter()
            .all(|m| matches!(m, Mutation::Set(k, _) if k.starts_with(PRELOAD_PREFIX)))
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
                if is_barrier(s) || is_preload(s) {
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

/// Mục (c) và (d) đầu file: mỗi `Aborted("conflict")` phải có nguyên nhân khả dĩ trong log, mỗi `Aborted("too_old")` phải
/// đã đủ già hoặc nằm dưới RV của một gen đã chốt trước `response`.
fn justified_aborts(
    txns: &[Txn],
    gens: &[GenRecord],
    log: &[Batch],
    m: &Matched,
) -> Result<(), String> {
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
            // `v <= response_µs` (mục (c)) nên `response_µs - rv <= WINDOW` không đủ già; còn lại chỉ hợp lệ nếu một gen đã chốt
            // trước `response` có `RV > rv`.
            let by_age = resp / 1_000 - rv.min(resp / 1_000) > WINDOW;
            let by_gen = gens.iter().any(|g| g.at_ns <= resp && rv < g.rv);
            if !by_age && !by_gen {
                return Err(format!(
                    "{} aborted (too_old) at read version {rv}, response at {resp} ns: within WINDOW ({WINDOW}) of its response and below the RV of no generation chosen by then",
                    label(t)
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
#[path = "witness_tests.rs"]
mod tests;
