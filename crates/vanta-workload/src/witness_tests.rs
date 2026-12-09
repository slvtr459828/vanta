//! Test đơn vị của `witness` (tách file để `witness.rs` giữ dưới 1500 dòng).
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
    assert_eq!(check(txns, &[], log), Verdict::Pass);
}

/// Vi phạm và thông điệp chứa `needle`.
fn fail(txns: &[Txn], log: &[Batch], needle: &str) {
    fail_gens(txns, &[], log, needle);
}

fn fail_gens(txns: &[Txn], gens: &[GenRecord], log: &[Batch], needle: &str) {
    match check(txns, gens, log) {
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

/// `Grv(0)` (reply bỏ đi của proxy khi hết `COMMIT_WAIT`) mà client nhận như read version: đọc snapshot 0 sau commit đã ack.
#[test]
fn real_time_violation_reader_at_rv_zero_after_ack() {
    let w = when(wr(1, 0, vec![set("a", "1")], 10, 0), 0, 100);
    let log = [batch(10, &[&w])];
    let zero = when(ro(2, 0, vec![get("a", None)]), 200, 300);
    fail(&[w, zero], &log, "real-time");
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
fn preload_slice_needs_no_marker_but_other_unmarked_slices_still_do() {
    let preload = |key: &[u8]| -> Batch { (10, vec![vec![Mutation::Set(key.to_vec(), vec![1])]]) };
    pass(&[], &[preload(&[PRELOAD_PREFIX, b"0"].concat())]);
    fail(&[], &[preload(b"a")], "has no marker");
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
        check(&[w.clone(), r], &[], &log)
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
        check(&[w.clone(), t], &[], &log)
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
    (lin, check(&txns, &[], &log))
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

fn gen_rec(generation: u64, rv: Version, at_ns: u64) -> GenRecord {
    GenRecord {
        generation,
        rv,
        at_ns,
    }
}

fn too_old(id: u64, rv: Version, response_ns: u64) -> Txn {
    let mut t = base(
        id,
        Some(rv),
        vec![get("a", None)],
        Outcome::Aborted("too_old"),
    );
    t.response = Some(response_ns);
    t
}

fn pass_gens(txns: &[Txn], gens: &[GenRecord], log: &[Batch]) {
    assert_eq!(check(txns, gens, log), Verdict::Pass);
}

#[test]
fn too_old_needs_the_window_or_a_chosen_generation_above_rv() {
    let t = too_old(1, 5, 1_000);
    // không đủ già, không có gen: abort oan.
    fail(std::slice::from_ref(&t), &[], "aborted (too_old)");
    // gen RV 10 > rv 5, chốt trước response (500 ns < 1000 ns): hợp lệ.
    pass_gens(std::slice::from_ref(&t), &[gen_rec(2, 10, 500)], &[]);
    // đối xứng: gen chốt SAU response (resolver gen đó chưa phục vụ), hoặc RV không vượt rv: vẫn oan.
    fail_gens(
        std::slice::from_ref(&t),
        &[gen_rec(2, 10, 2_000)],
        &[],
        "aborted (too_old)",
    );
    fail_gens(
        std::slice::from_ref(&t),
        &[gen_rec(2, 5, 500)],
        &[],
        "aborted (too_old)",
    );
    // đủ già: response_us - rv = WINDOW + 1.
    let old = too_old(1, 5, (5 + WINDOW + 1) * 1_000);
    pass(std::slice::from_ref(&old), &[]);
    let edge = too_old(1, 5, (5 + WINDOW) * 1_000);
    fail(std::slice::from_ref(&edge), &[], "aborted (too_old)");
}

#[test]
fn commit_below_the_rv_of_its_generation_is_a_violation() {
    // cv 20 thuộc gen 2 (RV 10 < 20 <= RV của gen 3 là 30); rv 3 < 10: resolver gen 2 bỏ sót TooOld.
    let w = wr(1, 3, vec![set("a", "1")], 20, 0);
    let gens = [gen_rec(1, 0, 0), gen_rec(2, 10, 1), gen_rec(3, 30, 2)];
    fail_gens(
        std::slice::from_ref(&w),
        &gens,
        &[batch(20, &[&w])],
        "below RV 10 of generation 2",
    );
    // đối xứng: rv 10 đúng bằng RV thì được; và cv 20 không thuộc gen 3 nên RV 30 không áp.
    let ok = wr(1, 10, vec![set("a", "1")], 20, 0);
    pass_gens(std::slice::from_ref(&ok), &gens, &[batch(20, &[&ok])]);
    // cv bằng đúng RV của gen sau thuộc gen trước: rv 5 < RV(gen 3) = 30 nhưng cv 30 thuộc gen 2.
    let at_rv = wr(1, 12, vec![set("a", "1")], 30, 0);
    pass_gens(std::slice::from_ref(&at_rv), &gens, &[batch(30, &[&at_rv])]);
}
