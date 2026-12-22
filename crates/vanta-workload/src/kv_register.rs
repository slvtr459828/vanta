//! `kv-register` (plan M1 phase 06): mỗi transaction đúng MỘT key, ghi một giá trị duy nhất hoặc chỉ đọc, trên đường commit M1
//! dưới cùng topology và fault với `kv-random` (xem `kv_harness`). Hai checker độc lập chạy trên cùng history:
//! witness (`witness::check`: thứ tự `(cv, idx)` do log khai báo) và WGL (`linearizability::check_register`) theo từng key.
//! Một transaction một key nên mỗi key là một register: serializable + real-time (V4, V3) = linearizable.
//!
//! # Keyspace và giới hạn 64 op
//! WGL nhận tối đa 64 op mỗi key. Giới hạn đó nằm ở thiết kế workload, không ở việc cắt history: `SLOTS` ô key, mỗi ô dùng
//! `OPS_PER_KEY` lượt rồi đổi sang một key MỚI (`reg/<ô>/<thế hệ>`, register mới bắt đầu rỗng), nên mọi key có không quá
//! `OPS_PER_KEY` transaction dù seed chạy bao lâu, mà vẫn chỉ ~`SLOTS` key sống cùng lúc (tranh chấp cao, 3 client).
//! Quá 64 op vẫn là `GaveUp` ở WGL và bị tính FAIL, không bao giờ im lặng pass.
//!
//! # Ánh xạ outcome sang WGL
//! - `Committed` ghi: `Write(v)` với `[invoke, response]`; `Unknown` ghi: `Write(v)` không `response` (có thể đã có hiệu lực
//!   ở bất kỳ lúc nào sau `invoke`, hoặc không bao giờ; như M0), kể cả khi `Unknown` đã có `response` ở phía client;
//! - `ReadOnly`: `Read(v)` (không có giá trị = 0 = register rỗng); đọc bị abort/`Unknown` không quan sát gì nên bỏ;
//! - `Aborted`: không có hiệu lực, bỏ (kể cả ghi: nếu một lần đọc thấy giá trị của nó thì WGL phải đỏ).
//!
//! # Hai checker bất đồng
//! Cùng kết luận trên mọi seed. Witness kiểm nhiều hơn WGL (log, marker, replay) nên nó đỏ một mình có thể là lỗi của hệ mà
//! WGL không với tới; vẫn báo là bất đồng kèm thông điệp của cả hai để người đọc quyết định lỗi nằm ở đâu.
use std::cell::RefCell;
use std::collections::BTreeMap;

use vanta_kv::client::Client;
use vanta_rt::Duration;
use vanta_sim::{Ctx, Verdict, Workload};

use crate::history::{Op, Outcome, Recorder, Txn};
use crate::kv_harness::{
    History, Scenario, abort, begin, below, check_kv, commit_marked, run_kv, stats,
};
use crate::linearizability::{self, Call, check_register};
use crate::witness;

const SLOTS: usize = 4;
const OPS_PER_KEY: u32 = 64;
/// Ngân sách trạng thái của WGL mỗi key (như M0).
const MAX_STATES: usize = 1 << 20;

pub struct KvRegister;

/// Thế hệ và số lượt đã dùng của từng ô key.
type Slots = RefCell<[(u32, u32); SLOTS]>;

/// Key cho transaction kế tiếp: chọn ô ngẫu nhiên, ô hết lượt thì sang thế hệ mới.
fn pick(slots: &Slots, s: usize) -> Vec<u8> {
    let mut st = slots.borrow_mut();
    if st[s].1 == OPS_PER_KEY {
        st[s] = (st[s].0 + 1, 0);
    }
    st[s].1 += 1;
    format!("reg/{s}/{}", st[s].0).into_bytes()
}

/// Giá trị ghi duy nhất của transaction `id` (`0` là register rỗng nên cộng 1).
fn value_of(id: u64) -> Vec<u8> {
    (id + 1).to_be_bytes().to_vec()
}

impl Scenario for KvRegister {
    type State = Slots;

    async fn txn(rec: &Recorder, slots: &Slots, cl: &Client, cid: u8) -> bool {
        let k = pick(slots, usize::try_from(below(SLOTS as u64)).expect("small"));
        let Some((id, idx, mut t)) = begin(rec, cl, cid).await else {
            return false;
        };
        if below(2) == 0 {
            let value = value_of(id);
            t.set(&k, &value);
            rec.op(idx, Op::Set { key: k, value });
            return commit_marked(rec, idx, id, cid, t).await;
        }
        match t.get(&k).await {
            Ok(value) => {
                rec.op(idx, Op::Get { key: k, value });
                rec.finish(idx, Outcome::ReadOnly);
                false
            }
            Err(e) => abort(rec, idx, e),
        }
    }
}

fn decode(v: Option<&[u8]>) -> Result<u64, String> {
    match v {
        None => Ok(0),
        Some(v) => <[u8; 8]>::try_from(v)
            .map(u64::from_be_bytes)
            .map_err(|_| format!("malformed register value {}", v.escape_ascii())),
    }
}

/// WGL trên từng key. `Err` = một key không linearizable, hoặc WGL bỏ cuộc (quá 64 op/ngân sách trạng thái): KHÔNG phải pass.
fn registers(txns: &[Txn]) -> Result<(), String> {
    let mut per_key: BTreeMap<&[u8], Vec<linearizability::Op>> = BTreeMap::new();
    for t in txns {
        let op = |call, response| linearizability::Op {
            invoke: t.invoke,
            response,
            call,
        };
        // Một transaction một key: op đầu tiên không phải marker (`Set` cuối cùng) là thao tác của register.
        let Some(first) = t.ops.first() else { continue };
        let (key, wgl) = match (first, &t.outcome) {
            (Op::Set { key, value }, Outcome::Committed(..)) => {
                (key, op(Call::Write(decode(Some(value))?), t.response))
            }
            (Op::Set { key, value }, Outcome::Unknown) => {
                (key, op(Call::Write(decode(Some(value))?), None))
            }
            (Op::Get { key, value }, Outcome::ReadOnly) => {
                (key, op(Call::Read(decode(value.as_deref())?), t.response))
            }
            _ => continue,
        };
        per_key.entry(key).or_default().push(wgl);
    }
    for (k, ops) in &per_key {
        match check_register(0, ops, MAX_STATES) {
            linearizability::Outcome::Linearizable => {}
            linearizability::Outcome::NotLinearizable { deepest } => {
                return Err(format!(
                    "key {} is not linearizable ({} ops, deepest prefix {deepest})",
                    k.escape_ascii(),
                    ops.len()
                ));
            }
            linearizability::Outcome::GaveUp => {
                return Err(format!(
                    "WGL gave up on key {} ({} ops, limit 64 ops and {MAX_STATES} states)",
                    k.escape_ascii(),
                    ops.len()
                ));
            }
        }
    }
    Ok(())
}

/// Gộp hai checker: chỉ `Pass` khi cả hai pass. Witness báo vi phạm thì in vi phạm của witness trước, kèm WGL nói gì
/// (WGL không với tới mọi vi phạm của witness, ví dụ marker trùng, nên "WGL linearizable" là bình thường). Chỉ khi WGL
/// đỏ còn witness xanh mới là bất đồng thật: dấu hiệu bug của một trong hai checker.
fn combine(witness: Verdict, wgl: Result<(), String>) -> Verdict {
    match (witness, wgl) {
        (Verdict::Pass, Ok(())) => Verdict::Pass,
        (Verdict::Pass, Err(e)) => Verdict::SafetyViolation(format!(
            "checkers disagree: witness says pass, WGL says: {e}"
        )),
        (Verdict::SafetyViolation(m), Ok(())) => {
            Verdict::SafetyViolation(format!("witness says: {m}; WGL says: linearizable"))
        }
        (Verdict::SafetyViolation(m), Err(e)) => {
            Verdict::SafetyViolation(format!("witness says: {m}; WGL says: {e}"))
        }
        (v @ Verdict::LivenessViolation(_), _) => v,
    }
}

impl Workload for KvRegister {
    type History = History;
    const NAME: &'static str = "kv-register";
    const FAULT_WINDOW: Duration = Duration::from_secs(10);
    // Storage chạy trên file `eng-storage` (engine, M3a phase 04a): fault đĩa của M3a áp lên nó.
    const DISK_FAULT_PREFIX: &'static str = "eng-";
    const DISK_FULL_DENSE: bool = true;
    const PAUSE: bool = true;
    // Hiệu chỉnh từ `vsim run --workload kv-register --faults off` (`heal_max` = 487 ms ở 10^3 seed, phase 03).
    const HEAL_BASE: Duration = Duration::from_millis(540 + vanta_kv::fd::DETECT_MS);

    async fn run(ctx: Ctx) -> History {
        run_kv::<Self>(ctx, vanta_kv::BugFlags::default()).await
    }

    fn check(h: &History) -> Verdict {
        check_kv(h, |txns, gens, log| {
            combine(witness::check(txns, gens, log), registers(txns))
        })
    }

    fn stats(h: &History) -> Vec<(&'static str, u64)> {
        stats(h)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const K: &[u8] = b"reg/0/0";

    fn txn(id: u64, ops: Vec<Op>, outcome: Outcome, invoke: u64, response: Option<u64>) -> Txn {
        Txn {
            id,
            client: 0,
            invoke,
            response,
            rv: Some(1),
            ops,
            outcome,
        }
    }

    fn write(id: u64, outcome: Outcome, invoke: u64, response: Option<u64>) -> Txn {
        let ops = vec![Op::Set {
            key: K.to_vec(),
            value: value_of(id),
        }];
        txn(id, ops, outcome, invoke, response)
    }

    fn read(id: u64, seen: Option<u64>, invoke: u64, response: u64) -> Txn {
        let ops = vec![Op::Get {
            key: K.to_vec(),
            value: seen.map(value_of),
        }];
        txn(id, ops, Outcome::ReadOnly, invoke, Some(response))
    }

    #[test]
    fn wgl_per_key_maps_outcomes() {
        let w = write(1, Outcome::Committed(10, 0), 0, Some(10));
        // ghi ack lúc 10 rồi đọc lúc 20: phải thấy nó; đọc rỗng là đọc cũ.
        assert_eq!(registers(&[w.clone(), read(2, Some(1), 20, 30)]), Ok(()));
        let e = registers(&[w.clone(), read(2, None, 20, 30)]).unwrap_err();
        assert!(e.contains("not linearizable"), "{e}");
        // đồng thời với ghi thì đọc rỗng vẫn được.
        assert_eq!(registers(&[w, read(2, None, 5, 30)]), Ok(()));
        // `Unknown` có thể đã có hiệu lực dù client không thấy ack: đọc thấy giá trị của nó là hợp lệ, không thấy cũng vậy.
        let u = write(1, Outcome::Unknown, 0, Some(10));
        assert_eq!(registers(&[u.clone(), read(2, Some(1), 20, 30)]), Ok(()));
        assert_eq!(registers(&[u, read(2, None, 20, 30)]), Ok(()));
        // `Aborted` không có hiệu lực: một lần đọc thấy giá trị của nó là sai.
        let a = write(1, Outcome::Aborted("conflict"), 0, Some(10));
        let e = registers(&[a.clone(), read(2, Some(1), 20, 30)]).unwrap_err();
        assert!(e.contains("not linearizable"), "{e}");
        assert_eq!(registers(&[a, read(2, None, 20, 30)]), Ok(()));
    }

    #[test]
    fn more_than_64_ops_on_one_key_is_a_failure_not_a_pass() {
        let reads: Vec<Txn> = (0..65).map(|i| read(i, None, 0, 1)).collect();
        let e = registers(&reads).unwrap_err();
        assert!(e.contains("WGL gave up"), "{e}");
        assert_eq!(registers(&reads[..64]), Ok(()));
    }

    #[test]
    fn pick_rotates_a_slot_to_a_fresh_key_after_its_last_op() {
        let slots = Slots::default();
        let mut per_key: BTreeMap<Vec<u8>, u32> = BTreeMap::new();
        for _ in 0..OPS_PER_KEY * 3 {
            for s in 0..SLOTS {
                *per_key.entry(pick(&slots, s)).or_default() += 1;
            }
        }
        assert!(per_key.values().all(|n| *n <= OPS_PER_KEY), "{per_key:?}");
        assert!(per_key.len() > SLOTS, "không đổi sang key mới: {per_key:?}");
    }

    #[test]
    fn disagreement_between_checkers_names_who_said_what() {
        assert_eq!(combine(Verdict::Pass, Ok(())), Verdict::Pass);
        let v = combine(Verdict::Pass, Err("key k is not linearizable".into()));
        assert!(
            v.message()
                .starts_with("checkers disagree: witness says pass, WGL says: key k"),
            "{v:?}"
        );
        let v = combine(Verdict::SafetyViolation("replay".into()), Ok(()));
        assert!(
            v.message()
                .starts_with("witness says: replay; WGL says: linearizable"),
            "{v:?}"
        );
        let v = combine(
            Verdict::SafetyViolation("replay".into()),
            Err("gave up".into()),
        );
        assert_eq!(v.message(), "witness says: replay; WGL says: gave up");
        // vi phạm của witness không bao giờ mang nhãn "disagree": nhãn đó dành cho dấu hiệu bug checker.
        assert!(!v.message().contains("disagree"));
        assert_eq!(v.kind(), "safety");
        let live = Verdict::LivenessViolation("heal".into());
        assert_eq!(combine(live.clone(), Ok(())), live);
    }
}
