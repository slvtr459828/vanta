//! `kv-write-skew` (plan M1 phase 06): `PAIRS` cặp key `(x, y)` với ràng buộc `x + y >= 1`, trên đường commit M1 dưới cùng
//! topology và fault với `kv-random` (xem `kv_harness`). Mỗi transaction đọc CẢ HAI key của một cặp rồi ghi một key khác nhau
//! tuỳ điều kiện đọc được: dưới snapshot isolation (thiếu kiểm read range ở resolver) hai transaction cùng thấy `(1, 1)`, mỗi
//! cái giảm một bên và cho `(0, 0)`; serializable (V4) thì cái sau phải `Conflict`.
//!
//! Giá trị mỗi key nằm trong `0..=START` (chữ số ASCII). Transaction (`setup` ghi mọi cặp = `(START, START)`):
//! - **giảm** (65%): nếu `x + y >= 2` và key chọn ngẫu nhiên còn `>= 1` thì giảm nó 1 (luôn giữ `x + y >= 1` nếu chạy tuần tự);
//! - **khôi phục** (25%): nếu `x + y <= 2` thì ghi cả hai về `START` (để cặp không kẹt ở `(1, 0)`);
//! - còn lại: chỉ đọc. Transaction không có gì để ghi cũng là chỉ đọc (không gửi commit).
//!
//! Bất biến, trên cùng history mà witness kiểm trước: không transaction nào (kể cả bị abort sau đó) thấy `x + y < 1` trong hai
//! lần đọc của một cặp, và replay log theo `(cv, idx)` không bao giờ qua một slice mà `x + y < 1`.
use std::collections::BTreeMap;

use vanta_kv::client::Client;
use vanta_kv::types::Batch;
use vanta_rt::{Duration, sleep};
use vanta_sim::{Ctx, Verdict, Workload};

use crate::history::{Op, Outcome, Recorder, Txn};
use crate::kv_harness::{
    History, Scenario, abort, begin, below, check_kv, commit_marked, run_kv, stats,
};
use crate::witness;

const PAIRS: u64 = 2;
const START: u8 = 2;

pub struct KvWriteSkew;

fn key(pair: u64, side: u64) -> Vec<u8> {
    format!("ws/{pair}/{}", ["x", "y"][side as usize]).into_bytes()
}

/// `(cặp, bên)` của một key `ws/<p>/<x|y>`; `None` nếu không phải key của workload.
fn parse_key(k: &[u8]) -> Option<(u64, u64)> {
    let rest = std::str::from_utf8(k).ok()?.strip_prefix("ws/")?;
    let (p, s) = rest.split_once('/')?;
    Some((p.parse().ok()?, u64::from(s == "y")))
}

fn num(v: Option<&[u8]>) -> Option<u8> {
    std::str::from_utf8(v?).ok()?.parse().ok()
}

impl Scenario for KvWriteSkew {
    type State = ();

    async fn setup(rec: &Recorder, cl: &Client) {
        loop {
            if let Some((id, idx, mut t)) = begin(rec, cl, 0).await {
                for (p, s) in (0..PAIRS).flat_map(|p| [(p, 0), (p, 1)]) {
                    let (key, value) = (key(p, s), vec![b'0' + START]);
                    t.set(&key, &value);
                    rec.op(idx, Op::Set { key, value });
                }
                if commit_marked(rec, idx, id, 0, t).await {
                    return;
                }
            }
            sleep(Duration::from_millis(1)).await;
        }
    }

    async fn txn(rec: &Recorder, _: &(), cl: &Client, cid: u8) -> bool {
        let Some((id, idx, mut t)) = begin(rec, cl, cid).await else {
            return false;
        };
        let (kind, p, side) = (below(100), below(PAIRS), below(2));
        let mut v = [0u8; 2];
        for s in 0..2 {
            let k = key(p, s);
            match t.get(&k).await {
                Ok(value) => {
                    v[s as usize] = num(value.as_deref()).unwrap_or(0);
                    rec.op(idx, Op::Get { key: k, value });
                }
                Err(e) => return abort(rec, idx, e),
            }
        }
        let sum = v[0] + v[1];
        let writes: Vec<(Vec<u8>, u8)> = match kind {
            0..=64 if sum >= 2 && v[side as usize] >= 1 => {
                vec![(key(p, side), v[side as usize] - 1)]
            }
            65..=89 if sum <= 2 => vec![(key(p, 0), START), (key(p, 1), START)],
            _ => Vec::new(),
        };
        if writes.is_empty() {
            rec.finish(idx, Outcome::ReadOnly);
            return false;
        }
        for (k, n) in writes {
            let value = vec![b'0' + n];
            t.set(&k, &value);
            rec.op(idx, Op::Set { key: k, value });
        }
        commit_marked(rec, idx, id, cid, t).await
    }
}

/// Bất biến `x + y >= 1` trên history và log chốt (hàm thuần; witness chạy riêng).
fn skew(txns: &[Txn], log: &[Batch]) -> Result<(), String> {
    for t in txns {
        let mut seen: BTreeMap<(u64, u64), Option<u8>> = BTreeMap::new();
        for op in &t.ops {
            if let Op::Get { key, value } = op
                && let Some(ps) = parse_key(key)
            {
                seen.entry(ps).or_insert_with(|| num(value.as_deref()));
            }
        }
        for p in 0..PAIRS {
            if let (Some(x), Some(y)) = (seen.get(&(p, 0)), seen.get(&(p, 1))) {
                match (x, y) {
                    (Some(x), Some(y)) if x + y >= 1 => {}
                    _ => {
                        return Err(format!(
                            "txn {} (client {}) read pair {p} as x={x:?}, y={y:?}: x + y < 1",
                            t.id, t.client
                        ));
                    }
                }
            }
        }
    }
    let mut state: BTreeMap<(u64, u64), u8> = BTreeMap::new();
    for (v, slices) in log {
        for (i, s) in slices.iter().enumerate() {
            for m in s {
                if let vanta_kv::types::Mutation::Set(k, val) = m
                    && let Some(ps) = parse_key(k)
                {
                    state.insert(ps, num(Some(val)).unwrap_or(0));
                }
            }
            for p in 0..PAIRS {
                if let (Some(x), Some(y)) = (state.get(&(p, 0)), state.get(&(p, 1)))
                    && x + y < 1
                {
                    return Err(format!(
                        "log replay: after the slice at ({v}, {i}) pair {p} is x={x}, y={y}: x + y < 1"
                    ));
                }
            }
        }
    }
    if state.len() as u64 != 2 * PAIRS {
        return Err(format!(
            "log replay ends with {} keys, expected {}",
            state.len(),
            2 * PAIRS
        ));
    }
    Ok(())
}

impl Workload for KvWriteSkew {
    type History = History;
    const NAME: &'static str = "kv-write-skew";
    const FAULT_WINDOW: Duration = Duration::from_secs(10);
    // Storage chạy trên file `eng-storage` (engine, M3a phase 04a): fault đĩa của M3a áp lên nó.
    const DISK_FAULT_PREFIX: &'static str = "eng-";
    const DISK_FULL_DENSE: bool = true;
    const PAUSE: bool = true;
    // Hiệu chỉnh từ `vsim run --workload kv-write-skew --faults off` (`heal_max` = 605 ms ở 10^3 seed, phase 03: chỉ ~45% transaction
    // commit nên mỗi slot cần nhiều lượt hơn `kv-bank` để có một commit mới; 300 seed chỉ cho 390 ms, đuôi dài hơn nhiều).
    const HEAL_BASE: Duration = Duration::from_millis(660 + vanta_kv::fd::DETECT_MS);

    async fn run(ctx: Ctx) -> History {
        run_kv::<Self>(ctx, vanta_kv::BugFlags::default()).await
    }

    fn check(h: &History) -> Verdict {
        check_kv(h, |txns, gens, log| match witness::check(txns, gens, log) {
            Verdict::Pass => {
                skew(txns, log).map_or_else(Verdict::SafetyViolation, |()| Verdict::Pass)
            }
            v => v,
        })
    }

    fn stats(h: &History) -> Vec<(&'static str, u64)> {
        stats(h)
    }
}

#[cfg(test)]
mod tests {
    use vanta_kv::types::{Mutation, TxnSlice};

    use super::*;

    fn set(p: u64, s: u64, n: u8) -> Mutation {
        Mutation::Set(key(p, s), vec![b'0' + n])
    }

    fn setup() -> TxnSlice {
        (0..PAIRS)
            .flat_map(|p| [set(p, 0, START), set(p, 1, START)])
            .collect()
    }

    fn reader(id: u64, x: u8, y: u8) -> Txn {
        let get = |s, n: u8| Op::Get {
            key: key(0, s),
            value: Some(vec![b'0' + n]),
        };
        Txn {
            id,
            client: 0,
            invoke: 0,
            response: Some(1),
            rv: Some(1),
            ops: vec![get(0, x), get(1, y)],
            outcome: Outcome::Aborted("conflict"),
        }
    }

    #[test]
    fn a_read_that_sees_x_plus_y_below_one_is_a_violation() {
        let log = [(1, vec![setup()])];
        assert_eq!(skew(&[reader(1, 1, 0)], &log), Ok(()));
        assert_eq!(skew(&[reader(1, 0, 2)], &log), Ok(()));
        let e = skew(&[reader(1, 0, 0)], &log).unwrap_err();
        assert!(e.contains("pair 0 as x=Some(0), y=Some(0)"), "{e}");
        // đọc chỉ một nửa cặp thì không có gì để so.
        let mut half = reader(1, 0, 0);
        half.ops.truncate(1);
        assert_eq!(skew(&[half], &log), Ok(()));
    }

    #[test]
    fn log_replay_never_passes_a_slice_with_x_plus_y_below_one() {
        // write skew: hai transaction cùng thấy (1, 1) rồi mỗi cái giảm một bên.
        let (a, b) = (vec![set(0, 0, 1), set(0, 1, 1)], vec![set(0, 0, 0)]);
        let skewed = [(1, vec![setup(), a.clone(), b.clone(), vec![set(0, 1, 0)]])];
        let e = skew(&[], &skewed).unwrap_err();
        assert!(
            e.contains("after the slice at (1, 3) pair 0 is x=0, y=0"),
            "{e}"
        );
        // đối xứng: cái thứ hai bị chặn (không có slice thứ ba), cặp còn (0, 1).
        assert_eq!(skew(&[], &[(1, vec![setup(), a, b])]), Ok(()));
        // log không có setup: cuối run thiếu key.
        let e = skew(&[], &[]).unwrap_err();
        assert!(e.contains("ends with 0 keys"), "{e}");
    }
}
