//! `kv-bank` (plan M1 phase 06): chuyển tiền giữa `ACCOUNTS` tài khoản trên đường commit M1, dưới cùng topology và fault
//! với `kv-random` (xem `kv_harness`). Bất biến của ngân hàng (ADR-0015 V4: serializable) cộng với witness trên cùng history:
//! - mọi lần kiểm toán (`get_range` toàn bộ tài khoản) mà client nhận được kết quả thấy đúng `ACCOUNTS` tài khoản và tổng
//!   bằng tổng ban đầu `TOTAL`, kể cả transaction sau đó bị abort (đọc tại snapshot `rv` luôn nhất quán);
//! - replay log theo `(cv, idx)`: sau mỗi slice (transaction nguyên tử) tổng vẫn là `TOTAL`, và cuối run cũng vậy.
//!
//! # Transaction
//! `setup` ghi `ACCOUNTS` tài khoản số dư `INITIAL` bằng một transaction thường (vào history, có marker). Sau đó mỗi client:
//! - **chuyển tiền** (55%): đọc 2 tài khoản, ghi lại `cũ - d` và `cũ + d` TÍNH TỪ giá trị đã đọc, kèm marker.
//!   Đây là ghi tuyệt đối (`Set`), không phải delta-write: delta thật (áp hai lần làm lệch tổng) cần mutation atomic add
//!   mà `Mutation` không có (`Set | ClearRange`). Vì giá trị tính từ lần đọc nên một resolver bỏ sót xung đột (lost
//!   update) vẫn làm lệch tổng. Retry commit sau `Unknown` (K10) không lộ qua tổng mà qua marker trùng ở witness Bước 0;
//! - **kiểm toán** (25%): chỉ đọc, `get_range` toàn bộ tài khoản;
//! - **churn** (19%): ghi mù `BULK_KEYS` key ngẫu nhiên trong một keyspace lớn (`bulk/...`) để step map của resolver vượt
//!   `EXPIRE_MIN` và `expire` chạy trong sim (review phase 04); không đọc nên không xung đột với ai;
//! - **ngủ** (1% trong `SLEEPY_UNTIL` giây đầu): như chuyển tiền nhưng ngủ lâu hơn `WINDOW` giữa đọc và commit, nên resolver
//!   phải trả `TooOld`. Ngủ ngay trong vòng lặp của client (không spawn task phụ) và chỉ ở đầu giai đoạn lỗi để transaction
//!   ngủ kết thúc trước heal: client đang ngủ khi heal bắt đầu thì không commit nổi transaction mới trong ngân sách `T`.
use std::collections::BTreeMap;

use vanta_kv::client::{Client, Error, Transaction};
use vanta_kv::resolver::WINDOW;
use vanta_kv::types::{Batch, KeyRange, Mutation};
use vanta_rt::{Duration, now, sleep};
use vanta_sim::{Ctx, Verdict, Workload};

use crate::history::{Op, Outcome, Recorder, Txn};
use crate::kv_harness::{
    History, Scenario, abort, begin, below, check_kv, commit_marked, run_kv, stats,
};
use crate::witness;

const ACCOUNTS: u64 = 8;
const INITIAL: i64 = 100;
const TOTAL: i64 = ACCOUNTS as i64 * INITIAL;
const BULK_KEYS: u64 = 48;
/// Giai đoạn đầu (ns thời gian sim) mới được ngủ: `SLEEPY_UNTIL + WINDOW + 0,1 s` còn nằm trong `FAULT_WINDOW` (10 s).
const SLEEPY_UNTIL: u64 = 3_500_000_000;

pub const OK: u8 = 0;
pub const K7: u8 = 1;
pub const K10: u8 = 2;
/// Bug giữ kín (phase 06c), xem `docs/bug-catalog.md` mục "Bug giữ kín".
pub const H3: u8 = 3;

/// `BUG` chọn bản đúng (`kv-bank`) hoặc fixture đột biến CỐ Ý fail: `K7` (resolver không trả `TooOld`), `K10` (client retry
/// commit sau `Unknown`).
pub struct KvBank<const BUG: u8>;

fn acct(i: u64) -> Vec<u8> {
    format!("acct/{i:02}").into_bytes()
}

/// `acct/00`..`acct/07`: `'/' + 1 = '0'`.
fn acct_range() -> KeyRange {
    KeyRange::new("acct/", "acct0")
}

fn balance(v: Option<&[u8]>) -> i64 {
    v.and_then(|v| std::str::from_utf8(v).ok()?.parse().ok())
        .unwrap_or(0)
}

/// Đọc hai tài khoản khác nhau rồi (sau `pause`) ghi `cũ - d`, `cũ + d`.
async fn transfer(
    rec: &Recorder,
    idx: usize,
    t: &mut Transaction<'_>,
    pause: Option<Duration>,
) -> Result<(), Error> {
    let a = below(ACCOUNTS);
    let b = (a + 1 + below(ACCOUNTS - 1)) % ACCOUNTS;
    let d = i64::try_from(1 + below(20)).expect("small");
    let mut now_bal = [0, 0];
    for (slot, i) in [a, b].into_iter().enumerate() {
        let (key, value) = (acct(i), t.get(&acct(i)).await?);
        now_bal[slot] = balance(value.as_deref());
        rec.op(idx, Op::Get { key, value });
    }
    if let Some(p) = pause {
        sleep(p).await;
    }
    for (i, v) in [(a, now_bal[0] - d), (b, now_bal[1] + d)] {
        let (key, value) = (acct(i), v.to_string().into_bytes());
        t.set(&key, &value);
        rec.op(idx, Op::Set { key, value });
    }
    Ok(())
}

impl<const BUG: u8> Scenario for KvBank<BUG> {
    type State = ();

    async fn setup(rec: &Recorder, cl: &Client) {
        loop {
            if let Some((id, idx, mut t)) = begin(rec, cl, 0).await {
                for i in 0..ACCOUNTS {
                    let (key, value) = (acct(i), INITIAL.to_string().into_bytes());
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
        let kind = below(100);
        let sleepy = kind == 0 && now().as_nanos() < SLEEPY_UNTIL;
        let res = match kind {
            55..=79 => {
                let r = acct_range();
                let limit = usize::try_from(ACCOUNTS + 1).expect("small");
                let rows = match t.get_range(&r, limit).await {
                    Ok(rows) => rows,
                    Err(e) => return abort(rec, idx, e),
                };
                rec.op(
                    idx,
                    Op::Range {
                        range: r,
                        limit,
                        rows,
                    },
                );
                rec.finish(idx, Outcome::ReadOnly);
                return false;
            }
            80..=99 => {
                for _ in 0..BULK_KEYS {
                    let key = format!("bulk/{:08x}", below(1 << 32)).into_bytes();
                    let value = id.to_be_bytes().to_vec();
                    t.set(&key, &value);
                    rec.op(idx, Op::Set { key, value });
                }
                Ok(())
            }
            _ => {
                let pause = sleepy.then(|| Duration::from_micros(WINDOW + 100_000));
                transfer(rec, idx, &mut t, pause).await
            }
        };
        match res {
            Ok(()) => commit_marked(rec, idx, id, cid, t).await,
            Err(e) => abort(rec, idx, e),
        }
    }
}

/// Bất biến của ngân hàng trên history và log chốt (hàm thuần; witness chạy riêng).
fn bank(txns: &[Txn], log: &[Batch]) -> Result<(), String> {
    let range = acct_range();
    for t in txns {
        for op in &t.ops {
            let Op::Range { range: r, rows, .. } = op else {
                continue;
            };
            if *r != range {
                continue;
            }
            let sum: i64 = rows.iter().map(|(_, v)| balance(Some(v))).sum();
            if rows.len() as u64 != ACCOUNTS || sum != TOTAL {
                return Err(format!(
                    "txn {} (client {}) audit saw total {sum} over {} accounts, expected {TOTAL} over {ACCOUNTS}",
                    t.id,
                    t.client,
                    rows.len()
                ));
            }
        }
    }
    let mut state: BTreeMap<&[u8], i64> = BTreeMap::new();
    for (v, slices) in log {
        for (i, s) in slices.iter().enumerate() {
            for m in s {
                match m {
                    Mutation::Set(k, val) if range.contains(k) => {
                        state.insert(k, balance(Some(val)));
                    }
                    Mutation::ClearRange(c) => state.retain(|k, _| !c.contains(k)),
                    Mutation::Set(..) => {}
                }
            }
            let sum: i64 = state.values().sum();
            // Trước slice `setup` chưa đủ tài khoản: chưa có gì để so.
            if state.len() as u64 == ACCOUNTS && sum != TOTAL {
                return Err(format!(
                    "log replay: after the slice at ({v}, {i}) the total is {sum}, expected {TOTAL}"
                ));
            }
        }
    }
    let sum: i64 = state.values().sum();
    if state.len() as u64 != ACCOUNTS || sum != TOTAL {
        return Err(format!(
            "log replay ends with {} accounts and total {sum}, expected {ACCOUNTS} and {TOTAL}",
            state.len()
        ));
    }
    Ok(())
}

impl<const BUG: u8> Workload for KvBank<BUG> {
    type History = History;
    const NAME: &'static str = match BUG {
        OK => "kv-bank",
        K7 => "kv-k7",
        K10 => "kv-k10",
        H3 => "hidden-3-bank",
        _ => "kv-bank-?",
    };
    const FAULT_WINDOW: Duration = Duration::from_secs(10);
    // Storage chạy trên file `eng-storage` (engine, M3a phase 04a): fault đĩa của M3a áp lên nó.
    const DISK_FAULT_PREFIX: &'static str = "eng-";
    const DISK_FULL_DENSE: bool = true;
    const PAUSE: bool = true;
    // Hiệu chỉnh từ `vsim run --workload kv-bank --faults off` (`heal_max` = 353 ms ở 10^3 seed, phase 03).
    const HEAL_BASE: Duration = Duration::from_millis(420 + vanta_kv::fd::DETECT_MS);

    async fn run(ctx: Ctx) -> History {
        let bugs = vanta_kv::BugFlags {
            k7: BUG == K7,
            k10: BUG == K10,
            h3: BUG == H3,
            ..vanta_kv::BugFlags::default()
        };
        run_kv::<Self>(ctx, bugs).await
    }

    fn check(h: &History) -> Verdict {
        check_kv(h, |txns, gens, log| match witness::check(txns, gens, log) {
            Verdict::Pass => {
                bank(txns, log).map_or_else(Verdict::SafetyViolation, |()| Verdict::Pass)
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
    use vanta_kv::types::TxnSlice;

    use super::*;

    fn set(i: u64, v: i64) -> Mutation {
        Mutation::Set(acct(i), v.to_string().into_bytes())
    }

    fn setup_slice() -> TxnSlice {
        (0..ACCOUNTS).map(|i| set(i, INITIAL)).collect()
    }

    fn audit(id: u64, rows: &[i64]) -> Txn {
        let rows = rows
            .iter()
            .enumerate()
            .map(|(i, v)| (acct(i as u64), v.to_string().into_bytes()))
            .collect();
        Txn {
            id,
            client: 0,
            invoke: 0,
            response: Some(1),
            rv: Some(1),
            ops: vec![Op::Range {
                range: acct_range(),
                limit: 9,
                rows,
            }],
            outcome: Outcome::ReadOnly,
        }
    }

    #[test]
    fn audit_must_see_every_account_and_the_initial_total() {
        let log = [(1, vec![setup_slice()])];
        let even = [INITIAL; 8];
        assert_eq!(bank(&[audit(1, &even)], &log), Ok(()));
        // đã chuyển 5 từ tài khoản 0 sang 1: tổng vẫn đúng.
        let moved = [95, 105, 100, 100, 100, 100, 100, 100];
        assert_eq!(bank(&[audit(1, &moved)], &log), Ok(()));
        // lệch tổng (mất 5): vi phạm.
        let lost = [95, 100, 100, 100, 100, 100, 100, 100];
        let e = bank(&[audit(1, &lost)], &log).unwrap_err();
        assert!(e.contains("audit saw total 795"), "{e}");
        // thiếu một tài khoản dù tổng đúng nhờ số dư khác: vi phạm.
        let e = bank(&[audit(1, &[200, 100, 100, 100, 100, 100, 100])], &log).unwrap_err();
        assert!(e.contains("over 7 accounts"), "{e}");
    }

    #[test]
    fn log_replay_keeps_the_total_after_every_slice_and_at_the_end() {
        let ok = vec![set(0, 90), set(1, 110)];
        let log = [(1, vec![setup_slice(), ok.clone()])];
        assert_eq!(bank(&[], &log), Ok(()));
        // ghi một nửa chuyển tiền (chỉ một trong hai `Set`): lệch tổng ngay sau slice đó.
        let half = vec![set(0, 90)];
        let e = bank(&[], &[(1, vec![setup_slice(), half.clone()])]).unwrap_err();
        assert!(e.contains("after the slice at (1, 1)"), "{e}");
        // cùng slice ghi tuyệt đối áp hai lần: `Set` idempotent nên tổng vẫn đúng (chuyển tiền áp lại không bị replay bắt;
        // trùng lặp như vậy chỉ lộ qua marker trùng của witness, không qua tổng).
        assert_eq!(
            bank(&[], &[(1, vec![setup_slice(), ok.clone(), ok])]),
            Ok(())
        );
        // log không có setup: cuối run không đủ tài khoản.
        let e = bank(&[], &[(1, vec![half])]).unwrap_err();
        assert!(e.contains("ends with 1 accounts"), "{e}");
        let e = bank(&[], &[]).unwrap_err();
        assert!(e.contains("ends with 0 accounts"), "{e}");
    }
}
