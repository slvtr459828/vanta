//! `kv-random` (plan M1 phase 03a/03b/05): 3 client chạy transaction ngẫu nhiên trên đường commit M1 (client -> proxy ->
//! sequencer -> log -> storage) dưới mô hình lỗi M1 (`docs/fault-model.md`). `check` chạy witness (`witness::check`) trên
//! history và log chốt sau barrier. Topology, fault và liveness: xem `kv_harness`.
//!
//! # Bản đúng và fixture đột biến
//! `KvRandom<OK>` (`kv-random`) chạy ba kiểu transaction: ghi mù, chỉ đọc, và trộn đọc-ghi trên 16 key chung (tranh chấp
//! cao): resolver phải bắt `Conflict` để lịch sử vẫn serializable theo `(cv, idx)`. Thêm cho storage trên engine (M3a phase 04a):
//! transaction ghi key lạnh, scan key lạnh và transaction đọc cũ (`stale_reads`, xem các hằng `COLD_*`, `STALE_*`). Các fixture CỐ Ý fail
//! (`golden = false`, không vào CI), mỗi cái chứng minh witness có răng:
//! - `NORESOLVER` (`kv-noresolver`): proxy bỏ qua resolver (`BugFlags::no_resolver`) => lost update/write skew;
//! - `K4` (`kv-k4`): storage trả đọc khi `applied < rv` (`BugFlags::k4`);
//! - `K5` (`kv-k5`): proxy ack trước khi log nhận, append lỗi thì bỏ batch (`BugFlags::k5`);
//! - `K1` (`kv-k1`): resolver bỏ kiểm read range (`BugFlags::k1`);
//! - `K3` (`kv-k3`): client mở sai biên read range của `get_range` bị `limit` cắt, thiếu key cuối (`BugFlags::k3`);
//! - `K2` (`kv-k2`): resolver không xét xung đột trong cùng batch (`BugFlags::k2`);
//! - `K6` (`kv-k6`): GRV trả `committed_version` cũ, cache cập nhật trễ (`BugFlags::k6`);
//! - `K9` (`kv-k9`): storage sau restart phục vụ đọc trước khi kéo lại từ log (`BugFlags::k9`);
//! - `D13`/`D6`/`D12` (`kv-d13`, `kv-d6`, `kv-d12`): mutant của M2a, chỉ gài cờ ở phase 03 (xem `BugFlags`); chưa bắt được
//!   khi chưa có recovery.
//! - `C1` (`kv-c1`): storage sau restart bỏ chờ khi log im lặng, tức cần cả restart storage lẫn cú cắt làm log im (`BugFlags::c1`).
//!   K7 và K10 nằm ở `kv-bank` (transaction ngủ; marker trùng).
use std::cell::Cell;

use vanta_kv::BugFlags;
use vanta_kv::client::{Client, Error};
use vanta_kv::resolver::WINDOW;
use vanta_kv::types::KeyRange;
use vanta_rt::sim::FaultConfig;
use vanta_rt::{Duration, now, sleep};
use vanta_sim::{Ctx, Verdict, Workload};

use crate::history::{Op, Outcome, Recorder};
use crate::kv_harness::{
    History, KvTxn, Scenario, abort, begin, below, check_kv, commit_marked, run_kv, stats,
};
use crate::kv_sched::Sched;
use crate::witness;

const KEYS: u64 = 16;
/// Key lạnh `c<số>` (storage trên engine, M3a phase 04a): không gian rộng nên hiếm bị ghi lại, giá trị ghi một lần nằm yên trong engine.
/// Key nóng bị ghi đè sau ~0,3 s nên không đọc lại được dữ liệu mất do restart (S3). Hai việc: transaction "ghi lạnh" (`1/COLD_PUT_ONE_IN`
/// transaction, chỉ một `Set` key lạnh) và scan `["c", "d")` trong transaction đọc (`1/COLD_SCAN_ONE_IN` mỗi lần đọc range).
/// Lý do cần transaction ghi lạnh riêng: restart kéo log từ `D` mà S3 bỏ đúng batch KẾ `D`, và gần như mọi batch là rỗng (GRV, đẩy KCV,
/// nhịp tim; chỉ ~5% mang commit), nên batch bị bỏ phải có xác suất đáng kể là một ghi lạnh.
const COLD: u64 = 1 << 20;
const COLD_PUT_ONE_IN: u64 = 3;
const COLD_SCAN_ONE_IN: u64 = 8;
/// Số key lạnh tối đa một lần scan (đủ cả seed).
const COLD_SCAN_LIMIT: usize = 1024;
/// `kv-e1`: cỡ value ghi lạnh (xem `E1`).
const E1_COLD_VALUE: usize = 300;
/// Transaction đọc cũ (S4, S6): client 0 và 1 giữ transaction tới tuổi `WINDOW` rồi đọc liên tục thêm `STALE_READS_FOR`, qua một lần flush
/// của storage, để có đọc ở `rv` thấp hơn `D`. Chỉ khởi động trong `STALE_START_WITHIN` đầu của seed (giữ xong trước pha heal, nếu không
/// client đó không kịp commit transaction mới cho liveness), xác suất `1/STALE_ONE_IN` mỗi transaction. Đọc dày (`STALE_GAP` nhỏ) vì S6
/// chỉ lộ khi một flush rơi vào đúng khe 40 ms của một đọc.
const STALE_READS_FOR: Duration = Duration::from_millis(1_500);
const STALE_START_WITHIN: Duration = Duration::from_secs(2);
const STALE_GAP: Duration = Duration::from_millis(1);
const STALE_ONE_IN: u64 = 5;

pub const OK: u8 = 0;
pub const NORESOLVER: u8 = 1;
pub const K4: u8 = 2;
pub const K5: u8 = 3;
pub const K1: u8 = 4;
pub const K3: u8 = 5;
pub const K2: u8 = 6;
pub const K6: u8 = 7;
pub const K9: u8 = 9;
pub const C1: u8 = 10;
/// Bug giữ kín (phase 06c), xem `docs/bug-catalog.md` mục "Bug giữ kín".
pub const H3: u8 = 11;
/// Mutant của M2a (phase 03 chỉ gài cờ; chỉ lộ khi có recovery, đo ở phase 05b): D13 (ack 2/3), D6 (log giao `> KCV`), D12
/// (GRV không qua append).
pub const D13: u8 = 12;
pub const D6: u8 = 13;
pub const D12: u8 = 14;
/// Mutant của M2a phase 05b: D5 (khoá log không bền), D7 (dùng lại segment gen cũ), D8 (`RV` loại log nghi ngờ), D9 (`RV = min`),
/// D10 (proxy mở trước `write`), D11 (resolver mới không `TooOld`), D14 (chép lịch sử bỏ batch cuối).
pub const D5: u8 = 15;
pub const D7: u8 = 16;
pub const D8: u8 = 17;
pub const D9: u8 = 18;
pub const D10: u8 = 19;
pub const D11: u8 = 20;
pub const D14: u8 = 21;
/// Đối chứng của bốn lịch tường minh (`kv_sched`): cùng lịch với D5/D8/D10/D11 nhưng KHÔNG đột biến; phải sạch.
pub const D5_CTL: u8 = 22;
pub const D8_CTL: u8 = 23;
pub const D10_CTL: u8 = 24;
pub const D11_CTL: u8 = 25;
/// Mutant của M2a phase 06a (liveness): candidate không chờ theo thứ tự và không backoff (`fd`), các candidate đè nhau.
pub const D16: u8 = 26;
/// Mutant của M3a phase 04a (storage trên engine, `docs/bug-catalog.md` S1..S6): `kv-s1`..`kv-s6`, cờ cùng tên trong `BugFlags`.
pub const S1: u8 = 28;
pub const S2: u8 = 29;
pub const S3: u8 = 30;
pub const S4: u8 = 31;
pub const S5: u8 = 32;
pub const S6: u8 = 33;
/// Mutant engine E1 (M3a phase 04b) trên đường storage: storage chạy `Engine<E1>` (bỏ kiểm crc khi đọc page), nên byte rác nằm trong value mà
/// cấu trúc page vẫn hợp lệ tới tay client. `corrupt_reached_client` (seal của value) là phép kiểm phát hiện sớm, có tên riêng, không cần mô
/// hình (barrier, preload, `fin = None`) và nhờ `Reset` byte rác không vào history. Witness CŨNG bắt được nếu byte rác vào history.
/// Để có răng: bit flip chỉ xảy ra lúc crash máy và chỉ ở seed bật fault, nên fixture ép `bitflip_ppm = 1_000_000` và ghi lạnh value 300 B
/// (bọc 312 B <= `INLINE_MAX`, cell nằm trong lá) để flip rơi vào vùng có dữ liệu thay vì phần trống của trang.
pub const E1: u8 = 34;
/// Ablation của M2a phase 06b: đột biến D8 nhưng KHÔNG lịch `TornShort`; chỉ có fault ngẫu nhiên của swarm (crash máy, mất AZ, bit flip).
pub const D8_RAND: u8 = 27;
/// Mutant của M3b phase 01 (`docs/bug-catalog.md`). D22 (liveness): kẹt tính theo bước, bỏ qua số batch đã chép. Lịch `SlowCopy`;
/// `-ctl` cùng lịch, không đột biến, phải sạch.
pub const D22: u8 = 35;
pub const D22_CTL: u8 = 36;
/// Mutant còn lại của M3b phase 01 (đối chứng `-ctl` = cùng lịch, không đột biến). D19: chốt `RV` từ log trả lời đầu tiên; D20: log
/// được giữ không chép bù; D32: `Lock` trả `Seg::end()`; D33: không trải lại log ra 3 AZ.
pub const D9_CTL: u8 = 37;
pub const D13_CTL: u8 = 38;
pub const D19: u8 = 39;
pub const D20: u8 = 40;
pub const D32: u8 = 41;
pub const D32_CTL: u8 = 42;
pub const D33: u8 = 43;
pub const D33_CTL: u8 = 44;
pub const D6_CTL: u8 = 45;
/// Lịch sử nạp trước của lịch `SlowCopy`: 192 chunk, mỗi chunk hơn 50 ms qua mạng chậm (donor thường cùng máy với master nên
/// chỉ `Copy` đi qua mạng), chép khoảng 10 s. Dài hơn `STALL_BASE << 2` (8 s) nên D22 đè ba lần liền và lần thứ tư không kịp xong
/// trong ngân sách heal; đủ ngắn để bản đúng xong. Phase cắt log phải giữ nguyên lịch sử này cho hai fixture D22, không thì D22 hết đỏ.
const SLOW_COPY_PRELOAD: u64 = 48 << 20;

/// `BUG` chọn bản đúng (`OK`) hoặc một fixture đột biến. Marker (`witness::MARKER`) và key barrier do `witness` định nghĩa.
pub struct KvRandom<const BUG: u8>;

/// Số kiểu transaction: 0 = ghi mù, 1 = chỉ đọc, 2 = trộn.
const MODES: u64 = 3;

fn key(i: u64) -> Vec<u8> {
    format!("k{i:02}").into_bytes()
}

fn rand_range() -> KeyRange {
    let (a, b) = (below(KEYS), below(KEYS + 1));
    KeyRange::new(key(a.min(b)), key(a.max(b) + u64::from(a == b)))
}

async fn get_op(rec: &Recorder, idx: usize, t: &mut KvTxn<'_>) -> Result<(), Error> {
    let k = key(below(KEYS));
    let value = t.get(&k).await?;
    rec.op(idx, Op::Get { key: k, value });
    Ok(())
}

async fn range_op(
    rec: &Recorder,
    idx: usize,
    t: &mut KvTxn<'_>,
    range: KeyRange,
    limit: usize,
) -> Result<(), Error> {
    let rows = t.get_range(&range, limit).await?;
    rec.op(idx, Op::Range { range, limit, rows });
    Ok(())
}

/// Chạy phần đọc/ghi của một transaction. `Err` = bỏ giữa chừng.
async fn run_ops(
    rec: &Recorder,
    idx: usize,
    id: u64,
    mode: u64,
    t: &mut KvTxn<'_>,
) -> Result<(), Error> {
    for n in 0..=below(4) {
        // mode 0 = blind write, 1 = chỉ đọc, 2 = trộn.
        let kind = match mode {
            0 => 2 + below(2),
            1 => below(2),
            _ => below(4),
        };
        match kind {
            0 => get_op(rec, idx, t).await?,
            1 if below(COLD_SCAN_ONE_IN) == 0 => {
                // Scan cả không gian key lạnh ("c" < "d"): chỗ duy nhất đọc lại dữ liệu lạnh sau restart.
                let r = KeyRange::new(b"c".to_vec(), b"d".to_vec());
                range_op(rec, idx, t, r, COLD_SCAN_LIMIT).await?;
            }
            1 => {
                let limit = 1 + usize::try_from(below(5)).expect("small");
                range_op(rec, idx, t, rand_range(), limit).await?;
            }
            2 => {
                let k = key(below(KEYS));
                let value = format!("{id}.{n}").into_bytes();
                t.set(&k, &value);
                rec.op(idx, Op::Set { key: k, value });
            }
            _ => {
                let r = rand_range();
                t.clear_range(r.clone());
                rec.op(idx, Op::Clear(r));
            }
        }
    }
    Ok(())
}

/// Đọc cũ: transaction đã giữ tới tuổi `WINDOW`, rồi đọc liên tục (get nóng, thỉnh thoảng range) trong `STALE_READS_FOR`. Bản đúng nhận
/// `TooOld` ngay khi flush đẩy `D` qua `rv` (abort hợp lệ theo witness (c), (d)); bản bỏ kiểm `rv < D` (S4) hoặc chụp RAM rồi mới lấy vé
/// engine (S6) trả giá trị của engine tại `D' > rv`, khác trạng thái tại `rv`: witness đối chiếu đọc của transaction chỉ đọc với
/// snapshot tại `rv`.
async fn stale_reads(rec: &Recorder, idx: usize, mut t: KvTxn<'_>) -> bool {
    sleep(Duration::from_micros(WINDOW)).await;
    let end = now() + STALE_READS_FOR;
    while now() < end {
        let r = if below(4) == 0 {
            let limit = 1 + usize::try_from(below(5)).expect("small");
            range_op(rec, idx, &mut t, rand_range(), limit).await
        } else {
            get_op(rec, idx, &mut t).await
        };
        // Mọi lỗi (kể cả `TooOld`, `Reset` do fault) kết thúc transaction: `Transaction` giữ lỗi đầu tiên.
        if let Err(e) = r {
            return abort(rec, idx, e);
        }
        sleep(STALE_GAP).await;
    }
    rec.finish(idx, Outcome::ReadOnly);
    false
}

impl<const BUG: u8> Scenario for KvRandom<BUG> {
    /// Lúc `txn` đầu tiên của seed (ns, 0 = chưa có): mốc cho `STALE_START_WITHIN`.
    type State = Cell<u64>;
    const SCHED: Sched = match BUG {
        D5 | D5_CTL => Sched::LockedLogsRestart,
        D8 | D8_CTL => Sched::TornShort,
        D9 | D9_CTL | D19 | D20 => Sched::TailLoss,
        D13 | D13_CTL => Sched::CutAck,
        D32 | D32_CTL => Sched::PrefixHole,
        D6 | D6_CTL => Sched::LostTail,
        D33 | D33_CTL => Sched::Respread,
        D10 | D10_CTL => Sched::HalfWrite,
        D11 | D11_CTL => Sched::StaleCommit,
        D22 | D22_CTL => Sched::SlowCopy,
        _ => Sched::None,
    };
    const PRELOAD: u64 = match BUG {
        D22 | D22_CTL => SLOW_COPY_PRELOAD,
        _ => 0,
    };

    async fn txn(rec: &Recorder, start: &Cell<u64>, cl: &Client, cid: u8) -> bool {
        let Some((id, idx, mut t)) = begin(rec, cl, cid).await else {
            return false;
        };
        if start.get() == 0 {
            start.set(now().as_nanos());
        }
        let early = now().as_nanos() - start.get() < STALE_START_WITHIN.as_nanos();
        if cid < 2 && early && below(STALE_ONE_IN) == 0 {
            return stale_reads(rec, idx, t).await;
        }
        if below(COLD_PUT_ONE_IN) == 0 {
            let k = format!("c{:07}", below(COLD)).into_bytes();
            let mut value = id.to_be_bytes().to_vec();
            if BUG == E1 {
                value.resize(E1_COLD_VALUE, 0);
            }
            t.set(&k, &value);
            rec.op(idx, Op::Set { key: k, value });
            return commit_marked(rec, idx, id, cid, t).await;
        }
        let mode = below(MODES);
        if let Err(e) = run_ops(rec, idx, id, mode, &mut t).await {
            return abort(rec, idx, e);
        }
        if mode == 1 {
            rec.finish(idx, Outcome::ReadOnly);
            return false;
        }
        commit_marked(rec, idx, id, cid, t).await
    }
}

impl<const BUG: u8> Workload for KvRandom<BUG> {
    type History = History;
    const NAME: &'static str = match BUG {
        OK => "kv-random",
        NORESOLVER => "kv-noresolver",
        K4 => "kv-k4",
        K5 => "kv-k5",
        K1 => "kv-k1",
        K3 => "kv-k3",
        K2 => "kv-k2",
        K6 => "kv-k6",
        K9 => "kv-k9",
        C1 => "kv-c1",
        H3 => "hidden-3",
        D13 => "kv-d13",
        D6 => "kv-d6",
        D12 => "kv-d12",
        D5 => "kv-d5",
        D7 => "kv-d7",
        D8 => "kv-d8",
        D9 => "kv-d9",
        D10 => "kv-d10",
        D11 => "kv-d11",
        D14 => "kv-d14",
        D5_CTL => "kv-d5-ctl",
        D8_CTL => "kv-d8-ctl",
        D10_CTL => "kv-d10-ctl",
        D11_CTL => "kv-d11-ctl",
        D16 => "kv-d16",
        D8_RAND => "kv-d8-rand",
        D22 => "kv-d22",
        D22_CTL => "kv-d22-ctl",
        D9_CTL => "kv-d9-ctl",
        D13_CTL => "kv-d13-ctl",
        D19 => "kv-d19",
        D20 => "kv-d20",
        D32 => "kv-d32",
        D32_CTL => "kv-d32-ctl",
        D33 => "kv-d33",
        D33_CTL => "kv-d33-ctl",
        D6_CTL => "kv-d6-ctl",
        S1 => "kv-s1",
        S2 => "kv-s2",
        S3 => "kv-s3",
        S4 => "kv-s4",
        S5 => "kv-s5",
        S6 => "kv-s6",
        E1 => "kv-e1",
        _ => "kv-?",
    };
    const FAULT_WINDOW: Duration = Duration::from_secs(10);
    // Storage chạy trên file `eng-storage` (engine, M3a phase 04a): fault đĩa của M3a áp lên nó.
    const DISK_FAULT_PREFIX: &'static str = "eng-";
    const DISK_FULL_DENSE: bool = true;
    const PAUSE: bool = true;
    // Hiệu chỉnh từ `vsim run --workload kv-random --faults off` (`heal_max` = 437 ms ở 10^3 seed, phase 03; heal = mỗi client commit một transaction mới + barrier +
    // kéo log + storage đuổi kịp).
    const HEAL_BASE: Duration = Duration::from_millis(500 + vanta_kv::fd::DETECT_MS);

    async fn run(mut ctx: Ctx) -> History {
        if BUG == E1 {
            // Chỉ có hiệu lực ở seed có `faults.enabled` (xem `E1`).
            ctx.faults.bitflip_ppm = 1_000_000;
        }
        // Lịch `SlowCopy` đo đúng một thứ (chép dài trên mạng chậm): đuôi dài nhân lên trễ 22 ms thành vài giây và `Hb` hụt liên
        // tục, recovery đè nhau vì lý do khác. Tắt mọi fault ngẫu nhiên của seed.
        if Self::SCHED == Sched::SlowCopy {
            ctx.faults = FaultConfig::none();
        }
        let bugs = BugFlags {
            k4: BUG == K4,
            k5: BUG == K5,
            k1: BUG == K1,
            k3: BUG == K3,
            no_resolver: BUG == NORESOLVER,
            k2: BUG == K2,
            k6: BUG == K6,
            k9: BUG == K9,
            c1: BUG == C1,
            h3: BUG == H3,
            d13: BUG == D13,
            d6: BUG == D6,
            d12: BUG == D12,
            d5: BUG == D5,
            d7: BUG == D7,
            d8: BUG == D8 || BUG == D8_RAND,
            d9: BUG == D9,
            d10: BUG == D10,
            d11: BUG == D11,
            d14: BUG == D14,
            d16: BUG == D16,
            d22: BUG == D22,
            d19: BUG == D19,
            d20: BUG == D20,
            d32: BUG == D32,
            d33: BUG == D33,
            s1: BUG == S1,
            s2: BUG == S2,
            s3: BUG == S3,
            s4: BUG == S4,
            s5: BUG == S5,
            s6: BUG == S6,
            e1: BUG == E1,
            ..BugFlags::default()
        };
        run_kv::<Self>(ctx, bugs).await
    }

    fn check(h: &History) -> Verdict {
        check_kv(h, witness::check)
    }

    fn stats(h: &History) -> Vec<(&'static str, u64)> {
        stats(h)
    }
}

#[cfg(test)]
mod tests {
    use crate::kv_harness::ValidStuck;
    use std::cell::Cell;
    use std::future::Future;
    use std::rc::Rc;

    use vanta_kv::types::{Batch, Mutation};
    use vanta_rt::sim::{self, Cut, Domain};
    use vanta_rt::{Config, Runtime, SIM_BACKEND, now, sleep, spawn_in};

    use super::*;
    use crate::history::Outcome;
    use crate::kv_harness::{CLIENTS, Cluster, heal, topology};
    use crate::witness::MARKER;

    /// Chạy `f` trong ROOT của một `Runtime` seed `seed` (chỉ có nghĩa ở build `--cfg vanta_sim`).
    fn run<T: 'static>(seed: u64, f: impl Future<Output = T> + 'static) -> T {
        Runtime::new(seed, Config::default())
            .run(f)
            .expect("no liveness violation")
            .value
    }

    async fn cluster() -> Rc<Cluster<KvRandom<OK>>> {
        let c = Cluster::boot(&topology(), BugFlags::default()).await;
        c.start_clients();
        c
    }

    /// `(client, id)` của mọi marker trong log.
    fn markers(log: &[Batch]) -> Vec<(u8, u64)> {
        log.iter()
            .flat_map(|b| b.1.iter().flatten())
            .filter_map(|m| match m {
                Mutation::Set(k, v) => k.strip_prefix(MARKER).map(|c| {
                    (
                        c[0].wrapping_sub(b'0'),
                        u64::from_be_bytes(v[..8].try_into().expect("8 byte")),
                    )
                }),
                Mutation::ClearRange(_) => None,
            })
            .collect()
    }

    /// Ca "transaction `Unknown` có batch đang retry lúc heal": partition proxy-log dài hơn nhiều `RPC_TIMEOUT` (client
    /// ghi `Unknown`, proxy kẹt retry `append`), crash storage giữa lúc cắt (storage về rỗng), rồi heal. Các batch retry
    /// vào log SAU heal nên witness phải xếp đúng các `Unknown` đó là đã commit; storage kéo lại từ log phục vụ đúng barrier.
    #[test]
    fn unknown_whose_batch_retries_across_heal_is_resolved_by_the_witness() {
        if !SIM_BACKEND {
            return;
        }
        let mut in_log = 0;
        // Ca "Unknown đã vào log" xuất hiện khoảng 1/5 seed (dải 0..8 không còn seed nào sau luật `RV = max`).
        for seed in 0..24 {
            let (txns, gens, fin) = run(seed, async move {
                let c = cluster().await;
                let core = c.fleet.stable_core().expect("gen khoẻ sau boot");
                let (pxm, logm) = (core.proxy.0, core.logs[1].0);
                sleep(Duration::from_millis(100)).await;
                sim::partition(Domain::Machine(pxm), Domain::Machine(logm), Cut::Both)
                    .expect("root");
                sleep(Duration::from_millis(150)).await;
                c.crash_storage();
                sleep(Duration::from_millis(350)).await;
                sim::heal(Domain::Machine(pxm), Domain::Machine(logm)).expect("root");
                let fin = heal(Rc::clone(&c), Rc::new(Cell::new(""))).await;
                (c.rec.snapshot(), c.fleet.probe().chosen(), fin)
            });
            assert!(fin.storage_ok, "seed {seed}: storage restart lost data");
            assert_eq!(
                witness::check(&txns, &gens, &fin.log),
                Verdict::Pass,
                "seed {seed}"
            );
            let logged = markers(&fin.log);
            in_log += txns
                .iter()
                .filter(|t| t.outcome == Outcome::Unknown && logged.contains(&(t.client, t.id)))
                .count();
        }
        assert!(in_log > 0, "không seed nào có Unknown đã vào log sau heal");
    }

    /// Client crash: transaction dở vẫn nằm trong history (`Unknown`, không response), client thay thế dùng `cid` mới nên
    /// không trộn thứ tự chương trình với client cũ, và witness vẫn qua.
    #[test]
    fn replacement_client_has_a_fresh_cid_and_the_dead_ones_txn_stays_in_history() {
        if !SIM_BACKEND {
            return;
        }
        let mut dead_mid_txn = 0;
        for seed in 0..12 {
            let (txns, gens, crashed_at, fin) = run(seed, async move {
                let c = cluster().await;
                sleep(Duration::from_millis(137)).await;
                let crashed_at = now().as_nanos();
                for pc in c.clients.clone() {
                    sim::crash_process(pc).expect("root");
                    c.revive_client(pc);
                }
                sleep(Duration::from_millis(200)).await;
                let fin = heal(Rc::clone(&c), Rc::new(Cell::new(""))).await;
                (c.rec.snapshot(), c.fleet.probe().chosen(), crashed_at, fin)
            });
            assert_eq!(
                witness::check(&txns, &gens, &fin.log),
                Verdict::Pass,
                "seed {seed}"
            );
            assert!(
                txns.iter()
                    .filter(|t| t.client < CLIENTS)
                    .all(|t| t.invoke < crashed_at),
                "seed {seed}: client cũ còn chạy sau crash"
            );
            assert!(
                txns.iter()
                    .any(|t| (CLIENTS..2 * CLIENTS).contains(&t.client)),
                "seed {seed}: không có client thay thế nào chạy"
            );
            dead_mid_txn += txns
                .iter()
                .filter(|t| t.client < CLIENTS && t.response.is_none())
                .count();
        }
        assert!(
            dead_mid_txn > 0,
            "không seed nào giết client giữa transaction"
        );
    }

    /// Đẩy KCV (ADR-0017 R4, đính chính 2026-12-08): cụm rảnh, một client đọc liên tiếp (GRV rồi `get`, không nghỉ, không
    /// fault). Batch GRV `v` chỉ mang `kcv < v` nên không có đẩy KCV thì storage không bao giờ tới `rv` và mọi đọc là
    /// `FutureVersion` sau `FUTURE_WAIT`.
    #[test]
    fn idle_cluster_single_reader_never_sees_future_version() {
        if !SIM_BACKEND {
            return;
        }
        for seed in 0..5 {
            let (reads, future_version) = run(seed, async move {
                let c = Cluster::<KvRandom<OK>>::boot(&topology(), BugFlags::default()).await;
                // Storage mở engine (`open` chờ `ZOMBIE_MAX`) trước khi phục vụ: đọc trong lúc đó là `FutureVersion` hợp lệ.
                sleep(vanta_btree::ZOMBIE_MAX).await;
                let coords = c.fleet.coords;
                let n: Rc<Cell<(u32, u32)>> = Rc::default();
                let n2 = Rc::clone(&n);
                spawn_in(c.clients[0], async move {
                    let cl = Client::discovering(coords);
                    loop {
                        let mut t = cl.begin().await.expect("grv");
                        let (reads, fv) = n2.get();
                        match t.get(b"k").await {
                            Ok(_) => n2.set((reads + 1, fv)),
                            Err(Error::FutureVersion) => n2.set((reads, fv + 1)),
                            Err(e) => panic!("seed {seed}: đọc lỗi {e:?}"),
                        }
                    }
                })
                .expect("alive");
                sleep(Duration::from_secs(3)).await;
                n.get()
            });
            assert!(reads > 100, "seed {seed}: chỉ {reads} lần đọc trong 3 s");
            assert_eq!(
                future_version, 0,
                "seed {seed}: {future_version} FutureVersion"
            );
        }
    }

    #[test]
    fn heal_timeout_is_a_liveness_violation_naming_the_stuck_step() {
        let h = History {
            txns: Vec::new(),
            gens: Vec::new(),
            fin: None,
            expires: 0,
            rec: Vec::new(),
            stuck: Some("heal phase did not finish within T: stuck at step 'barrier'".into()),
            valid_stuck: None,
            gate: Vec::new(),
            corrupt: (0, None),
        };
        let v = KvRandom::<OK>::check(&h);
        assert_eq!(v.kind(), "liveness");
        assert!(v.message().contains("stuck at step 'barrier'"), "{v:?}");
    }

    #[test]
    fn valid_stuck_is_not_a_violation_but_is_counted() {
        let h = History {
            txns: Vec::new(),
            gens: Vec::new(),
            fin: None,
            expires: 0,
            rec: Vec::new(),
            stuck: Some("heal phase did not finish within T".into()),
            valid_stuck: Some(ValidStuck::Logs),
            gate: Vec::new(),
            corrupt: (0, None),
        };
        assert_eq!(KvRandom::<OK>::check(&h).kind(), "pass");
        assert!(KvRandom::<OK>::stats(&h).contains(&("valid_stuck", 1)));
    }

    #[test]
    fn corrupt_reached_client_is_a_safety_violation_even_if_heal_hangs() {
        let h = History {
            txns: Vec::new(),
            gens: Vec::new(),
            fin: None,
            expires: 0,
            rec: Vec::new(),
            stuck: Some("heal phase did not finish within T".into()),
            valid_stuck: Some(ValidStuck::Logs),
            gate: Vec::new(),
            corrupt: (2, Some("writer-txn 7 read key k01".into())),
        };
        let v = KvRandom::<OK>::check(&h);
        assert_eq!(v.kind(), "safety");
        assert!(
            v.message()
                .contains("corrupt_reached_client: 2 transaction(s)"),
            "{v:?}"
        );
        assert!(KvRandom::<OK>::stats(&h).contains(&("corrupt_reached_client", 2)));
    }
}
