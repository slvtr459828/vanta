//! Flush của storage xuống engine, `open` và xử lý `Corrupt` (M3a phase 04a, ADR-0018).
//!
//! - **`D'`** là version của batch lớn nhất đã áp mà `<= applied - WINDOW` (chung hằng với resolver), không phải số `applied - WINDOW`:
//!   `D'` luôn là version của một batch có thật. Bất biến `D <= applied - WINDOW` làm `TooOld` của storage luôn hợp lệ theo witness (d).
//! - **Batch tại `D'`** là trạng thái xác định của log tại `D'` (ADR-0018 E-5b: `D` không định danh nội dung, nên sau `open` lùi engine
//!   có thể thấy một `D'` đã từng commit với nội dung khác; storage an toàn vì nội dung tại `D'` do log quyết): giá trị cuối `<= D'`
//!   của mọi key có entry RAM trong `(D, D']`, cộng tombstone triển khai từ các range-tombstone `<= D'`, RAM đè lên tombstone triển
//!   khai (key bị xoá rồi `Set` lại). Triển khai đọc engine ở root `D` (không commit nào chạy chồng) và chỉ range-tombstone `<= D'`;
//!   hai thứ này không đổi trong lúc flush, còn RAM `<= D'` cũng không đổi (`apply` chỉ thêm version `> applied`).
//! - **Chia commit** theo version, không theo số key: một batch tại `D'` phải là trạng thái trọn vẹn của log tại `D'` (mọi commit nhãn `d`
//!   đều là một `D` thật; một commit dở nhãn `D'` hay nhãn cũ đều cho phép đọc sai sau crash). Nên khi các range-tombstone triển khai
//!   được đã quá `DEPLOY_CAP` key thì dừng trước range-tombstone có version lớn hơn kế tiếp và đặt `D'` ngay dưới nó; phần còn lại để lượt flush
//!   sau. Một range-tombstone đơn lẻ phủ hơn `DEPLOY_CAP` key vẫn triển khai trong MỘT commit (bao bởi số key trong engine).
//! - **Thứ tự**: chỉ SAU `Ok` của `engine.commit` mới dọn RAM `<= D'` (`D` của engine đã là `D'`). `NoSpace` giữ `D` và RAM, nhịp sau thử lại.
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::rc::Rc;

use vanta_btree::{Engine, EngineError};
use vanta_rt::{Duration, Stream, crash_self, disk, sleep, with_rng};

use super::{Backing, PATH, PULL_RETRY, StorageStats, Store};
use crate::BugFlags;
use crate::resolver::WINDOW;
use crate::types::{Key, KeyRange, Value, Version, key_after};

/// Nhịp flush (giả lập).
const FLUSH_EVERY: Duration = Duration::from_secs(1);
/// Nhịp rút ngắn khi `buggify!()` nổ: `[FLUSH_FAST_MIN, FLUSH_FAST_MIN + FLUSH_FAST_SPAN]`. Chỉ đổi nhịp, không đụng `WINDOW`
/// (`D'` vẫn `<= applied - WINDOW`), để flush, `NoSpace` và crash giữa commit không thưa.
const FLUSH_FAST_MIN: Duration = Duration::from_millis(100);
const FLUSH_FAST_SPAN: u64 = 100_000_000;
/// Số key triển khai tối thiểu để một commit dừng nhận thêm range-tombstone (xem đầu file).
pub(super) const DEPLOY_CAP: usize = 4096;
/// Số dòng mỗi lần `engine.range` khi triển khai một range-tombstone.
const DEPLOY_CHUNK: usize = 1024;

/// Kết quả một lượt `flush_once` (chỗ đếm của bộ đếm độ phủ).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Flushed {
    /// Không có batch nào đủ già để xuống engine.
    Idle,
    /// Đã commit `D = d`, `deployed` tombstone triển khai từ range-tombstone.
    Committed { d: Version, deployed: usize },
    /// Đĩa đầy: `D` và RAM giữ nguyên.
    NoSpace,
}

impl<B: Backing> Store<B> {
    /// `D'` hợp lệ lớn nhất, nếu có batch nào `> D` đủ già.
    fn flush_target(&self) -> Option<Version> {
        let limit = self.applied.get().saturating_sub(WINDOW);
        self.batches
            .borrow()
            .iter()
            .rev()
            .find(|v| **v <= limit)
            .copied()
    }

    /// Triển khai `r` thành tombstone cho mọi key của engine trong `r` (root hiện tại = root đã bền).
    async fn deploy(
        &self,
        r: &KeyRange,
        tombs: &mut BTreeMap<Key, Option<Value>>,
    ) -> Result<(), EngineError> {
        let mut cursor = r.begin.clone();
        while cursor < r.end {
            let rows = self
                .engine
                .range(&KeyRange::new(cursor.clone(), r.end.clone()), DEPLOY_CHUNK)
                .await?;
            let Some((last, _)) = rows.last().filter(|_| rows.len() == DEPLOY_CHUNK) else {
                tombs.extend(rows.into_iter().map(|(k, _)| (k, None)));
                return Ok(());
            };
            cursor = key_after(last);
            tombs.extend(rows.into_iter().map(|(k, _)| (k, None)));
        }
        Ok(())
    }

    /// Một commit xuống engine. `Err` là lỗi không sống chung được (`Corrupt`, `Io`): người gọi gọi `fatal`.
    pub(crate) async fn flush_once(&self) -> Result<Flushed, EngineError> {
        let Some(target) = self.flush_target() else {
            return Ok(Flushed::Idle);
        };
        let rts: Vec<(Version, KeyRange)> = self
            .rtombs
            .borrow()
            .iter()
            .take_while(|(t, _)| *t <= target)
            .cloned()
            .collect();
        let mut tombs: BTreeMap<Key, Option<Value>> = BTreeMap::new();
        let mut stop = target;
        for (i, (t, r)) in rts.iter().enumerate() {
            self.deploy(r, &mut tombs).await?;
            if tombs.len() >= DEPLOY_CAP
                && let Some((next, _)) = rts.get(i + 1).filter(|(n, _)| n > t)
            {
                // `t` là version của một batch, nên luôn có batch `<= next - 1` không nhỏ hơn `t`.
                stop = self
                    .batches
                    .borrow()
                    .iter()
                    .rev()
                    .find(|v| **v < *next)
                    .copied()
                    .expect("batch của range-tombstone");
                break;
            }
        }
        let deployed = tombs.len();
        let deployed_rts = rts.iter().take_while(|(t, _)| *t <= stop).count() as u64;
        let batch: Vec<(Key, Option<Value>)> = {
            let data = self.data.borrow();
            for (k, vs) in data.iter() {
                let i = vs.partition_point(|e| e.0 <= stop);
                if let Some(e) = vs[..i].last() {
                    tombs.insert(k.clone(), e.1.clone());
                }
            }
            tombs.into_iter().collect()
        };
        // Mutant S2: dọn RAM `<= D'` trước khi `commit` bền.
        if self.bugs.s2 {
            self.purge_data(stop);
        }
        // Cờ còn dựng khi process chết trong `commit`: `open_store` của incarnation sau đếm đó là một crash giữa commit.
        self.stats.committing.set(true);
        let res = self.engine.commit(&batch, stop).await;
        self.stats.committing.set(false);
        match res {
            Ok(()) => {
                StorageStats::bump(&self.stats.rtomb_deployed, deployed_rts);
                self.settle(stop);
                Ok(Flushed::Committed { d: stop, deployed })
            }
            Err(EngineError::NoSpace) => {
                StorageStats::bump(&self.stats.nospace_retry, 1);
                // Mutant S1: coi như đã bền (đặt `D`, dọn RAM) dù `commit` không xong.
                if self.bugs.s1 {
                    self.settle(stop);
                }
                Ok(Flushed::NoSpace)
            }
            Err(e) => Err(e),
        }
    }

    /// Sau `Ok` của `commit(.., d)`: dọn RAM `<= d` (điểm bền là `engine.durable_point()`, đã là `d`). Đồng bộ.
    ///
    /// Không cần hoãn dọn vì vé đọc: một đọc đang chạy dở khi flush chen vào đã giữ điểm bền cũ và sẽ làm lại hoặc `TooOld` (xem
    /// `Store::range`; `get` quyết định xong RAM trước khi `await`), nên không đọc nào còn dựa vào entry `<= d`.
    fn settle(&self, d: Version) {
        self.purge_data(d);
        self.rtombs.borrow_mut().retain(|(t, _)| *t > d);
        let mut batches = self.batches.borrow_mut();
        while batches.front().is_some_and(|v| *v <= d) {
            batches.pop_front();
        }
    }

    /// Bỏ entry RAM `<= d`.
    fn purge_data(&self, d: Version) {
        self.data.borrow_mut().retain(|_, vs| {
            vs.retain(|e| e.0 > d);
            !vs.is_empty()
        });
    }
}

/// Mở engine tại `PATH` (file mới nếu chưa có). `NoSpace` thì thử lại; `Corrupt`/`Io` thì `fatal`.
pub(super) async fn open_store<const E: u32>(
    stats: Rc<StorageStats>,
    bugs: BugFlags,
) -> Rc<Store<Engine<E>>> {
    loop {
        match Engine::<E>::open(PATH).await {
            Ok(e) => {
                StorageStats::bump(
                    &stats.crash_in_commit,
                    u64::from(stats.committing.replace(false)),
                );
                StorageStats::bump(&stats.restart_d, u64::from(e.durable_point() > 0));
                return Rc::new(Store::new(e, stats, bugs));
            }
            Err(EngineError::NoSpace) => sleep(PULL_RETRY).await,
            Err(e) => match fatal(e, &stats).await {},
        }
    }
}

/// Task flush: mỗi `FLUSH_EVERY`, commit tới khi hết gì để đẩy (nhiều commit nếu bị chia theo `DEPLOY_CAP`).
pub(super) async fn flush_loop<const E: u32>(store: Rc<Store<Engine<E>>>) {
    loop {
        let every = if vanta_rt::buggify!() {
            FLUSH_FAST_MIN
                + Duration::from_nanos(with_rng(Stream::App, |r| r.below(FLUSH_FAST_SPAN + 1)))
        } else {
            FLUSH_EVERY
        };
        sleep(every).await;
        loop {
            match store.flush_once().await {
                Ok(Flushed::Committed { .. }) => {}
                Ok(Flushed::Idle | Flushed::NoSpace) => break,
                Err(e) => match fatal(e, &store.stats).await {},
            }
        }
    }
}

/// Lỗi engine không phục hồi tại chỗ. `Corrupt`: M3a không có replica khác nên xoá file, `sync_dir`, rồi crash; lần khởi động sau mở file
/// rỗng và kéo log từ 0 (log còn đủ lịch sử). Mọi lỗi khác chỉ crash (engine tự `crash_self` khi `sync` lỗi; `Io` còn lại là process đã chết).
pub(super) async fn fatal(e: EngineError, stats: &StorageStats) -> Infallible {
    if matches!(e, EngineError::Corrupt { .. }) {
        // Chỉ đếm một lần dọn lại khi file đã thật sự biến mất và thư mục đã bền. `remove`/`sync_dir` lỗi thì vẫn `crash_self`: lần boot
        // sau `open` gặp lại `Corrupt` và thử xoá lại (số đếm không bị thổi phồng bởi lần xoá chưa xong).
        if disk::remove(PATH).is_ok() && disk::sync_dir().is_ok() {
            StorageStats::bump(&stats.corrupt_rebuild, 1);
        }
    }
    crash_self(format!("storage engine: {e:?}")).await
}
