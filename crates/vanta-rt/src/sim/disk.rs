//! API đĩa của sim: `File` + `disk::{open, rename, remove, list, sync_dir}`. Hợp đồng: `docs/disk-contract.md`.
//!
//! `read_at`/`write_at`/`sync` là op bất đồng bộ trong bảng backend (nộp ở lần poll đầu tiên). Metadata và
//! `set_len`/`len` đồng bộ, hiệu lực ngay (backend real gọi syscall đồng bộ: phase 04).
use std::future::Future;
use std::panic::Location;

use vanta_io::{IoBuf, IoError, IoResult, MachineId};

use super::FaultKind;
use super::faults;
use super::store::FileId;
use super::{
    DiskIo, Done, Event, Op, OpFut, OpKind, TAG_DISK_DONE, TAG_DISK_META, TAG_DISK_SUBMIT, alive,
};
use crate::Stream;
use crate::exec::{Executor, cur};
use crate::time::Duration;

// Trễ hoàn tất = base + đều trong [0, jitter) từ `Stream::Disk`. Phần jitter chính là thứ làm các write đang bay
// hoàn tất theo thứ tự bất kỳ (hợp đồng). Đuôi dài (`FaultConfig::tail_ppm`) nhân thêm ở `issue`.
const READ_LAT: (Duration, Duration) = (Duration::from_micros(50), Duration::from_micros(50));
const WRITE_LAT: (Duration, Duration) = crate::simtypes::DISK_WRITE_LAT;
const SYNC_LAT: (Duration, Duration) = (Duration::from_micros(500), Duration::from_micros(500));

/// File trên đĩa của một machine. Không `Clone`; chia sẻ bằng `Rc` nếu cần. Drop trả handle: file đã bị `remove` bền
/// vững mà không còn handle nào thì đĩa giải phóng dữ liệu (`store::Disk::release`).
pub struct File {
    machine: MachineId,
    id: FileId,
}

impl Drop for File {
    fn drop(&mut self) {
        // Ngoài executor (teardown) hoặc `bk` đang mượn: bỏ qua, chỉ chậm giải phóng RAM của một file.
        crate::exec::try_cur(|e| {
            if let Ok(mut w) = e.bk().try_borrow_mut() {
                w.machines[self.machine.0 as usize].disk.release(self.id);
            }
        });
    }
}

impl File {
    /// Đọc tối đa `buf.len()` byte tại `off` (trạng thái nhìn thấy lúc op HOÀN TẤT); trả số byte đọc được.
    #[track_caller]
    pub fn read_at(&self, buf: IoBuf, off: u64) -> impl Future<Output = (IoResult<usize>, IoBuf)> {
        self.submit(DiskIo::Read { off }, buf, READ_LAT, Location::caller())
    }

    /// Ghi `buf` tại `off`. Hoàn tất ⇒ nhìn thấy ngay, CHƯA bền vững. Trả `buf.len()`.
    #[track_caller]
    pub fn write_at(&self, buf: IoBuf, off: u64) -> impl Future<Output = (IoResult<usize>, IoBuf)> {
        self.submit(DiskIo::Write { off }, buf, WRITE_LAT, Location::caller())
    }

    /// Hoàn tất ⇒ mọi write của file này đã hoàn tất TRƯỚC khi sync bắt đầu (và size) trở nên bền vững.
    /// Lỗi ⇒ caller PHẢI crash process (`docs/disk-contract.md`).
    #[track_caller]
    pub fn sync(&self) -> impl Future<Output = IoResult<()>> {
        let fut = self.submit(
            DiskIo::Sync { upto: 0 },
            IoBuf::zeroed(0),
            SYNC_LAT,
            Location::caller(),
        );
        async move { fut.await.0.map(|_| ()) }
    }

    /// Kích thước nhìn thấy. Đồng bộ.
    pub fn len(&self) -> IoResult<u64> {
        cur(|e| {
            alive(e)?;
            Ok(e.bk().borrow().machines[self.machine.0 as usize]
                .disk
                .len(self.id))
        })
    }

    /// Đổi kích thước (cắt hoặc nối dài bằng số 0). Bền vững chỉ sau `sync`. Đồng bộ.
    pub fn set_len(&self, len: u64) -> IoResult<()> {
        cur(|e| {
            alive(e)?;
            let who = e.caller();
            e.event(TAG_DISK_META, 10, len);
            let mut w = e.bk().borrow_mut();
            let disk = &mut w.machines[self.machine.0 as usize].disk;
            if !disk.fits(self.id, len) {
                e.event(TAG_DISK_META, 11, len);
                return Err(IoError::NoSpace);
            }
            disk.set_len(self.id, len, who);
            Ok(())
        })
    }

    pub fn is_empty(&self) -> IoResult<bool> {
        self.len().map(|n| n == 0)
    }

    async fn submit(
        &self,
        io: DiskIo,
        buf: IoBuf,
        lat: (Duration, Duration),
        loc: &'static Location<'static>,
    ) -> (IoResult<usize>, IoBuf) {
        let id = match cur(|e| self.issue(e, io, buf, lat)) {
            Ok(id) => id,
            Err((err, buf)) => return (Err(err), buf),
        };
        match (OpFut { id, loc }).await {
            Done::Buf(r, b) => (r, b),
            Done::Conn(_) => unreachable!("disk op completed as connect"),
        }
    }

    /// Nộp op: kiểm sống (`Err(Dead)` ⇒ không có hiệu ứng, trả lại buffer), ghi digest, hẹn hoàn tất.
    fn issue(
        &self,
        e: &Executor,
        mut io: DiskIo,
        buf: IoBuf,
        (base, jitter): (Duration, Duration),
    ) -> Result<u64, (IoError, IoBuf)> {
        if let Err(err) = alive(e) {
            return Err((err, buf));
        }
        let who = e.caller();
        let (epoch, tail_ppm) = {
            let w = e.bk().borrow();
            let m = &w.machines[self.machine.0 as usize];
            if !m.up || !m.disk.exists(self.id) {
                return Err((IoError::Dead, buf));
            }
            if let DiskIo::Sync { upto } = &mut io {
                *upto = m.disk.next_seq();
            }
            (m.epoch, w.faults.tail())
        };
        match io {
            DiskIo::Read { off } => e.event(TAG_DISK_SUBMIT, off, buf.len() as u64),
            DiskIo::Write { off } => e.event_bytes(TAG_DISK_SUBMIT, off, &buf),
            DiskIo::Sync { .. } => e.event(TAG_DISK_SUBMIT, u64::MAX, self.id as u64),
        }
        let delay = faults::tail_latency(
            e,
            Stream::Disk,
            base + Duration::from_nanos(e.with_rng(Stream::Disk, |r| r.below(jitter.as_nanos()))),
            tail_ppm,
        );
        let id = e.bk().borrow_mut().insert_op(Op {
            kind: OpKind::Disk {
                machine: self.machine,
                file: self.id,
                epoch,
                who,
                io,
                zombied: false,
            },
            buf: Some(buf),
            waker: None,
            abandoned: false,
            scheduled: true,
            done: None,
        });
        e.schedule_backend(delay, Event::DiskDone(id));
        Ok(id)
    }
}

/// Op đĩa hoàn tất (timer `Backend`). Tác động lên đĩa xảy ra ở đây, KHÔNG phụ thuộc process còn sống hay không:
/// write của process đã crash vẫn đáp xuống (kèm `who` cũ). Chỉ mất điện (đổi `epoch`) mới làm op biến mất.
/// Fault tại đây: zombie write (hoãn write mồ côi để nó đáp xuống sau restart) và `sync` trả lỗi.
pub(crate) fn complete(e: &Executor, id: u64) {
    if let Some(delay) = zombie_delay(e, id) {
        e.schedule_backend(delay, Event::DiskDone(id));
        return;
    }
    let waker = {
        let mut w = e.bk().borrow_mut();
        let w = &mut *w;
        let f = w.faults;
        let op = w.ops.get_mut(&id).expect("scheduled op exists");
        let mut buf = op.buf.take().expect("disk op owns its buffer");
        let OpKind::Disk {
            machine,
            file,
            epoch,
            who,
            io,
            ..
        } = op.kind
        else {
            unreachable!("DiskDone for a non-disk op")
        };
        let m = &mut w.machines[machine.0 as usize];
        let res = if m.epoch != epoch {
            // Mất điện giữa chừng: op chưa hoàn tất thì không để lại gì trên đĩa.
            Err(IoError::Dead)
        } else {
            match io {
                DiskIo::Read { off } => {
                    if m.disk.lse_hit(file, off, buf.len() as u64) {
                        // Lỗi sector tiềm ẩn: không trả byte nào.
                        e.event(TAG_DISK_DONE, off, u64::from(EIO.unsigned_abs()) << 32);
                        Err(IoError::Io(EIO))
                    } else {
                        let n = m.disk.read(file, off, &mut buf);
                        e.event_bytes(TAG_DISK_DONE, off, &buf[..n]);
                        Ok(n)
                    }
                }
                DiskIo::Write { off } => {
                    let len = buf.len() as u64;
                    if !m.disk.fits(file, off + len) {
                        // Đĩa đầy: từ chối đồng bộ, không byte nào được ghi.
                        e.event(TAG_DISK_DONE, off, u64::MAX - len);
                        Err(IoError::NoSpace)
                    } else {
                        // Chỉ write thật sự đáp xuống mới là zombie (write bị từ chối `NoSpace` không để lại gì).
                        if f.enabled && e.incarnation(who.0) != who.1 {
                            faults::fault(
                                e,
                                FaultKind::ZombieWrite,
                                u64::from(who.0.as_u32()),
                                off,
                            );
                        }
                        match faults::misdirect_target(e, &f, &m.disk, file, off, len) {
                            Some(to) => {
                                if m.disk.write_misdirected(file, off, to, &buf, who) {
                                    faults::fault(e, FaultKind::MisdirectedWrite, off, to);
                                }
                            }
                            None => m.disk.write(file, off, &buf, who),
                        }
                        e.event(TAG_DISK_DONE, off, len);
                        Ok(buf.len())
                    }
                }
                DiskIo::Sync { upto } => {
                    if f.enabled && faults::roll(e, Stream::Disk, f.sync_error_ppm) {
                        // Lỗi sync = lỗi chết: write chưa bền vững của file mất (`disk-contract.md`).
                        m.disk.discard(file, upto);
                        faults::fault(e, FaultKind::SyncError, file as u64, upto);
                        Err(IoError::Io(EIO))
                    } else {
                        m.disk.flush(file, upto);
                        e.event(TAG_DISK_DONE, u64::MAX, upto);
                        Ok(0)
                    }
                }
            }
        };
        if op.abandoned {
            w.ops.remove(&id); // buffer thu hồi ở đây
            None
        } else {
            op.done = Some(Done::Buf(res, buf));
            op.waker.take()
        }
    };
    if let Some(w) = waker {
        w.wake();
    }
}

/// errno của `sync` lỗi do fault.
const EIO: i32 = 5;

/// Zombie write: write mà một incarnation đã chết phát ra (process chưa restart, hoặc đã restart) tới hạn hoàn
/// tất. Với xác suất `zombie_ppm` nó bị hoãn thêm `[1, zombie_delay_max]` ns (mỗi op rút một lần) để có thể đáp xuống SAU restart, đè lên việc
/// recovery của incarnation mới. Trả `Some(trễ thêm)` nếu phải hẹn lại.
fn zombie_delay(e: &Executor, id: u64) -> Option<Duration> {
    let (f, who) = {
        let mut w = e.bk().borrow_mut();
        let f = w.faults;
        if !f.enabled || f.zombie_ppm == 0 {
            return None;
        }
        let op = w.ops.get_mut(&id)?;
        let OpKind::Disk {
            machine,
            epoch,
            who,
            io: DiskIo::Write { .. },
            zombied,
            ..
        } = &mut op.kind
        else {
            return None;
        };
        if *zombied {
            return None;
        }
        let (machine, epoch, who) = (*machine, *epoch, *who);
        // Chỉ op mồ côi (incarnation đã chết, hoặc đã bị incarnation mới thay) mới đáng hoãn.
        if e.alive(who.0) && e.incarnation(who.0) == who.1 {
            return None;
        }
        *zombied = true;
        if w.machines[machine.0 as usize].epoch != epoch {
            return None; // mất điện: op sẽ biến mất, không còn gì để hoãn
        }
        (f, who)
    };
    if !faults::roll(e, Stream::Disk, f.zombie_ppm) {
        return None;
    }
    let extra = 1 + e.with_rng(Stream::Disk, |r| {
        r.below(f.zombie_delay_max.as_nanos().max(1))
    });
    e.event(TAG_DISK_META, 20, u64::from(who.0.as_u32()) << 32 | extra);
    Some(Duration::from_nanos(extra))
}

// ---------------------------------------------------------------- metadata (đồng bộ)

fn meta<R>(
    code: u64,
    path: &str,
    f: impl FnOnce(&mut super::store::Disk, MachineId) -> IoResult<R>,
) -> IoResult<R> {
    cur(|e| {
        alive(e)?;
        let m = e.process_machine(e.caller().0);
        e.event_bytes(TAG_DISK_META, code, path.as_bytes());
        f(&mut e.bk().borrow_mut().machines[m.0 as usize].disk, m)
    })
}

/// Mở file trong thư mục (phẳng) của machine. `create`: tạo nếu chưa có. Tạo chỉ bền vững sau `sync_dir`.
pub fn open(path: &str, create: bool) -> IoResult<File> {
    meta(1, path, |d, machine| {
        let id = d.open(path, create)?;
        d.acquire(id);
        Ok(File { machine, id })
    })
}

/// Đổi tên (ghi đè đích nếu có). Bền vững sau `sync_dir`.
pub fn rename(from: &str, to: &str) -> IoResult<()> {
    meta(2, from, |d, _| d.rename(from, to))
}

/// Xoá tên khỏi thư mục. Bền vững sau `sync_dir`. File đang mở vẫn dùng được.
pub fn remove(path: &str) -> IoResult<()> {
    meta(3, path, |d, _| d.remove(path))
}

/// Tên đang nhìn thấy, theo thứ tự từ điển.
pub fn list() -> IoResult<Vec<String>> {
    meta(4, "", |d, _| Ok(d.list()))
}

/// Mọi thay đổi thư mục đã làm trở nên bền vững.
pub fn sync_dir() -> IoResult<()> {
    meta(5, "", |d, _| {
        d.sync_dir();
        Ok(())
    })
}
