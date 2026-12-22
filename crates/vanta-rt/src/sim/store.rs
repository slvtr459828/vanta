//! Cấu trúc dữ liệu đĩa sim (thuần, không biết executor). Hợp đồng ngữ nghĩa: `docs/disk-contract.md`.
//!
//! Layout (b) theo số đo spike (plan.md, "Số đo spike"): mỗi file là ảnh `durable: Vec<u8>` liền mạch + danh sách
//! `pending` theo THỨ TỰ HOÀN TẤT (COW overlay). Metadata (thư mục) cũng có hai lớp: `dir` bền vững + `dir_pending`.
//!
//! Một write chỉ vào đây khi nó HOÀN TẤT (các write đang bay nằm ở bảng op của backend, chưa ảnh hưởng gì).
//! Kích thước file là phần tử của danh sách pending như mọi thứ khác (`SetLen`), nên "kích thước chỉ bền vững
//! sau sync" rơi ra từ cùng một cơ chế với dữ liệu.
use std::collections::{BTreeMap, BTreeSet};

use vanta_io::{IoError, IoResult};

use crate::exec::ProcessId;
use crate::simtypes::{BadReason, BadSector};

pub(crate) type FileId = usize;
/// `(process, incarnation)` đã phát ra write. Giữ lại để write "zombie" quan sát được (phase 05).
pub(crate) type Who = (ProcessId, u32);

#[derive(Debug)]
pub(crate) enum PendingKind {
    Write { off: u64, data: Vec<u8> },
    SetLen(u64),
}

#[derive(Debug)]
pub(crate) struct PendingOp {
    /// Số thứ tự hoàn tất, tăng dần toàn đĩa. `sync` chốt một mốc `upto` lúc BẮT ĐẦU.
    pub(crate) seq: u64,
    pub(crate) kind: PendingKind,
    pub(crate) who: Who,
}

#[derive(Debug)]
pub(crate) enum DirOp {
    Create(String, FileId),
    Rename(String, String),
    Remove(String),
}

/// Một dấu hỏng của sổ fault (`docs/fault-model.md`, "Sổ fault"): sector `sector` (chỉ số theo `unit`) đang giữ dữ liệu
/// hỏng vì `reason`. `origin` = `seq` của op pending đã đặt dữ liệu đó lên đĩa (misdirect, xé), `0` = đã nằm trong ảnh
/// bền vững (bit rot, LSE, hoặc op đã sync). Dấu có `origin` mất theo op đó (sync lỗi, crash làm mất write); một write
/// phủ TRỌN sector với `seq > origin` che dấu (xem `Disk::shadowed`, `shadow`). Sổ chỉ quan sát: không rút số ngẫu nhiên.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Mark {
    sector: u64,
    reason: BadReason,
    origin: u64,
}

#[derive(Default)]
struct FileData {
    durable: Vec<u8>,
    pending: Vec<PendingOp>,
    /// Độ dài nhìn thấy = durable + mọi pending. Giữ sẵn để `len()`/write nối dài không phải gấp lại.
    vis_len: u64,
    /// Ảnh bền vững đã bị `flip_bit` ít nhất một lần (chỉ để checker quan sát, không vào digest).
    flipped: bool,
    /// Số `File` đang mở file này (`acquire`/`release`): `remove` không ảnh hưởng handle đang mở (`docs/disk-contract.md`).
    handles: u32,
    /// Đã giải phóng (không tên nào còn trỏ tới và không handle nào): dữ liệu bỏ, write tới muộn của op đang bay bị bỏ.
    freed: bool,
    /// Tên bắt đầu bằng `Disk::scope`: chỉ file trong phạm vi bị fault đĩa mới (LSE, misdirect, đầy) và có sổ fault.
    scoped: bool,
    /// Sổ fault của file. Rỗng (không cấp phát) khi file ngoài phạm vi.
    marks: BTreeSet<Mark>,
}

pub(crate) struct Disk {
    unit: u64,
    files: Vec<FileData>,
    dir: BTreeMap<String, FileId>,
    dir_pending: Vec<DirOp>,
    seq: u64,
    /// `FaultConfig::disk_fault_prefix`: rỗng = không file nào trong phạm vi.
    scope: &'static str,
    /// Đĩa đầy (`FaultKind::DiskFull`): tổng `vis_len` của file trong phạm vi không được vượt giá trị này. `None` = vô hạn.
    quota: Option<u64>,
}

/// Áp các op theo thứ tự lên ảnh bền vững. `survives(op, piece)` quyết định từng MẢNH của op sống hay mất:
/// `Write` bị chia ở các ranh giới `unit` TUYỆT ĐỐI của offset file (piece = chỉ số mảnh trong op); `SetLen` là
/// một mảnh (piece 0). Kết quả của mỗi sector = bản sống SAU CÙNG, nếu không có thì giá trị bền vững cũ.
/// Độ dài cuối = độ dài của `SetLen` sống cuối (hoặc độ dài durable); dữ liệu của write sống nhưng nằm quá độ
/// dài đó bị cắt (kích thước chỉ bền vững khi chính `SetLen` sống).
/// `sync` dùng `|_, _| true`; crash máy dùng chính sách mất dữ liệu.
/// `marks` (`Some` khi file trong phạm vi fault): cập nhật sổ fault theo cùng kết quả sống/mất, không rút gì thêm.
fn fold_durable(
    durable: &mut Vec<u8>,
    unit: u64,
    ops: &[PendingOp],
    survives: &mut impl FnMut(&PendingOp, usize) -> bool,
    mut marks: Option<&mut BTreeSet<Mark>>,
) {
    let mut len = durable.len();
    for op in ops {
        match &op.kind {
            PendingKind::SetLen(n) => {
                if survives(op, 0) {
                    len = *n as usize;
                    durable.resize(len, 0);
                    if let Some(m) = marks.as_deref_mut() {
                        m.retain(|k| !(k.origin < op.seq && k.sector * unit >= *n));
                    }
                }
            }
            PendingKind::Write { off, data } => {
                let end = *off + data.len() as u64;
                let (mut pos, mut piece) = (*off, 0);
                let (mut kept, mut lost) = (0u32, 0u32);
                while pos < end {
                    let stop = ((pos / unit + 1) * unit).min(end);
                    if survives(op, piece) {
                        kept += 1;
                        if (durable.len() as u64) < stop {
                            durable.resize(stop as usize, 0);
                        }
                        durable[pos as usize..stop as usize]
                            .copy_from_slice(&data[(pos - off) as usize..(stop - off) as usize]);
                        if let Some(m) = marks.as_deref_mut() {
                            shadow(m, unit, pos, stop, op.seq);
                        }
                    } else {
                        lost += 1;
                        if let Some(m) = marks.as_deref_mut() {
                            // Mảnh mất: sector nạn nhân của misdirect không nhận dữ liệu sai nữa.
                            let s = pos / unit;
                            m.retain(|k| {
                                !(k.origin == op.seq
                                    && k.reason == BadReason::MisdirectVictim
                                    && k.sector == s)
                            });
                        }
                    }
                    pos = stop;
                    piece += 1;
                }
                if let Some(m) = marks.as_deref_mut() {
                    if kept == 0 {
                        m.retain(|k| k.origin != op.seq); // write mất hẳn: không hỏng gì
                    } else if lost > 0 {
                        // Trade-off: đánh dấu CẢ extent của write xé, kể cả sector đã đáp trọn vẹn. Sổ lỏng hơn thực tế
                        // (oracle chấp nhận `Corrupt` ở sector lành của write xé), không sai: xét lại nếu oracle cần phân biệt
                        // sector nào đã mất.
                        mark_range(m, unit, *off, end, BadReason::Torn, op.seq);
                    }
                }
            }
        }
    }
    durable.resize(len, 0);
}

/// Write phủ trọn sector `[pos, stop)` (đúng một sector, căn `unit`) che mọi dấu cũ hơn (`origin < seq`) của sector đó.
/// Trade-off: sector CUỐI của file dài không bội `unit` không bao giờ được phủ trọn bằng một write nằm trong file, nên LSE
/// ở đó không xoá được bằng ghi phần đuôi. Engine chỉ ghi page 4096 căn nên file luôn bội sector và không chạm trường hợp
/// này; xét lại khi có thành phần ghi đuôi lẻ (log, WAL) vào phạm vi fault đĩa.
fn shadow(marks: &mut BTreeSet<Mark>, unit: u64, pos: u64, stop: u64, seq: u64) {
    if !marks.is_empty() && pos.is_multiple_of(unit) && stop - pos == unit {
        let s = pos / unit;
        marks.retain(|k| !(k.sector == s && k.origin < seq));
    }
}

/// Đánh dấu mọi sector chạm tới bởi `[off, end)`.
fn mark_range(
    marks: &mut BTreeSet<Mark>,
    unit: u64,
    off: u64,
    end: u64,
    reason: BadReason,
    origin: u64,
) {
    for sector in off / unit..=(end - 1) / unit {
        marks.insert(Mark {
            sector,
            reason,
            origin,
        });
    }
}

/// Dấu có `origin` trong `(0, below)` trở thành dấu của ảnh bền vững (op của chúng đã sync hoặc đã sống qua crash).
fn promote(marks: &mut BTreeSet<Mark>, below: u64) {
    if marks.iter().any(|k| k.origin != 0 && k.origin < below) {
        *marks = std::mem::take(marks)
            .into_iter()
            .map(|k| {
                if k.origin != 0 && k.origin < below {
                    Mark { origin: 0, ..k }
                } else {
                    k
                }
            })
            .collect();
    }
}

/// Áp một thay đổi thư mục lên `dir` bền vững. Trả file bị mất tên vì nó (xoá, hoặc bị ghi đè): ứng viên giải phóng.
fn apply_dir(dir: &mut BTreeMap<String, FileId>, op: &DirOp) -> Option<FileId> {
    match op {
        DirOp::Create(n, id) => dir.insert(n.clone(), *id).filter(|old| old != id),
        DirOp::Remove(n) => dir.remove(n),
        DirOp::Rename(a, b) => {
            let id = dir.remove(a)?;
            dir.insert(b.clone(), id).filter(|old| *old != id)
        }
    }
}

impl Disk {
    pub(crate) fn new(unit: usize) -> Self {
        assert!(unit > 0, "disk atomic unit must be > 0");
        Disk {
            unit: unit as u64,
            files: Vec::new(),
            dir: BTreeMap::new(),
            dir_pending: Vec::new(),
            seq: 0,
            scope: "",
            quota: None,
        }
    }

    pub(crate) fn in_scope(&self, f: FileId) -> bool {
        self.files[f].scoped
    }

    /// Đặt phạm vi fault đĩa mới (`FaultConfig::disk_fault_prefix`) và tính lại file nào nằm trong đó.
    pub(crate) fn set_scope(&mut self, prefix: &'static str) {
        if self.scope == prefix {
            return;
        }
        self.scope = prefix;
        self.refresh_scope();
    }

    /// `scoped` của mỗi file = có tên đang nhìn thấy bắt đầu bằng `scope` (rỗng: không file nào).
    /// Trade-off: sổ chỉ ghi từ lúc file vào phạm vi; fault xảy ra trước đó (file tạo ngoài tiền tố rồi `rename` vào) không
    /// có trong sổ. Engine tạo `eng-btree` ngay trong phạm vi và không rename vào; xét lại nếu có thành phần làm vậy.
    fn refresh_scope(&mut self) {
        for fd in &mut self.files {
            fd.scoped = false;
        }
        if self.scope.is_empty() {
            return;
        }
        for (name, id) in self.visible_dir() {
            if name.starts_with(self.scope) {
                self.files[id].scoped = true;
            }
        }
    }

    pub(crate) fn unit(&self) -> usize {
        self.unit as usize
    }

    /// Mốc cho một `sync` bắt đầu bây giờ: mọi op `pending` hiện có (đã hoàn tất) có `seq < mốc`, mọi op hoàn
    /// tất sau đó có `seq >= mốc`.
    pub(crate) fn next_seq(&self) -> u64 {
        self.seq + 1
    }

    // ---- metadata (đồng bộ, hiệu lực ngay trong lớp pending; bền vững khi `sync_dir`)

    fn visible_dir(&self) -> BTreeMap<String, FileId> {
        let mut d = self.dir.clone();
        for op in &self.dir_pending {
            apply_dir(&mut d, op);
        }
        d
    }

    pub(crate) fn open(&mut self, path: &str, create: bool) -> IoResult<FileId> {
        if let Some(id) = self.visible_dir().get(path) {
            return Ok(*id);
        }
        if !create {
            return Err(IoError::NotFound);
        }
        let id = self.files.len();
        self.files.push(FileData {
            scoped: !self.scope.is_empty() && path.starts_with(self.scope),
            ..FileData::default()
        });
        self.dir_pending.push(DirOp::Create(path.to_owned(), id));
        Ok(id)
    }

    pub(crate) fn rename(&mut self, from: &str, to: &str) -> IoResult<()> {
        if !self.visible_dir().contains_key(from) {
            return Err(IoError::NotFound);
        }
        if from != to {
            self.dir_pending
                .push(DirOp::Rename(from.to_owned(), to.to_owned()));
            if !self.scope.is_empty() {
                self.refresh_scope();
            }
        }
        Ok(())
    }

    pub(crate) fn remove(&mut self, path: &str) -> IoResult<()> {
        if !self.visible_dir().contains_key(path) {
            return Err(IoError::NotFound);
        }
        self.dir_pending.push(DirOp::Remove(path.to_owned()));
        if !self.scope.is_empty() {
            // Như `unlink` thật: dung lượng trả ngay, không đợi `sync_dir` hay crash. File hết tên nhìn thấy thì rời phạm
            // vi (không tính vào `scoped_used`); crash làm `Remove` mất thì `crash` tính lại phạm vi và nó trở về.
            self.refresh_scope();
        }
        Ok(())
    }

    pub(crate) fn list(&self) -> Vec<String> {
        self.visible_dir().into_keys().collect()
    }

    pub(crate) fn sync_dir(&mut self) {
        let mut displaced = Vec::new();
        for op in std::mem::take(&mut self.dir_pending) {
            displaced.extend(apply_dir(&mut self.dir, &op));
        }
        for f in displaced {
            self.reap(f);
        }
    }

    pub(crate) fn lookup(&self, path: &str) -> Option<FileId> {
        self.visible_dir().get(path).copied()
    }

    // ---- vòng đời FileData: giải phóng khi không còn tên bền vững nào, không tên pending nào và không handle nào. Logs
    // `Retire` xoá segment liên tục và recovery tạo file mới liên tục; không giải phóng thì RAM đĩa sim chỉ tăng.

    pub(crate) fn acquire(&mut self, f: FileId) {
        self.files[f].handles += 1;
    }

    pub(crate) fn release(&mut self, f: FileId) {
        self.files[f].handles -= 1;
        self.reap(f);
    }

    /// Giải phóng `f` nếu không còn gì trỏ tới nó. Tên pending (`Create`) vẫn giữ file: crash có thể làm nó sống lại hoặc
    /// mất; `Remove` pending cũng chưa tính vì tên bền vững vẫn còn trong `dir`.
    fn reap(&mut self, f: FileId) {
        let fd = &self.files[f];
        if fd.freed
            || fd.handles > 0
            || self.dir.values().any(|id| *id == f)
            || self
                .dir_pending
                .iter()
                .any(|op| matches!(op, DirOp::Create(_, id) if *id == f))
        {
            return;
        }
        self.files[f] = FileData {
            freed: true,
            ..FileData::default()
        };
    }

    /// Số file còn giữ dữ liệu (chưa giải phóng): test RAM không phình.
    #[cfg(test)]
    pub(crate) fn live_files(&self) -> usize {
        self.files.iter().filter(|f| !f.freed).count()
    }

    // ---- dữ liệu

    pub(crate) fn len(&self, f: FileId) -> u64 {
        self.files[f].vis_len
    }

    pub(crate) fn exists(&self, f: FileId) -> bool {
        f < self.files.len()
    }

    /// Một write HOÀN TẤT: vào danh sách pending (kèm `SetLen` nếu nối dài), nhìn thấy ngay.
    pub(crate) fn write(&mut self, f: FileId, off: u64, data: &[u8], who: Who) {
        if data.is_empty() || self.files[f].freed {
            return; // write tới muộn của op đang bay vào file đã giải phóng: không ai đọc được nữa
        }
        let end = off + data.len() as u64;
        if end > self.files[f].vis_len {
            self.set_len(f, end, who);
        }
        self.push_write(f, off, data, who);
    }

    /// Write bị chuyển hướng: file dài ra như write đúng chỗ (kích thước là metadata, không đi lạc), nhưng dữ liệu đáp xuống
    /// `actual`. Đích đúng giữ dữ liệu cũ, chỗ đáp bị đè; sổ fault ghi cả hai (`MisdirectTarget`/`MisdirectVictim`).
    /// Chỉ gọi cho file trong phạm vi. Trả `false` (không làm gì) khi write rỗng hoặc file đã giải phóng: người gọi không
    /// đếm fault.
    pub(crate) fn write_misdirected(
        &mut self,
        f: FileId,
        intended: u64,
        actual: u64,
        data: &[u8],
        who: Who,
    ) -> bool {
        if data.is_empty() || self.files[f].freed {
            return false;
        }
        let len = data.len() as u64;
        if intended + len > self.files[f].vis_len {
            self.set_len(f, intended + len, who);
        }
        let seq = self.push_write(f, actual, data, who);
        let (unit, marks) = (self.unit, &mut self.files[f].marks);
        mark_range(
            marks,
            unit,
            intended,
            intended + len,
            BadReason::MisdirectTarget,
            seq,
        );
        mark_range(
            marks,
            unit,
            actual,
            actual + len,
            BadReason::MisdirectVictim,
            seq,
        );
        true
    }

    fn push_write(&mut self, f: FileId, off: u64, data: &[u8], who: Who) -> u64 {
        let seq = self.take_seq();
        self.files[f].pending.push(PendingOp {
            seq,
            kind: PendingKind::Write {
                off,
                data: data.to_vec(),
            },
            who,
        });
        seq
    }

    pub(crate) fn set_len(&mut self, f: FileId, n: u64, who: Who) {
        if self.files[f].freed {
            return;
        }
        let seq = self.take_seq();
        let fd = &mut self.files[f];
        fd.vis_len = n;
        fd.pending.push(PendingOp {
            seq,
            kind: PendingKind::SetLen(n),
            who,
        });
    }

    fn take_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// Đọc trạng thái nhìn thấy (durable + pending theo thứ tự hoàn tất). Trả số byte hợp lệ trong `buf`.
    pub(crate) fn read(&self, f: FileId, off: u64, buf: &mut [u8]) -> usize {
        let fd = &self.files[f];
        let win_end = off + buf.len() as u64;
        buf.fill(0);
        let copy = |buf: &mut [u8], at: u64, src: &[u8]| {
            let (a, b) = (at.max(off), (at + src.len() as u64).min(win_end));
            if a < b {
                buf[(a - off) as usize..(b - off) as usize]
                    .copy_from_slice(&src[(a - at) as usize..(b - at) as usize]);
            }
        };
        let mut cur_len = fd.durable.len() as u64;
        copy(buf, 0, &fd.durable);
        for op in &fd.pending {
            match &op.kind {
                PendingKind::SetLen(n) => {
                    if *n < cur_len && *n < win_end {
                        buf[(*n).max(off) as usize - off as usize..].fill(0);
                    }
                    cur_len = *n;
                }
                PendingKind::Write { off: o, data } => copy(buf, *o, data),
            }
        }
        (cur_len.saturating_sub(off)).min(buf.len() as u64) as usize
    }

    // ---- đĩa đầy và lỗi sector tiềm ẩn

    /// Tổng byte nhìn thấy của file trong phạm vi.
    pub(crate) fn scoped_used(&self) -> u64 {
        self.files
            .iter()
            .filter(|fd| fd.scoped)
            .map(|fd| fd.vis_len)
            .sum()
    }

    pub(crate) fn quota(&self) -> Option<u64> {
        self.quota
    }

    pub(crate) fn set_quota(&mut self, q: Option<u64>) {
        self.quota = q;
    }

    /// File `f` dài `new_len` có còn vừa dung lượng không? Thu nhỏ, file ngoài phạm vi, hay không có hạn mức thì luôn vừa.
    pub(crate) fn fits(&self, f: FileId, new_len: u64) -> bool {
        let fd = &self.files[f];
        match self.quota {
            Some(q) if fd.scoped && new_len > fd.vis_len => {
                self.scoped_used() - fd.vis_len + new_len <= q
            }
            _ => true,
        }
    }

    /// Đánh dấu sector `sector` của ảnh bền vững là LSE.
    pub(crate) fn mark_lse(&mut self, f: FileId, sector: u64) {
        self.files[f].marks.insert(Mark {
            sector,
            reason: BadReason::Lse,
            origin: 0,
        });
    }

    /// `read(f, off, len)` có chạm sector LSE còn sống trong phần nằm trong file không?
    pub(crate) fn lse_hit(&self, f: FileId, off: u64, len: u64) -> bool {
        let hi = (off + len).min(self.files[f].vis_len);
        off < hi && self.damaged(f, off, hi, Some(BadReason::Lse))
    }

    /// `sync` của file hoàn tất: mọi op pending có `seq < upto` thành bền vững (chúng là một tiền tố).
    pub(crate) fn flush(&mut self, f: FileId, upto: u64) {
        let unit = self.unit;
        let fd = &mut self.files[f];
        let n = fd.pending.partition_point(|o| o.seq < upto);
        let ops: Vec<PendingOp> = fd.pending.drain(..n).collect();
        let track = fd.scoped || !fd.marks.is_empty();
        fold_durable(
            &mut fd.durable,
            unit,
            &ops,
            &mut |_, _| true,
            track.then_some(&mut fd.marks),
        );
        promote(&mut fd.marks, upto);
    }

    /// `sync` LỖI: mọi op pending có `seq < upto` của file bị MẤT (không bao giờ bền vững, `read` không còn thấy;
    /// `docs/disk-contract.md`, "Lỗi sync = lỗi chết"). Op hoàn tất sau mốc `upto` ở lại. Retry `sync` sau đó trả Ok
    /// mà không chốt gì: chính là cái bẫy fsyncgate mà bug B5 dẫm vào.
    pub(crate) fn discard(&mut self, f: FileId, upto: u64) {
        let fd = &mut self.files[f];
        let n = fd.pending.partition_point(|o| o.seq < upto);
        fd.pending.drain(..n);
        fd.marks.retain(|k| k.origin == 0 || k.origin >= upto); // op của dấu đã bị bỏ
        fd.vis_len = fd
            .pending
            .iter()
            .fold(fd.durable.len() as u64, |len, o| match o.kind {
                PendingKind::SetLen(n) => n,
                PendingKind::Write { .. } => len,
            });
    }

    /// Số file đã cấp (FileId = `0..file_count()`), kể cả file chưa có tên bền vững.
    pub(crate) fn file_count(&self) -> usize {
        self.files.len()
    }

    /// Kích thước ảnh bền vững của file.
    pub(crate) fn durable_len(&self, f: FileId) -> u64 {
        self.files[f].durable.len() as u64
    }

    /// Lật một bit của ảnh bền vững (bit rot). `byte < durable_len(f)`, `bit < 8`.
    pub(crate) fn flip_bit(&mut self, f: FileId, byte: u64, bit: u32) {
        let unit = self.unit;
        let fd = &mut self.files[f];
        fd.durable[byte as usize] ^= 1u8 << bit;
        fd.flipped = true;
        if fd.scoped {
            fd.marks.insert(Mark {
                sector: byte / unit,
                reason: BadReason::BitFlip,
                origin: 0,
            });
        }
    }

    /// File `path` đã từng bị lật bit lúc crash (xem `flip_bit`). Tên không tồn tại: `false`.
    pub(crate) fn is_flipped(&self, path: &str) -> bool {
        self.lookup(path).is_some_and(|f| self.files[f].flipped)
    }

    /// Mất điện. Mọi thứ chưa bền vững đi qua chính sách: `data_survives(op, piece)` cho từng mảnh dữ liệu/size,
    /// `dir_survives(op)` cho từng thay đổi thư mục. Sim không lỗi: cả hai luôn `false` (mất hết). Phase 05 cắm
    /// vào đây chính sách ngẫu nhiên (tập con sector, xé), không đổi gì khác.
    pub(crate) fn crash(
        &mut self,
        mut data_survives: impl FnMut(&PendingOp, usize) -> bool,
        mut dir_survives: impl FnMut(&DirOp) -> bool,
    ) {
        let unit = self.unit;
        for fd in &mut self.files {
            let ops = std::mem::take(&mut fd.pending);
            let track = fd.scoped || !fd.marks.is_empty();
            fold_durable(
                &mut fd.durable,
                unit,
                &ops,
                &mut data_survives,
                track.then_some(&mut fd.marks),
            );
            promote(&mut fd.marks, u64::MAX);
            fd.vis_len = fd.durable.len() as u64;
        }
        // File bị mất tên vì thay đổi sống sót, hoặc chưa từng có tên bền vững (`Create` mất): ứng viên giải phóng.
        let mut maybe_free = Vec::new();
        for op in std::mem::take(&mut self.dir_pending) {
            if dir_survives(&op) {
                maybe_free.extend(apply_dir(&mut self.dir, &op));
            } else if let DirOp::Create(_, id) = op {
                maybe_free.push(id);
            }
        }
        for f in maybe_free {
            self.reap(f);
        }
        if !self.scope.is_empty() {
            self.refresh_scope(); // tên bền vững có thể đã đổi
        }
    }

    // ---- sổ fault (chỉ quan sát)

    /// Dấu `k` còn hiệu lực trong trạng thái NHÌN THẤY? Không nếu một op pending mới hơn nó phủ trọn sector (write) hoặc
    /// cắt file tới trước sector (`SetLen`): `read` không còn thấy dữ liệu hỏng.
    fn shadowed(&self, fd: &FileData, k: &Mark) -> bool {
        let (lo, hi) = (k.sector * self.unit, (k.sector + 1) * self.unit);
        fd.pending.iter().any(|op| {
            op.seq > k.origin
                && match &op.kind {
                    PendingKind::SetLen(n) => *n <= lo,
                    PendingKind::Write { off, data } => {
                        *off <= lo && *off + data.len() as u64 >= hi
                    }
                }
        })
    }

    /// Sector hỏng còn sống của file (theo thứ tự sector, rồi lý do).
    pub(crate) fn bad_sectors(&self, f: FileId) -> Vec<BadSector> {
        let fd = &self.files[f];
        fd.marks
            .iter()
            .filter(|k| !self.shadowed(fd, k))
            .map(|k| BadSector {
                sector: k.sector,
                off: k.sector * self.unit,
                reason: k.reason,
            })
            .collect()
    }

    /// Có sector hỏng còn sống nào chạm tới byte `[a, b)` của file không? `reason`: chỉ xét lý do đó (`None` = mọi lý do).
    pub(crate) fn damaged(&self, f: FileId, a: u64, b: u64, reason: Option<BadReason>) -> bool {
        if a >= b {
            return false;
        }
        let fd = &self.files[f];
        fd.marks.iter().any(|k| {
            reason.is_none_or(|r| r == k.reason)
                && k.sector * self.unit < b
                && (k.sector + 1) * self.unit > a
                && !self.shadowed(fd, k)
        })
    }

    /// Ai đã ghi các extent dữ liệu pending của file `path` (theo thứ tự hoàn tất).
    pub(crate) fn pending_writers(&self, path: &str) -> Vec<Who> {
        let Some(f) = self.lookup(path) else {
            return Vec::new();
        };
        self.files[f]
            .pending
            .iter()
            .filter(|o| matches!(o.kind, PendingKind::Write { .. }))
            .map(|o| o.who)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: Who = (ProcessId::ROOT, 0);

    fn rd(d: &Disk, f: FileId, off: u64, n: usize) -> (usize, Vec<u8>) {
        let mut b = vec![0xEE; n];
        let k = d.read(f, off, &mut b);
        (k, b)
    }

    #[test]
    fn read_your_writes_and_len() {
        let mut d = Disk::new(512);
        let f = d.open("a", true).unwrap();
        d.write(f, 10, b"hello", W);
        assert_eq!(d.len(f), 15);
        let (k, b) = rd(&d, f, 8, 10);
        assert_eq!(k, 7);
        assert_eq!(&b[..7], b"\0\0hello");
    }

    #[test]
    fn flush_makes_prefix_durable_only() {
        let mut d = Disk::new(512);
        let f = d.open("a", true).unwrap();
        d.sync_dir(); // tên bền vững: file không bị giải phóng khi crash
        d.write(f, 0, b"AAAA", W);
        let mark = d.next_seq(); // sync bắt đầu bây giờ
        d.write(f, 0, b"BBBB", W); // hoàn tất sau khi sync bắt đầu: không được chốt
        d.flush(f, mark);
        assert_eq!(rd(&d, f, 0, 4), (4, b"BBBB".to_vec())); // vẫn nhìn thấy
        d.crash(|_, _| false, |_| false);
        assert_eq!(rd(&d, f, 0, 4), (4, b"AAAA".to_vec()));
    }

    #[test]
    fn crash_drops_pending_size_and_dir() {
        let mut d = Disk::new(512);
        let f = d.open("a", true).unwrap();
        d.write(f, 0, &[7; 1000], W);
        d.crash(|_, _| false, |_| false);
        assert_eq!(d.open("a", false), Err(IoError::NotFound)); // create chưa sync_dir => mất
        assert_eq!(d.len(f), 0);
        // đã sync_dir nhưng chưa sync dữ liệu
        let g = d.open("b", true).unwrap();
        d.sync_dir();
        d.write(g, 0, &[1; 600], W);
        d.crash(|_, _| false, |_| false);
        assert_eq!(d.open("b", false), Ok(g));
        assert_eq!(d.len(g), 0);
        // đã sync dữ liệu
        d.write(g, 0, &[2; 600], W);
        let m = d.next_seq();
        d.flush(g, m);
        d.crash(|_, _| false, |_| false);
        assert_eq!(rd(&d, g, 0, 600), (600, vec![2; 600]));
    }

    #[test]
    fn rename_and_remove_durable_only_after_sync_dir() {
        let mut d = Disk::new(512);
        d.open("a", true).unwrap();
        d.sync_dir();
        d.rename("a", "b").unwrap();
        assert_eq!(d.list(), vec!["b".to_owned()]);
        d.crash(|_, _| false, |_| false);
        assert_eq!(d.list(), vec!["a".to_owned()]);
        d.remove("a").unwrap();
        d.sync_dir();
        d.crash(|_, _| false, |_| false);
        assert!(d.list().is_empty());
    }

    #[test]
    fn older_version_may_survive_newer_lost_and_torn_at_unit() {
        let mut d = Disk::new(4);
        let f = d.open("a", true).unwrap();
        d.sync_dir();
        d.write(f, 0, b"AAAAAAAA", W); // 2 sector: seq 2 (SetLen seq1)
        d.write(f, 0, b"BBBBBBBB", W); // seq 3
        // sống: SetLen, bản A (cả hai sector), và chỉ sector 0 của bản B => sector 1 là A (bản cũ), sector 0 là B.
        d.crash(
            |op, piece| match op.seq {
                1 | 2 => true,
                3 => piece == 0,
                _ => false,
            },
            |_| false,
        );
        assert_eq!(rd(&d, f, 0, 8), (8, b"BBBBAAAA".to_vec()));
    }

    #[test]
    fn extending_write_survives_but_size_lost_is_clipped() {
        let mut d = Disk::new(512);
        let f = d.open("a", true).unwrap();
        d.write(f, 0, &[9; 100], W);
        d.crash(
            |op, _| matches!(op.kind, PendingKind::Write { .. }),
            |_| false,
        );
        assert_eq!(d.len(f), 0);
    }

    #[test]
    fn shrink_then_grow_reads_zero() {
        let mut d = Disk::new(512);
        let f = d.open("a", true).unwrap();
        d.write(f, 0, &[5; 100], W);
        let m = d.next_seq();
        d.flush(f, m);
        d.set_len(f, 10, W);
        d.set_len(f, 50, W);
        let (k, b) = rd(&d, f, 0, 60);
        assert_eq!(k, 50);
        assert_eq!(&b[..10], &[5; 10]);
        assert!(b[10..50].iter().all(|&x| x == 0));
    }

    #[test]
    fn discard_drops_prefix_and_recomputes_len() {
        let mut d = Disk::new(512);
        let f = d.open("a", true).unwrap();
        d.write(f, 0, &[1; 100], W);
        let mark = d.next_seq();
        d.write(f, 0, &[2; 300], W); // sau mốc: ở lại (kèm SetLen 300 của chính nó)
        d.discard(f, mark);
        assert_eq!(d.len(f), 300);
        assert_eq!(rd(&d, f, 0, 4), (4, vec![2; 4]));
        d.discard(f, d.next_seq());
        assert_eq!(d.len(f), 0);
        assert_eq!(rd(&d, f, 0, 4), (0, vec![0; 4]));
    }

    #[test]
    fn flip_bit_changes_durable_only() {
        let mut d = Disk::new(512);
        let f = d.open("a", true).unwrap();
        d.write(f, 0, &[0; 8], W);
        let m = d.next_seq();
        d.flush(f, m);
        d.flip_bit(f, 3, 2);
        assert_eq!(rd(&d, f, 0, 8), (8, vec![0, 0, 0, 4, 0, 0, 0, 0]));
        assert_eq!((d.file_count(), d.durable_len(f)), (1, 8));
    }

    #[test]
    fn pending_writers_tag_incarnation() {
        let mut d = Disk::new(512);
        let f = d.open("a", true).unwrap();
        d.write(f, 0, b"x", (ProcessId::ROOT, 3));
        assert_eq!(d.pending_writers("a"), vec![(ProcessId::ROOT, 3)]);
    }

    #[test]
    fn durable_remove_frees_the_file_but_not_while_a_handle_is_open() {
        let mut d = Disk::new(512);
        let (a, b) = (d.open("a", true).unwrap(), d.open("b", true).unwrap());
        d.acquire(b); // `b` còn handle
        d.write(a, 0, &[1; 4096], W);
        d.write(b, 0, &[2; 4096], W);
        let m = d.next_seq();
        d.flush(a, m);
        d.flush(b, m);
        d.sync_dir();
        assert_eq!(d.live_files(), 2);
        d.remove("a").unwrap();
        d.remove("b").unwrap();
        // chưa `sync_dir`: tên bền vững còn nên crash có thể làm file sống lại
        assert_eq!(d.live_files(), 2);
        d.sync_dir();
        assert_eq!(d.live_files(), 1, "a giải phóng ngay, b còn handle");
        assert_eq!(
            rd(&d, b, 0, 4),
            (4, vec![2; 4]),
            "handle đang mở vẫn đọc được"
        );
        d.release(b);
        assert_eq!(d.live_files(), 0);
        d.write(a, 0, b"late", W); // write tới muộn của op đang bay: bỏ
        assert_eq!(d.len(a), 0);
    }

    #[test]
    fn lost_create_and_rename_overwrite_free_the_displaced_file() {
        let mut d = Disk::new(512);
        let a = d.open("a", true).unwrap();
        d.crash(|_, _| false, |_| false); // Create chưa sync_dir: mất, file không còn ai trỏ tới
        assert_eq!(d.live_files(), 0);
        let (x, y) = (d.open("x", true).unwrap(), d.open("y", true).unwrap());
        d.sync_dir();
        d.rename("x", "y").unwrap(); // ghi đè y
        d.sync_dir();
        assert_eq!(d.live_files(), 1);
        assert_eq!(d.lookup("y"), Some(x));
        let _ = (a, y);
    }

    #[test]
    fn retire_churn_keeps_live_files_bounded() {
        let mut d = Disk::new(512);
        for i in 0..200 {
            let f = d.open(&format!("seg-{i}"), true).unwrap();
            d.acquire(f);
            d.write(f, 0, &[7; 1024], W);
            d.sync_dir();
            if i >= 2 {
                d.remove(&format!("seg-{}", i - 2)).unwrap();
                d.sync_dir();
                let old = d.lookup(&format!("seg-{}", i - 2));
                assert!(old.is_none());
            }
            if i >= 2 {
                d.release(i - 2); // handle của segment đã xoá trả về (FileId = thứ tự tạo)
            }
        }
        assert!(d.live_files() <= 3, "live = {}", d.live_files());
    }

    // ---- sổ fault

    /// File `eng-a` trong phạm vi, 4 sector (unit 512) đã bền vững, bên trong có một bit lật ở sector 1.
    fn flipped_disk() -> (Disk, FileId) {
        let mut d = Disk::new(512);
        d.set_scope("eng-");
        let f = d.open("eng-a", true).unwrap();
        d.sync_dir();
        d.write(f, 0, &[1; 2048], W);
        let m = d.next_seq();
        d.flush(f, m);
        d.flip_bit(f, 600, 3);
        (d, f)
    }

    fn sectors(d: &Disk, f: FileId) -> Vec<(u64, BadReason)> {
        d.bad_sectors(f)
            .iter()
            .map(|b| (b.sector, b.reason))
            .collect()
    }

    #[test]
    fn bit_flip_is_recorded_with_its_real_sector() {
        let (d, f) = flipped_disk();
        assert_eq!(sectors(&d, f), vec![(1, BadReason::BitFlip)]);
        assert_eq!(d.bad_sectors(f)[0].off, 512);
        assert!(d.damaged(f, 512, 513, None));
        assert!(d.damaged(f, 0, 2048, None));
        assert!(!d.damaged(f, 0, 512, None));
        assert!(!d.damaged(f, 1024, 2048, None));
        assert!(d.damaged(f, 0, 2048, Some(BadReason::BitFlip)));
        assert!(!d.damaged(f, 0, 2048, Some(BadReason::Lse)));
    }

    #[test]
    fn partial_overwrite_keeps_the_mark_full_overwrite_clears_it() {
        let (mut d, f) = flipped_disk();
        d.write(f, 520, &[9; 100], W); // một phần sector 1
        d.write(f, 400, &[9; 112], W); // chạm sector 0 trọn? không: [400, 512) là một phần
        assert_eq!(sectors(&d, f), vec![(1, BadReason::BitFlip)]);
        d.write(f, 512, &[9; 512], W); // phủ trọn sector 1
        assert!(sectors(&d, f).is_empty());
        // write phủ nhiều sector và trùm sector 1 cũng gỡ
        let (mut d, f) = flipped_disk();
        d.write(f, 0, &[9; 1024], W);
        assert!(sectors(&d, f).is_empty());
    }

    #[test]
    fn overwrite_lost_at_crash_brings_the_durable_mark_back() {
        let (mut d, f) = flipped_disk();
        d.write(f, 512, &[9; 512], W); // chưa sync
        assert!(sectors(&d, f).is_empty());
        d.crash(|_, _| false, |_| false); // write mất: ảnh bền vững còn bit lật
        assert_eq!(sectors(&d, f), vec![(1, BadReason::BitFlip)]);
        // sync lỗi cũng mất write: dấu quay lại
        d.write(f, 512, &[9; 512], W);
        let m = d.next_seq();
        d.discard(f, m);
        assert_eq!(sectors(&d, f), vec![(1, BadReason::BitFlip)]);
        // sync thành công thì dấu mất hẳn
        d.write(f, 512, &[9; 512], W);
        let m = d.next_seq();
        d.flush(f, m);
        assert!(sectors(&d, f).is_empty());
        d.crash(|_, _| false, |_| false);
        assert!(sectors(&d, f).is_empty());
    }

    #[test]
    fn truncation_drops_marks_beyond_the_new_length() {
        let (mut d, f) = flipped_disk();
        d.set_len(f, 512, W); // pending: nhìn thấy ngay
        assert!(sectors(&d, f).is_empty());
        d.set_len(f, 2048, W); // nối lại bằng số 0: sector 1 là 0, không hỏng
        assert!(sectors(&d, f).is_empty());
        let (mut d, f) = flipped_disk();
        d.set_len(f, 1024, W); // sector 1 còn trong file
        assert_eq!(sectors(&d, f), vec![(1, BadReason::BitFlip)]);
        d.set_len(f, 600, W); // sector 1 còn một phần
        assert_eq!(sectors(&d, f), vec![(1, BadReason::BitFlip)]);
        let m = d.next_seq();
        d.flush(f, m);
        d.set_len(f, 512, W);
        let m = d.next_seq();
        d.flush(f, m);
        assert!(sectors(&d, f).is_empty());
    }

    #[test]
    fn torn_write_marks_its_whole_extent_until_overwritten() {
        let mut d = Disk::new(512);
        d.set_scope("eng-");
        let f = d.open("eng-a", true).unwrap();
        d.sync_dir();
        d.write(f, 512, &[7; 2048], W); // sector 1..=4: seq 1 = SetLen, seq 2 = Write
        d.crash(
            |op, piece| matches!(op.kind, PendingKind::SetLen(_)) || piece < 2,
            |_| false,
        );
        let torn: Vec<_> = (1..=4).map(|s| (s, BadReason::Torn)).collect();
        assert_eq!(sectors(&d, f), torn);
        d.write(f, 1024, &[8; 512], W); // phủ trọn sector 2
        d.write(f, 1536, &[8; 100], W); // một phần sector 3
        assert_eq!(
            sectors(&d, f),
            vec![
                (1, BadReason::Torn),
                (3, BadReason::Torn),
                (4, BadReason::Torn)
            ]
        );
    }

    #[test]
    fn write_kept_or_lost_whole_leaves_no_mark() {
        for keep in [true, false] {
            let mut d = Disk::new(512);
            d.set_scope("eng-");
            let f = d.open("eng-a", true).unwrap();
            d.sync_dir();
            d.write(f, 0, &[7; 2048], W);
            d.crash(|_, _| keep, |_| false);
            assert!(sectors(&d, f).is_empty(), "keep={keep}");
        }
    }

    #[test]
    fn files_outside_the_scope_are_never_recorded() {
        let mut d = Disk::new(512);
        d.set_scope("eng-");
        let f = d.open("log-a", true).unwrap();
        d.sync_dir();
        d.write(f, 0, &[7; 2048], W);
        d.crash(|_, piece| piece < 2, |_| false);
        let m = d.next_seq();
        d.flush(f, m);
        d.flip_bit(f, 0, 0);
        assert!(d.bad_sectors(f).is_empty());
        // đổi tên vào phạm vi thì file thuộc phạm vi từ đó
        d.rename("log-a", "eng-b").unwrap();
        d.flip_bit(f, 0, 1);
        assert_eq!(sectors(&d, f), vec![(0, BadReason::BitFlip)]);
        // không phạm vi (mặc định): không ghi gì
        let mut e = Disk::new(512);
        let g = e.open("eng-a", true).unwrap();
        e.write(g, 0, &[1; 512], W);
        let m = e.next_seq();
        e.flush(g, m);
        e.flip_bit(g, 0, 0);
        assert!(e.bad_sectors(g).is_empty());
    }

    /// `eng-a` 8 sector bền vững, toàn số 0, tên đã sync.
    fn eng_disk() -> (Disk, FileId) {
        let mut d = Disk::new(512);
        d.set_scope("eng-");
        let f = d.open("eng-a", true).unwrap();
        d.sync_dir();
        d.set_len(f, 4096, W);
        let m = d.next_seq();
        d.flush(f, m);
        (d, f)
    }

    #[test]
    fn misdirected_write_marks_target_and_victim_and_lands_at_the_other_offset() {
        let (mut d, f) = eng_disk();
        d.write_misdirected(f, 1024, 0, &[7; 1024], W); // định ghi sector 2-3, đáp xuống 0-1
        assert_eq!(rd(&d, f, 0, 1024), (1024, vec![7; 1024]));
        assert_eq!(rd(&d, f, 1024, 1024), (1024, vec![0; 1024]), "lost write");
        let want = |reason| move |(s, r): &(u64, BadReason)| *r == reason && *s < 4;
        let got = sectors(&d, f);
        assert_eq!(
            got.iter()
                .filter(|x| want(BadReason::MisdirectVictim)(x))
                .count(),
            2
        );
        assert_eq!(
            got.iter()
                .filter(|x| want(BadReason::MisdirectTarget)(x))
                .count(),
            2
        );
        assert!(d.damaged(f, 0, 1, Some(BadReason::MisdirectVictim)));
        assert!(d.damaged(f, 1024, 1025, Some(BadReason::MisdirectTarget)));
        assert!(!d.damaged(f, 2048, 4096, None));
        // ghi đúng chỗ đích rồi thì đích hết hỏng; nạn nhân vẫn còn
        d.write(f, 1024, &[7; 1024], W);
        assert_eq!(
            sectors(&d, f),
            vec![
                (0, BadReason::MisdirectVictim),
                (1, BadReason::MisdirectVictim)
            ]
        );
    }

    #[test]
    fn misdirected_write_extends_the_file_like_the_intended_write() {
        let (mut d, f) = eng_disk();
        d.write_misdirected(f, 4096, 512, &[3; 512], W); // nối dài file, dữ liệu đi lạc
        assert_eq!(d.len(f), 4608);
        assert_eq!(rd(&d, f, 4096, 512), (512, vec![0; 512]));
        assert_eq!(rd(&d, f, 512, 512), (512, vec![3; 512]));
        assert!(d.damaged(f, 4096, 4608, Some(BadReason::MisdirectTarget)));
    }

    #[test]
    fn misdirect_marks_follow_their_op_through_sync_discard_and_crash() {
        // sync thành công: dấu thành bền vững, sống qua crash
        let (mut d, f) = eng_disk();
        d.write_misdirected(f, 1024, 0, &[7; 512], W);
        let m = d.next_seq();
        d.flush(f, m);
        d.crash(|_, _| false, |_| false);
        assert_eq!(sectors(&d, f).len(), 2);
        // sync lỗi: write mất, dấu mất theo
        let (mut d, f) = eng_disk();
        d.write_misdirected(f, 1024, 0, &[7; 512], W);
        let m = d.next_seq();
        d.discard(f, m);
        assert!(sectors(&d, f).is_empty());
        // crash làm mất write: không hỏng gì (lost write hợp lệ trước sync)
        let (mut d, f) = eng_disk();
        d.write_misdirected(f, 1024, 0, &[7; 512], W);
        d.crash(|_, _| false, |_| false);
        assert!(sectors(&d, f).is_empty());
        // crash giữ write: dấu thành bền vững
        let (mut d, f) = eng_disk();
        d.write_misdirected(f, 1024, 0, &[7; 512], W);
        d.crash(|_, _| true, |_| false);
        assert_eq!(sectors(&d, f).len(), 2);
        assert_eq!(rd(&d, f, 0, 512), (512, vec![7; 512]));
    }

    #[test]
    fn lse_is_hit_by_overlapping_reads_until_a_full_sector_overwrite() {
        let (mut d, f) = eng_disk();
        d.mark_lse(f, 3);
        assert!(!d.lse_hit(f, 0, 1536));
        assert!(d.lse_hit(f, 1536, 1));
        assert!(d.lse_hit(f, 1000, 600));
        assert!(!d.lse_hit(f, 2048, 2048));
        assert!(!d.lse_hit(f, 5000, 10), "ngoài file");
        d.write(f, 1536, &[1; 100], W); // một phần
        assert!(d.lse_hit(f, 1536, 1));
        d.write(f, 1536, &[1; 512], W); // trọn sector
        assert!(!d.lse_hit(f, 1536, 512));
        d.crash(|_, _| false, |_| false); // write mất: LSE (đã ở ảnh bền vững) quay lại
        assert!(d.lse_hit(f, 1536, 512));
        d.crash(|_, _| false, |_| false);
        assert!(d.lse_hit(f, 1536, 512), "LSE sống qua mọi crash");
    }

    #[test]
    fn quota_limits_only_scoped_files_and_only_growth() {
        let (mut d, f) = eng_disk();
        let g = d.open("log-a", true).unwrap();
        d.write(g, 0, &[1; 1000], W);
        assert_eq!(d.scoped_used(), 4096);
        d.set_quota(Some(4096 + 100));
        assert!(d.fits(f, 4096), "không nối dài");
        assert!(d.fits(f, 4196));
        assert!(!d.fits(f, 4197));
        assert!(d.fits(g, 1 << 30), "ngoài phạm vi");
        assert!(d.fits(f, 10), "thu nhỏ");
        d.set_quota(None);
        assert!(d.fits(f, 1 << 30));
    }

    #[test]
    fn remove_returns_quota_at_once_and_crash_can_bring_it_back() {
        let (mut d, f) = eng_disk();
        d.set_quota(Some(4096));
        assert!(!d.fits(f, 4097));
        d.remove("eng-a").unwrap(); // chưa `sync_dir`
        assert_eq!(d.scoped_used(), 0, "unlink thật trả dung lượng ngay");
        let g = d.open("eng-b", true).unwrap();
        assert!(d.fits(g, 4096), "file mới dùng lại chỗ của file vừa xoá");
        d.crash(|_, _| false, |_| false); // `Remove` mất, `Create` của eng-b mất
        assert_eq!(d.scoped_used(), 4096, "tên cũ sống lại thì tính lại");
    }

    #[test]
    fn damaged_of_an_empty_range_is_false() {
        let (mut d, f) = eng_disk();
        d.mark_lse(f, 2);
        assert!(d.damaged(f, 1024, 1025, None));
        assert!(!d.damaged(f, 1024, 1024, None));
        assert!(!d.damaged(f, 1030, 1024, None));
    }
}
