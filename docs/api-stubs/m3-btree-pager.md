# Stub M3: pager của B+tree (đọc ngẫu nhiên 4K, ghi COW, sync)

**ADR-0018 thắng stub này.** Bản chốt: mọi phương thức `&self` (trạng thái trong `Rc<Inner>`), `PAGE_EPOCH`, header 27B (`magic|kind|page_epoch|page_no|write_gen|crc32c`), con trỏ con `(page_no, write_gen)`, quiesce `ZOMBIE_MAX` trong `open`, chờ N write bằng `spawn` + `oneshot`. Pseudocode dưới đây chỉ minh hoạ bề mặt I/O.

Pseudocode Rust-ish chỉ dùng bề mặt `vanta_rt` của phase 03. Hợp đồng: `docs/disk-contract.md`.

```rust
use vanta_rt::{disk, File, IoBuf, IoResult};
use vanta_rt::sync::{mpsc, oneshot};

const PAGE: usize = 4096;   // gồm 8 sector 512B: một page có thể bị xé ⇒ mỗi page tự mang checksum

struct Pager { file: File, next_page: u64, cache: Cache /* page_no -> Rc<IoBuf>; sở hữu buffer */, free: Vec<u64> }

impl Pager {
    // Đọc ngẫu nhiên: mỗi miss là một IoBuf 4K căn 512B được cấp riêng, runtime trả lại sau khi xong.
    async fn read_page(&self, no: u64) -> Result<Rc<IoBuf>, PagerError> {
        if let Some(p) = self.cache.get(no) { return Ok(p) }
        let (r, buf) = self.file.read_at(IoBuf::zeroed(PAGE), no * PAGE as u64).await;
        if r? != PAGE || !checksum_ok(&buf) { return Err(PagerError::Corrupt(no)) } // torn/bit flip ⇒ báo, không đoán
        Ok(self.cache.insert(no, buf))                  // buf thành mục cache (quyền sở hữu chuyển đi)
    }

    // COW: không bao giờ ghi đè page đang sống; trang mới ghi vào page chưa dùng (hoặc lấy từ free list sau sync).
    async fn write_cow(&self, mut buf: IoBuf) -> Result<u64, PagerError> {
        let no = self.free.pop().unwrap_or_else(|| { self.next_page += 1; self.next_page - 1 });
        seal_checksum(&mut buf);
        let (r, buf) = self.file.write_at(buf, no * PAGE as u64).await;   // nối dài file khi no là page mới
        r?;
        self.cache.insert(no, buf);
        Ok(no)
    }

    // Commit: (1) mọi page COW đã hoàn tất, (2) sync, (3) MỚI ghi meta page (trỏ root mới), (4) sync.
    // Hai meta page luân phiên (0 và 1) với số thế hệ + checksum; phục hồi chọn bản hợp lệ mới hơn.
    async fn commit(&self, root: u64, generation: u64) -> Result<(), PagerError> {
        let dirty = self.take_dirty_writes();               // Vec<Future> hoặc đếm số write đang bay
        join_all(dirty).await?;                             // xem ghi chú: cần N-ary join
        if let Err(e) = self.file.sync().await { vanta_rt::crash_self(e).await; } // barrier 1: dữ liệu bền vững trước meta
        let mut meta = IoBuf::zeroed(PAGE);
        encode_meta(&mut meta, root, generation);
        let slot = generation % 2;
        let (r, _) = self.file.write_at(meta, slot * PAGE as u64).await;
        r?;
        if let Err(e) = self.file.sync().await { vanta_rt::crash_self(e).await; } // barrier 2: meta bền vững ⇒ commit hiệu lực
        self.release_freed_pages_after(generation);          // page cũ chỉ tái dùng SAU barrier 2
        Ok(())
    }

    async fn open(path: &str) -> IoResult<Pager> {
        let file = disk::open(path, true)?;
        disk::sync_dir()?;                                    // tên file bền vững trước khi ghi dữ liệu
        // recover: đọc meta 0 và 1, chọn bản có checksum đúng và generation lớn hơn
        ...
    }

    // Co file (tái dùng chỗ cuối): set_len đồng bộ, bền vững sau sync kế tiếp.
    fn truncate_tail(&self, pages: u64) -> IoResult<()> { self.file.set_len(pages * PAGE as u64) }
}
```

## Kết luận kiểm API
- Đọc ngẫu nhiên 4K, ghi COW, hai barrier `sync` quanh meta, file nối dài và co (`set_len`) diễn đạt được bằng
  `read_at`/`write_at`/`sync`/`set_len` với `IoBuf` sở hữu: không cần lối thoát.
- Không cần vectored I/O: commit gom N write 4K độc lập (cùng bay song song) rồi MỘT `sync`. Không cần fallocate:
  file nối dài theo `write_at`; hợp đồng đã nói size chỉ bền vững sau sync, và commit đã sync.
- Hợp đồng ép thiết kế: page có checksum riêng (write 4K bị xé ở 512B), meta luân phiên (không bao giờ ghi đè bản
  hợp lệ duy nhất), thứ tự barrier (dữ liệu trước meta), không giả định write hoàn tất theo thứ tự nộp.
- Phát hiện: commit muốn chờ N write đang bay cần **N-ary `join`** (primitive executor có `join` 2 ngôi; workaround
  `spawn` mỗi write + đếm bằng `mpsc`/`oneshot`). Không phải lỗ hổng của API I/O; Quyết định (M3a phase 02): dùng
  `spawn` + `oneshot`, không thêm `join_all`.
- `IoBuf` từ `read_at` thành mục cache (quyền sở hữu chuyển đi), không cần "borrowed buffer" hay arena của
  runtime: API owned-buffer đủ cho pager.
