# Phase 02 — `vanta-btree`: pager, page, meta, commit, insert/split/get; workload `btree-engine`

## Context
ADR-0018 (phase 00), `docs/api-stubs/m3-btree-pager.md`, `docs/disk-contract.md`, report mục 4 và 9 (oracle tầng E),
sổ fault (phase 01), `crates/vanta-io/src/{crc32c,codec}.rs`, `crates/vanta-workload/src/log_server.rs` (khuôn workload
một thành phần có biến thể bug theo const generic), `docs/layers.txt`, `docs/guardrails.md` (K1, trần dòng),
`.github/workflows/determinism.yml:7-10,23`.

## Overview
- Ưu tiên P1 · Pending · 3w (2.5w cũ, cộng quiesce lúc `open`, chế độ reuse cao, process crash có zombie).
- Crate mới `vanta-btree`, lớp 2, khai báo **phía trên** `vanta-kv` trong `docs/layers.txt` (cùng commit tạo crate).
  Chỉ phụ thuộc `vanta-io` và `vanta-rt`.
- Phase này đã có đủ cây để catalog E có nghĩa: put (chưa xoá), get, split leaf và branch, nhiều tầng. Xoá, range và
  overflow để sang phase 03.
- <!-- Red Team: fault đĩa chứng minh ở đây - 2026-12-22 --> Đây là cổng chứng minh của ba fault đĩa ở phase 01.

## API (bề mặt duy nhất, không thêm)
<!-- Red Team: &self + Rc, vé có Drop - 2026-12-22 -->
```rust
pub struct Engine { inner: Rc<Inner> }   // Inner: pager, cache, meta hiện hành, tập trống, vé đọc (Cell/RefCell)
pub enum EngineError { Corrupt { page: u64 }, NoSpace, Io(IoError) }
impl Engine {
    pub async fn open(path: &str) -> Result<Engine, EngineError>;   // tạo mới nếu chưa có; quiesce; đi cây
    pub fn durable_point(&self) -> u64;                            // D của meta đang dùng
    pub async fn get(&self, key: &[u8]) -> Result<Option<Value>, EngineError>;
    pub async fn commit(&self, batch: &[(Key, Option<Value>)], d: u64) -> Result<(), EngineError>;
}
```
- `commit` nhận batch đã gộp (mỗi key nhiều nhất một lần). Hai commit chồng nhau là lỗi lập trình (assert).
- `get` chạy chồng với `commit`. Nó lấy root đã bền lúc bắt đầu cùng một **vé đọc** (guard có `Drop`) trong một bước đồng
  bộ, nên future bị huỷ vẫn trả vé. Page của root cũ chưa được dùng lại khi còn vé (phòng E9).
- Không giữ `RefCell::borrow_mut` qua `await`; có test chạy `get` chen giữa mọi `await` của `commit`.
- Ở phase này `None` trong batch là lỗi lập trình (assert), phase 03 mới xử lý xoá.

## Kiến trúc
- **Mã hoá page:** tường minh, little-endian, theo ADR-0018, `PAGE_EPOCH` riêng. Golden fixture cho page leaf, page branch
  và meta (byte cố định trong `tests/`), như luật D2.
- **Page có slot:** mảng offset từ đầu page, cell từ cuối page. Cell leaf gồm `klen u16, vlen u32, key, value`. Cell
  branch gồm `klen u16, key, page_no u64, write_gen u64`, cộng con trỏ cực phải.
- **COW:** sửa một leaf thì sinh page mới cho leaf đó và mọi tổ tiên lên tới root. `write_gen` của page mới là
  `seq` của commit (ADR-0018). Page mới lấy từ tập trống, hoặc nối dài file.
- **`open`:** <!-- Updated: Validation Session 1 - quiesce lúc open thay nonce --> chờ `ZOMBIE_MAX` trước khi đọc gì, rồi chọn meta theo ADR-0018 (có fallback). Đi cây để dựng
  tập trống.
- **Commit:** (1) xây cây mới trong cache (page bẩn), (2) phát mọi `write_at` song song rồi chờ tất cả, (3) `sync`,
  (4) ghi meta vào slot `seq % 2`, (5) `sync`, (6) nhả các page mà cây cũ dùng còn cây mới không dùng, cho chúng vào hàng
  chờ, chỉ vào tập trống khi mọi vé của root cũ đã trả. `sync` lỗi thì `crash_self`. `NoSpace` ở bước 2 thì chờ mọi write
  đã phát trả về, bỏ cây mới, trả lại page vừa cấp, trả `Err(NoSpace)`; meta và cây cũ giữ nguyên.
- **Chờ N write:** thử `spawn` mỗi write cộng đếm bằng `mpsc`/`oneshot` trước. Chỉ thêm `vanta_rt::sync::join_all` nếu cách
  đó làm `commit` khó đọc. Ghi quyết định vào ADR-0018.
- **Đọc:** cache hit thì dùng luôn. Miss thì `read_at` 4K rồi kiểm `crc`, `page_no == no`, `write_gen ==` giá trị mà con
  trỏ cha ghi (với root thì là `root_write_gen` trong meta). Sai bất kỳ điều kiện nào, hoặc `read_at` trả EIO, thì trả
  `Corrupt{page}`. Không retry, không đoán.
- **Cache:** `page_no → Rc<IoBuf>`, có trần, đuổi theo LRU đơn giản. `buggify!` hạ trần xuống vài page để ép đường đọc từ
  đĩa.
- **Mutant E1..E10, E14:** const generic `B` trên `Engine` (`Engine<const B: u32 = OK>`), giống `log_server`, để bản đúng
  không có nhánh runtime. Nếu const generic làm API khó dùng ở `vanta-kv` (phase 04a) thì đổi sang cờ runtime trong một
  struct `EngineBugs`, nhưng chỉ dùng một trong hai cách, không cả hai.

## Workload `btree-engine` (tầng E, `vanta-workload`)
- Một máy, một process engine. Vòng lặp: sinh batch ngẫu nhiên (khoảng key nhỏ để split và ghi đè dày), `commit` với `d`
  tăng dần, xen các `get` ngẫu nhiên chạy đồng thời với commit.
- <!-- Red Team: process crash có zombie - 2026-12-22 --> **Hai kiểu crash:** crash máy (Driver), và crash process giữa
  commit rồi `open` lại **ngay** trong khi write zombie của incarnation cũ còn bay (`zombie_ppm` bật). Kiểu thứ hai là
  điều kiện lộ của E14. Mỗi seed có hàng chục chu kỳ crash-`open`.
- <!-- Red Team: E2/E3 phải với tới được - 2026-12-22 --> **Chế độ reuse cao** (chọn theo seed, khoảng 1/4 số seed): khoảng
  key rất nhỏ, ghi đè liên tục, cache nhỏ, nên page trống được dùng lại gần như mỗi commit. Đây là chế độ làm E3 dày lên.
  Trước khi chạy cổng, đo p của E2 và E3 trên 10³ seed; p ước < 10⁻⁴ thì chỉnh chế độ này, không hạ ngân sách.
- **Oracle.** Mô hình là một vòng 2–3 `(D, state BTreeMap)` gần nhất đã commit `Ok`, cộng state của commit đang bay (nếu
  có).
  <!-- Red Team: oracle theo sector, meta fallback - 2026-12-22 -->
  - Sau `open`: `D` phải là `D` của commit `Ok` cuối, hoặc của commit đang bay lúc crash. `D` lùi về một mục trong vòng
    chỉ hợp lệ khi sổ fault có sector hỏng còn sống ở page meta hoặc root của slot mới hơn.
  - Sau mỗi `open`: **quét toàn bộ** cây và so với state tại `D` được chọn, không chỉ lấy mẫu `get`.
  - `get` trả `Ok(v)` thì `v` phải khớp state tại `D` mà engine đang phục vụ.
  - `Err(Corrupt{p})` chỉ hợp lệ khi sổ fault có sector hỏng còn sống thuộc page `p`, và `p` thuộc cây với tới được từ meta
    đang dùng (hoặc là page meta). Khi tắt mọi fault thì không được có `Corrupt` nào. Riêng `open` trả `Corrupt{0}` hợp lệ
    khi cả hai slot meta hoặc cả hai root đều có sector hỏng theo sổ.
  - Gặp `Corrupt` hợp lệ: workload xoá file, mở lại rỗng, đặt mô hình về rỗng (bắt chước storage M3a dựng lại từ log).
    Đếm số lần rebuild. Một seed vượt `REBUILD_CAP` (ví dụ 8) lần thì dừng sớm và được đếm riêng, không tính là đỏ
    liveness giả; mọi lần rebuild vẫn phải có sổ giải thích.
  - `Err(NoSpace)` chỉ hợp lệ khi sổ ghi đĩa đầy đang hiệu lực; sau đó `D` không đổi và mọi `get` vẫn khớp state cũ.
- Fault bật: torn, bit flip, `sync` lỗi, zombie write, LSE, misdirected, đĩa đầy (`disk_fault_prefix = "eng-"`), crash
  máy, crash process, trễ đuôi. File engine tên `eng-btree`.
- **Đăng ký:** <!-- Red Team: golden và determinism - 2026-12-22 --> bản đúng là `Entry::of::<BtreeEngine<{ OK }>>(true)`
  (golden). Mỗi mutant `En` là entry `btree-engine-en` với cờ `false`. Thêm `btree-engine` vào danh sách workload mặc định
  của `determinism.yml`.

## File liên quan
- Tạo: `crates/vanta-btree/{Cargo.toml,src/lib.rs,src/page.rs,src/pager.rs,src/tree.rs,src/meta.rs,tests/golden.rs}`,
  `crates/vanta-workload/src/btree_engine.rs`.
- Sửa: `Cargo.toml` (workspace), `docs/layers.txt`, `crates/vanta-workload/{Cargo.toml,src/lib.rs}`, `docs/guardrails.md`
  cùng `scripts/check-structure.sh` (trần `vanta-workload` 16000, commit riêng có lý do K1), `.github/workflows/determinism.yml`,
  golden fixture, `docs/bug-catalog.md`.

## Tiêu chí xong (cổng 3a-1)
- E1..E10 và E14 mỗi bug bị bắt trong ≤ 10⁴ seed (`soak.yml`, ghi p vào catalog). E9, E10 và E14 là bug khó; nếu một
  trong ba không lộ trong 10⁴ thì phải xem lại workload (độ dày đọc đồng thời, crash giữa hai meta, zombie sau restart),
  không hạ ngân sách.
- Mỗi fault đĩa mới có ít nhất một bug mà nó là điều kiện lộ: misdirect (E2), LSE (E6), đĩa đầy (E7), zombie sau restart
  (E14). Chứng minh bằng ablation `--disable-fault` trên 10⁴ seed của bug đó.
- Bản đúng sạch ở 10⁵ seed, fault bật đầy đủ.
- Golden fixture page/meta khớp; `btree-engine` có trong golden và `determinism.yml`; `scripts/ci.sh` xanh trên GitHub.
- Đếm dòng `vanta-btree` < 8000; không file nào > 1500.

## Rủi ro
- **Oracle quá rộng:** cho phép `Corrupt` khi sổ có fault ở "page bất kỳ" thì che mất E1/E2. Phép kiểm phải theo đúng
  sector của page bị báo, và page đó phải với tới được.
- **Torn write của page COW chưa bền là bình thường** (cây mới không được trỏ tới), oracle không coi là lỗi. Chỉ page
  thuộc cây với tới được mới tính.
- **Quiesce chưa đủ dài:** nếu trễ đuôi cộng `zombie_delay_max` vượt `ZOMBIE_MAX` thì zombie đáp sau `open`, và E14
  (bỏ quiesce) không còn khác bản đúng. Lấy `ZOMBIE_MAX` từ cùng nguồn với cấu hình fault của sim, có test khẳng định
  `ZOMBIE_MAX ≥ zombie_delay_max + trễ đuôi tối đa`.

## KHÔNG làm
- Free-list bền, MVCC trên đĩa, snapshot giữ root cũ cho người dùng ngoài.
- Prefix compression, merge/rebalance page.
- `Engine` biết khái niệm version của KV (`d` chỉ là `u64` mờ).
- Gắn engine vào storage server (phase 04a).
- Nonce/incarnation trong `write_gen` (Validation Session 1 chọn quiesce).
- Chạy 10⁵/10⁶ seed ở local.
