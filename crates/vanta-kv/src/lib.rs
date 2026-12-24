//! Đường transaction KV của M1 (ADR-0015): sequencer, commit proxy, resolver, log, storage và client. Mỗi vai trò là
//! một process sim, giao tiếp qua RPC (`rpc`). Crate domain lớp 2: chỉ phụ thuộc `vanta-io`, `vanta-rt` và `vanta-btree` (engine của storage, M3a).
#![forbid(unsafe_code)]

pub mod client;
pub mod coord;
pub mod core_state;
pub mod fd;
pub mod log;
pub mod master;
pub mod msg;
pub mod proxy;
pub mod resolver;
pub mod rpc;
pub mod sequencer;
pub mod storage;
pub mod types;
pub mod worker;

use vanta_rt::Duration;
use vanta_rt::exec::Sleep;

/// Cờ đột biến (CỐ Ý sai) cho fixture của checker (plan M1 phase 03b): truyền lúc dựng vai trò, mặc định tắt, không
/// `cfg` và không tham số kiểu. Mỗi cờ phá đúng một bất biến của ADR-0015 để chứng minh checker bắt được nó.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BugFlags {
    /// Storage trả đọc khi `applied < rv` thay vì chờ (phá V5: đọc tại `rv` phải thấy mọi commit `<= rv`).
    pub k4: bool,
    /// Proxy ack client ngay khi gửi `append`; append lỗi/timeout thì bỏ nội dung batch (phá V1/V2: ack trước khi
    /// log bền).
    pub k5: bool,
    /// Resolver bỏ kiểm read range (K1, phase 04): chỉ còn `TooOld`, mọi transaction khác được chấp nhận.
    pub k1: bool,
    /// Client mở sai biên read range của `get_range` bị `limit` cắt: `[begin, key_cuối)` thay vì `[begin, key_cuối\0)`
    /// (K3, phase 04), nên ghi đè đúng key cuối không bị coi là xung đột (phantom/lost update).
    pub k3: bool,
    /// Proxy bỏ qua resolver, chấp nhận mọi transaction (phase 04): không có serializability cho transaction đọc-ghi.
    pub no_resolver: bool,
    /// Resolver không xét xung đột trong cùng batch (K2, phase 06b): write của transaction đứng trước chỉ vào step map sau
    /// khi cả batch đã quyết, nên transaction đứng sau đọc key đó ở `rv < v` vẫn được chấp nhận.
    pub k2: bool,
    /// GRV trả `committed_version` cũ (K6): proxy chỉ đưa version mới vào GRV sau `proxy::K6_LAG` kể từ lúc ack, nên một
    /// transaction bắt đầu ngay sau ack của T1 có `rv < cv(T1)`.
    pub k6: bool,
    /// Resolver không trả `TooOld` khi `rv < v - WINDOW` (K7): transaction quá cửa sổ chỉ bị kiểm xung đột trên phần lịch sử
    /// còn nhớ, nên được chấp nhận nếu không đụng ghi gần đây.
    pub k7: bool,
    /// Log (server bền) bỏ kiểm `prev_version` và khử trùng (K8): mọi `append` được nhận ở cuối; retry trùng sau khi reply bị mất (cut
    /// bất đối xứng, rớt kết nối) nằm lại ở vị trí sai, sau các batch mới hơn.
    pub k8: bool,
    /// Storage sau restart phục vụ đọc trước khi kéo lại từ log (K9): bỏ chờ `applied >= rv` tới khi vòng kéo xong lần đầu.
    /// Chỉ có nghĩa ở incarnation sau restart (harness tắt cờ này ở lần boot đầu).
    pub k9: bool,
    /// Client tự retry `commit` một lần khi nhận `Unknown` (K10): lần đầu có thể đã vào log, retry thành `Conflict` (slice
    /// của lần đầu vẫn trong log) hoặc ghi lần hai (marker trùng).
    pub k10: bool,
    /// Kết hợp (C1): storage sau restart, khi log im lặng quá `storage::C1_IDLE` (proxy không append được), coi như đã
    /// đuổi kịp và bỏ chờ `applied >= rv`. Lộ khi cả hai: storage đã restart VÀ một cú cắt khiến log im (proxy↔log, hoặc
    /// proxy↔resolver), rồi ack đầu tiên sau khi hết cắt đua với vòng kéo của storage. Như K9, chỉ áp cho incarnation sau restart.
    pub c1: bool,
    /// Đột biến giữ kín (phase 06c). Không mô tả ở đây; xem `docs/bug-catalog.md` mục "Bug giữ kín" cho số đo.
    pub h3: bool,
    /// Coordinator nhận `write(g)` khi `g >= value_gen` thay vì `g >= promised_gen` và không nâng `promised_gen` (D1): write
    /// của master zombie sau một `read(g')` lớn hơn vẫn đè giá trị.
    pub d1: bool,
    /// Coordinator `Corrupt` khi khởi động reset về rỗng thay vì từ chối (D2): quên lời hứa đã trả lời.
    pub d2: bool,
    /// Coordinator ghi tại chỗ một slot duy nhất thay vì hai slot luân phiên (D3): một lần xé biến thành mất state.
    pub d3: bool,
    /// Log server (LB4, B4 của M0): recovery coi dữ liệu đã đọc là bền, không `sync` file trước khi phục vụ.
    pub lb4: bool,
    /// Log server (LB5, B5 của M0): `sync` lỗi thì thử lại và coi như xong, thay vì crash process.
    pub lb5: bool,
    /// Log server (LB11, B11 của M0): incarnation mới ghi tiếp vào file top (không niêm phong, không file mới).
    pub lb11: bool,
    /// Log server (D4, đột biến KÉP): `Lock` xử lý ngay tại handler (không xếp sau nhóm append đang bay) VÀ bỏ kiểm
    /// `gen >= locked_gen` ngay trước ack. Hai lệch đơn che nhau nên chỉ mutant kép mới lộ.
    pub d4: bool,
    /// Log server (D17): `Append v <= end` đúng danh tính bị ghi thêm một record trùng thay vì ack lại.
    pub d17: bool,
    /// Log server (D18): `Retire` chỉ giữ `prev_gen` trực tiếp, không bắc cầu: xoá tiền tố của tiền tố.
    pub d18: bool,
    /// Proxy (D13): ack client khi 2/3 log ack thay vì 3/3. Batch vẫn chờ log thứ ba trước batch kế (chuỗi không thủng); chỉ
    /// lộ khi recovery chọn RV từ hai log còn lại mà một batch đã ack chỉ nằm trên log chết (phase 05b).
    pub d13: bool,
    /// Log (D6): `Pull` giao cả phần `> KCV` (tới `end`). Chỉ lộ khi recovery cắt lịch sử về RV (phase 05b).
    pub d6: bool,
    /// Proxy (D12): GRV trả `committed_version` từ cache, không đi qua append 3/3. Chỉ lộ khi có proxy zombie (phase 05b).
    pub d12: bool,
    /// Log (D5): `Lock` không ghi bản ghi khoá bền, chỉ nhớ trong RAM: log restart sau khi bị khoá quên khoá và lại nhận `Append`
    /// của gen cũ (phase 05b).
    pub d5: bool,
    /// Log (D7): `InitSegment` dùng lại segment của gen trước, cắt tại chỗ về `prefix_rv` rồi đổi tên thành gen mới, thay vì dựng
    /// segment riêng nối tiền tố: recovery dở dang (gen mới chưa chốt) làm mất segment gen cũ mà register còn trỏ tới.
    pub d7: bool,
    /// Master (D8): loại log đáng ngờ khỏi `RV = max(end)` (đuôi xé làm log có đủ dữ liệu thành đáng ngờ): mất commit đã ack.
    pub d8: bool,
    /// Master (D9): `RV = min(end)` thay `max`: log mất đuôi mà trông sạch kéo `RV` xuống.
    pub d9: bool,
    /// Master (D19): chốt `RV` từ log trả lời `Lock` đầu tiên, không chờ đủ 2 log ở 2 AZ.
    pub d19: bool,
    /// Log (D32, liveness): `Lock` trả cuối segment trên cùng thay mốc đọc được: tiền tố thủng thì `RV` không ai giao được.
    pub d32: bool,
    /// Master (D33, liveness): không trải lại log ra 3 AZ sau khi một AZ về: mất thêm một log là không còn đủ 2 AZ.
    pub d33: bool,
    /// Master (D10): mở proxy (và sequencer) TRƯỚC `write(g)` ở register: gen chưa chốt nhận commit.
    pub d10: bool,
    /// Resolver (D11): gen mới không trả `TooOld` cho `rv < RV` (bỏ sàn RV, chỉ còn cửa sổ `WINDOW`).
    pub d11: bool,
    /// Master (D14): chép lịch sử vào log thay thế bỏ sót batch cuối, và không kiểm `end == RV` sau `Copy`.
    pub d14: bool,
    /// Candidate (D16, liveness): không chờ theo thứ tự, không backoff, tuyển lại ngay khi master mình tuyển chết.
    pub d16: bool,
    /// Candidate (D22, liveness): kẹt tính theo `step` đứng yên, bỏ qua `progress`: recovery chép lịch sử dài bị đè mãi.
    pub d22: bool,
    /// Master (D20): giữ log thiếu đuôi (`InitSegment` tiền tố `end_i`) mà không chép `(end_i, RV]`: lỗ trong chuỗi `prev`.
    pub d20: bool,
    /// Storage (S1): `commit` lỗi `NoSpace` mà vẫn đặt `D` và dọn RAM `<= D'` như đã bền: cửa sổ `(D cũ, D']` mất khỏi cả RAM lẫn engine.
    pub s1: bool,
    /// Storage (S2): dọn RAM `<= D'` TRƯỚC khi `commit` bền: đọc trong lúc commit chạy, và mọi lượt sau một `NoSpace`, thiếu phần đã dọn.
    pub s2: bool,
    /// Storage (S3): sau restart có `D > 0`, bỏ batch đầu tiên log giao (off-by-one trên điểm kéo: `from` của `Pull` là cận trên mở, nên
    /// kéo "từ D + 1 batch" làm mất đúng batch kế sau `D`).
    pub s3: bool,
    /// Storage (S4): đọc `rv < D` lấy từ engine thay vì trả `TooOld` (đọc thấy giá trị mới hơn `rv`).
    pub s4: bool,
    /// Storage (S5): `ClearRange` chỉ che key đang có trong RAM, không ghi range-tombstone cho key chỉ nằm trong engine.
    pub s5: bool,
    /// Storage (S6): thêm điểm `await` (buggify) giữa lúc quyết định phần RAM và lúc lấy vé đọc engine, nên một flush chen vào được.
    pub s6: bool,
    /// Engine (E1): storage chạy trên `Engine<E1>`, bỏ kiểm crc khi đọc page (`vanta_btree::E1`), nên page hỏng trả byte rác lên client.
    pub e1: bool,
}

/// Timeout của mọi `call` RPC trong M1. Lớn hơn `BACKOFF_CAP + CONNECT_TIMEOUT` (70 ms, `rpc` assert) và nhỏ hơn partition
/// dài nhất của swarm (`vanta-sim/src/swarm.rs`: một partition dài `[w/200, w/20 + w/5]`, `w` = 10 s, tức 50 ms..2,5 s)
/// để đường timeout/retry bị chạm, không bị che bởi một timeout dài hơn mọi partition.
pub const RPC_TIMEOUT: Duration = Duration::from_millis(120);

/// Thời gian xử lý của một bước ở điểm crash có nhãn. Process bị kill chỉ được tính vào một nhãn khi nó đang treo đúng ở
/// điểm đó, nên điểm treo 1 ns gần như không bao giờ trúng; một bước xử lý cỡ chục micro giây (mô hình thời gian CPU
/// giữa hai bước chuyển trạng thái) thì trúng được ở tỷ lệ nhỏ nhưng đo được.
const STEP: Duration = Duration::from_micros(200);

/// Điểm crash có nhãn (red-team mục 13): `track_caller` không đi qua `.await`, nên mỗi vai trò đặt tường minh một
/// điểm treo `STEP` trước và sau mỗi bước chuyển trạng thái; crash rơi vào đó được đếm theo dòng gọi.
#[track_caller]
pub(crate) fn crash_point() -> Sleep {
    vanta_rt::sleep(STEP)
}
