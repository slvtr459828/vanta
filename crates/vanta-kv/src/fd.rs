//! Failure detector và candidate (ADR-0017 R5, phase 06a). Không có oracle: hệ tự phát hiện master chết hay kẹt và tự dựng
//! master mới; chỉ phát hiện crash process (machine/AZ/partition dài là việc của 06b).
//!
//! - **`T_fd = K × NET_P999`.** `NET_P999` = p99.9 của trễ một chiều ở hồ sơ mạng tĩnh, tính cả đuôi dài của swarm: nền
//!   `DEFAULT_LINK` 200 µs + jitter < 100 µs (tối đa 300 µs), đuôi dài nhân tối đa 128 lần (`TAIL_Q8`, hệ số cuối) khi
//!   `tail_ppm` từ 20 000 trở lên; p99.9 chạm hệ số cuối ở `tail_ppm` lớn nhất của swarm (200 000), tức 128 × 300 µs =
//!   38,4 ms, làm tròn 40 ms. `K = 4`: một vòng `Hb`+`HbAck` ở p99.9 tệ nhất là 2 × 40 = 80 ms, cộng một chu kỳ nhịp
//!   (`HB_PERIOD`, 40 ms) vẫn dưới `T_FD = 160 ms` với dư; K nhỏ hơn thì nghi nhầm master khoẻ ở đuôi dài, K lớn hơn thì
//!   phát hiện chậm vô ích. `T_FD` phải > `BACKOFF_CAP + CONNECT_TIMEOUT` (70 ms, `rpc` assert) nên K >= 2 là cận dưới.
//! - **Nhịp tim** `Hb{gen, step, progress}`: master gửi tới candidate (suốt đời) và tới proxy/resolver/log của gen (sau `Opened`).
//!   `step` = bước recovery đang chạy, 0 khi đã mở; `progress` = số batch đã chép (bước 4 dài theo lịch sử). Bên nhận trả
//!   `HbAck` hoặc `WrongGen`.
//! - **Candidate**: mỗi AZ một cái, sống trong process worker của máy đầu AZ. Nghi master khi không có `Hb` quá `T_FD`
//!   hoặc recovery đứng yên (cả `step` lẫn `progress`) quá `stall(fails)`. Candidate `i` chờ thêm `i × T_FD`, thêm jitter luỹ thừa 2 sau
//!   mỗi lần recovery trước không mở được, rồi kiểm lại (một lần kiểm gộp mọi timer đã chồng lại: đọc trạng thái mới nhất,
//!   `peek`) trước khi tuyển master gen kế. Master tuyển vào chỉ nhờ `read(g)` thắng ở register (R2): gen thua `Rejected` thì
//!   chết lặng, candidate thấy im lặng rồi thử gen cao hơn sau backoff.
use std::cell::Cell;
use std::rc::Rc;

use vanta_rt::{
    Addr, Duration, Instant, Listener, MachineId, Port, Stream, now, process_alive, sleep, spawn,
    with_rng,
};

use crate::coord;
use crate::msg::{CtlReq, CtlResp, Role};
use crate::rpc::{RpcClient, serve};
use crate::types::Gen;
use crate::worker::{self, Env};

/// p99.9 trễ một chiều ở hồ sơ mạng tĩnh có đuôi dài của swarm (xem đầu file).
pub const NET_P999: Duration = Duration::from_millis(40);
/// Hệ số của `T_fd` (xem đầu file).
pub const K: u64 = 4;
/// Ngưỡng nghi một process không còn sống: `K × NET_P999`.
pub const T_FD: Duration = Duration::from_millis(40 * K);
/// Phần thời gian chờ phát hiện cộng vào `HEAL_BASE` của workload kv (ms): lúc heal bắt đầu một master có thể vừa chết, và hệ
/// phải chờ trước khi recovery (~35 ms) chạy. Cận tệ nhất của candidate (`run_candidate`): `T_FD` để nghi + `i × T_FD` stagger
/// của candidate cuối (`i = 2`) + jitter `T_FD << min(fails - 1, 4)` của `wait` khi `fails >= 5` (tối đa `16 × T_FD`) =
/// `19 × T_FD`. `HEAL_BASE = heal ổn định đo ở --faults off + DETECT_MS`, `T = liveness_k × HEAL_BASE`.
pub const DETECT_MS: u64 = 19 * 40 * K;
/// Chu kỳ gửi `Hb`.
pub const HB_PERIOD: Duration = Duration::from_millis(40);
/// Cổng candidate trên máy đầu mỗi AZ.
pub const CAND_PORT: Port = 9001;
/// Offset cổng điều khiển so với cổng vai trò (`worker::role_port`).
const CTL_OFFSET: Port = 5;
/// Recovery đứng yên (không đổi bước, không chép thêm batch) lâu hơn `STALL_BASE << min(fails, 3)` thì candidate coi là kẹt.
/// Phải lớn hơn khoảng lặng dài nhất khi khoẻ (một chunk chép, `log::THROUGHPUT`).
const STALL_BASE: Duration = Duration::from_millis(2000);

/// Cổng điều khiển của vai trò tại `a`.
pub fn ctl_of(a: Addr) -> Addr {
    (a.0, a.1 + CTL_OFFSET)
}

/// Phục vụ `Hb` của master gen `generation` trên cổng điều khiển của vai trò.
pub async fn serve_hb(listener: Listener, generation: Gen) {
    serve(listener, move |q: CtlReq| async move {
        match q {
            CtlReq::Hb { generation: g, .. } if g == generation => CtlResp::HbAck { generation },
            CtlReq::Hb { .. } => CtlResp::WrongGen { generation },
            CtlReq::LogStuck { .. } => CtlResp::Ok,
        }
    })
    .await;
}

/// Tiến độ recovery của một master, đi theo mọi `Hb`. Vai trò của gen nhận bản mặc định (0, 0).
#[derive(Default)]
pub struct Progress {
    /// Bước recovery đang chạy, 0 khi đã `Opened`.
    pub step: Cell<u8>,
    /// Số batch đã chép sang log khác trong recovery này (chỉ tăng).
    pub copied: Cell<u64>,
}

/// Gửi `Hb` mỗi `HB_PERIOD` tới `target`. Lỗi RPC (rớt kết nối, timeout) chưa là "chết": thử lại tới khi quá `T_FD` kể từ ack
/// cuối. `give_up`: trả về khi quá hạn đó (vai trò chết); không thì tiếp tục mãi (candidate có thể tạm không với tới được).
/// `streak`: mốc bắt đầu chuỗi ack liên tục hiện tại. Đứt khi quá `T_FD` không có ack (cùng ngưỡng nghi chết): một lần rớt
/// kết nối chưa phải là mất liên lạc.
pub async fn beat(
    target: Addr,
    generation: Gen,
    progress: Rc<Progress>,
    give_up: bool,
    streak: Rc<Cell<Option<Instant>>>,
) {
    let rpc = RpcClient::<CtlReq, CtlResp>::new(target);
    let mut last_ack = now();
    loop {
        let q = CtlReq::Hb {
            generation,
            step: progress.step.get(),
            progress: progress.copied.get(),
        };
        if rpc.call(&q, T_FD).await.is_ok() {
            last_ack = now();
            streak.set(streak.get().or(Some(last_ack)));
        } else if now() - last_ack >= T_FD {
            streak.set(None);
            if give_up {
                return;
            }
        }
        sleep(HB_PERIOD).await;
    }
}

/// Địa chỉ candidate của mọi AZ, từ danh sách worker xếp theo AZ (3 mỗi AZ).
pub fn candidates(workers: &[Addr]) -> Vec<Addr> {
    workers
        .iter()
        .step_by(3)
        .map(|w| (w.0, CAND_PORT))
        .collect()
}

#[derive(Clone, Copy)]
struct View {
    generation: Gen,
    step: u8,
    progress: u64,
    seen_at: Instant,
    step_at: Instant,
}

struct Candidate {
    id: u64,
    machine: MachineId,
    view: Cell<View>,
    /// Số recovery liên tiếp không tới được `Opened`.
    fails: Cell<u32>,
    /// Gen lớn nhất candidate này đã tuyển.
    launched: Cell<Gen>,
    /// D16 (đột biến): không chờ theo thứ tự, không backoff, tuyển lại ngay khi master mình tuyển chết.
    d16: bool,
    /// D22 (đột biến): chỉ `step` đổi mới tính là tiến triển.
    d22: bool,
}

impl Candidate {
    /// Nhận một `Hb`: cập nhật góc nhìn, trả gen cao nhất đã biết.
    fn hear(&self, g: Gen, step: u8, progress: u64) -> CtlResp {
        let v = self.view.get();
        if g < v.generation {
            return CtlResp::WrongGen {
                generation: v.generation,
            };
        }
        let t = now();
        if g > v.generation {
            if v.step != 0 && v.generation > 0 {
                self.fails.set(self.fails.get() + 1);
            }
            self.view.set(View {
                generation: g,
                step,
                progress,
                seen_at: t,
                step_at: t,
            });
        } else {
            let still = step == v.step && (self.d22 || progress == v.progress);
            self.view.set(View {
                seen_at: t,
                step,
                progress,
                step_at: if still { v.step_at } else { t },
                ..v
            });
        }
        if step == 0 {
            self.fails.set(0);
        }
        CtlResp::HbAck { generation: g }
    }

    fn stall(&self) -> Duration {
        Duration::from_nanos(STALL_BASE.as_nanos() << self.fails.get().min(3))
    }

    /// Lúc sớm nhất có thể nghi master.
    fn due(&self, env: &Env) -> Instant {
        let v = self.view.get();
        let mut d = v.seen_at + T_FD;
        if v.step > 0 {
            d = d.min(v.step_at + self.stall());
        }
        if self.d16 && self.own_master_dead(env) {
            d = now();
        }
        d
    }

    fn own_master_dead(&self, env: &Env) -> bool {
        let g = self.launched.get();
        g > 0
            && env.roster.borrow().iter().any(|r| {
                r.role == Role::Master
                    && r.generation == g
                    && r.addr.0 == self.machine
                    && !process_alive(r.pid)
            })
    }

    fn adopt(&self, g: Gen) {
        let t = now();
        self.view.set(View {
            generation: g,
            step: 0,
            progress: 0,
            seen_at: t,
            step_at: t,
        });
    }

    /// Chờ trước khi hành động: thứ tự candidate + jitter luỹ thừa 2 sau mỗi recovery hỏng.
    fn wait(&self) -> Duration {
        let mut ns = T_FD.as_nanos() * self.id;
        let f = self.fails.get();
        if f > 0 {
            let span = T_FD.as_nanos() << (f - 1).min(4);
            ns += with_rng(Stream::App, |r| r.below(span));
        }
        Duration::from_nanos(ns)
    }
}

/// Candidate `id` trên `machine`: lắng nghe `Hb` của master, và tuyển master gen kế khi nghi nó chết hoặc kẹt.
pub async fn run_candidate(env: Rc<Env>, machine: MachineId, id: u64, listener: Listener) {
    let t = now();
    let c = Rc::new(Candidate {
        id,
        machine,
        view: Cell::new(View {
            generation: 0,
            step: 0,
            progress: 0,
            seen_at: t,
            step_at: t,
        }),
        fails: Cell::new(0),
        launched: Cell::new(0),
        d16: env.bugs.d16,
        d22: env.bugs.d22,
    });
    let hear = Rc::clone(&c);
    let _ = spawn(serve(listener, move |q: CtlReq| {
        let c = Rc::clone(&hear);
        async move {
            match q {
                CtlReq::Hb {
                    generation,
                    step,
                    progress,
                } => c.hear(generation, step, progress),
                CtlReq::LogStuck { .. } => CtlResp::Ok,
            }
        }
    }));
    let cc = coord::Client::new(env.coords);
    loop {
        let d = c.due(&env);
        if now() < d {
            sleep(d - now()).await;
            continue;
        }
        if !c.d16 {
            sleep(c.wait()).await;
            if now() < c.due(&env) {
                continue;
            }
        }
        let Ok(r) = cc.peek().await else {
            sleep(HB_PERIOD).await;
            continue;
        };
        if now() < c.due(&env) {
            continue;
        }
        let v = c.view.get();
        if r.value_gen > v.generation {
            // Có master đã ghi register mà ta chưa nghe `Hb`: cho nó `T_FD` rồi mới nghi lại.
            c.adopt(r.value_gen);
            continue;
        }
        let g = v.generation.max(c.launched.get()) + 1;
        c.launched.set(g);
        if v.step != 0 && v.generation > 0 {
            c.fails.set(c.fails.get() + 1);
        }
        let t = now();
        c.view.set(View {
            generation: g,
            step: 1,
            progress: 0,
            seen_at: t,
            step_at: t,
        });
        let env = Rc::clone(&env);
        // `recruit` có thể không bao giờ trả lời (máy tắt): không để nó chặn vòng phát hiện.
        let _ = spawn(async move {
            let _ = worker::recruit(&env, machine, Role::Master, g, 0, Vec::new()).await;
        });
    }
}
