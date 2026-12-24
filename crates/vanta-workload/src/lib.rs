//! Workload toy + registry. Phase 06: chỉ `smoke` (và fixture `smoke-bug`) để kiểm harness trước khi có workload
//! thật (DurableLog, PrimaryBackupRegister: phase 07 thêm vào `WORKLOADS`).
#![forbid(unsafe_code)]

pub mod btree_engine;
pub mod codec_fuzz;
pub mod coord_register;
pub mod durablelog;
pub mod hidden_log;
pub mod hidden_register;
pub mod history;
pub mod kv_bank;
mod kv_fleet;
mod kv_harness;
pub mod kv_random;
pub mod kv_register;
mod kv_sched;
pub mod kv_write_skew;
pub mod linearizability;
pub mod log_server;
pub mod register;
pub mod smoke;
mod wire;
pub mod witness;

use vanta_sim::Entry;

/// Registry: mảng tĩnh con trỏ hàm, không trạng thái. `golden: true` = vào `golden/digests.txt`.
pub static WORKLOADS: [Entry; 99] = [
    Entry::of::<smoke::Smoke<false>>(true),
    // Fixture của harness: workload này CỐ Ý fail khi một điểm `buggify!()` nổ (cho test repro/exit code).
    Entry::of::<smoke::Smoke<true>>(false),
    // PrimaryBackupRegister: bản đúng (golden) và các bug của catalog (fixture, CỐ Ý fail).
    Entry::of::<register::Register<{ register::OK }>>(true),
    Entry::of::<register::Register<{ register::B6 }>>(false),
    Entry::of::<register::Register<{ register::B7 }>>(false),
    Entry::of::<register::Register<{ register::B8 }>>(false),
    Entry::of::<register::Register<{ register::B9 }>>(false),
    Entry::of::<register::Register<{ register::C2 }>>(false),
    // LogServer (M2a phase 02): bản đúng (golden) và các bug (fixture, CỐ Ý fail).
    Entry::of::<log_server::LogServer<0>>(true),
    Entry::of::<log_server::LogServer<1>>(false),
    Entry::of::<log_server::LogServer<2>>(false),
    Entry::of::<log_server::LogServer<3>>(false),
    Entry::of::<log_server::LogServer<4>>(false),
    Entry::of::<log_server::LogServer<5>>(false),
    Entry::of::<log_server::LogServer<6>>(false),
    Entry::of::<log_server::LogServer<7>>(false),
    // DurableLog: bản đúng (golden) và các bug của catalog (fixture, CỐ Ý fail).
    Entry::of::<durablelog::DurableLog<0>>(true),
    Entry::of::<durablelog::DurableLog<1>>(false),
    Entry::of::<durablelog::DurableLog<2>>(false),
    Entry::of::<durablelog::DurableLog<3>>(false),
    Entry::of::<durablelog::DurableLog<4>>(false),
    Entry::of::<durablelog::DurableLog<5>>(false),
    Entry::of::<durablelog::DurableLog<10>>(false),
    Entry::of::<durablelog::DurableLog<11>>(false),
    Entry::of::<durablelog::DurableLog<12>>(false),
    // Fuzz decode (ADR-0013 D2): ngẫu nhiên thuần, gọi mọi decoder; không fault, không đĩa/mạng.
    Entry::of::<codec_fuzz::CodecFuzz>(true),
    // Fuzz decode của message đường transaction M1 (phase 03a); `codec-fuzz` giữ nguyên digest.
    Entry::of::<codec_fuzz::CodecFuzzKv>(true),
    // Đường transaction M1 (phase 03a/03b/04): chưa crash, ghi mù + chỉ đọc + đọc-ghi tranh chấp, resolver, checker witness.
    // Năm fixture đột biến CỐ Ý fail (không golden, không vào CI): không resolver, K4 (storage đọc sớm), K5 (proxy ack
    // sớm), K1 (resolver bỏ kiểm read range), K3 (read range của `get_range` mở sai biên).
    Entry::of::<kv_random::KvRandom<{ kv_random::OK }>>(true),
    Entry::of::<kv_random::KvRandom<{ kv_random::NORESOLVER }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::K4 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::K5 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::K1 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::K3 }>>(false),
    // Đường transaction M1, phase 06: ngân hàng (chuyển tiền, kiểm toán, churn để `expire` chạy, transaction ngủ để có `TooOld`).
    Entry::of::<kv_bank::KvBank<{ kv_bank::OK }>>(true),
    // Catalog bug M1 phase 06b (fixture CỐ Ý fail, không golden): K2/K6/K9/C1 trên `kv-random` (K8 đã chuyển xuống `log-server-k8`), K7/K10 trên `kv-bank`.
    Entry::of::<kv_random::KvRandom<{ kv_random::K2 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::K6 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::K9 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::C1 }>>(false),
    Entry::of::<kv_bank::KvBank<{ kv_bank::K7 }>>(false),
    Entry::of::<kv_bank::KvBank<{ kv_bank::K10 }>>(false),
    // Cặp key với ràng buộc `x + y >= 1`: bắt write skew (thiếu kiểm read range), cặp mỗi transaction đọc cả hai rồi ghi một bên.
    Entry::of::<kv_write_skew::KvWriteSkew>(true),
    // Một key mỗi transaction: witness + WGL từng key (≤ 64 op/key), hai checker phải đồng ý.
    Entry::of::<kv_register::KvRegister>(true),
    // Bug giữ kín (phase 07): chỉ đo độ nhạy, không vào CI.
    Entry::of::<hidden_log::HiddenLog<0>>(false),
    Entry::of::<hidden_register::HiddenRegister<{ hidden_register::H2 }>>(false),
    // Bug giữ kín của M1 (phase 06c): cùng một đột biến, đo trên `kv-random` và `kv-bank`. Không golden, không vào CI.
    Entry::of::<kv_random::KvRandom<{ kv_random::H3 }>>(false),
    Entry::of::<kv_bank::KvBank<{ kv_bank::H3 }>>(false),
    // Mutant M2a phase 03 (chỉ gài cờ, chưa bắt được khi chưa có recovery; đo ở 05b): D13 (ack 2/3), D6 (log giao `> KCV`), D12 (GRV
    // không qua append). Không golden, không vào CI.
    Entry::of::<kv_random::KvRandom<{ kv_random::D13 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D6 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D12 }>>(false),
    // Mutant M2a phase 05b (fixture CỐ Ý fail, không golden): D5, D7, D8, D9, D10, D11, D14 trên `kv-random`.
    Entry::of::<kv_random::KvRandom<{ kv_random::D5 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D7 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D8 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D9 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D10 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D11 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D14 }>>(false),
    // Đối chứng của lịch tường minh (cùng lịch, không đột biến): phải sạch.
    Entry::of::<kv_random::KvRandom<{ kv_random::D5_CTL }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D8_CTL }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D10_CTL }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D11_CTL }>>(false),
    // Mutant M2a phase 06a (liveness, fixture CỐ Ý fail, không golden): D16 candidate không backoff.
    Entry::of::<kv_random::KvRandom<{ kv_random::D16 }>>(false),
    // Ablation D8 phase 06b: không lịch tường minh, chỉ fault ngẫu nhiên (mất AZ, crash máy, bit flip). Fixture, không golden.
    Entry::of::<kv_random::KvRandom<{ kv_random::D8_RAND }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D22 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D22_CTL }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D9_CTL }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D13_CTL }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D19 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D20 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D32 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D32_CTL }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D33 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D33_CTL }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::D6_CTL }>>(false),
    // Mutant S1..S6 của storage trên engine (M3a phase 04a): fixture CỐ Ý fail, không golden.
    Entry::of::<kv_random::KvRandom<{ kv_random::S1 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::S2 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::S3 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::S4 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::S5 }>>(false),
    Entry::of::<kv_random::KvRandom<{ kv_random::S6 }>>(false),
    // Mutant engine E1 trên đường storage (M3a phase 04b): fixture CỐ Ý fail bởi `corrupt_reached_client`, không golden.
    Entry::of::<kv_random::KvRandom<{ kv_random::E1 }>>(false),
    // Coordinator quorum register chạy riêng (M2a phase 04, gate A2): bản đúng (golden) và ba đột biến D1/D2/D3 (fixture
    // CỐ Ý fail, không golden).
    Entry::of::<coord_register::CoordRegister<{ coord_register::OK }>>(true),
    Entry::of::<coord_register::CoordRegister<{ coord_register::D1 }>>(false),
    Entry::of::<coord_register::CoordRegister<{ coord_register::D2 }>>(false),
    Entry::of::<coord_register::CoordRegister<{ coord_register::D3 }>>(false),
    // Engine B+tree COW (M3a phase 02, ADR-0018): bản đúng (golden) và mutant E1..E14 (fixture CỐ Ý fail, không golden; E11..E13 từ phase 03).
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::OK }>>(true),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E1 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E2 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E3 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E4 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E5 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E6 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E7 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E8 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E9 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E10 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E11 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E12 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E13 }>>(false),
    Entry::of::<btree_engine::BtreeEngine<{ btree_engine::E14 }>>(false),
];

pub fn find(name: &str) -> Option<&'static Entry> {
    WORKLOADS.iter().find(|e| e.name == name)
}
