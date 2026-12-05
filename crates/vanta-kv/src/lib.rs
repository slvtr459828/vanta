//! Đường transaction KV của M1 (ADR-0015): sequencer, commit proxy, resolver, log, storage và client. Mỗi vai trò là
//! một process sim, giao tiếp qua RPC (`rpc`). Crate domain lớp 2: chỉ phụ thuộc `vanta-io`, `vanta-rt`.
#![forbid(unsafe_code)]

pub mod msg;
pub mod rpc;
pub mod types;
