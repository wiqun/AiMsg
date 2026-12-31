#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)
)]

//! AiHauler: distributed transactional message queue powered by `wiqun/AiDb` v2.0
//! and synchronous Ready-Loop MultiRaft.

pub mod cluster;
pub mod codec;
pub mod common;
pub mod engine;
pub mod protocol;
pub mod server;
pub mod storage;
