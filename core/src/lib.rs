#![forbid(unsafe_code)]
//! `blocklog-core` — Pure-Rust columnar compressed event store, spatial Bloom
//! index, query/parameter parser, rollback ledger, and MiniMessage formatter for
//! the BlockLog WASM plugin.
//!
//! Zero host or WASM coupling: the storage engine runs identically in native
//! unit tests and inside `wasm32-wasip2` through the tiny [`store::FileBackend`]
//! trait.

pub mod bloom;
pub mod complete;
pub mod config;
pub mod dict;
pub mod format;
pub mod model;
pub mod query;
pub mod rollback_log;
pub mod segment;
pub mod store;
