//! A node of taktlog. See `docs/design.md`.
//!
//! A write goes through Raft into a buffer on each node, a SQL query runs through the query
//! engine on each node, and a flush moves rows from the buffer to Parquet.

pub mod admission;
pub mod bucket;
pub mod caches;
pub mod catalog_store;
pub mod core;
pub mod digest;
pub mod engine;
pub mod entry;
pub mod flush;
pub mod flusher;
pub mod import;
pub mod keeper;
pub mod log_store;
pub mod machine;
pub mod memory;
pub mod metrics;
pub mod net;
pub mod no_wal;
pub mod node;
pub mod plan;
pub mod queries;
pub mod restore;
pub mod server;
pub mod settings;
pub mod snapshot;
pub mod state;
pub mod tail;
pub mod validator;
pub mod wire;
pub mod write;
