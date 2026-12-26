// New in taktlog. This file has no upstream source.
//! The integration tests of the server. All tests are in one test program.
//!
//! - `common`: the test setup.
//! - `upstream`: the tests of influxdb3_server/src/tests.rs of the upstream repository.
//! - `dedup`: the tests of influxdb3_server/tests/lib.rs of the upstream repository.
//! - `additions`: the tests for the parts that are not in upstream.

mod additions;
mod common;
mod dedup;
mod upstream;
