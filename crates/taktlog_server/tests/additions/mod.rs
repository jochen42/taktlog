// New in taktlog. This file has no upstream source.
//! The tests for the parts of the server that are not in upstream.

mod abort;
mod auth;
mod basics;
mod flight_metadata;
mod fresh;
mod guard;
mod logging;
mod startup;
mod timeout;

use crate::common::TestServer;

/// A query with a result of three million rows. The table `cpu` must have one row.
///
/// The result is much larger than the buffers between the server and a client. Thus the
/// query cannot end while the client does not read.
pub(crate) const LARGE_RESULT_SQL: &str =
    "SELECT cpu.host, s.value FROM cpu CROSS JOIN generate_series(1, 3000000) AS s";

/// Writes one row into the table `cpu` of the database `db`.
pub(crate) async fn write_one_cpu_row(server: &TestServer, db: &str, token: Option<&str>) {
    let response = server.write_lp(db, "cpu,host=a val=1i 123", token).await;
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
}
