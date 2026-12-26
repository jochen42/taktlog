// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_server/src/all_paths.rs. Licence: MIT OR Apache-2.0.
// The port removed: the v1 and v2 paths, the processing engine and plugin paths, the telemetry test path, the heap profile path.
//! The paths of the HTTP API.
//!
//! When you add a path here, add an arm in `crate::route_template` too. Without that arm the new
//! route has the label `other` in `/metrics`.

pub(crate) const API_V3_WRITE: &str = "/api/v3/write_lp";
pub(crate) const API_V3_QUERY_SQL: &str = "/api/v3/query_sql";
pub(crate) const API_V3_QUERY_INFLUXQL: &str = "/api/v3/query_influxql";
pub const API_V3_HEALTH: &str = "/health";
pub const API_V3_READY: &str = "/ready";
pub(crate) const API_V3_CONFIGURE_DISTINCT_CACHE: &str = "/api/v3/configure/distinct_cache";
pub(crate) const API_V3_CONFIGURE_LAST_CACHE: &str = "/api/v3/configure/last_cache";
pub(crate) const API_V3_CONFIGURE_DATABASE: &str = "/api/v3/configure/database";
pub(crate) const API_V3_CONFIGURE_TABLE: &str = "/api/v3/configure/table";
pub(crate) const API_V3_CONFIGURE_DATABASE_RETENTION_PERIOD: &str =
    "/api/v3/configure/database/retention_period";
/// The answer is 200 if a load balancer must prefer this node for queries.
pub const API_READY_FOR_QUERIES: &str = "/ready/queries";
pub(crate) const API_V3_CLUSTER: &str = "/api/v3/cluster";
pub(crate) const API_V3_CLUSTER_NODE: &str = "/api/v3/cluster/node";
pub const API_METRICS: &str = "/metrics";
pub const API_PING: &str = "/ping";
pub(crate) const API_V3_CONFIGURE_TOKEN: &str = "/api/v3/configure/token";
pub(crate) const API_V3_CONFIGURE_ADMIN_TOKEN: &str = "/api/v3/configure/token/admin";
pub(crate) const API_V3_CONFIGURE_ADMIN_TOKEN_REGENERATE: &str =
    "/api/v3/configure/token/admin/regenerate";
pub(crate) const API_V3_CONFIGURE_NAMED_ADMIN_TOKEN: &str = "/api/v3/configure/token/named_admin";

/****** headers ********/
pub(crate) const API_HEADER_CLUSTER_UUID: &str = "cluster-uuid";
