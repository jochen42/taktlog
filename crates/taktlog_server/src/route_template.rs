// Ported from influxdata/influxdb, tag v3.12.3, influxdb3_server/src/route_template.rs. Licence: MIT OR Apache-2.0.
// The port removed: the arms of the removed routes and the template for the plugin paths. The port added: the arm for `/ready`.
//! Maps raw request paths to a bounded set of route-template strings for use
//! as `/metrics` label values. Every path that is not a known route maps to
//! `"other"`, so the set of `path` label values is bounded by construction
//! and never contains client-chosen strings.

use crate::all_paths;

/// Label value for any path that does not match a known route.
pub(crate) const OTHER: &str = "other";

/// Map a raw request path to its route template.
///
/// Keep this in sync with `perform_routing` in `http.rs`. An unmapped new
/// route is not a correctness bug. It shows up as `"other"` until added here.
pub(crate) fn route_template(path: &str) -> &'static str {
    match path {
        all_paths::API_V3_WRITE => "/api/v3/write_lp",
        all_paths::API_V3_QUERY_SQL => "/api/v3/query_sql",
        all_paths::API_V3_QUERY_INFLUXQL => "/api/v3/query_influxql",
        all_paths::API_V3_HEALTH => "/health",
        all_paths::API_V3_READY => "/ready",
        all_paths::API_READY_FOR_QUERIES => "/ready/queries",
        all_paths::API_V3_CLUSTER => "/api/v3/cluster",
        all_paths::API_V3_CLUSTER_NODE => "/api/v3/cluster/node",
        all_paths::API_METRICS => "/metrics",
        all_paths::API_PING => "/ping",
        all_paths::API_V3_CONFIGURE_DISTINCT_CACHE => "/api/v3/configure/distinct_cache",
        all_paths::API_V3_CONFIGURE_LAST_CACHE => "/api/v3/configure/last_cache",
        all_paths::API_V3_CONFIGURE_DATABASE => "/api/v3/configure/database",
        all_paths::API_V3_CONFIGURE_TABLE => "/api/v3/configure/table",
        all_paths::API_V3_CONFIGURE_DATABASE_RETENTION_PERIOD => {
            "/api/v3/configure/database/retention_period"
        }
        all_paths::API_V3_CONFIGURE_TOKEN => "/api/v3/configure/token",
        all_paths::API_V3_CONFIGURE_ADMIN_TOKEN => "/api/v3/configure/token/admin",
        all_paths::API_V3_CONFIGURE_ADMIN_TOKEN_REGENERATE => {
            "/api/v3/configure/token/admin/regenerate"
        }
        all_paths::API_V3_CONFIGURE_NAMED_ADMIN_TOKEN => "/api/v3/configure/token/named_admin",
        _ => OTHER,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KNOWN_ROUTES: [&str; 7] = [
        "/api/v3/write_lp",
        "/api/v3/query_sql",
        "/api/v3/query_influxql",
        "/health",
        "/ready",
        "/metrics",
        "/ping",
    ];

    #[test]
    fn known_routes_map_to_themselves() {
        for route in KNOWN_ROUTES {
            assert_eq!(route_template(route), route);
        }
    }

    #[test]
    fn unknown_paths_map_to_other() {
        // Dashboards key on this exact literal. A change of it is a breaking
        // change to the metric contract.
        assert_eq!(OTHER, "other");

        for path in [
            "/",
            "/wp-admin/setup.php",
            "/api/v3/doesnotexist",
            "/api/v3/test/doesnotexist",
            "/../../etc/passwd",
            // Removed routes. They have no handler, thus they have no template.
            "/write",
            "/api/v2/write",
            "/query",
            "/api/v1/health",
            "/api/v3/engine/my_trigger_path",
            "/api/v3/plugins/files",
        ] {
            assert_eq!(route_template(path), OTHER, "path: {path}");
        }
    }

    #[test]
    fn templates_start_with_slash() {
        for path in KNOWN_ROUTES {
            let template = route_template(path);
            assert_ne!(template, OTHER, "path: {path}");
            assert!(template.starts_with('/'), "template: {template}");
        }
    }
}
