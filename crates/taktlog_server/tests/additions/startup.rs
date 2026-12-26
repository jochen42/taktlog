// New in taktlog. This file has no upstream source.
//! The startup probe and the hand-over of the listener to the server.

use std::sync::{Arc, Mutex};

use taktlog_server::http::ReadinessCheck;
use taktlog_server::startup_probe::{STARTING_MESSAGE, StartupProbe};
use reqwest::StatusCode;

use super::write_one_cpu_row;
use crate::common::{ServerOptions, TestNode, TestServer, bind_listener, http_client};

async fn get(url: &str) -> (StatusCode, String) {
    let response = http_client().get(url).send().await.unwrap();
    (response.status(), response.text().await.unwrap())
}

#[tokio::test]
async fn startup_probe_holds_the_port_until_the_server_takes_it() {
    // The process binds the port first.
    let listener = bind_listener().await;
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{addr}");
    let metrics = Arc::new(metric::Registry::new());
    metrics
        .register_metric::<metric::U64Counter>("startup_test_events", "a counter of this test")
        .recorder(&[])
        .inc(3);

    let probe = StartupProbe::spawn(listener, Some(Arc::clone(&metrics)), None);

    // The process is alive. The node cannot serve requests.
    assert_eq!(
        get(&format!("{url}/health")).await,
        (StatusCode::OK, "OK".into())
    );
    assert_eq!(
        get(&format!("{url}/ready")).await,
        (StatusCode::SERVICE_UNAVAILABLE, STARTING_MESSAGE.into())
    );
    let response = http_client()
        .get(format!("{url}/api/v3/query_sql?db=foo&q=select%201"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()["retry-after"], "5");
    let response = http_client()
        .post(format!("{url}/api/v3/write_lp?db=foo"))
        .body("cpu val=1")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let (status, body) = get(&format!("{url}/metrics")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("startup_test_events_total 3"), "{body}");

    // The slow start work runs here. Then the server takes the listener.
    let node = TestNode::new(0, false).await;
    let listener = probe.into_listener().await.unwrap();
    assert_eq!(listener.local_addr().unwrap(), addr);

    let reason: Arc<Mutex<Option<String>>> =
        Arc::new(Mutex::new(Some("the node loads its files".to_string())));
    let readiness: ReadinessCheck = {
        let reason = Arc::clone(&reason);
        Arc::new(move || reason.lock().unwrap().clone())
    };
    let server = TestServer::start_on(
        node,
        ServerOptions {
            readiness,
            ..Default::default()
        },
        listener,
    );
    assert_eq!(server.addr, addr);

    // The same port now gives the answers of the server.
    assert_eq!(
        get(&format!("{url}/health")).await,
        (StatusCode::OK, "OK".into())
    );
    assert_eq!(
        get(&format!("{url}/ready")).await,
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "the node loads its files".into()
        )
    );
    *reason.lock().unwrap() = None;
    assert_eq!(
        get(&format!("{url}/ready")).await,
        (StatusCode::OK, "OK".into())
    );

    write_one_cpu_row(&server, "foo", None).await;
    let response = server
        .query_sql("foo", "select val from cpu", "json", None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), r#"[{"val":1}]"#);
    let ping: serde_json::Value = http_client()
        .get(format!("{url}/ping"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ping["product_name"], "taktlog");
}

/// The server stops when the shutdown token is cancelled.
#[tokio::test]
async fn server_stops_at_shutdown() {
    let mut server = TestServer::start().await;
    assert_eq!(server.get("/health").await.0, StatusCode::OK);

    server.shutdown.cancel();
    let result = tokio::time::timeout(std::time::Duration::from_secs(10), &mut server.serve_task)
        .await
        .expect("the serve function returns")
        .unwrap();
    assert!(result.is_ok(), "{result:?}");

    let result = http_client().get(server.path("/health")).send().await;
    assert!(result.is_err(), "the port is closed");
}
