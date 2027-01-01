//! Axum middleware: bounded labels and visitor identity.

#![cfg(feature = "axum")]

use std::net::SocketAddr;

use axum::{
    Router,
    body::Body,
    extract::ConnectInfo,
    http::{Request, StatusCode, Uri},
    middleware::from_fn,
    routing::get,
};
use tonggeret::middleware::axum::{track, track_visitors};
use tower::ServiceExt as _;

fn app() -> Router {
    let _ = tonggeret::init(tonggeret::Config::default_light());
    Router::new()
        .route("/users/{id}", get(|| async { "hi" }))
        .layer(from_fn(track))
}

async fn send(method: &str, uri: Uri) -> StatusCode {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    app().oneshot(req).await.unwrap().status()
}

#[tokio::test]
async fn labels_stay_bounded() {
    assert_eq!(send("GET", Uri::from_static("/users/7")).await, 200);
    for i in 0..50 {
        let uri = format!("/scan-{i}").parse().unwrap();
        assert_eq!(send("GET", uri).await, 404);
        send(&format!("VERB{i}"), Uri::from_static("/users/7")).await;
    }
    // Multi-byte character across byte 128 used to panic.
    let long = Uri::try_from(format!("/{}", "é".repeat(100)).as_bytes()).unwrap();
    assert_eq!(send("GET", long).await, 404);

    let text = tonggeret::prometheus_text().unwrap();
    assert!(text.contains(r#"method="GET",path="/users/{id}",status="200""#));
    assert!(text.contains(r#"method="GET",path="unmatched",status="404""#));
    assert!(text.contains(r#"method="OTHER""#));
    assert!(!text.contains("scan-") && !text.contains("VERB"), "{text}");
}

#[tokio::test]
async fn reconnecting_visitor_is_counted_once() {
    let app = Router::new()
        .route("/", get(|| async { "hi" }))
        .layer(from_fn(track_visitors));
    for port in 1_000..1_050 {
        let mut req = Request::builder().uri("/").body(Body::empty()).unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([192, 0, 2, 1], port))));
        app.clone().oneshot(req).await.unwrap();
    }
    assert_eq!(
        tonggeret::visitors::global_tracker().estimate("unknown"),
        1,
        "the client port must not be part of the identity"
    );
}
