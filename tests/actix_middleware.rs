//! Actix middleware: same bounded labels as the Axum one.

#![cfg(feature = "actix")]

use actix_web::{App, HttpResponse, http::Method, test, web};
use tonggeret::middleware::actix::Tonggeret;

#[actix_web::test]
async fn labels_stay_bounded() {
    let _ = tonggeret::init(tonggeret::Config::default_light());
    let app = test::init_service(App::new().wrap(Tonggeret).route(
        "/users/{id}",
        web::get().to(|| async { HttpResponse::Ok().finish() }),
    ))
    .await;

    let req = test::TestRequest::get().uri("/users/7").to_request();
    assert_eq!(test::call_service(&app, req).await.status(), 200);
    for i in 0..20 {
        let req = test::TestRequest::get()
            .uri(&format!("/scan-{i}"))
            .to_request();
        assert_eq!(test::call_service(&app, req).await.status(), 404);
        let req = test::TestRequest::default()
            .method(Method::from_bytes(format!("VERB{i}").as_bytes()).unwrap())
            .uri("/users/7")
            .to_request();
        test::call_service(&app, req).await;
    }

    let text = tonggeret::prometheus_text().unwrap();
    assert!(text.contains(r#"method="GET",path="/users/{id}",status="200""#));
    assert!(text.contains(r#"method="GET",path="unmatched",status="404""#));
    assert!(text.contains(r#"method="OTHER""#));
    assert!(!text.contains("scan-") && !text.contains("VERB"), "{text}");
}
