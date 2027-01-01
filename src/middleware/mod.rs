//! Plug-and-play framework middleware.
//!
//! All middlewares record through [`crate::engine`] (dual-dispatched to
//! Prometheus + Fjall automatically):
//! * `http_requests_total{method,path,status}` (counter) via `track`
//! * `http_request_duration_ms{method,path}` (histogram, milliseconds) via `track`
//! * `visitors_total{region}` (counter) via `track_visitors` / `TrackVisitors`
//! * `unique_visitors_estimate{region}` (gauge) via
//!   [`crate::visitors::VisitorsTracker::snapshot`] (see [`crate::visitors`])

//!
//! Labels are bounded: requests matching no route share the `path` value
//! [`UNMATCHED_PATH`], and non-standard methods share `OTHER`.

/// `path` label for requests that match no route. Raw paths are never used:
/// any client could otherwise create unlimited series.
pub const UNMATCHED_PATH: &str = "unmatched";

/// Bounded `method` label; clients may send arbitrary method tokens.
#[cfg(any(feature = "axum", feature = "actix"))]
fn method_label(method: &str) -> &'static str {
    const KNOWN: [&str; 9] = [
        "GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS", "PATCH", "CONNECT", "TRACE",
    ];
    KNOWN
        .into_iter()
        .find(|known| *known == method)
        .unwrap_or("OTHER")
}

#[cfg(feature = "axum")]
pub mod axum;

#[cfg(feature = "actix")]
pub mod actix;
