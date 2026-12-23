// [LAYER: UI]
//! Security headers, request-ID propagation, strict CORS allowlist, and saturation guard middleware
//! (mirrors GALXAI's `src/api.rs` and `src/ui/auth_cors.rs` middleware chain).

use std::sync::{Arc, OnceLock};

use axum::body::Body;
use axum::http::{header, HeaderValue, Method, Request, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use tokio::sync::Semaphore;
use uuid::Uuid;

const GLOBAL_HTTP_MAX_CONCURRENT: usize = 2_048;

fn global_http_semaphore() -> &'static Arc<Semaphore> {
    static SEM: OnceLock<Arc<Semaphore>> = OnceLock::new();
    SEM.get_or_init(|| Arc::new(Semaphore::new(GLOBAL_HTTP_MAX_CONCURRENT)))
}

fn resolve_allowed_origin(origin: &str) -> Option<String> {
    let trimmed = origin.trim();
    if trimmed.is_empty() {
        return None;
    }
    let is_local = std::env::var("HEAV3NS_LOCAL")
        .map(|v| matches!(v.trim(), "1" | "true" | "TRUE"))
        .unwrap_or(true);
    if trimmed == "capacitor://localhost" || trimmed == "https://localhost" {
        return Some(trimmed.to_string());
    }
    if is_local
        && (trimmed.starts_with("http://127.0.0.1:")
            || trimmed.starts_with("http://localhost:")
            || trimmed == "http://127.0.0.1"
            || trimmed == "http://localhost")
    {
        return Some(trimmed.to_string());
    }
    if let Ok(raw_list) = std::env::var("HEAV3NS_CORS_ORIGINS") {
        for candidate in raw_list.split(',').map(str::trim) {
            if !candidate.is_empty() && candidate.eq_ignore_ascii_case(trimmed) {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

pub async fn security_and_cors_middleware(req: Request<Body>, next: Next) -> Response {
    let path = req.uri().path().to_string();
    let method = req.method().clone();
    let origin = req
        .headers()
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let req_id = req
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty() && s.len() <= 64)
        .map(str::to_string)
        .unwrap_or_else(|| format!("req_{}", &Uuid::new_v4().simple().to_string()[..24]));

    // Deny CORS on internal routes
    let allowed_origin = if path.starts_with("/internal/") {
        None
    } else {
        origin.as_deref().and_then(resolve_allowed_origin)
    };

    if method == Method::OPTIONS && origin.is_some() {
        let mut resp = StatusCode::NO_CONTENT.into_response();
        apply_headers(&mut resp, &req_id, &path, allowed_origin.as_deref());
        return resp;
    }

    // Saturation guard (bypass /health and /healthz)
    let _permit = if path != "/health" && path != "/healthz" {
        match global_http_semaphore().clone().try_acquire_owned() {
            Ok(p) => Some(p),
            Err(_) => {
                let mut resp = (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{\"ok\":false,\"error\":{\"code\":\"overloaded\",\"message\":\"server at capacity\"}}",
                )
                    .into_response();
                resp.headers_mut()
                    .insert("retry-after", HeaderValue::from_static("2"));
                apply_headers(&mut resp, &req_id, &path, allowed_origin.as_deref());
                return resp;
            }
        }
    } else {
        None
    };

    let mut resp = next.run(req).await;
    apply_headers(&mut resp, &req_id, &path, allowed_origin.as_deref());
    resp
}

fn apply_headers(resp: &mut Response, req_id: &str, path: &str, allowed_origin: Option<&str>) {
    if resp.status() == StatusCode::SWITCHING_PROTOCOLS {
        return;
    }
    let hdrs = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(req_id) {
        hdrs.insert("x-request-id", v);
    }
    hdrs.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    hdrs.insert("x-frame-options", HeaderValue::from_static("DENY"));
    hdrs.insert(
        "referrer-policy",
        HeaderValue::from_static("strict-origin-when-cross-origin"),
    );
    hdrs.insert(
        "permissions-policy",
        HeaderValue::from_static("camera=(), microphone=(), geolocation=()"),
    );
    if path.starts_with("/v1/auth")
        || path.starts_with("/v1/admin")
        || path.starts_with("/v1/profile")
    {
        hdrs.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-store, max-age=0"),
        );
    }
    if let Some(orig) = allowed_origin {
        if let Ok(v) = HeaderValue::from_str(orig) {
            hdrs.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, v);
        }
        hdrs.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, PUT, PATCH, DELETE, OPTIONS"),
        );
        hdrs.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static(
                "authorization, content-type, idempotency-key, x-request-id, x-heav3ns-admin-key, last-event-id",
            ),
        );
        hdrs.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static(
                "x-request-id, etag, x-heav3ns-workload-lane, x-heav3ns-lane-limit, x-heav3ns-lane-circuit, x-heav3ns-work-status, x-heav3ns-work-sha256",
            ),
        );
        hdrs.insert(header::VARY, HeaderValue::from_static("Origin"));
    }
}
