// [LAYER: UI]
//! Content-addressed public game asset delivery (`/v1/assets/*path`, `/staging/assets/*path`).
//! Enforces strict public-bucket isolation, SHA-256 ETags, and `304 Not Modified` handling.

use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};

use crate::core::HeavensGameFabric;
use crate::domain::types::AssetBucketClass;
use crate::ui::http_helpers::error_response;

pub async fn get_public_asset(
    State(fabric): State<HeavensGameFabric>,
    headers: HeaderMap,
    Path(asset_path): Path<String>,
) -> Response {
    match fabric
        .assets()
        .get_bytes(AssetBucketClass::PublicAssets, &asset_path)
    {
        Ok(Some((bytes, content_type, etag))) => {
            if let Some(if_none_match) = headers
                .get(header::IF_NONE_MATCH)
                .and_then(|v| v.to_str().ok())
            {
                if if_none_match.trim() == etag {
                    let mut resp = StatusCode::NOT_MODIFIED.into_response();
                    if let Ok(v) = HeaderValue::from_str(&etag) {
                        resp.headers_mut().insert(header::ETAG, v);
                    }
                    return resp;
                }
            }
            let mut resp = (StatusCode::OK, bytes).into_response();
            if let Ok(v) = HeaderValue::from_str(&content_type) {
                resp.headers_mut().insert(header::CONTENT_TYPE, v);
            }
            if let Ok(v) = HeaderValue::from_str(&etag) {
                resp.headers_mut().insert(header::ETAG, v);
            }
            let cache_val = if asset_path.ends_with(".json") {
                "public, max-age=60, stale-while-revalidate=300"
            } else {
                "public, max-age=31536000, immutable"
            };
            resp.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static(cache_val));
            resp
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            "{\"ok\":false,\"error\":{\"code\":\"not_found\",\"message\":\"asset not found\"}}",
        )
            .into_response(),
        Err(e) => error_response(e),
    }
}
