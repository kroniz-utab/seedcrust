use std::sync::{Arc, RwLock};

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, ORIGIN, VARY,
};
use axum::http::{Method, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

use crate::metrics::render_prometheus_metrics;
use crate::state::{ApiFilter, WatcherStore, current_unix_ns};

pub type SharedStore = Arc<RwLock<WatcherStore>>;

#[derive(Debug, Clone, Deserialize, Default)]
pub struct StationQueryParams {
    pub net: Option<String>,
    pub sta: Option<String>,
    pub tag: Option<String>,
    pub status: Option<String>,
    pub group: Option<String>,
    pub band: Option<String>,
    pub loc: Option<String>,
    pub cha: Option<String>,
}

impl From<StationQueryParams> for ApiFilter {
    fn from(q: StationQueryParams) -> Self {
        Self {
            net: q.net.filter(|s| !s.is_empty()),
            sta: q.sta.filter(|s| !s.is_empty()),
            tag: q.tag.filter(|s| !s.is_empty()),
            status: q.status.filter(|s| !s.is_empty()),
            group: q.group.filter(|s| !s.is_empty()),
            band: q.band.filter(|s| !s.is_empty()),
            loc: q.loc.filter(|s| !s.is_empty()),
            cha: q.cha.filter(|s| !s.is_empty()),
        }
    }
}

#[derive(Serialize)]
struct ErrorBody {
    error: &'static str,
    message: String,
}

fn json_error(status: StatusCode, error: &'static str, message: impl Into<String>) -> Response {
    (
        status,
        axum::Json(ErrorBody {
            error,
            message: message.into(),
        }),
    )
        .into_response()
}

/// Build the versioned `axum` HTTP router with optional auth and CORS middleware.
pub fn build_router(store: SharedStore) -> Router {
    Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/api/v1/summary", get(handle_summary))
        .route("/api/v1/stations", get(handle_stations))
        .route("/api/v1/stations/{net_sta}", get(handle_station_detail))
        .route("/api/v1/streams", get(handle_streams))
        .route("/api/v1/gaps", get(handle_gaps))
        .route("/metrics", get(handle_metrics))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&store),
            auth_and_cors_middleware,
        ))
        .with_state(store)
}

async fn handle_healthz(State(store): State<SharedStore>) -> Response {
    let Ok(guard) = store.read() else {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "lock_poisoned",
            "state lock poisoned",
        );
    };
    axum::Json(guard.health_view()).into_response()
}

async fn handle_summary(
    State(store): State<SharedStore>,
    Query(query): Query<StationQueryParams>,
) -> Response {
    let Ok(guard) = store.read() else {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "lock_poisoned",
            "state lock poisoned",
        );
    };
    let resp = guard.summary_view_at(&query.into(), current_unix_ns());
    axum::Json(resp).into_response()
}

async fn handle_stations(
    State(store): State<SharedStore>,
    Query(query): Query<StationQueryParams>,
) -> Response {
    let Ok(guard) = store.read() else {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "lock_poisoned",
            "state lock poisoned",
        );
    };
    let resp = guard.stations_view_at(&query.into(), current_unix_ns());
    axum::Json(resp).into_response()
}

async fn handle_station_detail(
    State(store): State<SharedStore>,
    Path(net_sta): Path<String>,
) -> Response {
    let Some((net, sta)) = net_sta.split_once('_') else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "invalid_station_key",
            "station path must use {net}_{sta} underscore separator",
        );
    };
    if net.is_empty() || sta.is_empty() || sta.contains('_') {
        return json_error(
            StatusCode::BAD_REQUEST,
            "invalid_station_key",
            "station path must use {net}_{sta} underscore separator",
        );
    }

    let Ok(guard) = store.read() else {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "lock_poisoned",
            "state lock poisoned",
        );
    };
    match guard.station_detail_at(net, sta, current_unix_ns()) {
        Some(detail) => axum::Json(detail).into_response(),
        None => json_error(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("station {net_sta} not found or outside active scope"),
        ),
    }
}

async fn handle_streams(
    State(store): State<SharedStore>,
    Query(query): Query<StationQueryParams>,
) -> Response {
    let Ok(guard) = store.read() else {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "lock_poisoned",
            "state lock poisoned",
        );
    };
    let resp = guard.streams_view_at(&query.into(), current_unix_ns());
    axum::Json(resp).into_response()
}

async fn handle_gaps(
    State(store): State<SharedStore>,
    Query(query): Query<StationQueryParams>,
) -> Response {
    let Ok(guard) = store.read() else {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "lock_poisoned",
            "state lock poisoned",
        );
    };
    let resp = guard.gaps_view_at(&query.into(), current_unix_ns());
    axum::Json(resp).into_response()
}

async fn handle_metrics(State(store): State<SharedStore>) -> Response {
    let Ok(guard) = store.read() else {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "lock_poisoned",
            "state lock poisoned",
        );
    };
    if !guard.config.metrics.prometheus_enabled {
        return json_error(
            StatusCode::NOT_FOUND,
            "metrics_disabled",
            "prometheus metrics endpoint is disabled by default; set metrics.prometheus_enabled = true to enable",
        );
    }
    let body = render_prometheus_metrics(&guard, current_unix_ns());
    (
        StatusCode::OK,
        [(
            CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}

async fn auth_and_cors_middleware(
    State(store): State<SharedStore>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let (bearer_expected, api_key_expected, cors_origins) = {
        let Ok(guard) = store.read() else {
            return json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "lock_poisoned",
                "state lock poisoned",
            );
        };
        (
            guard
                .config
                .http
                .active_bearer_token()
                .map(ToString::to_string),
            guard.config.http.active_api_key().map(ToString::to_string),
            guard.config.http.cors_allowed_origins.clone(),
        )
    };

    let req_origin = req
        .headers()
        .get(ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);

    let cors_decision = evaluate_cors(req_origin.as_deref(), &cors_origins);

    if req.method() == Method::OPTIONS {
        return match cors_decision {
            CorsDecision::Allow(allow_val) => {
                let mut resp = StatusCode::NO_CONTENT.into_response();
                apply_cors_headers(resp.headers_mut(), &allow_val);
                resp
            }
            CorsDecision::None => StatusCode::NO_CONTENT.into_response(),
            CorsDecision::Deny => {
                json_error(StatusCode::FORBIDDEN, "cors_denied", "origin not allowed")
            }
        };
    }

    let path = req.uri().path();
    let requires_auth =
        path != "/healthz" && (bearer_expected.is_some() || api_key_expected.is_some());

    if requires_auth
        && !is_authorized(
            req.headers(),
            bearer_expected.as_deref(),
            api_key_expected.as_deref(),
        )
    {
        let mut resp = json_error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid Bearer token / X-API-Key",
        );
        if let CorsDecision::Allow(allow_val) = cors_decision {
            apply_cors_headers(resp.headers_mut(), &allow_val);
        }
        return resp;
    }

    let mut resp = next.run(req).await;
    if let CorsDecision::Allow(allow_val) = cors_decision {
        apply_cors_headers(resp.headers_mut(), &allow_val);
    }
    resp
}

enum CorsDecision {
    None,
    Allow(String),
    Deny,
}

fn evaluate_cors(origin: Option<&str>, allowlist: &[String]) -> CorsDecision {
    if allowlist.is_empty() {
        return CorsDecision::None;
    }
    let Some(origin) = origin else {
        return CorsDecision::None;
    };
    if allowlist.iter().any(|entry| entry == "*") {
        return CorsDecision::Allow("*".to_string());
    }
    if allowlist.iter().any(|entry| entry == origin) {
        return CorsDecision::Allow(origin.to_string());
    }
    CorsDecision::Deny
}

fn apply_cors_headers(headers: &mut HeaderMap, allow_origin: &str) {
    if let Ok(val) = HeaderValue::from_str(allow_origin) {
        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, val);
    }
    headers.insert(VARY, HeaderValue::from_static("Origin"));
    headers.insert(
        ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, OPTIONS"),
    );
    headers.insert(
        ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Authorization, X-API-Key, Content-Type"),
    );
}

fn is_authorized(
    headers: &HeaderMap,
    bearer_expected: Option<&str>,
    api_key_expected: Option<&str>,
) -> bool {
    let bearer_ok = bearer_expected.is_some_and(|expected| {
        headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| {
                s.strip_prefix("Bearer ")
                    .or_else(|| s.strip_prefix("bearer "))
            })
            .is_some_and(|provided| constant_time_str_eq(provided, expected))
    });

    let api_key_header = HeaderName::from_static("x-api-key");
    let api_key_ok = api_key_expected.is_some_and(|expected| {
        headers
            .get(&api_key_header)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|provided| constant_time_str_eq(provided, expected))
    });

    bearer_ok || api_key_ok
}

fn constant_time_str_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    ab.len() == bb.len() && bool::from(ab.ct_eq(bb))
}
