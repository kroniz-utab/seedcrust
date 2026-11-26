use std::fs::File;
use std::io::BufReader;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, HttpBody};
use axum::extract::connect_info::Connected;
use axum::extract::{ConnectInfo, State};
use axum::http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    ACCESS_CONTROL_EXPOSE_HEADERS, ALLOW, CONTENT_TYPE, HeaderMap, HeaderValue, ORIGIN, VARY,
};
use axum::http::{Method, Request, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::serve::{IncomingStream, Listener};
use rustls::ServerConfig as RustlsServerConfig;
use rustls_pki_types::CertificateDer;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;
use tower_http::compression::{CompressionLayer, DefaultPredicate, Predicate};

use crate::auth::{authenticate_optional, authenticate_required, exchange_eida_auth_token};
use crate::availability::{execute_availability_request, validate_availability_options};
use crate::config::FdsnwsConfig;
use crate::error::{
    ErrorContext, fdsn_error_response, fdsn_nodata_response, sanitize_empty_status_headers,
};
use crate::openapi::build_openapi_document;
use crate::request::{RequestOptions, ServiceKind};
use crate::runtime::SharedState;
use crate::wadl::{WadlService, render_wadl};

/// FDSN Commonalities v1.2 fallback service version string.
pub const COMMONALITIES_VERSION: &str = "1.2.0";
/// `fdsnws-dataselect` v1.1 implementation version string.
pub const DATASELECT_VERSION: &str = "1.1.0";
/// `fdsnws-station` v1.1 implementation version string.
pub const STATION_VERSION: &str = "1.1.0";
/// `fdsnws-event` v1.2 implementation version string.
pub const EVENT_VERSION: &str = "1.2.0";
/// `fdsnws-availability` v1.0 implementation version string.
pub const AVAILABILITY_VERSION: &str = "1.0.0";

const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const TLS_MAX_CONCURRENT_HANDSHAKES: usize = 256;

/// Peer socket address extracted by both [`TcpListener`] and [`TlsListener`] via `axum::serve`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerAddr(pub SocketAddr);

impl Connected<IncomingStream<'_, TcpListener>> for PeerAddr {
    fn connect_info(target: IncomingStream<'_, TcpListener>) -> Self {
        Self(*target.remote_addr())
    }
}

impl Connected<IncomingStream<'_, TlsListener>> for PeerAddr {
    fn connect_info(target: IncomingStream<'_, TlsListener>) -> Self {
        Self(*target.remote_addr())
    }
}

fn extract_peer_ip(extensions: &axum::http::Extensions) -> Option<IpAddr> {
    extensions
        .get::<ConnectInfo<PeerAddr>>()
        .map(|ci| ci.0.0.ip())
        .or_else(|| {
            extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|ci| ci.0.ip())
        })
}

/// Listener identity injected as a request extension so handlers know whether traffic arrived
/// over `[http]` or `[tls]` and what socket address accepted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListenerContext {
    pub scheme: &'static str,
    pub local_addr: SocketAddr,
}

impl Default for ListenerContext {
    fn default() -> Self {
        Self {
            scheme: "http",
            local_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080),
        }
    }
}

/// Dynamic compression predicate that skips `204`/`304` responses and honors
/// `[http].compression_enabled` across live reloads.
#[derive(Clone)]
struct FdsnCompressionPredicate {
    state: SharedState,
    inner: DefaultPredicate,
}

impl Predicate for FdsnCompressionPredicate {
    fn should_compress<B>(&self, response: &axum::http::Response<B>) -> bool
    where
        B: HttpBody,
    {
        if matches!(
            response.status(),
            StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED
        ) {
            return false;
        }
        let enabled = self.state.snapshot().config.http.compression_enabled;
        enabled && self.inner.should_compress(response)
    }
}

/// Install the workspace-standard `ring` crypto provider once (safe to call multiple times).
pub fn install_rustls_ring_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Build the `axum` [`Router`] for a specific listener context (`http` or `https`).
pub fn build_router(state: SharedState, listener: ListenerContext) -> Router {
    let compression =
        CompressionLayer::new()
            .gzip(true)
            .zstd(true)
            .compress_when(FdsnCompressionPredicate {
                state: Arc::clone(&state),
                inner: DefaultPredicate::new(),
            });

    Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/metrics", get(handle_metrics))
        .route("/openapi.json", get(handle_openapi))
        // Embedded zero-CDN web UI & query builders
        .route("/", get(crate::ui::handle_root_index))
        .route(
            "/fdsnws/dataselect/1/",
            get(crate::ui::handle_dataselect_index),
        )
        .route(
            "/fdsnws/dataselect/1/builder",
            get(crate::ui::handle_dataselect_builder),
        )
        .route(
            "/fdsnws/dataselect/1/builder/",
            get(crate::ui::handle_dataselect_builder),
        )
        .route("/fdsnws/station/1/", get(crate::ui::handle_station_index))
        .route(
            "/fdsnws/station/1/builder",
            get(crate::ui::handle_station_builder),
        )
        .route(
            "/fdsnws/station/1/builder/",
            get(crate::ui::handle_station_builder),
        )
        .route("/fdsnws/event/1/", get(crate::ui::handle_event_index))
        .route(
            "/fdsnws/event/1/builder",
            get(crate::ui::handle_event_builder),
        )
        .route(
            "/fdsnws/event/1/builder/",
            get(crate::ui::handle_event_builder),
        )
        .route(
            "/fdsnws/availability/1/",
            get(crate::ui::handle_availability_index),
        )
        .route(
            "/fdsnws/availability/1/builder",
            get(crate::ui::handle_availability_builder),
        )
        .route(
            "/fdsnws/availability/1/builder/",
            get(crate::ui::handle_availability_builder),
        )
        .route(
            "/fdsnws/ext/availability/1/",
            get(crate::ui::handle_ext_availability_index),
        )
        .route(
            "/fdsnws/ext/availability/1/builder",
            get(crate::ui::handle_ext_availability_builder),
        )
        .route(
            "/fdsnws/ext/availability/1/builder/",
            get(crate::ui::handle_ext_availability_builder),
        )
        // fdsnws-dataselect v1.1
        .route(
            "/fdsnws/dataselect/1/version",
            get(handle_dataselect_version),
        )
        .route(
            "/fdsnws/dataselect/1/application.wadl",
            get(handle_dataselect_wadl),
        )
        .route(
            "/fdsnws/dataselect/1/query",
            get(handle_dataselect_query_get).post(handle_dataselect_query_post),
        )
        .route(
            "/fdsnws/dataselect/1/queryauth",
            get(handle_dataselect_queryauth_get).post(handle_dataselect_queryauth_post),
        )
        .route("/fdsnws/dataselect/1/auth", post(handle_dataselect_auth))
        // fdsnws-station v1.1
        .route("/fdsnws/station/1/version", get(handle_station_version))
        .route(
            "/fdsnws/station/1/application.wadl",
            get(handle_station_wadl),
        )
        .route(
            "/fdsnws/station/1/query",
            get(handle_station_query_get).post(handle_station_query_post),
        )
        // fdsnws-event v1.2 (GET only; POST rejected with FDSN 405)
        .route("/fdsnws/event/1/version", get(handle_event_version))
        .route("/fdsnws/event/1/application.wadl", get(handle_event_wadl))
        .route(
            "/fdsnws/event/1/query",
            get(crate::event::handler::handle_event_query).post(handle_event_method_not_allowed),
        )
        .route(
            "/fdsnws/event/1/catalogs",
            get(crate::event::handler::handle_event_catalogs).post(handle_event_method_not_allowed),
        )
        .route(
            "/fdsnws/event/1/contributors",
            get(crate::event::handler::handle_event_contributors)
                .post(handle_event_method_not_allowed),
        )
        // fdsnws-availability v1.0
        .route(
            "/fdsnws/availability/1/version",
            get(handle_availability_version),
        )
        .route(
            "/fdsnws/availability/1/application.wadl",
            get(handle_availability_wadl),
        )
        .route(
            "/fdsnws/availability/1/query",
            get(handle_availability_query_get).post(handle_availability_query_post),
        )
        .route(
            "/fdsnws/availability/1/queryauth",
            get(handle_availability_queryauth_get).post(handle_availability_queryauth_post),
        )
        .route(
            "/fdsnws/availability/1/extent",
            get(handle_availability_extent_get).post(handle_availability_extent_post),
        )
        .route(
            "/fdsnws/availability/1/extentauth",
            get(handle_availability_extentauth_get).post(handle_availability_extentauth_post),
        )
        // fdsnws-availability legacy/SeisComP alias (/fdsnws/ext/availability/1/*)
        .route(
            "/fdsnws/ext/availability/1/version",
            get(handle_ext_availability_version),
        )
        .route(
            "/fdsnws/ext/availability/1/application.wadl",
            get(handle_ext_availability_wadl),
        )
        .route(
            "/fdsnws/ext/availability/1/query",
            get(handle_ext_availability_query_get).post(handle_ext_availability_query_post),
        )
        .route(
            "/fdsnws/ext/availability/1/queryauth",
            get(handle_ext_availability_queryauth_get).post(handle_ext_availability_queryauth_post),
        )
        .route(
            "/fdsnws/ext/availability/1/extent",
            get(handle_ext_availability_extent_get).post(handle_ext_availability_extent_post),
        )
        .route(
            "/fdsnws/ext/availability/1/extentauth",
            get(handle_ext_availability_extentauth_get)
                .post(handle_ext_availability_extentauth_post),
        )
        .fallback(handle_not_found)
        .layer(compression)
        .layer(middleware::from_fn_with_state(
            (Arc::clone(&state), listener),
            compliance_and_cors_middleware,
        ))
        .with_state(state)
}

async fn compliance_and_cors_middleware(
    State((state, listener)): State<(SharedState, ListenerContext)>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    req.extensions_mut().insert(listener);
    state.requests_total.fetch_add(1, Ordering::Relaxed);

    let snap = state.snapshot();
    let cfg = &snap.config;
    let peer_ip = extract_peer_ip(req.extensions());
    let public_base = cfg.http.resolve_public_base_url(
        listener.scheme,
        listener.local_addr,
        peer_ip,
        req.headers(),
    );
    let raw_uri = req.uri().to_string();
    let service_ver = service_version_for_path(req.uri().path());

    // CORS evaluation
    let req_origin = req
        .headers()
        .get(ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(ToString::to_string);
    let cors_decision = evaluate_cors(req_origin.as_deref(), &cfg.http.cors_allowed_origins);

    if req.method() == Method::OPTIONS {
        let mut resp = match cors_decision {
            CorsDecision::Allow(allow_val) => {
                let mut r = StatusCode::NO_CONTENT.into_response();
                apply_cors_headers(r.headers_mut(), &allow_val);
                r
            }
            CorsDecision::None => StatusCode::NO_CONTENT.into_response(),
            CorsDecision::Deny => {
                let ctx = ErrorContext::now(public_base, raw_uri, service_ver);
                fdsn_error_response(StatusCode::FORBIDDEN, "origin not allowed", &ctx)
            }
        };
        sanitize_empty_status_headers(&mut resp);
        return resp;
    }

    // FDSN Commonalities v1.2 URI length enforcement (<= 2000 bytes -> 414)
    if raw_uri.len() > cfg.limits.max_uri_bytes {
        state.errors_total.fetch_add(1, Ordering::Relaxed);
        let ctx = ErrorContext::now(public_base, raw_uri.clone(), service_ver);
        let detail = format!(
            "request URI length {} bytes exceeds maximum allowed {} bytes",
            raw_uri.len(),
            cfg.limits.max_uri_bytes
        );
        let mut resp = fdsn_error_response(StatusCode::URI_TOO_LONG, &detail, &ctx);
        if let CorsDecision::Allow(allow_val) = cors_decision {
            apply_cors_headers(resp.headers_mut(), &allow_val);
        }
        return resp;
    }

    let mut resp = next.run(req).await;
    if resp.status().is_client_error() || resp.status().is_server_error() {
        state.errors_total.fetch_add(1, Ordering::Relaxed);
    }
    if let CorsDecision::Allow(allow_val) = cors_decision {
        apply_cors_headers(resp.headers_mut(), &allow_val);
    }
    sanitize_empty_status_headers(&mut resp);
    resp
}

fn service_version_for_path(path: &str) -> &'static str {
    if path.starts_with("/fdsnws/dataselect/") {
        DATASELECT_VERSION
    } else if path.starts_with("/fdsnws/station/") {
        STATION_VERSION
    } else if path.starts_with("/fdsnws/event/") {
        EVENT_VERSION
    } else if path.starts_with("/fdsnws/availability/")
        || path.starts_with("/fdsnws/ext/availability/")
    {
        AVAILABILITY_VERSION
    } else {
        COMMONALITIES_VERSION
    }
}

pub(crate) fn resolve_request_context(
    cfg: &FdsnwsConfig,
    headers: &HeaderMap,
    extensions: &axum::http::Extensions,
    uri: &Uri,
    service_version: &str,
) -> (String, ErrorContext) {
    let listener = extensions
        .get::<ListenerContext>()
        .copied()
        .unwrap_or_default();
    let peer_ip = extract_peer_ip(extensions);
    let public_base =
        cfg.http
            .resolve_public_base_url(listener.scheme, listener.local_addr, peer_ip, headers);
    let ctx = ErrorContext::now(public_base.clone(), uri.to_string(), service_version);
    (public_base, ctx)
}

async fn handle_healthz(State(state): State<SharedState>) -> Response {
    let snap = state.snapshot();
    let svc = &snap.config.services;
    axum::Json(serde_json::json!({
        "status": "ok",
        "plugin": "crust-fdsnws",
        "version": env!("CARGO_PKG_VERSION"),
        "services": {
            "dataselect": svc.dataselect,
            "station": svc.station,
            "event": svc.event,
            "availability": svc.availability,
            "ext_availability_alias": svc.availability && svc.ext_availability_alias,
        }
    }))
    .into_response()
}

async fn handle_metrics(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    if !snap.config.metrics.prometheus_enabled {
        let (_, ctx) = resolve_request_context(
            &snap.config,
            req.headers(),
            req.extensions(),
            req.uri(),
            COMMONALITIES_VERSION,
        );
        return fdsn_error_response(
            StatusCode::NOT_FOUND,
            "prometheus metrics endpoint is disabled; set [metrics].prometheus_enabled = true to enable",
            &ctx,
        );
    }
    let reqs = state.requests_total.load(Ordering::Relaxed);
    let errs = state.errors_total.load(Ordering::Relaxed);
    let svc = &snap.config.services;
    let body = format!(
        "# HELP crust_fdsnws_requests_total Total HTTP requests handled by crust-fdsnws.\n\
# TYPE crust_fdsnws_requests_total counter\n\
crust_fdsnws_requests_total {reqs}\n\
# HELP crust_fdsnws_errors_total Total 4xx and 5xx HTTP responses emitted by crust-fdsnws.\n\
# TYPE crust_fdsnws_errors_total counter\n\
crust_fdsnws_errors_total {errs}\n\
# HELP crust_fdsnws_service_enabled Whether an FDSN service is enabled (1) or disabled (0).\n\
# TYPE crust_fdsnws_service_enabled gauge\n\
crust_fdsnws_service_enabled{{service=\"dataselect\"}} {}\n\
crust_fdsnws_service_enabled{{service=\"station\"}} {}\n\
crust_fdsnws_service_enabled{{service=\"event\"}} {}\n\
crust_fdsnws_service_enabled{{service=\"availability\"}} {}\n",
        u8::from(svc.dataselect),
        u8::from(svc.station),
        u8::from(svc.event),
        u8::from(svc.availability),
    );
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

async fn handle_openapi(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    let (public_base, _) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        COMMONALITIES_VERSION,
    );
    let doc = build_openapi_document(&snap.config, &public_base);
    let body = serde_json::to_string_pretty(&doc).unwrap_or_else(|_| "{}".to_string());
    (
        StatusCode::OK,
        [(
            CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}

fn plain_version_response(version: &'static str) -> Response {
    (
        StatusCode::OK,
        [(
            CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        )],
        version,
    )
        .into_response()
}

fn wadl_response(service: WadlService, cfg: &FdsnwsConfig, public_base: &str) -> Response {
    let xml = render_wadl(service, cfg, public_base);
    (
        StatusCode::OK,
        [(
            CONTENT_TYPE,
            HeaderValue::from_static("application/xml; charset=utf-8"),
        )],
        xml,
    )
        .into_response()
}

pub(crate) fn disabled_service_response(ctx: &ErrorContext, name: &str) -> Response {
    fdsn_error_response(
        StatusCode::NOT_FOUND,
        &format!("service '{name}' is disabled in configuration"),
        ctx,
    )
}

async fn handle_dataselect_version(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    if !snap.config.services.dataselect {
        let (_, ctx) = resolve_request_context(
            &snap.config,
            req.headers(),
            req.extensions(),
            req.uri(),
            DATASELECT_VERSION,
        );
        return disabled_service_response(&ctx, "dataselect");
    }
    plain_version_response(DATASELECT_VERSION)
}

async fn handle_dataselect_wadl(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        DATASELECT_VERSION,
    );
    if !snap.config.services.dataselect {
        return disabled_service_response(&ctx, "dataselect");
    }
    wadl_response(WadlService::Dataselect, &snap.config, &public_base)
}

async fn handle_station_version(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    if !snap.config.services.station {
        let (_, ctx) = resolve_request_context(
            &snap.config,
            req.headers(),
            req.extensions(),
            req.uri(),
            STATION_VERSION,
        );
        return disabled_service_response(&ctx, "station");
    }
    plain_version_response(STATION_VERSION)
}

async fn handle_station_wadl(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        STATION_VERSION,
    );
    if !snap.config.services.station {
        return disabled_service_response(&ctx, "station");
    }
    wadl_response(WadlService::Station, &snap.config, &public_base)
}

async fn handle_event_version(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    if !snap.config.services.event {
        let (_, ctx) = resolve_request_context(
            &snap.config,
            req.headers(),
            req.extensions(),
            req.uri(),
            EVENT_VERSION,
        );
        return disabled_service_response(&ctx, "event");
    }
    plain_version_response(EVENT_VERSION)
}

async fn handle_event_wadl(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        EVENT_VERSION,
    );
    if !snap.config.services.event {
        return disabled_service_response(&ctx, "event");
    }
    wadl_response(WadlService::Event, &snap.config, &public_base)
}

async fn handle_availability_version(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    if !snap.config.services.availability {
        let (_, ctx) = resolve_request_context(
            &snap.config,
            req.headers(),
            req.extensions(),
            req.uri(),
            AVAILABILITY_VERSION,
        );
        return disabled_service_response(&ctx, "availability");
    }
    plain_version_response(AVAILABILITY_VERSION)
}

async fn handle_availability_wadl(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        AVAILABILITY_VERSION,
    );
    if !snap.config.services.availability {
        return disabled_service_response(&ctx, "availability");
    }
    wadl_response(WadlService::Availability, &snap.config, &public_base)
}

async fn handle_ext_availability_version(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    if !(snap.config.services.availability && snap.config.services.ext_availability_alias) {
        let (_, ctx) = resolve_request_context(
            &snap.config,
            req.headers(),
            req.extensions(),
            req.uri(),
            AVAILABILITY_VERSION,
        );
        return disabled_service_response(&ctx, "ext/availability");
    }
    plain_version_response(AVAILABILITY_VERSION)
}

async fn handle_ext_availability_wadl(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        AVAILABILITY_VERSION,
    );
    if !(snap.config.services.availability && snap.config.services.ext_availability_alias) {
        return disabled_service_response(&ctx, "ext/availability");
    }
    wadl_response(WadlService::ExtAvailability, &snap.config, &public_base)
}

fn dataselect_formats(cfg: &FdsnwsConfig) -> Vec<&'static str> {
    if cfg.services.allow_miniseed3 {
        vec!["miniseed", "mseed", "miniseed3", "mseed3"]
    } else {
        vec!["miniseed", "mseed"]
    }
}

struct PlaceholderSpec<'a> {
    service: ServiceKind,
    version: &'static str,
    enabled: bool,
    require_auth: bool,
    allowed_formats: &'a [&'static str],
    wave_note: &'static str,
}

async fn placeholder_get(
    state: SharedState,
    req: Request<Body>,
    spec: PlaceholderSpec<'_>,
) -> Response {
    let snap = state.snapshot();
    let (_, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        spec.version,
    );
    if !spec.enabled {
        return disabled_service_response(&ctx, spec.service.as_str());
    }
    let uri_str = req.uri().to_string();
    let method_str = req.method().as_str();
    if spec.require_auth {
        if let Err(resp) = authenticate_required(
            &snap.authenticator,
            method_str,
            &uri_str,
            req.headers(),
            &ctx,
        ) {
            return *resp;
        }
    } else if let Err(resp) = authenticate_optional(
        &snap.authenticator,
        method_str,
        &uri_str,
        req.headers(),
        &ctx,
    ) {
        return *resp;
    }
    let query = req.uri().query().unwrap_or("");
    if let Err(err) = RequestOptions::parse_get(spec.service, query, spec.allowed_formats) {
        return fdsn_error_response(err.status_code(), &err.to_string(), &ctx);
    }
    fdsn_error_response(StatusCode::NOT_IMPLEMENTED, spec.wave_note, &ctx)
}

async fn placeholder_post(
    state: SharedState,
    req: Request<Body>,
    spec: PlaceholderSpec<'_>,
) -> Response {
    let (parts, body_stream) = req.into_parts();
    let snap = state.snapshot();
    let (_, ctx) = resolve_request_context(
        &snap.config,
        &parts.headers,
        &parts.extensions,
        &parts.uri,
        spec.version,
    );
    if !spec.enabled {
        return disabled_service_response(&ctx, spec.service.as_str());
    }
    let uri_str = parts.uri.to_string();
    let method_str = parts.method.as_str();
    if spec.require_auth {
        if let Err(resp) = authenticate_required(
            &snap.authenticator,
            method_str,
            &uri_str,
            &parts.headers,
            &ctx,
        ) {
            return *resp;
        }
    } else if let Err(resp) = authenticate_optional(
        &snap.authenticator,
        method_str,
        &uri_str,
        &parts.headers,
        &ctx,
    ) {
        return *resp;
    }
    let max_read = snap.config.limits.max_post_body_bytes.saturating_add(1);
    let body = match axum::body::to_bytes(body_stream, max_read).await {
        Ok(b) => b,
        Err(_) => {
            return fdsn_error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!(
                    "POST request body exceeds maximum allowed size of {} bytes",
                    snap.config.limits.max_post_body_bytes
                ),
                &ctx,
            );
        }
    };
    if let Err(err) = RequestOptions::parse_post(
        spec.service,
        &body,
        &snap.config.limits,
        spec.allowed_formats,
    ) {
        return fdsn_error_response(err.status_code(), &err.to_string(), &ctx);
    }
    fdsn_error_response(StatusCode::NOT_IMPLEMENTED, spec.wave_note, &ctx)
}

async fn handle_dataselect_query_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let formats = dataselect_formats(&snap.config);
    placeholder_get(
        state,
        req,
        PlaceholderSpec {
            service: ServiceKind::Dataselect,
            version: DATASELECT_VERSION,
            enabled: snap.config.services.dataselect,
            require_auth: false,
            allowed_formats: &formats,
            wave_note: "fdsnws-dataselect waveform backend is scheduled for Wave F3",
        },
    )
    .await
}

async fn handle_dataselect_query_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let formats = dataselect_formats(&snap.config);
    placeholder_post(
        state,
        req,
        PlaceholderSpec {
            service: ServiceKind::Dataselect,
            version: DATASELECT_VERSION,
            enabled: snap.config.services.dataselect,
            require_auth: false,
            allowed_formats: &formats,
            wave_note: "fdsnws-dataselect waveform backend is scheduled for Wave F3",
        },
    )
    .await
}

async fn handle_dataselect_queryauth_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let formats = dataselect_formats(&snap.config);
    placeholder_get(
        state,
        req,
        PlaceholderSpec {
            service: ServiceKind::Dataselect,
            version: DATASELECT_VERSION,
            enabled: snap.config.services.dataselect,
            require_auth: true,
            allowed_formats: &formats,
            wave_note: "fdsnws-dataselect waveform backend is scheduled for Wave F3",
        },
    )
    .await
}

async fn handle_dataselect_queryauth_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let formats = dataselect_formats(&snap.config);
    placeholder_post(
        state,
        req,
        PlaceholderSpec {
            service: ServiceKind::Dataselect,
            version: DATASELECT_VERSION,
            enabled: snap.config.services.dataselect,
            require_auth: true,
            allowed_formats: &formats,
            wave_note: "fdsnws-dataselect waveform backend is scheduled for Wave F3",
        },
    )
    .await
}

async fn handle_dataselect_auth(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let (parts, body_stream) = req.into_parts();
    let snap = state.snapshot();
    let (_, ctx) = resolve_request_context(
        &snap.config,
        &parts.headers,
        &parts.extensions,
        &parts.uri,
        DATASELECT_VERSION,
    );
    if !(snap.config.services.dataselect && snap.config.auth.eida_auth_enabled) {
        return fdsn_error_response(
            StatusCode::NOT_FOUND,
            "EIDA Auth Bridge is disabled in configuration",
            &ctx,
        );
    }
    let max_read = snap.config.limits.max_post_body_bytes.saturating_add(1);
    let body = match axum::body::to_bytes(body_stream, max_read).await {
        Ok(b) => b,
        Err(_) => {
            return fdsn_error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!(
                    "POST request body exceeds maximum allowed size of {} bytes",
                    snap.config.limits.max_post_body_bytes
                ),
                &ctx,
            );
        }
    };
    exchange_eida_auth_token(&snap, &parts.headers, &body, &ctx)
}

async fn handle_station_query_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    placeholder_get(
        state,
        req,
        PlaceholderSpec {
            service: ServiceKind::Station,
            version: STATION_VERSION,
            enabled: snap.config.services.station,
            require_auth: false,
            allowed_formats: &["xml", "text"],
            wave_note: "fdsnws-station StationCache backend is scheduled for Wave F4",
        },
    )
    .await
}

async fn handle_station_query_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    placeholder_post(
        state,
        req,
        PlaceholderSpec {
            service: ServiceKind::Station,
            version: STATION_VERSION,
            enabled: snap.config.services.station,
            require_auth: false,
            allowed_formats: &["xml", "text"],
            wave_note: "fdsnws-station StationCache backend is scheduled for Wave F4",
        },
    )
    .await
}

async fn handle_event_method_not_allowed(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let (_, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        EVENT_VERSION,
    );
    if !snap.config.services.event {
        return disabled_service_response(&ctx, "event");
    }
    let mut resp = fdsn_error_response(
        StatusCode::METHOD_NOT_ALLOWED,
        "POST method is not allowed on fdsnws-event; use GET",
        &ctx,
    );
    resp.headers_mut()
        .insert(ALLOW, HeaderValue::from_static("GET, OPTIONS"));
    resp
}

const AVAILABILITY_FORMATS: &[&str] = &["text", "geocsv", "json", "request"];

async fn availability_get(
    state: SharedState,
    req: Request<Body>,
    service: ServiceKind,
    enabled: bool,
    require_auth: bool,
) -> Response {
    let snap = state.snapshot();
    let (_, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        AVAILABILITY_VERSION,
    );
    if !enabled {
        return disabled_service_response(&ctx, service.as_str());
    }
    let uri_str = req.uri().to_string();
    let method_str = req.method().as_str();
    let identity = if require_auth {
        match authenticate_required(
            &snap.authenticator,
            method_str,
            &uri_str,
            req.headers(),
            &ctx,
        ) {
            Ok(id) => Some(id),
            Err(resp) => return *resp,
        }
    } else {
        match authenticate_optional(
            &snap.authenticator,
            method_str,
            &uri_str,
            req.headers(),
            &ctx,
        ) {
            Ok(opt_id) => opt_id,
            Err(resp) => return *resp,
        }
    };
    let query = req.uri().query().unwrap_or("");
    let ro = match RequestOptions::parse_get(service, query, AVAILABILITY_FORMATS) {
        Ok(ro) => ro,
        Err(err) => return fdsn_error_response(err.status_code(), &err.to_string(), &ctx),
    };
    if let Err(msg) = validate_availability_options(&ro) {
        return fdsn_error_response(StatusCode::BAD_REQUEST, &msg, &ctx);
    }
    let Some(driver) = snap.availability_index.as_ref() else {
        return fdsn_nodata_response(
            ro.nodata,
            "no matching availability information found",
            &ctx,
        );
    };
    execute_availability_request(&snap, driver.as_ref(), identity.as_ref(), &ro, &ctx).await
}

async fn availability_post(
    state: SharedState,
    req: Request<Body>,
    service: ServiceKind,
    enabled: bool,
    require_auth: bool,
) -> Response {
    let (parts, body_stream) = req.into_parts();
    let snap = state.snapshot();
    let (_, ctx) = resolve_request_context(
        &snap.config,
        &parts.headers,
        &parts.extensions,
        &parts.uri,
        AVAILABILITY_VERSION,
    );
    if !enabled {
        return disabled_service_response(&ctx, service.as_str());
    }
    let uri_str = parts.uri.to_string();
    let method_str = parts.method.as_str();
    let identity = if require_auth {
        match authenticate_required(
            &snap.authenticator,
            method_str,
            &uri_str,
            &parts.headers,
            &ctx,
        ) {
            Ok(id) => Some(id),
            Err(resp) => return *resp,
        }
    } else {
        match authenticate_optional(
            &snap.authenticator,
            method_str,
            &uri_str,
            &parts.headers,
            &ctx,
        ) {
            Ok(opt_id) => opt_id,
            Err(resp) => return *resp,
        }
    };
    let max_read = snap.config.limits.max_post_body_bytes.saturating_add(1);
    let body = match axum::body::to_bytes(body_stream, max_read).await {
        Ok(b) => b,
        Err(_) => {
            return fdsn_error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!(
                    "POST request body exceeds maximum allowed size of {} bytes",
                    snap.config.limits.max_post_body_bytes
                ),
                &ctx,
            );
        }
    };
    let ro =
        match RequestOptions::parse_post(service, &body, &snap.config.limits, AVAILABILITY_FORMATS)
        {
            Ok(ro) => ro,
            Err(err) => return fdsn_error_response(err.status_code(), &err.to_string(), &ctx),
        };
    if let Err(msg) = validate_availability_options(&ro) {
        return fdsn_error_response(StatusCode::BAD_REQUEST, &msg, &ctx);
    }
    let Some(driver) = snap.availability_index.as_ref() else {
        return fdsn_nodata_response(
            ro.nodata,
            "no matching availability information found",
            &ctx,
        );
    };
    execute_availability_request(&snap, driver.as_ref(), identity.as_ref(), &ro, &ctx).await
}

async fn handle_availability_query_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let enabled = state.snapshot().config.services.availability;
    availability_get(state, req, ServiceKind::AvailabilityQuery, enabled, false).await
}

async fn handle_availability_query_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let enabled = state.snapshot().config.services.availability;
    availability_post(state, req, ServiceKind::AvailabilityQuery, enabled, false).await
}

async fn handle_availability_queryauth_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let enabled = state.snapshot().config.services.availability;
    availability_get(state, req, ServiceKind::AvailabilityQuery, enabled, true).await
}

async fn handle_availability_queryauth_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let enabled = state.snapshot().config.services.availability;
    availability_post(state, req, ServiceKind::AvailabilityQuery, enabled, true).await
}

async fn handle_availability_extent_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let enabled = state.snapshot().config.services.availability;
    availability_get(state, req, ServiceKind::AvailabilityExtent, enabled, false).await
}

async fn handle_availability_extent_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let enabled = state.snapshot().config.services.availability;
    availability_post(state, req, ServiceKind::AvailabilityExtent, enabled, false).await
}

async fn handle_availability_extentauth_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let enabled = state.snapshot().config.services.availability;
    availability_get(state, req, ServiceKind::AvailabilityExtent, enabled, true).await
}

async fn handle_availability_extentauth_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let enabled = state.snapshot().config.services.availability;
    availability_post(state, req, ServiceKind::AvailabilityExtent, enabled, true).await
}

async fn handle_ext_availability_query_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let enabled = snap.config.services.availability && snap.config.services.ext_availability_alias;
    availability_get(state, req, ServiceKind::AvailabilityQuery, enabled, false).await
}

async fn handle_ext_availability_query_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let enabled = snap.config.services.availability && snap.config.services.ext_availability_alias;
    availability_post(state, req, ServiceKind::AvailabilityQuery, enabled, false).await
}

async fn handle_ext_availability_queryauth_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let enabled = snap.config.services.availability && snap.config.services.ext_availability_alias;
    availability_get(state, req, ServiceKind::AvailabilityQuery, enabled, true).await
}

async fn handle_ext_availability_queryauth_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let enabled = snap.config.services.availability && snap.config.services.ext_availability_alias;
    availability_post(state, req, ServiceKind::AvailabilityQuery, enabled, true).await
}

async fn handle_ext_availability_extent_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let enabled = snap.config.services.availability && snap.config.services.ext_availability_alias;
    availability_get(state, req, ServiceKind::AvailabilityExtent, enabled, false).await
}

async fn handle_ext_availability_extent_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let enabled = snap.config.services.availability && snap.config.services.ext_availability_alias;
    availability_post(state, req, ServiceKind::AvailabilityExtent, enabled, false).await
}

async fn handle_ext_availability_extentauth_get(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let enabled = snap.config.services.availability && snap.config.services.ext_availability_alias;
    availability_get(state, req, ServiceKind::AvailabilityExtent, enabled, true).await
}

async fn handle_ext_availability_extentauth_post(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let enabled = snap.config.services.availability && snap.config.services.ext_availability_alias;
    availability_post(state, req, ServiceKind::AvailabilityExtent, enabled, true).await
}

async fn handle_not_found(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    let ver = service_version_for_path(req.uri().path());
    let (_, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        ver,
    );
    fdsn_error_response(
        StatusCode::NOT_FOUND,
        "The requested resource does not exist on this server.",
        &ctx,
    )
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
        HeaderValue::from_static("GET, HEAD, POST, OPTIONS"),
    );
    headers.insert(
        ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Authorization, Content-Type"),
    );
    headers.insert(
        ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("WWW-Authenticate"),
    );
}

/// Load PEM certificates and private key and build a `tokio-rustls` [`TlsAcceptor`] supporting
/// HTTP/1.1 and optional HTTP/2 ALPN negotiation using the `ring` crypto provider.
pub fn build_tls_acceptor(
    cert_path: &str,
    key_path: &str,
    http2: bool,
) -> Result<TlsAcceptor, String> {
    install_rustls_ring_provider();

    let cert_file =
        File::open(cert_path).map_err(|e| format!("failed to open TLS cert '{cert_path}': {e}"))?;
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("failed to parse TLS cert '{cert_path}': {e}"))?;
    if certs.is_empty() {
        return Err(format!("no certificates found in '{cert_path}'"));
    }

    let key_file =
        File::open(key_path).map_err(|e| format!("failed to open TLS key '{key_path}': {e}"))?;
    let mut key_reader = BufReader::new(key_file);
    let key = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| format!("failed to parse TLS key '{key_path}': {e}"))?
        .ok_or_else(|| format!("no private key found in '{key_path}'"))?;

    let mut server_cfg = RustlsServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| format!("TLS protocol config error: {e}"))?
    .with_no_client_auth()
    .with_single_cert(certs, key)
    .map_err(|e| format!("TLS cert/key mismatch: {e}"))?;

    server_cfg.alpn_protocols = if http2 {
        vec![b"h2".to_vec(), b"http/1.1".to_vec()]
    } else {
        vec![b"http/1.1".to_vec()]
    };

    Ok(TlsAcceptor::from(Arc::new(server_cfg)))
}

/// Custom [`axum::serve::Listener`] performing concurrent bounded `tokio-rustls` handshakes so
/// slow clients never block accepting new TCP connections, while exposing peer [`SocketAddr`]
/// via `ConnectInfo<SocketAddr>`.
pub struct TlsListener {
    local_addr: SocketAddr,
    rx: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl TlsListener {
    /// Wrap a bound [`TcpListener`] and [`TlsAcceptor`] for use with [`axum::serve`].
    pub fn new(
        tcp: TcpListener,
        acceptor: TlsAcceptor,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> std::io::Result<Self> {
        let local_addr = tcp.local_addr()?;
        let (tx, rx) = mpsc::channel(TLS_MAX_CONCURRENT_HANDSHAKES);
        let permits = Arc::new(Semaphore::new(TLS_MAX_CONCURRENT_HANDSHAKES));

        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = tcp.accept() => {
                        match accepted {
                            Ok((stream, peer)) => {
                                let Ok(permit) = permits.clone().try_acquire_owned() else {
                                    drop(stream);
                                    continue;
                                };
                                let _ = stream.set_nodelay(true);
                                let acc = acceptor.clone();
                                let tx_clone = tx.clone();
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acc.accept(stream)).await {
                                        Ok(Ok(tls_stream)) => {
                                            let _ = tx_clone.send((tls_stream, peer)).await;
                                        }
                                        Ok(Err(err)) => {
                                            tracing::debug!(peer = %peer, error = %err, "TLS handshake failed");
                                        }
                                        Err(_) => {
                                            tracing::debug!(peer = %peer, "TLS handshake timed out");
                                        }
                                    }
                                });
                            }
                            Err(err) => {
                                tracing::warn!(error = %err, "TLS TCP accept error");
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            local_addr,
            rx,
            accept_task,
        })
    }
}

impl Drop for TlsListener {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.rx.recv().await {
            Some(pair) => pair,
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

/// Serve plaintext HTTP/1.1+HTTP/2 on a bound [`TcpListener`] until `shutdown_rx` becomes `true`.
pub async fn serve_http(
    listener: TcpListener,
    state: SharedState,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let local_addr = listener.local_addr()?;
    let app = build_router(
        state,
        ListenerContext {
            scheme: "http",
            local_addr,
        },
    );
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<PeerAddr>(),
    )
    .with_graceful_shutdown(async move {
        while !*shutdown_rx.borrow() {
            if shutdown_rx.changed().await.is_err() {
                break;
            }
        }
    })
    .await
}

/// Serve HTTPS (HTTP/1.1 + optional HTTP/2 via ALPN) on a bound [`TcpListener`] + [`TlsAcceptor`]
/// until `shutdown_rx` becomes `true`.
pub async fn serve_tls(
    tcp: TcpListener,
    acceptor: TlsAcceptor,
    state: SharedState,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let local_addr = tcp.local_addr()?;
    let tls_listener = TlsListener::new(tcp, acceptor, shutdown_rx.clone())?;
    let app = build_router(
        state,
        ListenerContext {
            scheme: "https",
            local_addr,
        },
    );
    axum::serve(
        tls_listener,
        app.into_make_service_with_connect_info::<PeerAddr>(),
    )
    .with_graceful_shutdown(async move {
        while !*shutdown_rx.borrow() {
            if shutdown_rx.changed().await.is_err() {
                break;
            }
        }
    })
    .await
}

/// Streaming `axum::body::Body` adapter backed by a bounded `tokio::sync::mpsc` channel.
pub struct ChannelByteStream {
    rx: mpsc::Receiver<Result<axum::body::Bytes, std::io::Error>>,
}

impl futures_core::Stream for ChannelByteStream {
    type Item = Result<axum::body::Bytes, std::io::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// Wrap a bounded byte-chunk receiver into a streaming [`Body`].
pub fn streaming_body(rx: mpsc::Receiver<Result<axum::body::Bytes, std::io::Error>>) -> Body {
    Body::from_stream(ChannelByteStream { rx })
}
