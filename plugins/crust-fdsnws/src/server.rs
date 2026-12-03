use std::fs::File;
use std::io::BufReader;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, HttpBody};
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

impl Connected<IncomingStream<'_, NoDelayTcpListener>> for PeerAddr {
    fn connect_info(target: IncomingStream<'_, NoDelayTcpListener>) -> Self {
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
            get(crate::dataselect::handler::handle_dataselect_query_get)
                .post(crate::dataselect::handler::handle_dataselect_query_post),
        )
        .route(
            "/fdsnws/dataselect/1/queryauth",
            get(crate::dataselect::handler::handle_dataselect_queryauth_get)
                .post(crate::dataselect::handler::handle_dataselect_queryauth_post),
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
            get(crate::station::handler::handle_station_query_get)
                .post(crate::station::handler::handle_station_query_post),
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

pub(crate) async fn read_bounded_post_body(
    body_stream: Body,
    max_post_body_bytes: usize,
    ctx: &ErrorContext,
) -> Result<Bytes, Box<Response>> {
    let max_read = max_post_body_bytes.saturating_add(1);
    axum::body::to_bytes(body_stream, max_read)
        .await
        .map_err(|_| {
            Box::new(fdsn_error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!(
                    "POST request body exceeds maximum allowed size of {} bytes",
                    max_post_body_bytes
                ),
                ctx,
            ))
        })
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
    let body =
        match read_bounded_post_body(body_stream, snap.config.limits.max_post_body_bytes, &ctx)
            .await
        {
            Ok(b) => b,
            Err(resp) => return *resp,
        };
    exchange_eida_auth_token(&snap, &parts.headers, &body, &ctx)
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
    let body =
        match read_bounded_post_body(body_stream, snap.config.limits.max_post_body_bytes, &ctx)
            .await
        {
            Ok(b) => b,
            Err(resp) => return *resp,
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

/// [`axum::serve::Listener`] wrapper around [`TcpListener`] that enables `TCP_NODELAY` on every
/// accepted plaintext HTTP socket.
pub struct NoDelayTcpListener(TcpListener);

impl NoDelayTcpListener {
    /// Wrap a bound [`TcpListener`] to set `TCP_NODELAY` on accepted connections.
    pub fn new(listener: TcpListener) -> Self {
        Self(listener)
    }
}

impl Listener for NoDelayTcpListener {
    type Io = TcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok((stream, addr)) => {
                    let _ = stream.set_nodelay(true);
                    return (stream, addr);
                }
                Err(err) => {
                    tracing::warn!(error = %err, "HTTP TCP accept error");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.0.local_addr()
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
        NoDelayTcpListener::new(listener),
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use crate::runtime::FdsnwsState;
    use crate::station::cache::{
        ChannelEntry, NetworkEntry, RestrictedStatus, StationCache, StationCacheData, StationEntry,
    };
    use crate::station::format::STATION_STREAM_CHUNK_BYTES;

    async fn send_raw_http_request(addr: SocketAddr, req_bytes: &[u8]) -> (String, Vec<u8>) {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(req_bytes).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("HTTP response header separator");
        let head = String::from_utf8(raw[..split].to_vec()).unwrap();
        let body = raw[split + 4..].to_vec();
        (head, body)
    }

    fn header_value(head: &str, name: &str) -> Option<String> {
        let target = name.to_ascii_lowercase();
        head.lines().skip(1).find_map(|line| {
            let (k, v) = line.split_once(':')?;
            (k.trim().to_ascii_lowercase() == target).then(|| v.trim().to_string())
        })
    }

    fn decode_chunked(mut src: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let crlf = src
                .windows(2)
                .position(|w| w == b"\r\n")
                .expect("chunk size CRLF");
            let size_str = std::str::from_utf8(&src[..crlf])
                .unwrap()
                .split(';')
                .next()
                .unwrap()
                .trim();
            let size = usize::from_str_radix(size_str, 16).unwrap();
            src = &src[crlf + 2..];
            if size == 0 {
                break;
            }
            out.extend_from_slice(&src[..size]);
            src = &src[size + 2..];
        }
        out
    }

    fn build_station_test_cache(channel_count: usize) -> Arc<StationCache> {
        let resp_xml = "<Response><InstrumentSensitivity><Value>1000</Value><Frequency>1</Frequency><InputUnits><Name>M/S</Name></InputUnits><OutputUnits><Name>COUNTS</Name></OutputUnits></InstrumentSensitivity></Response>".to_string();
        let mut data = StationCacheData::empty();
        data.built_at_ns = 1_700_000_000_000_000_000;
        data.response_blobs.push(resp_xml);

        let mut channels = Vec::with_capacity(channel_count);
        for i in 0..channel_count {
            let code = format!("BH{}", (b'A' + (i % 26) as u8) as char);
            let loc = format!("{:02}", i / 26);
            channels.push(ChannelEntry {
                network: "IU".to_string(),
                station: "ANMO".to_string(),
                location: loc.clone(),
                code: code.clone(),
                latitude: 34.94591,
                longitude: -106.4572,
                elevation: 1820.0,
                depth: 100.0,
                azimuth: 0.0,
                dip: -90.0,
                sample_rate: 20.0,
                sensor_description: "STS-1".to_string(),
                updated_ns: 1_700_000_000_000_000_000,
                restricted_status: RestrictedStatus::Open,
                source_id: format!("FDSN:IU_ANMO_{loc}_{code}"),
                response_blob_id: Some(0),
                ..ChannelEntry::default()
            });
        }

        let sta = StationEntry {
            network: "IU".to_string(),
            code: "ANMO".to_string(),
            latitude: 34.94591,
            longitude: -106.4572,
            elevation: 1820.0,
            has_coordinates: true,
            site_name: "Albuquerque".to_string(),
            updated_ns: 1_700_000_000_000_000_000,
            restricted_status: RestrictedStatus::Open,
            channels,
            ..StationEntry::default()
        };
        data.networks.push(NetworkEntry {
            code: "IU".to_string(),
            description: Some("GSN".to_string()),
            updated_ns: 1_700_000_000_000_000_000,
            restricted_status: RestrictedStatus::Open,
            stations: vec![sta],
            ..NetworkEntry::default()
        });
        Arc::new(StationCache::from_data(data))
    }

    #[tokio::test]
    async fn nodelay_tcp_listener_sets_nodelay_and_preserves_peer_addr() {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound_addr = tcp.local_addr().unwrap();
        let mut listener = NoDelayTcpListener::new(tcp);

        assert_eq!(listener.local_addr().unwrap(), bound_addr);

        let client = TcpStream::connect(bound_addr).await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let (accepted, peer) = Listener::accept(&mut listener).await;

        assert_eq!(peer, client_addr);
        assert!(accepted.nodelay().unwrap());
    }

    #[tokio::test]
    async fn serve_http_uses_content_length_for_small_station_and_streams_large_with_peer_addr() {
        let mut cfg = FdsnwsConfig::default();
        cfg.http.trust_proxy_headers = true;
        cfg.http.trusted_proxies = vec!["127.0.0.1/32".to_string()];
        let state = FdsnwsState::with_station_cache(cfg, build_station_test_cache(1)).unwrap();

        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server_task = tokio::spawn(serve_http(tcp, Arc::clone(&state), shutdown_rx));

        // 1. Small XML response -> Content-Length, no Transfer-Encoding: chunked, all FDSN headers preserved.
        let (head_xml, body_xml) = send_raw_http_request(
            addr,
            b"GET /fdsnws/station/1/query?level=network&format=xml HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(head_xml.starts_with("HTTP/1.1 200 OK"), "{head_xml}");
        assert!(body_xml.len() < STATION_STREAM_CHUNK_BYTES);
        assert_eq!(
            header_value(&head_xml, "content-length"),
            Some(body_xml.len().to_string())
        );
        assert!(
            header_value(&head_xml, "transfer-encoding").is_none(),
            "{head_xml}"
        );
        assert_eq!(
            header_value(&head_xml, "content-type").as_deref(),
            Some("application/xml; charset=utf-8")
        );
        assert!(header_value(&head_xml, "content-disposition").is_some());
        assert!(header_value(&head_xml, "last-modified").is_some());
        assert!(header_value(&head_xml, "etag").is_some());

        // 2. Small text response + HEAD request -> Content-Length without chunking.
        let (head_txt, body_txt) = send_raw_http_request(
            addr,
            b"GET /fdsnws/station/1/query?level=network&format=text HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(head_txt.starts_with("HTTP/1.1 200 OK"), "{head_txt}");
        assert_eq!(
            header_value(&head_txt, "content-length"),
            Some(body_txt.len().to_string())
        );
        assert!(
            header_value(&head_txt, "transfer-encoding").is_none(),
            "{head_txt}"
        );
        assert_eq!(
            header_value(&head_txt, "content-type").as_deref(),
            Some("text/plain; charset=utf-8")
        );

        let (head_only, head_only_body) = send_raw_http_request(
            addr,
            b"HEAD /fdsnws/station/1/query?level=network&format=text HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(head_only.starts_with("HTTP/1.1 200 OK"), "{head_only}");
        assert!(head_only_body.is_empty());
        assert_eq!(
            header_value(&head_only, "content-length"),
            Some(body_txt.len().to_string())
        );
        assert!(
            header_value(&head_only, "transfer-encoding").is_none(),
            "{head_only}"
        );

        // 3. Large XML response (>= 64 KiB) -> streaming fallback with Transfer-Encoding: chunked.
        state.set_station_cache(Some(build_station_test_cache(200)));
        let (head_large, body_large_raw) = send_raw_http_request(
            addr,
            b"GET /fdsnws/station/1/query?level=response&format=xml HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(head_large.starts_with("HTTP/1.1 200 OK"), "{head_large}");
        assert_eq!(
            header_value(&head_large, "transfer-encoding").as_deref(),
            Some("chunked")
        );
        assert!(
            header_value(&head_large, "content-length").is_none(),
            "{head_large}"
        );
        let body_large = decode_chunked(&body_large_raw);
        assert!(body_large.len() >= STATION_STREAM_CHUNK_BYTES);
        assert!(String::from_utf8_lossy(&body_large).contains("</FDSNStationXML>"));

        // 4. PeerAddr ConnectInfo extraction over NoDelayTcpListener enables trusted proxy resolution.
        let (head_err, body_err) = send_raw_http_request(
            addr,
            b"GET /fdsnws/station/1/query?badparam=1 HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-Proto: https\r\nX-Forwarded-Host: proxy.example.edu\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            head_err.starts_with("HTTP/1.1 400 Bad Request"),
            "{head_err}"
        );
        let err_text = String::from_utf8_lossy(&body_err);
        assert!(
            err_text.contains("https://proxy.example.edu/fdsnws/station/1/"),
            "{err_text}"
        );

        let _ = shutdown_tx.send(true);
        server_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn serve_http_enforces_station_concurrency_limit_only_on_streaming_responses() {
        let mut cfg = FdsnwsConfig::default();
        cfg.limits.max_concurrent_station = 1;
        cfg.limits.retry_after_secs = 7;
        let state = FdsnwsState::with_station_cache(cfg, build_station_test_cache(4000)).unwrap();

        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server_task = tokio::spawn(serve_http(tcp, Arc::clone(&state), shutdown_rx));

        // 1. Start a large streaming request with a tiny TCP receive buffer and do not drain the
        // body, forcing backpressure through hyper into the bounded mpsc(4) channel.
        let sock1 = tokio::net::TcpSocket::new_v4().unwrap();
        let _ = sock1.set_recv_buffer_size(4096);
        let mut stream1 = sock1.connect(addr).await.unwrap();
        stream1
            .write_all(
                b"GET /fdsnws/station/1/query?level=response&format=xml HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut peek_buf = vec![0u8; 4096];
        let header_end = loop {
            let n = stream1.peek(&mut peek_buf).await.unwrap();
            assert!(n > 0, "stream1 closed before sending headers");
            if let Some(pos) = peek_buf[..n].windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        };
        let mut head1_buf = vec![0u8; header_end];
        stream1.read_exact(&mut head1_buf).await.unwrap();
        let head1 = String::from_utf8(head1_buf).unwrap();
        assert!(head1.starts_with("HTTP/1.1 200 OK"), "{head1}");
        assert_eq!(state.snapshot().station_semaphore.available_permits(), 0);

        // 2. While stream1 holds the single permit, a second large request gets 503 + Retry-After: 7.
        let (head_503, body_503) = send_raw_http_request(
            addr,
            b"GET /fdsnws/station/1/query?level=response&format=xml HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(
            head_503.starts_with("HTTP/1.1 503 Service Unavailable"),
            "{head_503}"
        );
        assert_eq!(header_value(&head_503, "retry-after").as_deref(), Some("7"));
        let err_503 = String::from_utf8_lossy(&body_503);
        assert!(
            err_503.contains("maximum concurrent station streams (1) reached"),
            "{err_503}"
        );

        // 3. A small (< 64 KiB) request bypasses the semaphore and still returns 200 OK.
        let (head_small, body_small) = send_raw_http_request(
            addr,
            b"GET /fdsnws/station/1/query?level=network&format=text HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(head_small.starts_with("HTTP/1.1 200 OK"), "{head_small}");
        assert!(body_small.len() < STATION_STREAM_CHUNK_BYTES);

        // 4. Drain stream1 to completion; permit is released and a subsequent large request succeeds.
        let mut raw_body1 = Vec::new();
        stream1.read_to_end(&mut raw_body1).await.unwrap();
        let body1 = decode_chunked(&raw_body1);
        assert!(body1.len() >= STATION_STREAM_CHUNK_BYTES);
        assert!(String::from_utf8_lossy(&body1).contains("</FDSNStationXML>"));

        let (head_after, raw_after) = send_raw_http_request(
            addr,
            b"GET /fdsnws/station/1/query?level=response&format=xml HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(head_after.starts_with("HTTP/1.1 200 OK"), "{head_after}");
        let body_after = decode_chunked(&raw_after);
        assert!(body_after.len() >= STATION_STREAM_CHUNK_BYTES);
        assert!(String::from_utf8_lossy(&body_after).contains("</FDSNStationXML>"));

        let _ = shutdown_tx.send(true);
        server_task.await.unwrap().unwrap();
    }
}
