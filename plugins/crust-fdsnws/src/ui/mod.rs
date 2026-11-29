pub mod render;
mod scripts;
mod styles;

use std::sync::OnceLock;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE, ETAG, HeaderValue, IF_NONE_MATCH};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use sha2::{Digest, Sha256};

use crate::config::FdsnwsConfig;
use crate::error::sanitize_empty_status_headers;
use crate::runtime::SharedState;
use crate::server::{
    AVAILABILITY_VERSION, COMMONALITIES_VERSION, DATASELECT_VERSION, EVENT_VERSION,
    STATION_VERSION, disabled_service_response, resolve_request_context,
};
use render::{render_root_index_html, render_service_builder_html, render_service_index_html};

/// FDSN service targets rendered by the embedded zero-CDN web UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UiService {
    Dataselect,
    Station,
    Event,
    Availability,
    ExtAvailability,
}

impl UiService {
    pub const fn slug(self) -> &'static str {
        match self {
            Self::Dataselect => "dataselect",
            Self::Station => "station",
            Self::Event => "event",
            Self::Availability => "availability",
            Self::ExtAvailability => "ext/availability",
        }
    }

    pub const fn title(self) -> &'static str {
        match self {
            Self::Dataselect => "fdsnws-dataselect",
            Self::Station => "fdsnws-station",
            Self::Event => "fdsnws-event",
            Self::Availability => "fdsnws-availability",
            Self::ExtAvailability => "fdsnws-availability (ext alias)",
        }
    }

    pub const fn path_prefix(self) -> &'static str {
        match self {
            Self::Dataselect => "/fdsnws/dataselect/1",
            Self::Station => "/fdsnws/station/1",
            Self::Event => "/fdsnws/event/1",
            Self::Availability => "/fdsnws/availability/1",
            Self::ExtAvailability => "/fdsnws/ext/availability/1",
        }
    }

    pub const fn version(self) -> &'static str {
        match self {
            Self::Dataselect => DATASELECT_VERSION,
            Self::Station => STATION_VERSION,
            Self::Event => EVENT_VERSION,
            Self::Availability | Self::ExtAvailability => AVAILABILITY_VERSION,
        }
    }

    pub const fn is_enabled(self, cfg: &FdsnwsConfig) -> bool {
        match self {
            Self::Dataselect => cfg.services.dataselect,
            Self::Station => cfg.services.station,
            Self::Event => cfg.services.event,
            Self::Availability => cfg.services.availability,
            Self::ExtAvailability => {
                cfg.services.availability && cfg.services.ext_availability_alias
            }
        }
    }
}

static UI_ASSETS_DIGEST: OnceLock<[u8; 32]> = OnceLock::new();

fn hash_str(hasher: &mut Sha256, value: &str) {
    hasher.update((value.len() as u64).to_le_bytes());
    hasher.update(value.as_bytes());
}

fn ui_assets_digest() -> &'static [u8; 32] {
    UI_ASSETS_DIGEST.get_or_init(|| {
        let mut hasher = Sha256::new();
        hash_str(&mut hasher, env!("CARGO_PKG_VERSION"));
        hash_str(&mut hasher, styles::BASE_CSS);
        hash_str(&mut hasher, scripts::THEME_INIT_JS);
        hash_str(&mut hasher, scripts::SHELL_JS);
        hash_str(&mut hasher, scripts::BUILDER_JS);
        hasher.finalize().into()
    })
}

// Hash config fields and static assets before rendering so 304 responses skip HTML allocation.
pub fn compute_ui_etag(page_tag: &str, cfg: &FdsnwsConfig, public_base: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(ui_assets_digest());
    hash_str(&mut hasher, page_tag);
    hash_str(&mut hasher, public_base.trim().trim_end_matches('/'));
    let flags = [
        u8::from(cfg.services.dataselect),
        u8::from(cfg.services.station),
        u8::from(cfg.services.event),
        u8::from(cfg.services.availability),
        u8::from(cfg.services.ext_availability_alias),
        u8::from(cfg.services.allow_miniseed3),
        u8::from(cfg.services.event_geojson),
        u8::from(cfg.services.station_includerestricted_default),
        u8::from(cfg.services.availability_includerestricted_default),
        u8::from(cfg.auth.eida_auth_enabled),
        u8::from(cfg.metrics.prometheus_enabled),
    ];
    hasher.update(flags);
    hash_str(&mut hasher, &cfg.services.agency_id);
    hash_str(&mut hasher, &cfg.services.source);
    let digest: [u8; 32] = hasher.finalize().into();
    format!("\"{}\"", hex::encode(&digest[..16]))
}

fn strip_weak_prefix(etag: &str) -> &str {
    let trimmed = etag.trim();
    trimmed
        .strip_prefix("W/")
        .or_else(|| trimmed.strip_prefix("w/"))
        .unwrap_or(trimmed)
}

pub fn if_none_match_matches(headers: &HeaderMap, etag: &str) -> bool {
    let target = strip_weak_prefix(etag);
    for value in headers.get_all(IF_NONE_MATCH) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        for candidate in raw.split(',') {
            let trimmed = candidate.trim();
            if trimmed == "*" {
                return true;
            }
            if !trimmed.is_empty() && !target.is_empty() && strip_weak_prefix(trimmed) == target {
                return true;
            }
        }
    }
    false
}

pub fn conditional_html_response<F>(headers: &HeaderMap, etag: &str, render_fn: F) -> Response
where
    F: FnOnce() -> String,
{
    if if_none_match_matches(headers, etag) {
        let mut resp = Response::new(Body::empty());
        *resp.status_mut() = StatusCode::NOT_MODIFIED;
        if let Ok(et) = HeaderValue::from_str(etag) {
            resp.headers_mut().insert(ETAG, et);
        }
        resp.headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        sanitize_empty_status_headers(&mut resp);
        return resp;
    }

    let html = render_fn();
    let mut resp = (
        StatusCode::OK,
        [
            (
                CONTENT_TYPE,
                HeaderValue::from_static("text/html; charset=utf-8"),
            ),
            (CACHE_CONTROL, HeaderValue::from_static("no-cache")),
        ],
        html,
    )
        .into_response();
    if let Ok(et) = HeaderValue::from_str(etag) {
        resp.headers_mut().insert(ETAG, et);
    }
    resp
}

/// `GET /` root landing page listing enabled FDSN services and discovery links.
pub async fn handle_root_index(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    let headers = req.headers();
    let (public_base, _) = resolve_request_context(
        &snap.config,
        headers,
        req.extensions(),
        req.uri(),
        COMMONALITIES_VERSION,
    );
    let etag = compute_ui_etag("root", &snap.config, &public_base);
    conditional_html_response(headers, &etag, || {
        render_root_index_html(&snap.config, &public_base)
    })
}

async fn handle_service_page<F>(
    service: UiService,
    page_kind: &str,
    state: SharedState,
    req: Request<Body>,
    render_fn: F,
) -> Response
where
    F: FnOnce(UiService, &FdsnwsConfig, &str) -> String,
{
    let snap = state.snapshot();
    let headers = req.headers();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        headers,
        req.extensions(),
        req.uri(),
        service.version(),
    );
    if !service.is_enabled(&snap.config) {
        return disabled_service_response(&ctx, service.slug());
    }
    let page_tag = format!("{page_kind}:{}", service.slug());
    let etag = compute_ui_etag(&page_tag, &snap.config, &public_base);
    conditional_html_response(headers, &etag, || {
        render_fn(service, &snap.config, &public_base)
    })
}

async fn handle_service_index(
    service: UiService,
    state: SharedState,
    req: Request<Body>,
) -> Response {
    handle_service_page(service, "index", state, req, render_service_index_html).await
}

async fn handle_service_builder(
    service: UiService,
    state: SharedState,
    req: Request<Body>,
) -> Response {
    handle_service_page(service, "builder", state, req, render_service_builder_html).await
}

pub async fn handle_dataselect_index(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_service_index(UiService::Dataselect, state, req).await
}

pub async fn handle_dataselect_builder(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_service_builder(UiService::Dataselect, state, req).await
}

pub async fn handle_station_index(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_service_index(UiService::Station, state, req).await
}

pub async fn handle_station_builder(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_service_builder(UiService::Station, state, req).await
}

pub async fn handle_event_index(State(state): State<SharedState>, req: Request<Body>) -> Response {
    handle_service_index(UiService::Event, state, req).await
}

pub async fn handle_event_builder(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_service_builder(UiService::Event, state, req).await
}

pub async fn handle_availability_index(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_service_index(UiService::Availability, state, req).await
}

pub async fn handle_availability_builder(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_service_builder(UiService::Availability, state, req).await
}

pub async fn handle_ext_availability_index(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_service_index(UiService::ExtAvailability, state, req).await
}

pub async fn handle_ext_availability_builder(
    State(state): State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_service_builder(UiService::ExtAvailability, state, req).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use axum::http::header::{CONTENT_DISPOSITION, CONTENT_ENCODING, HeaderName};

    use crate::runtime::FdsnwsState;

    fn header_str(resp: &Response, name: HeaderName) -> Option<String> {
        resp.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    }

    #[test]
    fn compute_ui_etag_tracks_page_base_and_all_rendered_config_fields() {
        let base_cfg = FdsnwsConfig::default();
        let base = "https://fdsn.example.org";
        let etag = compute_ui_etag("root", &base_cfg, base);

        assert!(etag.starts_with('"') && etag.ends_with('"'));
        assert_eq!(etag.len(), 34);
        assert!(
            etag.bytes()
                .skip(1)
                .take(32)
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        );

        assert_eq!(
            compute_ui_etag("root", &base_cfg, " https://fdsn.example.org/// "),
            etag
        );
        assert_ne!(compute_ui_etag("index:dataselect", &base_cfg, base), etag);
        assert_ne!(
            compute_ui_etag("builder:dataselect", &base_cfg, base),
            compute_ui_etag("index:dataselect", &base_cfg, base)
        );
        assert_ne!(
            compute_ui_etag("root", &base_cfg, "https://other.example.org"),
            etag
        );

        let mut cfg_ab_c = base_cfg.clone();
        cfg_ab_c.services.agency_id = "ab".to_string();
        cfg_ab_c.services.source = "c".to_string();
        let mut cfg_a_bc = base_cfg.clone();
        cfg_a_bc.services.agency_id = "a".to_string();
        cfg_a_bc.services.source = "bc".to_string();
        assert_ne!(
            compute_ui_etag("root", &cfg_ab_c, base),
            compute_ui_etag("root", &cfg_a_bc, base)
        );

        type ConfigMutator = (&'static str, fn(&mut FdsnwsConfig));
        let mutators: Vec<ConfigMutator> = vec![
            ("dataselect", |c| {
                c.services.dataselect = !c.services.dataselect
            }),
            ("station", |c| c.services.station = !c.services.station),
            ("event", |c| c.services.event = !c.services.event),
            ("availability", |c| {
                c.services.availability = !c.services.availability
            }),
            ("ext_availability_alias", |c| {
                c.services.ext_availability_alias = !c.services.ext_availability_alias
            }),
            ("allow_miniseed3", |c| {
                c.services.allow_miniseed3 = !c.services.allow_miniseed3
            }),
            ("event_geojson", |c| {
                c.services.event_geojson = !c.services.event_geojson
            }),
            ("station_includerestricted_default", |c| {
                c.services.station_includerestricted_default =
                    !c.services.station_includerestricted_default
            }),
            ("availability_includerestricted_default", |c| {
                c.services.availability_includerestricted_default =
                    !c.services.availability_includerestricted_default
            }),
            ("agency_id", |c| c.services.agency_id = "OTHER".to_string()),
            ("source", |c| c.services.source = "OtherSource".to_string()),
            ("eida_auth_enabled", |c| {
                c.auth.eida_auth_enabled = !c.auth.eida_auth_enabled
            }),
            ("prometheus_enabled", |c| {
                c.metrics.prometheus_enabled = !c.metrics.prometheus_enabled
            }),
        ];

        for (field, mutate) in mutators {
            let mut mutated = base_cfg.clone();
            mutate(&mut mutated);
            assert_ne!(
                compute_ui_etag("root", &mutated, base),
                etag,
                "field {field} did not invalidate ETag"
            );
        }
    }

    #[test]
    fn if_none_match_handles_strong_weak_lists_and_wildcard() {
        let etag = "\"0123456789abcdef0123456789abcdef\"";

        let empty = HeaderMap::new();
        assert!(!if_none_match_matches(&empty, etag));

        let mut strong = HeaderMap::new();
        strong.insert(
            IF_NONE_MATCH,
            HeaderValue::from_static("\"0123456789abcdef0123456789abcdef\""),
        );
        assert!(if_none_match_matches(&strong, etag));

        let mut weak_upper = HeaderMap::new();
        weak_upper.insert(
            IF_NONE_MATCH,
            HeaderValue::from_static("W/\"0123456789abcdef0123456789abcdef\""),
        );
        assert!(if_none_match_matches(&weak_upper, etag));

        let mut weak_lower = HeaderMap::new();
        weak_lower.insert(
            IF_NONE_MATCH,
            HeaderValue::from_static("w/\"0123456789abcdef0123456789abcdef\""),
        );
        assert!(if_none_match_matches(&weak_lower, etag));

        let mut list = HeaderMap::new();
        list.insert(
            IF_NONE_MATCH,
            HeaderValue::from_static("\"deadbeef\", W/\"0123456789abcdef0123456789abcdef\""),
        );
        assert!(if_none_match_matches(&list, etag));

        let mut multi_header = HeaderMap::new();
        multi_header.append(IF_NONE_MATCH, HeaderValue::from_static("\"other\""));
        multi_header.append(
            IF_NONE_MATCH,
            HeaderValue::from_static("\"0123456789abcdef0123456789abcdef\""),
        );
        assert!(if_none_match_matches(&multi_header, etag));

        let mut wildcard = HeaderMap::new();
        wildcard.insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
        assert!(if_none_match_matches(&wildcard, etag));

        let mut mismatch = HeaderMap::new();
        mismatch.insert(IF_NONE_MATCH, HeaderValue::from_static("\"ffffffff\""));
        assert!(!if_none_match_matches(&mismatch, etag));

        let mut bare_weak = HeaderMap::new();
        bare_weak.insert(IF_NONE_MATCH, HeaderValue::from_static("W/"));
        assert!(!if_none_match_matches(&bare_weak, etag));
    }

    #[tokio::test]
    async fn conditional_html_response_skips_render_on_304_and_sets_cache_headers() {
        let etag = "\"abcdef0123456789abcdef0123456789\"";

        let mut rendered = false;
        let miss = conditional_html_response(&HeaderMap::new(), etag, || {
            rendered = true;
            "<html><body>ok</body></html>".to_string()
        });
        assert!(rendered);
        assert_eq!(miss.status(), StatusCode::OK);
        assert_eq!(
            header_str(&miss, CONTENT_TYPE).as_deref(),
            Some("text/html; charset=utf-8")
        );
        assert_eq!(header_str(&miss, ETAG).as_deref(), Some(etag));
        assert_eq!(
            header_str(&miss, CACHE_CONTROL).as_deref(),
            Some("no-cache")
        );
        let miss_body = to_bytes(miss.into_body(), 4096).await;
        assert!(matches!(
            miss_body,
            Ok(ref b) if b.as_ref() == b"<html><body>ok</body></html>".as_slice()
        ));

        let mut hit_headers = HeaderMap::new();
        hit_headers.insert(
            IF_NONE_MATCH,
            HeaderValue::from_static("W/\"abcdef0123456789abcdef0123456789\""),
        );
        let mut rendered_on_hit = false;
        let hit = conditional_html_response(&hit_headers, etag, || {
            rendered_on_hit = true;
            "<html>should not render</html>".to_string()
        });
        assert!(!rendered_on_hit);
        assert_eq!(hit.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(header_str(&hit, ETAG).as_deref(), Some(etag));
        assert_eq!(header_str(&hit, CACHE_CONTROL).as_deref(), Some("no-cache"));
        assert!(hit.headers().get(CONTENT_TYPE).is_none());
        assert!(hit.headers().get(CONTENT_DISPOSITION).is_none());
        assert!(hit.headers().get(CONTENT_ENCODING).is_none());
        let hit_body = to_bytes(hit.into_body(), 4096).await;
        assert!(matches!(hit_body, Ok(ref b) if b.is_empty()));
    }

    #[tokio::test]
    async fn handlers_serve_etag_304_and_404_when_disabled() {
        let state_res = FdsnwsState::new(FdsnwsConfig::default());
        assert!(state_res.is_ok());
        if let Ok(state) = state_res {
            for handler_idx in 0..3 {
                let first = match handler_idx {
                    0 => handle_root_index(State(state.clone()), Request::new(Body::empty())).await,
                    1 => {
                        handle_dataselect_index(State(state.clone()), Request::new(Body::empty()))
                            .await
                    }
                    _ => {
                        handle_dataselect_builder(State(state.clone()), Request::new(Body::empty()))
                            .await
                    }
                };
                assert_eq!(first.status(), StatusCode::OK);
                assert_eq!(
                    header_str(&first, CACHE_CONTROL).as_deref(),
                    Some("no-cache")
                );
                let etag = header_str(&first, ETAG);
                assert!(etag.is_some());

                if let Some(etag_str) = etag {
                    let mut req = Request::new(Body::empty());
                    let parsed = HeaderValue::from_str(&etag_str);
                    assert!(parsed.is_ok());
                    if let Ok(val) = parsed {
                        req.headers_mut().insert(IF_NONE_MATCH, val);
                    }
                    let second = match handler_idx {
                        0 => handle_root_index(State(state.clone()), req).await,
                        1 => handle_dataselect_index(State(state.clone()), req).await,
                        _ => handle_dataselect_builder(State(state.clone()), req).await,
                    };
                    assert_eq!(second.status(), StatusCode::NOT_MODIFIED);
                    assert_eq!(header_str(&second, ETAG), Some(etag_str));
                    assert_eq!(
                        header_str(&second, CACHE_CONTROL).as_deref(),
                        Some("no-cache")
                    );
                    assert!(second.headers().get(CONTENT_TYPE).is_none());
                    let body = to_bytes(second.into_body(), 1024).await;
                    assert!(matches!(body, Ok(ref b) if b.is_empty()));
                }
            }
        }

        let mut disabled_cfg = FdsnwsConfig::default();
        disabled_cfg.services.station = false;
        let disabled_res = FdsnwsState::new(disabled_cfg);
        assert!(disabled_res.is_ok());
        if let Ok(state) = disabled_res {
            let mut req = Request::new(Body::empty());
            req.headers_mut()
                .insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
            let resp = handle_station_index(State(state), req).await;
            assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        }
    }
}
