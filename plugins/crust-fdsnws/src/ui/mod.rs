pub mod render;
mod scripts;
mod styles;

use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CONTENT_TYPE, HeaderValue};
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};

use crate::config::FdsnwsConfig;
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

fn html_response(html: String) -> Response {
    (
        StatusCode::OK,
        [(
            CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        )],
        html,
    )
        .into_response()
}

/// `GET /` root landing page listing enabled FDSN services and discovery links.
pub async fn handle_root_index(State(state): State<SharedState>, req: Request<Body>) -> Response {
    let snap = state.snapshot();
    let (public_base, _) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        COMMONALITIES_VERSION,
    );
    html_response(render_root_index_html(&snap.config, &public_base))
}

async fn handle_service_index(
    service: UiService,
    state: SharedState,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        service.version(),
    );
    if !service.is_enabled(&snap.config) {
        return disabled_service_response(&ctx, service.slug());
    }
    html_response(render_service_index_html(
        service,
        &snap.config,
        &public_base,
    ))
}

async fn handle_service_builder(
    service: UiService,
    state: SharedState,
    req: Request<Body>,
) -> Response {
    let snap = state.snapshot();
    let (public_base, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        service.version(),
    );
    if !service.is_enabled(&snap.config) {
        return disabled_service_response(&ctx, service.slug());
    }
    html_response(render_service_builder_html(
        service,
        &snap.config,
        &public_base,
    ))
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
