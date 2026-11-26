use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CONTENT_TYPE, HeaderValue};
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};

use crate::auth::authenticate_optional;
use crate::error::{fdsn_error_response, fdsn_nodata_response};
use crate::event::driver::{EventOrderBy, EventQuery, is_valid_quakeml_event_type};
use crate::event::format::{
    QuakeMlRenderOptions, render_catalogs_xml, render_contributors_xml, render_events_geojson,
    render_events_quakeml, render_events_text,
};
use crate::request::{RequestOptions, ServiceKind};
use crate::runtime::SharedState;
use crate::server::{EVENT_VERSION, disabled_service_response, resolve_request_context};

/// `GET /fdsnws/event/1/query` handler implementing FDSN `fdsnws-event` v1.2.
pub async fn handle_event_query(State(state): State<SharedState>, req: Request<Body>) -> Response {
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

    let uri_str = req.uri().to_string();
    let method_str = req.method().as_str();
    if let Err(resp) = authenticate_optional(
        &snap.authenticator,
        method_str,
        &uri_str,
        req.headers(),
        &ctx,
    ) {
        return *resp;
    }

    let allowed_formats: Vec<&str> = if snap.config.services.event_geojson {
        vec!["xml", "text", "geojson"]
    } else {
        vec!["xml", "text"]
    };

    let raw_query = req.uri().query().unwrap_or("");
    let ro = match RequestOptions::parse_get(ServiceKind::Event, raw_query, &allowed_formats) {
        Ok(ro) => ro,
        Err(err) => return fdsn_error_response(err.status_code(), &err.to_string(), &ctx),
    };

    // Defense-in-depth strict eventid mutual exclusion check.
    if !ro.event_ids.is_empty() {
        let has_incompatible = ro.time.is_some()
            || ro.geo.is_some()
            || ro.min_depth.is_some()
            || ro.max_depth.is_some()
            || ro.min_magnitude.is_some()
            || ro.max_magnitude.is_some()
            || ro.magnitude_type.is_some()
            || !ro.event_types.is_empty()
            || ro.limit.is_some()
            || ro.offset.is_some()
            || ro.order_by.is_some()
            || !ro.contributors.is_empty()
            || !ro.catalogs.is_empty()
            || ro.updated_after.is_some();
        if has_incompatible {
            return fdsn_error_response(
                StatusCode::BAD_REQUEST,
                "eventid may not be combined with other query filter parameters",
                &ctx,
            );
        }
    }

    for et in &ro.event_types {
        if !is_valid_quakeml_event_type(et) {
            return fdsn_error_response(
                StatusCode::BAD_REQUEST,
                &format!("'{et}' is not a valid QuakeML 1.2 event type"),
                &ctx,
            );
        }
    }

    let max_results = snap.config.limits.event_max_results;
    if max_results > 0
        && let Some(lim) = ro.limit
        && lim > max_results as u64
    {
        return fdsn_error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!(
                "requested limit {lim} exceeds maximum allowed event_max_results {max_results}"
            ),
            &ctx,
        );
    }

    let order_by = ro
        .order_by
        .as_deref()
        .and_then(EventOrderBy::parse)
        .unwrap_or_default();

    // FDSN offset is 1-based (`offset=1` returns the first event -> SQL offset 0).
    let zero_based_offset = ro.offset.map_or(0, |o| o.saturating_sub(1));

    let query = EventQuery {
        event_ids: ro.event_ids.clone(),
        start_time_ns: ro.time.as_ref().and_then(|t| t.start).map(|t| t.as_nanos()),
        end_time_ns: ro.time.as_ref().and_then(|t| t.end).map(|t| t.as_nanos()),
        geo: ro.geo,
        min_depth_km: ro.min_depth,
        max_depth_km: ro.max_depth,
        min_magnitude: ro.min_magnitude,
        max_magnitude: ro.max_magnitude,
        magnitude_type: ro.magnitude_type.clone(),
        event_types: ro.event_types.clone(),
        catalogs: ro.catalogs.clone(),
        contributors: ro.contributors.clone(),
        updated_after_ns: ro.updated_after.map(|t| t.as_nanos()),
        order_by,
        limit: ro.limit,
        offset: zero_based_offset,
        max_results,
    };

    let Some(driver) = snap.event_driver.as_ref() else {
        return fdsn_nodata_response(ro.nodata, "no matching events found", &ctx);
    };

    let events = match driver.query_events(&query).await {
        Ok(list) => list,
        Err(err) => {
            return fdsn_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("event catalog query failed: {err}"),
                &ctx,
            );
        }
    };

    if max_results > 0 && events.len() > max_results {
        return fdsn_error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!("matching events exceed maximum allowed event_max_results {max_results}"),
            &ctx,
        );
    }

    if events.is_empty() {
        return fdsn_nodata_response(ro.nodata, "no matching events found", &ctx);
    }

    match ro.format.as_str() {
        "text" => {
            let body = render_events_text(&events);
            (
                StatusCode::OK,
                [(
                    CONTENT_TYPE,
                    HeaderValue::from_static("text/plain; charset=utf-8"),
                )],
                body,
            )
                .into_response()
        }
        "geojson" => {
            let doc = render_events_geojson(&events, &snap.config.services);
            let body = if ro.formatted.unwrap_or(false) {
                serde_json::to_string_pretty(&doc)
            } else {
                serde_json::to_string(&doc)
            }
            .unwrap_or_else(|_| "{}".to_string());
            (
                StatusCode::OK,
                [(
                    CONTENT_TYPE,
                    HeaderValue::from_static("application/geo+json; charset=utf-8"),
                )],
                body,
            )
                .into_response()
        }
        _ => {
            let opts = QuakeMlRenderOptions::from_config(
                &snap.config.events,
                ro.include_all_origins.unwrap_or(false),
                ro.include_all_magnitudes.unwrap_or(false),
                ro.include_arrivals.unwrap_or(false),
                ro.formatted.unwrap_or(false),
            );
            match render_events_quakeml(&events, &snap.config.services, opts) {
                Ok(xml) => (
                    StatusCode::OK,
                    [(
                        CONTENT_TYPE,
                        HeaderValue::from_static("application/xml; charset=utf-8"),
                    )],
                    xml,
                )
                    .into_response(),
                Err(err) => fdsn_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("failed to serialize QuakeML 1.2 output: {err}"),
                    &ctx,
                ),
            }
        }
    }
}

/// `GET /fdsnws/event/1/catalogs` handler emitting `<Catalogs>` XML.
pub async fn handle_event_catalogs(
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

    let catalogs = match snap.event_driver.as_ref() {
        Some(driver) => match driver.list_catalogs().await {
            Ok(list) => list,
            Err(err) => {
                return fdsn_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("failed to list catalogs: {err}"),
                    &ctx,
                );
            }
        },
        None => Vec::new(),
    };

    let xml = render_catalogs_xml(&catalogs);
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

/// `GET /fdsnws/event/1/contributors` handler emitting `<Contributors>` XML.
pub async fn handle_event_contributors(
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

    let contributors = match snap.event_driver.as_ref() {
        Some(driver) => match driver.list_contributors().await {
            Ok(list) => list,
            Err(err) => {
                return fdsn_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("failed to list contributors: {err}"),
                    &ctx,
                );
            }
        },
        None => Vec::new(),
    };

    let xml = render_contributors_xml(&contributors);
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
