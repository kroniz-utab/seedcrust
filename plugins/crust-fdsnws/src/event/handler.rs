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
                &format!("eventtype '{et}' is not in the QuakeML 1.2 list"),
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
    let include_xml = !matches!(ro.format.as_str(), "text" | "geojson");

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
        include_xml,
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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::extract::State;
    use http_body_util::BodyExt;

    use super::*;
    use crate::config::FdsnwsConfig;
    use crate::event::driver::{BoxFuture, EventDriver, EventError, EventRecord};
    use crate::event::quakeml::parse_quakeml_str;
    use crate::event::sql::SqlEventDriver;
    use crate::runtime::FdsnwsState;

    #[derive(Debug, Default)]
    struct SpyEventDriver {
        recorded: Mutex<Vec<EventQuery>>,
    }

    impl EventDriver for SpyEventDriver {
        fn query_events<'a>(
            &'a self,
            query: &'a EventQuery,
        ) -> BoxFuture<'a, Result<Vec<EventRecord>, EventError>> {
            self.recorded.lock().unwrap().push(query.clone());
            let sample = EventRecord {
                public_id: "smi:org.example/event/1".to_string(),
                preferred_origin_id: Some("smi:org.example/origin/1".to_string()),
                preferred_magnitude_id: Some("smi:org.example/mag/1".to_string()),
                preferred_focal_mechanism_id: None,
                catalog: "JMA".to_string(),
                contributor: "GFZ".to_string(),
                event_type: Some("earthquake".to_string()),
                origin_time_ns: 1_714_564_800_000_000_000,
                latitude: 38.1,
                longitude: 142.5,
                depth_km: Some(35.0),
                magnitude: Some(5.5),
                mag_type: Some("Mw".to_string()),
                mag_author: "gfz".to_string(),
                author: "gfz".to_string(),
                region_name: "HONSHU".to_string(),
                updated_ns: 1_714_564_805_000_000_000,
                origin_count: 1,
                magnitude_count: 1,
                arrival_count: 0,
                quakeml_event_xml: "<event publicID=\"smi:org.example/event/1\"><origin publicID=\"smi:org.example/origin/1\"><time><value>2024-05-01T12:00:00Z</value></time><latitude><value>38.1</value></latitude><longitude><value>142.5</value></longitude></origin></event>".to_string(),
                magnitudes: Vec::new(),
            };
            Box::pin(async move { Ok(vec![sample]) })
        }

        fn list_catalogs<'a>(&'a self) -> BoxFuture<'a, Result<Vec<String>, EventError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn list_contributors<'a>(&'a self) -> BoxFuture<'a, Result<Vec<String>, EventError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn upsert_events<'a>(
            &'a self,
            _events: &'a [EventRecord],
        ) -> BoxFuture<'a, Result<usize, EventError>> {
            Box::pin(async { Ok(0) })
        }
    }

    async fn body_text(resp: Response) -> String {
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn handle_event_query_sets_include_xml_by_format() {
        let spy = Arc::new(SpyEventDriver::default());
        let mut cfg = FdsnwsConfig::default();
        cfg.services.event_geojson = true;
        let state = FdsnwsState::with_event_driver(cfg, Some(spy.clone())).unwrap();

        let uris = [
            ("/fdsnws/event/1/query?format=text", false),
            ("/fdsnws/event/1/query?format=geojson", false),
            ("/fdsnws/event/1/query?format=xml", true),
            ("/fdsnws/event/1/query", true),
            (
                "/fdsnws/event/1/query?eventid=smi:org.example/event/1&format=text",
                false,
            ),
            (
                "/fdsnws/event/1/query?eventid=smi:org.example/event/1&format=xml",
                true,
            ),
        ];

        for (uri, _) in uris {
            let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
            let resp = handle_event_query(State(state.clone()), req).await;
            assert_eq!(resp.status(), StatusCode::OK, "uri={uri}");
        }

        let recorded = spy.recorded.lock().unwrap();
        assert_eq!(recorded.len(), uris.len());
        for (query, (uri, expected_include_xml)) in recorded.iter().zip(uris.iter()) {
            assert_eq!(
                query.include_xml, *expected_include_xml,
                "unexpected include_xml for {uri}"
            );
        }
    }

    #[tokio::test]
    async fn handle_event_query_text_geojson_xml_parity() {
        let driver = Arc::new(SqlEventDriver::connect("sqlite::memory:").await.unwrap());
        let mut cfg = FdsnwsConfig::default();
        cfg.services.event_geojson = true;
        let quakeml = r#"<?xml version="1.0" encoding="UTF-8"?>
<q:quakeml xmlns="http://quakeml.org/xmlns/bed/1.2" xmlns:q="http://quakeml.org/xmlns/quakeml/1.2">
  <eventParameters publicID="smi:org.seedcrust/ep">
    <event publicID="smi:org.example/event/1" catalog="JMA">
      <preferredOriginID>smi:org.example/origin/1</preferredOriginID>
      <preferredMagnitudeID>smi:org.example/mag/1</preferredMagnitudeID>
      <type>earthquake</type>
      <description><text>HONSHU</text><type>region name</type></description>
      <creationInfo><agencyID>GFZ</agencyID><author>scevent@gfz</author></creationInfo>
      <origin publicID="smi:org.example/origin/1">
        <time><value>2024-05-01T12:00:00.500000Z</value></time>
        <latitude><value>38.1</value></latitude>
        <longitude><value>142.5</value></longitude>
        <depth><value>35000</value></depth>
      </origin>
      <magnitude publicID="smi:org.example/mag/1">
        <mag><value>5.5</value></mag>
        <type>Mw</type>
        <creationInfo><author>scmag@gfz</author></creationInfo>
      </magnitude>
    </event>
    <event publicID="smi:org.example/event/2">
      <preferredOriginID>smi:org.example/origin/2</preferredOriginID>
      <preferredMagnitudeID>smi:org.example/mag/2</preferredMagnitudeID>
      <origin publicID="smi:org.example/origin/2">
        <time><value>2024-05-02T00:00:00Z</value></time>
        <latitude><value>10.0</value></latitude>
        <longitude><value>20.0</value></longitude>
      </origin>
      <magnitude publicID="smi:org.example/mag/2">
        <mag><value>4.2</value></mag>
        <type>ML</type>
      </magnitude>
    </event>
  </eventParameters>
</q:quakeml>"#;
        let records = parse_quakeml_str(quakeml, &cfg.events).unwrap();
        driver.upsert_events(&records).await.unwrap();

        let state = FdsnwsState::with_event_driver(cfg, Some(driver)).unwrap();

        let text_resp = handle_event_query(
            State(state.clone()),
            Request::builder()
                .uri("/fdsnws/event/1/query?format=text&orderby=magnitude&minmagnitude=5.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(text_resp.status(), StatusCode::OK);
        assert_eq!(
            text_resp.headers().get(CONTENT_TYPE).unwrap(),
            "text/plain; charset=utf-8"
        );
        let text_body = body_text(text_resp).await;
        let lines: Vec<&str> = text_body.lines().collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(
            lines[1],
            "smi:org.example/event/1|2024-05-01T12:00:00.5|38.1|142.5|35|scevent@gfz|JMA|GFZ|smi:org.example/event/1|Mw|5.5|scmag@gfz|HONSHU|earthquake"
        );

        let geo_resp = handle_event_query(
            State(state.clone()),
            Request::builder()
                .uri("/fdsnws/event/1/query?format=geojson&orderby=magnitude&minmagnitude=5.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(geo_resp.status(), StatusCode::OK);
        assert_eq!(
            geo_resp.headers().get(CONTENT_TYPE).unwrap(),
            "application/geo+json; charset=utf-8"
        );
        let geo_json: serde_json::Value = serde_json::from_str(&body_text(geo_resp).await).unwrap();
        assert_eq!(geo_json["metadata"]["count"], 1);
        assert_eq!(geo_json["features"][0]["id"], "smi:org.example/event/1");
        assert_eq!(geo_json["features"][0]["properties"]["mag"], 5.5);

        let xml_resp = handle_event_query(
            State(state.clone()),
            Request::builder()
                .uri("/fdsnws/event/1/query?format=xml&eventid=smi:org.example/event/1")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(xml_resp.status(), StatusCode::OK);
        assert_eq!(
            xml_resp.headers().get(CONTENT_TYPE).unwrap(),
            "application/xml; charset=utf-8"
        );
        let xml_body = body_text(xml_resp).await;
        assert!(xml_body.contains("publicID=\"smi:org.example/event/1\""));
        assert!(!xml_body.contains("smi:org.example/event/2"));
    }
}
