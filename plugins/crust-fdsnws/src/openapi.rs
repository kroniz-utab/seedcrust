use serde_json::{Map, Value, json};

use crate::config::FdsnwsConfig;

/// Build an OpenAPI 3.1.0 JSON descriptor reflecting active services, endpoints, and media types.
pub fn build_openapi_document(cfg: &FdsnwsConfig, public_base_url: &str) -> Value {
    let mut paths = Map::new();

    paths.insert(
        "/healthz".to_string(),
        json!({
            "get": {
                "summary": "Service liveness and enabled FDSN service status",
                "responses": {
                    "200": {
                        "description": "Service is healthy",
                        "content": { "application/json": { "schema": { "type": "object" } } }
                    }
                }
            }
        }),
    );

    paths.insert(
        "/openapi.json".to_string(),
        json!({
            "get": {
                "summary": "OpenAPI 3.1.0 service description",
                "responses": {
                    "200": {
                        "description": "OpenAPI 3.1.0 JSON document",
                        "content": { "application/json": { "schema": { "type": "object" } } }
                    }
                }
            }
        }),
    );

    if cfg.metrics.prometheus_enabled {
        paths.insert(
            "/metrics".to_string(),
            json!({
                "get": {
                    "summary": "Prometheus metrics exposition",
                    "responses": {
                        "200": {
                            "description": "Prometheus text exposition",
                            "content": { "text/plain": { "schema": { "type": "string" } } }
                        }
                    }
                }
            }),
        );
    }

    if cfg.services.dataselect {
        add_service_discovery_paths(&mut paths, "/fdsnws/dataselect/1", "fdsnws-dataselect");
        let mut ds_content = Map::new();
        ds_content.insert(
            "application/vnd.fdsn.mseed".to_string(),
            json!({ "schema": { "type": "string", "format": "binary" } }),
        );
        if cfg.services.allow_miniseed3 {
            ds_content.insert(
                "application/vnd.fdsn.mseed3".to_string(),
                json!({ "schema": { "type": "string", "format": "binary" } }),
            );
        }
        let ds_op = json!({
            "get": {
                "summary": "Query miniSEED waveform segments",
                "responses": {
                    "200": { "description": "miniSEED waveform stream", "content": ds_content },
                    "204": { "description": "No matching data" },
                    "400": { "description": "Invalid query parameter" },
                    "414": { "description": "Request URI exceeds 2000 bytes" }
                }
            },
            "post": {
                "summary": "Batch query miniSEED waveform segments via text/plain selection",
                "requestBody": {
                    "required": true,
                    "content": { "text/plain": { "schema": { "type": "string" } } }
                },
                "responses": {
                    "200": { "description": "miniSEED waveform stream", "content": ds_content },
                    "204": { "description": "No matching data" },
                    "400": { "description": "Invalid POST selection" },
                    "413": { "description": "POST payload or line limit exceeded" }
                }
            }
        });
        paths.insert("/fdsnws/dataselect/1/query".to_string(), ds_op.clone());
        paths.insert("/fdsnws/dataselect/1/queryauth".to_string(), ds_op);

        if cfg.auth.eida_auth_enabled {
            paths.insert(
                "/fdsnws/dataselect/1/auth".to_string(),
                json!({
                    "post": {
                        "summary": "Stateless EIDA Auth Bridge credential exchange",
                        "responses": {
                            "200": {
                                "description": "Short-lived Digest credentials (userid:password)",
                                "content": { "text/plain": { "schema": { "type": "string" } } }
                            },
                            "400": { "description": "Invalid token payload" }
                        }
                    }
                }),
            );
        }
    }

    if cfg.services.station {
        add_service_discovery_paths(&mut paths, "/fdsnws/station/1", "fdsnws-station");
        paths.insert(
            "/fdsnws/station/1/query".to_string(),
            json!({
                "get": {
                    "summary": "Query StationXML 1.2 or text station metadata",
                    "responses": {
                        "200": {
                            "description": "Station metadata",
                            "content": {
                                "application/xml": { "schema": { "type": "string" } },
                                "text/plain": { "schema": { "type": "string" } }
                            }
                        },
                        "204": { "description": "No matching metadata" }
                    }
                },
                "post": {
                    "summary": "Batch query station metadata via text/plain selection",
                    "requestBody": {
                        "required": true,
                        "content": { "text/plain": { "schema": { "type": "string" } } }
                    },
                    "responses": {
                        "200": { "description": "Station metadata" },
                        "204": { "description": "No matching metadata" }
                    }
                }
            }),
        );
    }

    if cfg.services.event {
        add_service_discovery_paths(&mut paths, "/fdsnws/event/1", "fdsnws-event");
        let mut ev_content = Map::new();
        ev_content.insert(
            "application/xml".to_string(),
            json!({ "schema": { "type": "string" } }),
        );
        ev_content.insert(
            "text/plain".to_string(),
            json!({ "schema": { "type": "string" } }),
        );
        if cfg.services.event_geojson {
            ev_content.insert(
                "application/geo+json".to_string(),
                json!({ "schema": { "type": "object" } }),
            );
        }
        paths.insert(
            "/fdsnws/event/1/query".to_string(),
            json!({
                "get": {
                    "summary": "Query QuakeML 1.2 or text seismic event catalog",
                    "responses": {
                        "200": { "description": "Seismic event catalog", "content": ev_content },
                        "204": { "description": "No matching events" }
                    }
                }
            }),
        );
        paths.insert(
            "/fdsnws/event/1/catalogs".to_string(),
            json!({
                "get": {
                    "summary": "List available event catalogs",
                    "responses": {
                        "200": {
                            "description": "Catalogs XML document",
                            "content": { "application/xml": { "schema": { "type": "string" } } }
                        }
                    }
                }
            }),
        );
        paths.insert(
            "/fdsnws/event/1/contributors".to_string(),
            json!({
                "get": {
                    "summary": "List available event contributors",
                    "responses": {
                        "200": {
                            "description": "Contributors XML document",
                            "content": { "application/xml": { "schema": { "type": "string" } } }
                        }
                    }
                }
            }),
        );
    }

    if cfg.services.availability {
        add_availability_paths(&mut paths, "/fdsnws/availability/1");
        if cfg.services.ext_availability_alias {
            add_availability_paths(&mut paths, "/fdsnws/ext/availability/1");
        }
    }

    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "SeedCrust crust-fdsnws FDSN Web Services",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "FDSN Web Services v1.x (dataselect, station, event, availability) served by CrustComP plugin crust-fdsnws."
        },
        "servers": [
            { "url": public_base_url.trim_end_matches('/') }
        ],
        "paths": Value::Object(paths)
    })
}

fn add_service_discovery_paths(paths: &mut Map<String, Value>, base: &str, name: &str) {
    paths.insert(
        format!("{base}/version"),
        json!({
            "get": {
                "summary": format!("{name} implementation version"),
                "responses": {
                    "200": {
                        "description": "SpecMajor.SpecMinor.Implementation version string",
                        "content": { "text/plain": { "schema": { "type": "string" } } }
                    }
                }
            }
        }),
    );
    paths.insert(
        format!("{base}/application.wadl"),
        json!({
            "get": {
                "summary": format!("{name} WADL service descriptor"),
                "responses": {
                    "200": {
                        "description": "ObsPy-compatible WADL 2009/02 XML document",
                        "content": { "application/xml": { "schema": { "type": "string" } } }
                    }
                }
            }
        }),
    );
}

fn add_availability_paths(paths: &mut Map<String, Value>, base: &str) {
    add_service_discovery_paths(paths, base, "fdsnws-availability");
    let avail_op = json!({
        "get": {
            "summary": "Query waveform availability spans or extents",
            "responses": {
                "200": {
                    "description": "Availability response",
                    "content": {
                        "text/plain": { "schema": { "type": "string" } },
                        "text/csv": { "schema": { "type": "string" } },
                        "application/json": { "schema": { "type": "object" } }
                    }
                },
                "204": { "description": "No matching availability" }
            }
        },
        "post": {
            "summary": "Batch query availability via text/plain selection",
            "requestBody": {
                "required": true,
                "content": { "text/plain": { "schema": { "type": "string" } } }
            },
            "responses": {
                "200": { "description": "Availability response" },
                "204": { "description": "No matching availability" }
            }
        }
    });
    for suffix in ["query", "queryauth", "extent", "extentauth"] {
        paths.insert(format!("{base}/{suffix}"), avail_op.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn openapi_document_is_v3_1_0_and_reflects_feature_flags() {
        let mut cfg = FdsnwsConfig::default();
        cfg.auth.eida_auth_enabled = true;
        cfg.services.allow_miniseed3 = true;
        cfg.services.event_geojson = true;
        cfg.metrics.prometheus_enabled = true;

        let doc = build_openapi_document(&cfg, "https://fdsn.example.org/");
        assert_eq!(doc["openapi"], "3.1.0");
        assert_eq!(doc["servers"][0]["url"], "https://fdsn.example.org");
        let paths = doc["paths"].as_object().unwrap();
        assert!(paths.contains_key("/healthz"));
        assert!(paths.contains_key("/metrics"));
        assert!(paths.contains_key("/openapi.json"));
        assert!(paths.contains_key("/fdsnws/dataselect/1/auth"));
        assert!(paths.contains_key("/fdsnws/ext/availability/1/application.wadl"));
        assert!(
            paths["/fdsnws/dataselect/1/query"]["get"]["responses"]["200"]["content"]
                .get("application/vnd.fdsn.mseed3")
                .is_some()
        );
        assert!(
            paths["/fdsnws/event/1/query"]["get"]["responses"]["200"]["content"]
                .get("application/geo+json")
                .is_some()
        );
    }
}
