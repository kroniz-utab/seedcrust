use std::time::Duration;

use axum::http::StatusCode;
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue, WWW_AUTHENTICATE};
use axum::response::{IntoResponse, Response};
use crust_auth::{AuthError, AuthIdentity, Authenticator};
use crust_plugin_sdk::log_structured;
use tokio::sync::watch;

use crate::error::{ErrorContext, fdsn_error_response};
use crate::runtime::{FdsnwsRuntimeSnapshot, SharedState};

/// Authenticate an optional `Authorization` header on public `/query` and `/extent` endpoints.
///
/// - Absent `Authorization` header returns `Ok(None)`.
/// - Valid `Bearer <jwt>` or `Digest ...` credentials return `Ok(Some(AuthIdentity))`.
/// - Malformed, expired, or invalid credentials return `Err(401 Unauthorized)` with
///   `WWW-Authenticate` and a strict 5-section FDSN `text/plain` error body.
pub fn authenticate_optional(
    auth: &Authenticator,
    method: &str,
    request_uri: &str,
    headers: &HeaderMap,
    ctx: &ErrorContext,
) -> Result<Option<AuthIdentity>, Box<Response>> {
    let Some(raw) = headers.get(AUTHORIZATION) else {
        return Ok(None);
    };
    let Ok(header_str) = raw.to_str() else {
        return Err(Box::new(bearer_unauthorized(
            "invalid Authorization header encoding",
            ctx,
        )));
    };
    let trimmed = header_str.trim();
    if let Some(token) = strip_scheme_ci(trimmed, "Bearer") {
        if token.is_empty() {
            return Err(Box::new(bearer_unauthorized("missing bearer token", ctx)));
        }
        return auth
            .verify_jwt(token)
            .map(Some)
            .map_err(|err| Box::new(bearer_unauthorized(&err.to_string(), ctx)));
    }
    if is_scheme_ci(trimmed, "Digest") {
        return auth
            .verify_digest(trimmed, method, request_uri)
            .map(Some)
            .map_err(|err| Box::new(digest_unauthorized(auth, &err, ctx)));
    }
    Err(Box::new(bearer_unauthorized(
        "unsupported Authorization scheme; expected Bearer or Digest",
        ctx,
    )))
}

/// Authenticate a required `Authorization` header on `/queryauth` and `/extentauth` endpoints.
///
/// Supports RFC 7616/2617 HTTP Digest (static `htdigest`/`users` and stateless EIDA credentials)
/// and `Authorization: Bearer <JWT>`.
pub fn authenticate_required(
    auth: &Authenticator,
    method: &str,
    request_uri: &str,
    headers: &HeaderMap,
    ctx: &ErrorContext,
) -> Result<AuthIdentity, Box<Response>> {
    let Some(raw) = headers.get(AUTHORIZATION) else {
        return Err(Box::new(digest_challenge_response(
            auth,
            false,
            "authentication required",
            ctx,
        )));
    };
    let Ok(header_str) = raw.to_str() else {
        return Err(Box::new(digest_challenge_response(
            auth,
            false,
            "invalid Authorization header encoding",
            ctx,
        )));
    };
    let trimmed = header_str.trim();
    if let Some(token) = strip_scheme_ci(trimmed, "Bearer") {
        if token.is_empty() {
            return Err(Box::new(bearer_unauthorized("missing bearer token", ctx)));
        }
        return auth
            .verify_jwt(token)
            .map_err(|err| Box::new(bearer_unauthorized(&err.to_string(), ctx)));
    }
    if is_scheme_ci(trimmed, "Digest") {
        return auth
            .verify_digest(trimmed, method, request_uri)
            .map_err(|err| Box::new(digest_unauthorized(auth, &err, ctx)));
    }
    Err(Box::new(digest_challenge_response(
        auth,
        false,
        "authentication required (Digest or Bearer)",
        ctx,
    )))
}

/// Exchange an incoming EIDA `POST /fdsnws/dataselect/1/auth` JWT (from `Authorization: Bearer`
/// or raw request body) for stateless HMAC-derived HTTP Digest `username:password` credentials.
pub fn exchange_eida_auth_token(
    snap: &FdsnwsRuntimeSnapshot,
    headers: &HeaderMap,
    body: &[u8],
    ctx: &ErrorContext,
) -> Response {
    let bearer_token = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| strip_scheme_ci(s.trim(), "Bearer"))
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let body_token = if bearer_token.is_none() {
        match std::str::from_utf8(body) {
            Ok(s) => {
                let t = s.trim();
                if t.is_empty() { None } else { Some(t) }
            }
            Err(_) => {
                return fdsn_error_response(
                    StatusCode::BAD_REQUEST,
                    "request body must be valid UTF-8",
                    ctx,
                );
            }
        }
    } else {
        None
    };

    let Some(token) = bearer_token.or(body_token) else {
        return fdsn_error_response(
            StatusCode::BAD_REQUEST,
            "missing JWT token in Authorization Bearer header or POST body",
            ctx,
        );
    };

    let identity = match snap.authenticator.verify_jwt(token) {
        Ok(id) => id,
        Err(err) => return bearer_unauthorized(&err.to_string(), ctx),
    };

    let creds = match snap.authenticator.mint_eida_digest_credentials(
        &identity.subject,
        identity.allow_stations,
        None,
    ) {
        Ok(c) => c,
        Err(AuthError::NotConfigured(msg)) => {
            return fdsn_error_response(StatusCode::NOT_FOUND, &msg, ctx);
        }
        Err(err) => {
            return fdsn_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("failed to mint EIDA Digest credentials: {err}"),
                ctx,
            );
        }
    };

    let mut resp = (StatusCode::OK, creds.to_auth_response_body()).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

/// Evaluate whether `network`/`station` is accessible under both CrustComP `ScopeFilter` /
/// station assignments AND `[auth]` station permissions.
pub fn is_station_accessible(
    snap: &FdsnwsRuntimeSnapshot,
    identity: Option<&AuthIdentity>,
    network: &str,
    station: &str,
    tags: &[String],
) -> bool {
    if !snap.visibility.allows(network, station, tags) {
        return false;
    }
    let dot_id = format!("{network}.{station}");
    let under_id = format!("{network}_{station}");
    let restricted = snap.authenticator.is_station_restricted(&dot_id)
        || snap.authenticator.is_station_restricted(&under_id);
    if !restricted {
        return true;
    }
    match identity {
        Some(id) => id.allows_station(&dot_id) || id.allows_station(&under_id),
        None => false,
    }
}

/// Spawn the background asynchronous OIDC/JWKS cache refresher when running under Tokio.
pub fn spawn_jwks_refresh_task(
    plugin_name: String,
    state: SharedState,
    mut reload_rx: watch::Receiver<u64>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let (has_jwks, interval_secs, authenticator) = {
                let snap = state.snapshot();
                let has = !snap.config.auth.jwt_jwks_urls.is_empty()
                    || !snap.config.auth.jwt_oidc_issuers.is_empty();
                let min_s = snap.config.auth.jwt_jwks_update_min_secs.max(10);
                (has, min_s, snap.authenticator.clone())
            };

            if has_jwks && let Err(err) = authenticator.refresh_jwks().await {
                log_structured(
                    "WARN",
                    &plugin_name,
                    &format!("JWKS background refresh failed: {err}"),
                );
            }

            let wait = if has_jwks {
                Duration::from_secs(interval_secs)
            } else {
                Duration::from_secs(3600)
            };

            tokio::select! {
                biased;
                res = shutdown_rx.changed() => {
                    if res.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                res = reload_rx.changed() => {
                    if res.is_err() {
                        break;
                    }
                }
                _ = tokio::time::sleep(wait) => {}
            }
        }
    })
}

fn strip_scheme_ci<'a>(header: &'a str, scheme: &str) -> Option<&'a str> {
    if header.len() <= scheme.len() {
        return None;
    }
    let (prefix, rest) = header.split_at(scheme.len());
    if prefix.eq_ignore_ascii_case(scheme) && rest.starts_with(char::is_whitespace) {
        Some(rest.trim())
    } else {
        None
    }
}

fn is_scheme_ci(header: &str, scheme: &str) -> bool {
    strip_scheme_ci(header, scheme).is_some()
}

fn sanitize_header_param(raw: &str) -> String {
    raw.chars()
        .map(|c| match c {
            '"' | '\\' | '\r' | '\n' => ' ',
            other => other,
        })
        .collect()
}

fn bearer_unauthorized(detail: &str, ctx: &ErrorContext) -> Response {
    let mut resp = fdsn_error_response(StatusCode::UNAUTHORIZED, detail, ctx);
    let safe = sanitize_header_param(detail);
    let challenge = format!("Bearer error=\"invalid_token\", error_description=\"{safe}\"");
    if let Ok(val) = HeaderValue::from_str(&challenge) {
        resp.headers_mut().insert(WWW_AUTHENTICATE, val);
    }
    resp
}

fn digest_unauthorized(auth: &Authenticator, err: &AuthError, ctx: &ErrorContext) -> Response {
    let stale = matches!(err, AuthError::StaleNonce(_));
    digest_challenge_response(auth, stale, &err.to_string(), ctx)
}

fn digest_challenge_response(
    auth: &Authenticator,
    stale: bool,
    detail: &str,
    ctx: &ErrorContext,
) -> Response {
    let mut resp = fdsn_error_response(StatusCode::UNAUTHORIZED, detail, ctx);
    if let Ok(challenge) = auth.digest_challenge(None, stale)
        && let Ok(val) = HeaderValue::from_str(&challenge.to_header_value())
    {
        resp.headers_mut().insert(WWW_AUTHENTICATE, val);
    }
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::FdsnwsConfig;
    use crate::runtime::FdsnwsState;

    #[test]
    fn is_station_accessible_keeps_open_stations_visible_to_restricted_only_identities() {
        let mut cfg = FdsnwsConfig::default();
        cfg.auth.restricted_stations = vec!["XX.*".to_string()];
        let state = FdsnwsState::new(cfg).unwrap();
        let snap = state.snapshot();

        let priv1_only = AuthIdentity::new("priv1-user", vec!["XX.PRIV1".to_string()]);

        // Public OPEN station is accessible to both anonymous and restricted-only identities.
        assert!(is_station_accessible(&snap, None, "IU", "ANMO", &[]));
        assert!(is_station_accessible(
            &snap,
            Some(&priv1_only),
            "IU",
            "ANMO",
            &[]
        ));

        // Restricted stations require matching identity allow_stations.
        assert!(!is_station_accessible(&snap, None, "XX", "PRIV1", &[]));
        assert!(is_station_accessible(
            &snap,
            Some(&priv1_only),
            "XX",
            "PRIV1",
            &[]
        ));
        assert!(!is_station_accessible(
            &snap,
            Some(&priv1_only),
            "XX",
            "PRIV2",
            &[]
        ));

        // Scope/visibility always takes precedence over identity allow_stations.
        state.update_visibility(|vis| {
            vis.set_scope(&["net:XX".to_string()]).unwrap();
        });
        let scoped_snap = state.snapshot();
        assert!(!is_station_accessible(
            &scoped_snap,
            Some(&priv1_only),
            "IU",
            "ANMO",
            &[]
        ));
        assert!(is_station_accessible(
            &scoped_snap,
            Some(&priv1_only),
            "XX",
            "PRIV1",
            &[]
        ));
    }
}
