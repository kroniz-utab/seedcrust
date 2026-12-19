use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::StatusCode;
use axum::http::header::{
    CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_TYPE, HeaderValue, RETRY_AFTER,
};
use axum::response::{IntoResponse, Response};
use crust_mseed::{NsTime, Subseconds, TimeFormat};

/// Maximum echoed URI byte length inside error bodies to avoid memory amplification on huge URIs.
const MAX_ECHOED_URI_BYTES: usize = 4096;

/// Valid values for the FDSN `nodata` query parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NoDataCode {
    #[default]
    NoContent,
    NotFound,
}

impl NoDataCode {
    pub const fn as_u16(self) -> u16 {
        match self {
            Self::NoContent => 204,
            Self::NotFound => 404,
        }
    }

    pub const fn status_code(self) -> StatusCode {
        match self {
            Self::NoContent => StatusCode::NO_CONTENT,
            Self::NotFound => StatusCode::NOT_FOUND,
        }
    }
}

/// Request metadata required to render a strict FDSN Commonalities v1.2 5-section error response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorContext {
    pub public_base_url: String,
    pub request_uri: String,
    pub service_version: String,
    pub submitted_at: NsTime,
}

impl ErrorContext {
    /// Construct an [`ErrorContext`] stamped with the current UTC [`NsTime`].
    pub fn now(
        public_base_url: impl Into<String>,
        request_uri: impl Into<String>,
        service_version: impl Into<String>,
    ) -> Self {
        Self {
            public_base_url: public_base_url.into(),
            request_uri: request_uri.into(),
            service_version: service_version.into(),
            submitted_at: current_utc_nstime(),
        }
    }

    /// Compute the service usage documentation URL (`<public_base_url><parent_dir>/`).
    pub fn usage_url(&self) -> String {
        let path = self
            .request_uri
            .split_once('?')
            .map_or(self.request_uri.as_str(), |(p, _)| p);
        let dir = match path.rsplit_once('/') {
            Some((prefix, _)) if !prefix.is_empty() => format!("{prefix}/"),
            _ => "/".to_string(),
        };
        let base = self.public_base_url.trim_end_matches('/');
        format!("{base}{dir}")
    }

    /// Compute the full canonical request URL echoed in the `Request:` section.
    pub fn full_request_url(&self) -> String {
        let base = self.public_base_url.trim_end_matches('/');
        let uri = if self.request_uri.len() > MAX_ECHOED_URI_BYTES {
            let mut end = MAX_ECHOED_URI_BYTES;
            while end > 0 && !self.request_uri.is_char_boundary(end) {
                end -= 1;
            }
            format!("{}...", &self.request_uri[..end])
        } else {
            self.request_uri.clone()
        };
        if uri.starts_with('/') {
            format!("{base}{uri}")
        } else {
            format!("{base}/{uri}")
        }
    }
}

/// Return current UTC wall-clock instant as [`NsTime`].
pub fn current_utc_nstime() -> NsTime {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(dur) => {
            let secs = i64::try_from(dur.as_secs()).unwrap_or(0);
            let nsec = dur.subsec_nanos();
            NsTime::from_unix_secs(secs, nsec).unwrap_or(NsTime(0))
        }
        Err(_) => NsTime(0),
    }
}

/// Format the canonical FDSN Commonalities v1.2 5-section `text/plain; charset=utf-8` error body.
pub fn format_fdsn_error_body(status: StatusCode, detail: &str, ctx: &ErrorContext) -> String {
    let code = status.as_u16();
    let reason = status_reason(status);
    let usage = ctx.usage_url();
    let request_url = ctx.full_request_url();
    let submitted = ctx
        .submitted_at
        .format(TimeFormat::IsoMonthDayZ, Subseconds::Micro)
        .unwrap_or_else(|_| "1970-01-01T00:00:00.000000Z".to_string());

    format!(
        "Error {code}: {reason}\n\n{detail}\n\nUsage details are available from {usage}\n\nRequest:\n{request_url}\n\nRequest Submitted:\n{submitted}\n\nService version:\n{}\n",
        ctx.service_version
    )
}

fn status_reason(status: StatusCode) -> &'static str {
    match status {
        StatusCode::URI_TOO_LONG => "Request-URI Too Large",
        StatusCode::PAYLOAD_TOO_LARGE => "Request Entity Too Large",
        other => other.canonical_reason().unwrap_or("Error"),
    }
}

/// Build an HTTP error [`Response`] with `Content-Type: text/plain; charset=utf-8` and the
/// 5-section FDSN Commonalities v1.2 body.
pub fn fdsn_error_response(status: StatusCode, detail: &str, ctx: &ErrorContext) -> Response {
    let body = format_fdsn_error_body(status, detail, ctx);
    let mut resp = (status, body).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

/// Build an HTTP `503 Service Unavailable` FDSN error [`Response`] with `Retry-After` clamped to `>= 1`.
pub fn fdsn_service_unavailable_response(
    retry_after_secs: u64,
    detail: &str,
    ctx: &ErrorContext,
) -> Response {
    let retry_after = retry_after_secs.max(1);
    let mut resp = fdsn_error_response(StatusCode::SERVICE_UNAVAILABLE, detail, ctx);
    if let Ok(val) = HeaderValue::from_str(&retry_after.to_string()) {
        resp.headers_mut().insert(RETRY_AFTER, val);
    }
    resp
}

/// Build an HTTP `nodata` response honoring `nodata=204` or `nodata=404`.
///
/// For `204 No Content`, the response MUST carry an empty body with zero `Content-Type`
/// or `Content-Disposition` headers.
pub fn fdsn_nodata_response(nodata: NoDataCode, detail: &str, ctx: &ErrorContext) -> Response {
    match nodata {
        NoDataCode::NoContent => {
            let mut resp = Response::new(Body::empty());
            *resp.status_mut() = StatusCode::NO_CONTENT;
            sanitize_empty_status_headers(&mut resp);
            resp
        }
        NoDataCode::NotFound => fdsn_error_response(StatusCode::NOT_FOUND, detail, ctx),
    }
}

/// Strip forbidden representation headers (`Content-Type`, `Content-Disposition`,
/// `Content-Encoding`) from `204 No Content` and `304 Not Modified` responses.
pub fn sanitize_empty_status_headers(resp: &mut Response) {
    if matches!(
        resp.status(),
        StatusCode::NO_CONTENT | StatusCode::NOT_MODIFIED
    ) {
        let headers = resp.headers_mut();
        headers.remove(CONTENT_TYPE);
        headers.remove(CONTENT_DISPOSITION);
        headers.remove(CONTENT_ENCODING);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fdsn_error_body_has_all_five_commonalities_v1_2_sections() {
        let ctx = ErrorContext {
            public_base_url: "https://fdsn.example.org".to_string(),
            request_uri: "/fdsnws/station/1/query?net=IU&bad=1".to_string(),
            service_version: "1.1.0".to_string(),
            submitted_at: NsTime::from_ymd_hms_ns(2026, 11, 26, 8, 30, 0, 123_456_000).unwrap(),
        };

        let body = format_fdsn_error_body(StatusCode::BAD_REQUEST, "invalid param: bad", &ctx);
        let expected = "\
Error 400: Bad Request

invalid param: bad

Usage details are available from https://fdsn.example.org/fdsnws/station/1/

Request:
https://fdsn.example.org/fdsnws/station/1/query?net=IU&bad=1

Request Submitted:
2026-11-26T08:30:00.123456Z

Service version:
1.1.0
";
        assert_eq!(body, expected);
    }

    #[test]
    fn nodata_204_emits_empty_body_and_zero_content_headers() {
        let ctx = ErrorContext::now("http://127.0.0.1:8080", "/fdsnws/station/1/query", "1.1.0");
        let resp = fdsn_nodata_response(NoDataCode::NoContent, "no matching stations", &ctx);
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        assert!(resp.headers().get(CONTENT_TYPE).is_none());
        assert!(resp.headers().get(CONTENT_DISPOSITION).is_none());
        assert!(resp.headers().get(CONTENT_ENCODING).is_none());
    }

    #[test]
    fn nodata_404_emits_fdsn_plain_text_error() {
        let ctx = ErrorContext::now("http://127.0.0.1:8080", "/fdsnws/station/1/query", "1.1.0");
        let resp = fdsn_nodata_response(NoDataCode::NotFound, "no matching stations", &ctx);
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            resp.headers().get(CONTENT_TYPE).unwrap(),
            "text/plain; charset=utf-8"
        );
    }

    #[test]
    fn service_unavailable_sets_503_and_clamped_retry_after_header() {
        let ctx = ErrorContext::now("http://127.0.0.1:8080", "/fdsnws/station/1/query", "1.1.0");
        let resp_zero = fdsn_service_unavailable_response(
            0,
            "maximum concurrent station streams (1) reached",
            &ctx,
        );
        assert_eq!(resp_zero.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp_zero.headers().get(RETRY_AFTER).unwrap(), "1");
        assert_eq!(
            resp_zero.headers().get(CONTENT_TYPE).unwrap(),
            "text/plain; charset=utf-8"
        );

        let resp_seven = fdsn_service_unavailable_response(
            7,
            "maximum concurrent dataselect requests (1) reached; retry after 7s",
            &ctx,
        );
        assert_eq!(resp_seven.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp_seven.headers().get(RETRY_AFTER).unwrap(), "7");
    }
}
