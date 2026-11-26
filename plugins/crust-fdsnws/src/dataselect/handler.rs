use std::collections::VecDeque;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::http::header::{ACCEPT, CONTENT_DISPOSITION, CONTENT_TYPE, HeaderMap, HeaderValue};
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use crust_auth::AuthIdentity;
use crust_mseed::parse_header;
use tokio::sync::{OwnedSemaphorePermit, mpsc};

use crate::auth::{authenticate_optional, authenticate_required};
use crate::config::FdsnwsConfig;
use crate::dataselect::archive::{
    ArchiveReadPlan, SectionReadTask, SectionStreamReader, plan_archive_reads,
};
use crate::dataselect::hot::{HotWaveformRecord, fetch_seedlink_time_tail};
use crate::dataselect::{
    DataselectFormat, DataselectSelection, RecordDeduplicator, append_formatted_record,
    build_dataselect_selections, record_time_bounds, resolve_dataselect_qualities,
};
use crate::error::{ErrorContext, current_utc_nstime, fdsn_error_response, fdsn_nodata_response};
use crate::request::{RequestOptions, ServiceKind};
use crate::runtime::{FdsnwsRuntimeSnapshot, SharedState};
use crate::server::{
    DATASELECT_VERSION, disabled_service_response, resolve_request_context, streaming_body,
};

const STREAM_CHANNEL_CAPACITY: usize = 8;

/// `GET /fdsnws/dataselect/1/query`
pub async fn handle_dataselect_query_get(
    axum::extract::State(state): axum::extract::State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_dataselect_get(state, req, false).await
}

/// `GET /fdsnws/dataselect/1/queryauth`
pub async fn handle_dataselect_queryauth_get(
    axum::extract::State(state): axum::extract::State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_dataselect_get(state, req, true).await
}

/// `POST /fdsnws/dataselect/1/query`
pub async fn handle_dataselect_query_post(
    axum::extract::State(state): axum::extract::State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_dataselect_post(state, req, false).await
}

/// `POST /fdsnws/dataselect/1/queryauth`
pub async fn handle_dataselect_queryauth_post(
    axum::extract::State(state): axum::extract::State<SharedState>,
    req: Request<Body>,
) -> Response {
    handle_dataselect_post(state, req, true).await
}

fn dataselect_allowed_formats(cfg: &FdsnwsConfig) -> Vec<&'static str> {
    if cfg.services.allow_miniseed3 {
        vec!["miniseed", "mseed", "miniseed3", "mseed3"]
    } else {
        vec!["miniseed", "mseed"]
    }
}

async fn handle_dataselect_get(
    state: SharedState,
    req: Request<Body>,
    require_auth: bool,
) -> Response {
    let snap = state.snapshot();
    let (_, ctx) = resolve_request_context(
        &snap.config,
        req.headers(),
        req.extensions(),
        req.uri(),
        DATASELECT_VERSION,
    );
    if !snap.config.services.dataselect {
        return disabled_service_response(&ctx, "dataselect");
    }

    let uri_str = req.uri().to_string();
    let method_str = req.method().as_str();
    let identity = match authenticate_caller(
        &snap,
        method_str,
        &uri_str,
        req.headers(),
        &ctx,
        require_auth,
    ) {
        Ok(id) => id,
        Err(resp) => return *resp,
    };

    let query = req.uri().query().unwrap_or("");
    let allowed = dataselect_allowed_formats(&snap.config);
    let ro = match RequestOptions::parse_get(ServiceKind::Dataselect, query, &allowed) {
        Ok(ro) => ro,
        Err(err) => return fdsn_error_response(err.status_code(), &err.to_string(), &ctx),
    };

    let explicit_format = query_has_explicit_format(query);
    let output_format =
        resolve_output_format(&snap.config, &ro.format, explicit_format, req.headers());

    execute_dataselect(&snap, identity.as_ref(), &ro, output_format, &ctx).await
}

async fn handle_dataselect_post(
    state: SharedState,
    req: Request<Body>,
    require_auth: bool,
) -> Response {
    let (parts, body_stream) = req.into_parts();
    let snap = state.snapshot();
    let (_, ctx) = resolve_request_context(
        &snap.config,
        &parts.headers,
        &parts.extensions,
        &parts.uri,
        DATASELECT_VERSION,
    );
    if !snap.config.services.dataselect {
        return disabled_service_response(&ctx, "dataselect");
    }

    let uri_str = parts.uri.to_string();
    let method_str = parts.method.as_str();
    let identity = match authenticate_caller(
        &snap,
        method_str,
        &uri_str,
        &parts.headers,
        &ctx,
        require_auth,
    ) {
        Ok(id) => id,
        Err(resp) => return *resp,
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

    let allowed = dataselect_allowed_formats(&snap.config);
    let ro = match RequestOptions::parse_post(
        ServiceKind::Dataselect,
        &body,
        &snap.config.limits,
        &allowed,
    ) {
        Ok(ro) => ro,
        Err(err) => return fdsn_error_response(err.status_code(), &err.to_string(), &ctx),
    };

    let explicit_format = post_body_has_explicit_format(&body);
    let output_format =
        resolve_output_format(&snap.config, &ro.format, explicit_format, &parts.headers);

    execute_dataselect(&snap, identity.as_ref(), &ro, output_format, &ctx).await
}

fn authenticate_caller(
    snap: &FdsnwsRuntimeSnapshot,
    method: &str,
    uri: &str,
    headers: &HeaderMap,
    ctx: &ErrorContext,
    require_auth: bool,
) -> Result<Option<AuthIdentity>, Box<Response>> {
    if require_auth {
        authenticate_required(&snap.authenticator, method, uri, headers, ctx).map(Some)
    } else {
        authenticate_optional(&snap.authenticator, method, uri, headers, ctx)
    }
}

fn query_has_explicit_format(raw_query: &str) -> bool {
    raw_query.split('&').any(|pair| {
        let key = pair.split_once('=').map_or(pair, |(k, _)| k);
        key.eq_ignore_ascii_case("format")
    })
}

fn post_body_has_explicit_format(body: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(body) else {
        return false;
    };
    text.lines().any(|raw_line| {
        let line = raw_line.trim();
        !line.is_empty()
            && !line.starts_with('#')
            && line
                .split_once('=')
                .is_some_and(|(k, _)| k.trim().eq_ignore_ascii_case("format"))
    })
}

fn resolve_output_format(
    cfg: &FdsnwsConfig,
    parsed_format: &str,
    explicit_format: bool,
    headers: &HeaderMap,
) -> DataselectFormat {
    if !cfg.services.allow_miniseed3 {
        return DataselectFormat::Mseed2;
    }
    if explicit_format {
        return if matches!(parsed_format, "miniseed3" | "mseed3") {
            DataselectFormat::Mseed3
        } else {
            DataselectFormat::Mseed2
        };
    }
    if accept_prefers_miniseed3(headers) {
        DataselectFormat::Mseed3
    } else {
        DataselectFormat::Mseed2
    }
}

fn accept_prefers_miniseed3(headers: &HeaderMap) -> bool {
    let Some(val) = headers.get(ACCEPT).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    for item in val.split(',') {
        let mut parts = item.split(';');
        let media_type = parts.next().map(str::trim).unwrap_or("");
        if media_type.eq_ignore_ascii_case("application/vnd.fdsn.mseed3") {
            let q_zero = parts.any(|p| {
                let p = p.trim();
                p.strip_prefix("q=")
                    .and_then(|q| q.parse::<f64>().ok())
                    .is_some_and(|v| v <= 0.0)
            });
            if !q_zero {
                return true;
            }
        }
    }
    false
}

async fn execute_dataselect(
    snap: &Arc<FdsnwsRuntimeSnapshot>,
    identity: Option<&AuthIdentity>,
    ro: &RequestOptions,
    output_format: DataselectFormat,
    ctx: &ErrorContext,
) -> Response {
    let now_ns = current_utc_nstime().as_nanos();
    let realtime_gap_cap_ns = if snap.config.realtime.realtime_gap_secs > 0 {
        let gap_ns = i64::try_from(snap.config.realtime.realtime_gap_secs)
            .unwrap_or(i64::MAX / 1_000_000_000)
            .saturating_mul(1_000_000_000);
        Some(now_ns.saturating_sub(gap_ns))
    } else {
        None
    };

    let selections = match build_dataselect_selections(ro, realtime_gap_cap_ns) {
        Ok(s) => s,
        Err(msg) => return fdsn_error_response(StatusCode::BAD_REQUEST, &msg, ctx),
    };
    let qualities = resolve_dataselect_qualities(ro);

    // Enforce concurrent dataselect ceiling with 503 + Retry-After before heavy I/O.
    let permit = match Arc::clone(&snap.dataselect_semaphore).try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            let retry_after = snap.config.limits.retry_after_secs.max(1);
            let mut resp = fdsn_error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &format!(
                    "maximum concurrent dataselect requests ({}) reached; retry after {retry_after}s",
                    snap.config.limits.max_concurrent_dataselect
                ),
                ctx,
            );
            if let Ok(val) = HeaderValue::from_str(&retry_after.to_string()) {
                resp.headers_mut().insert("Retry-After", val);
            }
            return resp;
        }
    };

    let archive_plan = if let Some(driver) = snap.availability_index.as_ref() {
        match plan_archive_reads(
            snap,
            driver.as_ref(),
            identity,
            &selections,
            &qualities,
            ro.minimum_length,
            ro.longest_only.unwrap_or(false),
        )
        .await
        {
            Ok(plan) => plan,
            Err(err) => {
                drop(permit);
                return fdsn_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("availability index query failed: {err}"),
                    ctx,
                );
            }
        }
    } else {
        ArchiveReadPlan::default()
    };

    if archive_plan.estimated_bytes > snap.config.limits.dataselect_max_bytes {
        drop(permit);
        return fdsn_error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!(
                "estimated waveform payload ({} bytes) exceeds dataselect_max_bytes limit ({} bytes)",
                archive_plan.estimated_bytes, snap.config.limits.dataselect_max_bytes
            ),
            ctx,
        );
    }

    let hot_window = compute_hot_window(
        &snap.config,
        &selections,
        &archive_plan,
        now_ns,
        realtime_gap_cap_ns,
    );

    let mut producer = DataselectStreamProducer::new(
        Arc::clone(snap),
        identity.cloned(),
        selections,
        qualities,
        output_format,
        archive_plan.tasks,
        archive_plan.saw_denied_restricted,
        hot_window,
        snap.config.limits.dataselect_max_bytes,
        snap.config.limits.dataselect_stream_chunk_bytes.max(512),
    );

    // Produce the first non-empty chunk BEFORE committing 200 OK headers so empty/403/413 outcomes
    // return exact FDSN status codes and 204 zero-header hygiene is guaranteed.
    let first_chunk = match producer.next_chunk().await {
        Ok(Some(chunk)) => chunk,
        Ok(None) => {
            drop(permit);
            if producer.saw_denied_restricted {
                return fdsn_error_response(
                    StatusCode::FORBIDDEN,
                    "access to requested restricted stream(s) is forbidden",
                    ctx,
                );
            }
            return fdsn_nodata_response(ro.nodata, "no matching waveform data found", ctx);
        }
        Err(ProducerError::PayloadTooLarge(msg)) => {
            drop(permit);
            return fdsn_error_response(StatusCode::PAYLOAD_TOO_LARGE, &msg, ctx);
        }
    };

    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(STREAM_CHANNEL_CAPACITY);
    if tx.send(Ok(first_chunk)).await.is_err() {
        drop(permit);
        return fdsn_error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "failed to initialize waveform stream",
            ctx,
        );
    }

    spawn_stream_task(tx, producer, permit);

    build_200_streaming_response(output_format, rx)
}

fn compute_hot_window(
    cfg: &FdsnwsConfig,
    selections: &[DataselectSelection],
    plan: &ArchiveReadPlan,
    now_ns: i64,
    realtime_gap_cap_ns: Option<i64>,
) -> Option<(i64, i64)> {
    if !cfg.realtime.enabled {
        return None;
    }

    let cap_end = realtime_gap_cap_ns.unwrap_or(now_ns);
    let requested_max_end = selections
        .iter()
        .map(|s| s.eff_end_ns.unwrap_or(cap_end))
        .max()
        .unwrap_or(cap_end);

    if let Some(arch_end) = plan.latest_archived_end_ns
        && requested_max_end <= arch_end
    {
        return None;
    }

    let min_sel_start = selections.iter().filter_map(|s| s.start_ns).min();
    let default_lookback = now_ns.saturating_sub(3600 * 1_000_000_000);
    let hot_start = match (min_sel_start, plan.earliest_hot_start_ns) {
        (Some(s), Some(arch_tail)) => s.max(arch_tail.saturating_sub(60 * 1_000_000_000)),
        (Some(s), None) => s,
        (None, Some(arch_tail)) => arch_tail.saturating_sub(60 * 1_000_000_000),
        (None, None) => default_lookback,
    };

    if hot_start > requested_max_end {
        return None;
    }
    Some((hot_start, requested_max_end))
}

fn spawn_stream_task(
    tx: mpsc::Sender<Result<Bytes, std::io::Error>>,
    mut producer: DataselectStreamProducer,
    permit: OwnedSemaphorePermit,
) {
    tokio::spawn(async move {
        let _permit = permit;
        loop {
            match producer.next_chunk().await {
                Ok(Some(chunk)) => {
                    if tx.send(Ok(chunk)).await.is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(ProducerError::PayloadTooLarge(msg)) => {
                    tracing::warn!(error = %msg, "aborting dataselect stream after exceeding dataselect_max_bytes");
                    let _ = tx.send(Err(std::io::Error::other(msg))).await;
                    break;
                }
            }
        }
    });
}

fn build_200_streaming_response(
    format: DataselectFormat,
    rx: mpsc::Receiver<Result<Bytes, std::io::Error>>,
) -> Response {
    let filename = format_download_filename(format);
    let mut resp = (StatusCode::OK, streaming_body(rx)).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static(format.content_type()),
    );
    if let Ok(disp) = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\"")) {
        resp.headers_mut().insert(CONTENT_DISPOSITION, disp);
    }
    resp
}

fn format_download_filename(format: DataselectFormat) -> String {
    let (y, m, d, hh, mm, ss, _) = current_utc_nstime()
        .to_ymd_hms_ns()
        .unwrap_or((1970, 1, 1, 0, 0, 0, 0));
    format!(
        "crust-fdsnws-{y:04}{m:02}{d:02}T{hh:02}{mm:02}{ss:02}.{}",
        format.extension()
    )
}

enum ProducerError {
    PayloadTooLarge(String),
}

struct DataselectStreamProducer {
    snap: Arc<FdsnwsRuntimeSnapshot>,
    identity: Option<AuthIdentity>,
    selections: Vec<DataselectSelection>,
    qualities: Vec<String>,
    output_format: DataselectFormat,
    cold_tasks: VecDeque<SectionReadTask>,
    active_reader: Option<SectionStreamReader>,
    hot_window: Option<(i64, i64)>,
    hot_fetched: bool,
    hot_records: VecDeque<HotWaveformRecord>,
    dedup: RecordDeduplicator,
    pending_out: Vec<u8>,
    emitted_bytes: u64,
    max_bytes: u64,
    chunk_size: usize,
    saw_denied_restricted: bool,
}

impl DataselectStreamProducer {
    #[allow(clippy::too_many_arguments)]
    fn new(
        snap: Arc<FdsnwsRuntimeSnapshot>,
        identity: Option<AuthIdentity>,
        selections: Vec<DataselectSelection>,
        qualities: Vec<String>,
        output_format: DataselectFormat,
        cold_tasks: Vec<SectionReadTask>,
        saw_denied_restricted: bool,
        hot_window: Option<(i64, i64)>,
        max_bytes: u64,
        chunk_size: usize,
    ) -> Self {
        Self {
            snap,
            identity,
            selections,
            qualities,
            output_format,
            cold_tasks: VecDeque::from(cold_tasks),
            active_reader: None,
            hot_window,
            hot_fetched: false,
            hot_records: VecDeque::new(),
            dedup: RecordDeduplicator::new(),
            pending_out: Vec::with_capacity(chunk_size),
            emitted_bytes: 0,
            max_bytes,
            chunk_size,
            saw_denied_restricted,
        }
    }

    async fn next_chunk(&mut self) -> Result<Option<Bytes>, ProducerError> {
        while self.pending_out.len() < self.chunk_size {
            if let Some(reader) = self.active_reader.as_mut() {
                match reader
                    .read_until_chunk(
                        self.output_format,
                        &self.qualities,
                        &mut self.dedup,
                        &mut self.pending_out,
                        self.chunk_size,
                    )
                    .await
                {
                    Ok(true) => continue,
                    Ok(false) => {
                        self.active_reader = None;
                        continue;
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "error reading archive section; skipping remainder");
                        self.active_reader = None;
                        continue;
                    }
                }
            }

            if let Some(next_task) = self.cold_tasks.pop_front() {
                match SectionStreamReader::open(next_task).await {
                    Ok(reader) => {
                        self.active_reader = Some(reader);
                        continue;
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "failed to open archive file for dataselect; skipping");
                        continue;
                    }
                }
            }

            if !self.hot_fetched {
                self.hot_fetched = true;
                self.load_hot_tail().await;
            }

            if let Some(hot_rec) = self.hot_records.pop_front() {
                self.append_hot_record(&hot_rec);
                continue;
            }

            break;
        }

        if self.pending_out.is_empty() {
            return Ok(None);
        }

        let take_len = self.pending_out.len().min(self.chunk_size);
        let chunk_vec: Vec<u8> = self.pending_out.drain(..take_len).collect();
        let next_total = self.emitted_bytes.saturating_add(chunk_vec.len() as u64);
        if next_total > self.max_bytes {
            return Err(ProducerError::PayloadTooLarge(format!(
                "waveform payload exceeds dataselect_max_bytes limit ({} bytes)",
                self.max_bytes
            )));
        }
        self.emitted_bytes = next_total;
        Ok(Some(Bytes::from(chunk_vec)))
    }

    async fn load_hot_tail(&mut self) {
        let Some((hot_start_ns, hot_end_ns)) = self.hot_window else {
            return;
        };

        let result = if let Some(cache) = self.snap.hot_cache.as_ref() {
            cache.query(
                &self.snap,
                self.identity.as_ref(),
                &self.selections,
                &self.qualities,
            )
        } else {
            fetch_seedlink_time_tail(
                &self.snap,
                self.identity.as_ref(),
                &self.selections,
                &self.qualities,
                hot_start_ns,
                hot_end_ns,
            )
            .await
        };

        self.saw_denied_restricted |= result.saw_denied_restricted;
        self.hot_records = VecDeque::from(result.records);
    }

    fn append_hot_record(&mut self, rec: &HotWaveformRecord) {
        let Ok(hdr) = parse_header(&rec.raw_record) else {
            return;
        };
        let (rec_start_ns, _) = record_time_bounds(&hdr);
        if !self.dedup.insert_if_unique(
            rec.source_id_urn.clone(),
            rec_start_ns,
            rec.sample_count,
            rec.format_version,
        ) {
            return;
        }
        if let Err(err) = append_formatted_record(
            &rec.raw_record,
            &hdr,
            self.output_format,
            &mut self.pending_out,
        ) {
            tracing::warn!(
                source_id = %rec.source_id_urn,
                error = %err,
                "failed to format hot waveform record; skipping"
            );
        }
    }
}
