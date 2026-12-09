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
    ArchivePlanInputs, ArchiveReadPlan, HotWindowPlan, SectionReadTask, SectionStreamReader,
    build_archive_read_plan, compute_hot_window, estimate_non_overlapping_hot_record_bytes,
    query_archive_spans,
};
use crate::dataselect::hot::{
    HotQueryResult, HotTailError, HotWaveformRecord, fetch_seedlink_time_tail,
};
use crate::dataselect::{
    DataselectFormat, RecordDeduplicator, append_formatted_record, build_dataselect_selections,
    record_time_bounds, resolve_dataselect_qualities,
};
use crate::error::{
    ErrorContext, current_utc_nstime, fdsn_error_response, fdsn_nodata_response,
    fdsn_service_unavailable_response,
};
use crate::request::{RequestOptions, ServiceKind};
use crate::runtime::{FdsnwsRuntimeSnapshot, SharedState};
use crate::server::{
    DATASELECT_VERSION, disabled_service_response, read_bounded_post_body, resolve_request_context,
    streaming_body,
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

    let output_format =
        resolve_output_format(&snap.config, &ro.format, ro.format_explicit, req.headers());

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

    let body =
        match read_bounded_post_body(body_stream, snap.config.limits.max_post_body_bytes, &ctx)
            .await
        {
            Ok(b) => b,
            Err(resp) => return *resp,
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

    let output_format =
        resolve_output_format(&snap.config, &ro.format, ro.format_explicit, &parts.headers);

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
    let mut best_mseed3: Option<f64> = None;
    let mut best_mseed2: Option<f64> = None;

    for header_val in headers.get_all(ACCEPT) {
        let Ok(raw) = header_val.to_str() else {
            continue;
        };
        for item in raw.split(',') {
            let mut parts = item.split(';');
            let media_type = parts.next().map(str::trim).unwrap_or("");
            let is_mseed3 = media_type.eq_ignore_ascii_case("application/vnd.fdsn.mseed3");
            let is_mseed2 = media_type.eq_ignore_ascii_case("application/vnd.fdsn.mseed");
            if !is_mseed3 && !is_mseed2 {
                continue;
            }

            let mut q = 1.0f64;
            let mut valid_q = true;
            for param in parts {
                if let Some((k, v)) = param.split_once('=')
                    && k.trim().eq_ignore_ascii_case("q")
                {
                    match v.trim().parse::<f64>() {
                        Ok(parsed) if parsed.is_finite() => {
                            q = parsed.clamp(0.0, 1.0);
                        }
                        _ => {
                            valid_q = false;
                            break;
                        }
                    }
                }
            }
            if !valid_q {
                continue;
            }
            if is_mseed3 {
                best_mseed3 = Some(best_mseed3.map_or(q, |cur| cur.max(q)));
            } else {
                best_mseed2 = Some(best_mseed2.map_or(q, |cur| cur.max(q)));
            }
        }
    }

    match best_mseed3 {
        Some(q3) if q3 > 0.0 => q3 > best_mseed2.unwrap_or(0.0),
        _ => false,
    }
}

async fn load_hot_tail_for_plan(
    snap: &FdsnwsRuntimeSnapshot,
    identity: Option<&AuthIdentity>,
    hot_plan: &HotWindowPlan,
    qualities: &[String],
) -> Result<HotQueryResult, HotTailError> {
    let (hot_start_ns, hot_end_ns) = hot_plan.window;
    let result = if snap.config.realtime.hot_cache_secs > 0
        && let Some(cache) = snap.hot_cache.as_ref()
    {
        cache.query(snap, identity, &hot_plan.selections, qualities)
    } else {
        fetch_seedlink_time_tail(
            snap,
            identity,
            &hot_plan.selections,
            qualities,
            hot_start_ns,
            hot_end_ns,
        )
        .await
    };
    match result.incomplete {
        None => Ok(result),
        Some(err) => Err(err),
    }
}

/// Fail before headers: a 200 must never silently omit hot data.
fn hot_tail_error_response(
    snap: &FdsnwsRuntimeSnapshot,
    err: HotTailError,
    ctx: &ErrorContext,
) -> Response {
    match err {
        HotTailError::TimedOut | HotTailError::Unavailable => {
            let retry_after = snap.config.limits.retry_after_secs.max(1);
            let what = if err == HotTailError::TimedOut {
                "timed out"
            } else {
                "failed"
            };
            fdsn_service_unavailable_response(
                retry_after,
                &format!("real-time data source {what}; retry after {retry_after}s"),
                ctx,
            )
        }
        HotTailError::TooLarge => fdsn_error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!(
                "real-time waveform data exceeds dataselect_max_bytes limit ({} bytes)",
                snap.config.limits.dataselect_max_bytes
            ),
            ctx,
        ),
    }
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
            return fdsn_service_unavailable_response(
                retry_after,
                &format!(
                    "maximum concurrent dataselect requests ({}) reached; retry after {retry_after}s",
                    snap.config.limits.max_concurrent_dataselect
                ),
                ctx,
            );
        }
    };

    let cold_spans = if let Some(driver) = snap.availability_index.as_ref() {
        match query_archive_spans(driver.as_ref(), &selections, &qualities).await {
            Ok(spans) => spans,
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
        Vec::new()
    };

    let hot_plan = compute_hot_window(
        &snap.config,
        &selections,
        &cold_spans,
        now_ns,
        realtime_gap_cap_ns,
    );
    let longest_only = ro.longest_only.unwrap_or(false);
    let apply_segment_filters = ro.minimum_length.is_some() || longest_only;
    let max_bytes = snap.config.limits.dataselect_max_bytes;

    let (archive_plan, hot_records, saw_denied_restricted) = if apply_segment_filters
        && let Some(ref hp) = hot_plan
    {
        let hot_result = match load_hot_tail_for_plan(snap, identity, hp, &qualities).await {
            Ok(r) => r,
            Err(e) => return hot_tail_error_response(snap, e, ctx),
        };
        let plan = match build_archive_read_plan(&ArchivePlanInputs {
            snap,
            driver: snap.availability_index.as_deref(),
            identity,
            selections: &selections,
            qualities: &qualities,
            cold_spans: &cold_spans,
            hot_records: &hot_result.records,
            denied_hot_spans: &hot_result.denied_spans,
            output_format,
            minimum_length: ro.minimum_length,
            longest_only,
        })
        .await
        {
            Ok(p) => p,
            Err(err) => {
                drop(permit);
                return fdsn_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("availability index query failed: {err}"),
                    ctx,
                );
            }
        };
        let surviving_hot: Vec<HotWaveformRecord> = plan
            .surviving_hot_indices
            .iter()
            .filter_map(|&idx| hot_result.records.get(idx).cloned())
            .collect();
        let denied = plan.saw_denied_restricted;
        (plan, surviving_hot, denied)
    } else {
        let plan = if snap.availability_index.is_some() {
            match build_archive_read_plan(&ArchivePlanInputs {
                snap,
                driver: snap.availability_index.as_deref(),
                identity,
                selections: &selections,
                qualities: &qualities,
                cold_spans: &cold_spans,
                hot_records: &[],
                denied_hot_spans: &[],
                output_format,
                minimum_length: ro.minimum_length,
                longest_only,
            })
            .await
            {
                Ok(p) => p,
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

        if plan.estimated_bytes > max_bytes {
            drop(permit);
            return payload_too_large_response(plan.estimated_bytes, max_bytes, ctx);
        }

        let mut denied = plan.saw_denied_restricted;
        let hot_records = if let Some(ref hp) = hot_plan {
            let hot_result = match load_hot_tail_for_plan(snap, identity, hp, &qualities).await {
                Ok(r) => r,
                Err(e) => return hot_tail_error_response(snap, e, ctx),
            };
            denied |= hot_result.saw_denied_restricted;
            hot_result.records
        } else {
            Vec::new()
        };
        (plan, hot_records, denied)
    };

    let hot_ests = estimate_non_overlapping_hot_record_bytes(
        &hot_records,
        &cold_spans,
        snap,
        identity,
        output_format,
    );
    let hot_est_bytes = hot_ests.iter().fold(0u64, |a, &b| a.saturating_add(b));
    let total_est = archive_plan.estimated_bytes.saturating_add(hot_est_bytes);
    if total_est > max_bytes {
        drop(permit);
        return payload_too_large_response(total_est, max_bytes, ctx);
    }

    let mut producer = DataselectStreamProducer::new(DataselectStreamParams {
        qualities,
        output_format,
        cold_tasks: archive_plan.tasks,
        hot_records: hot_records.into_iter().zip(hot_ests).collect(),
        remaining_hot_est: hot_est_bytes,
        saw_denied_restricted,
        max_bytes,
        chunk_size: snap.config.limits.dataselect_stream_chunk_bytes.max(512),
    });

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

fn payload_too_large_response(estimated: u64, max_bytes: u64, ctx: &ErrorContext) -> Response {
    fdsn_error_response(
        StatusCode::PAYLOAD_TOO_LARGE,
        &format!(
            "estimated waveform payload ({estimated} bytes) exceeds dataselect_max_bytes limit ({max_bytes} bytes)"
        ),
        ctx,
    )
}

fn spawn_stream_task(
    tx: mpsc::Sender<Result<Bytes, std::io::Error>>,
    mut producer: DataselectStreamProducer,
    permit: OwnedSemaphorePermit,
) {
    tokio::spawn(async move {
        let _permit = permit;
        loop {
            let next = tokio::select! {
                _ = tx.closed() => break,
                res = producer.next_chunk() => res,
            };
            match next {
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

struct DataselectStreamParams {
    qualities: Vec<String>,
    output_format: DataselectFormat,
    cold_tasks: Vec<SectionReadTask>,
    /// Each record with its pre-send output estimate (`0` when covered by cold data).
    hot_records: Vec<(HotWaveformRecord, u64)>,
    remaining_hot_est: u64,
    saw_denied_restricted: bool,
    max_bytes: u64,
    chunk_size: usize,
}

struct DataselectStreamProducer {
    qualities: Vec<String>,
    output_format: DataselectFormat,
    cold_tasks: VecDeque<SectionReadTask>,
    active_reader: Option<SectionStreamReader>,
    hot_records: VecDeque<(HotWaveformRecord, u64)>,
    /// Estimated bytes of hot records not yet emitted; same numbers as the pre-send check.
    remaining_hot_est: u64,
    dedup: RecordDeduplicator,
    pending_out: Vec<u8>,
    emitted_bytes: u64,
    max_bytes: u64,
    chunk_size: usize,
    saw_denied_restricted: bool,
}

impl DataselectStreamProducer {
    fn new(params: DataselectStreamParams) -> Self {
        Self {
            qualities: params.qualities,
            output_format: params.output_format,
            cold_tasks: VecDeque::from(params.cold_tasks),
            active_reader: None,
            hot_records: VecDeque::from(params.hot_records),
            remaining_hot_est: params.remaining_hot_est,
            dedup: RecordDeduplicator::new(),
            pending_out: Vec::with_capacity(params.chunk_size),
            emitted_bytes: 0,
            max_bytes: params.max_bytes,
            chunk_size: params.chunk_size,
            saw_denied_restricted: params.saw_denied_restricted,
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

            if let Some((hot_rec, est)) = self.hot_records.pop_front() {
                self.remaining_hot_est = self.remaining_hot_est.saturating_sub(est);
                self.append_hot_record(&hot_rec);
                continue;
            }

            break;
        }

        if self.pending_out.is_empty() {
            return Ok(None);
        }

        let projected_total = self
            .emitted_bytes
            .saturating_add(self.pending_out.len() as u64)
            .saturating_add(self.remaining_hot_est);
        if projected_total > self.max_bytes {
            return Err(ProducerError::PayloadTooLarge(format!(
                "waveform payload exceeds dataselect_max_bytes limit ({} bytes)",
                self.max_bytes
            )));
        }

        let take_len = self.pending_out.len().min(self.chunk_size);
        let chunk_vec: Vec<u8> = self.pending_out.drain(..take_len).collect();
        self.emitted_bytes = self.emitted_bytes.saturating_add(chunk_vec.len() as u64);
        Ok(Some(Bytes::from(chunk_vec)))
    }

    fn append_hot_record(&mut self, rec: &HotWaveformRecord) {
        let Ok(hdr) = parse_header(&rec.raw_record) else {
            return;
        };
        let (rec_start_ns, _) = record_time_bounds(&hdr);
        if !self
            .dedup
            .insert_if_unique(rec.source_id_urn.clone(), rec_start_ns, rec.sample_count)
        {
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
