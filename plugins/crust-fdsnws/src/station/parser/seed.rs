use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use crate::station::cache::{
    ChannelEntry, CommentEntry, NetworkEntry, ResponsePoolBuilder, RestrictedStatus,
    StationCacheData, StationEntry, StationError,
};
use crate::station::parser::response_xml::{
    CompiledDecimation, CompiledFilter, CompiledPolynomial, CompiledResponse, CompiledStage,
    cf_transfer_function_type, fir_symmetry_name, pz_transfer_function_type,
    render_polynomial_response_xml, render_sensitivity_response_xml, seed_code_slice,
};
use crate::station::parser::xml_util::{
    FORMAT_SEED, derive_channel_source_id, parse_optional_time_ns, parse_seed_end_time_ns,
};

/// Quickly sniff whether a buffer begins with a SEED Volume Index Control Record (`000001V ` + `010`).
pub(crate) fn looks_like_seed_volume(bytes: &[u8]) -> bool {
    if bytes.len() < 15 {
        return false;
    }
    let header = &bytes[..8];
    header[..6].iter().all(u8::is_ascii_digit)
        && matches!(header[6], b'V' | b'A' | b'S' | b'T')
        && matches!(header[7], b' ' | b'*')
        && &bytes[8..11] == b"010"
}

struct SeedControlRecord<'a> {
    rec_type: u8,
    cont: bool,
    payload: &'a [u8],
}

#[derive(Clone)]
enum SeedDictEntry {
    Fir(SeedFir),
    Poly(SeedPoly),
    Paz(SeedPaz),
    Coeff(SeedCoeff),
    List(SeedRespList),
    Decim(SeedDecim),
    Gain(SeedGain),
}

#[derive(Clone, Default)]
struct SeedPaz {
    stage: u32,
    tf_type: u8,
    in_unit: u32,
    out_unit: u32,
    a0: f64,
    norm_freq: f64,
    zeros: Vec<(f64, f64)>,
    poles: Vec<(f64, f64)>,
}

#[derive(Clone, Default)]
struct SeedCoeff {
    stage: u32,
    resp_type: u8,
    in_unit: u32,
    out_unit: u32,
    numerators: Vec<f64>,
    denominators: Vec<f64>,
}

#[derive(Clone, Default)]
struct SeedRespList {
    stage: u32,
    in_unit: u32,
    out_unit: u32,
    elements: Vec<(f64, f64, f64)>,
}

#[derive(Clone, Default)]
struct SeedDecim {
    stage: u32,
    input_sample_rate: f64,
    factor: u32,
    offset: i32,
    delay: f64,
    correction: f64,
}

#[derive(Clone, Default)]
struct SeedGain {
    stage: u32,
    gain: f64,
    freq: f64,
}

#[derive(Clone, Default)]
struct SeedFir {
    stage: u32,
    symmetry: u8,
    in_unit: u32,
    out_unit: u32,
    coeffs: Vec<f64>,
}

#[derive(Clone, Default)]
struct SeedPoly {
    stage: u32,
    approx_type: u8,
    in_unit: u32,
    out_unit: u32,
    freq_low: f64,
    freq_high: f64,
    approx_low: f64,
    approx_high: f64,
    max_error: f64,
    coeffs: Vec<f64>,
}

#[derive(Default)]
struct SeedStageData {
    paz: Option<SeedPaz>,
    coeff: Option<SeedCoeff>,
    list: Option<SeedRespList>,
    fir: Option<SeedFir>,
    poly: Option<SeedPoly>,
    decim: Option<SeedDecim>,
    gain: Option<SeedGain>,
}

#[derive(Default)]
struct SeedChannelAccum {
    entry: ChannelEntry,
    signal_unit_code: u32,
    stage0: Option<SeedGain>,
    stages: BTreeMap<u32, SeedStageData>,
}

pub(crate) fn parse_dataless_seed(
    bytes: &[u8],
    path: &Path,
    file_mtime_ns: i64,
) -> Result<StationCacheData, StationError> {
    if bytes.len() < 20 || !looks_like_seed_volume(bytes) {
        return Err(StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: "missing SEED Volume Identifier record (000001V / Blockette 010)".to_string(),
        });
    }

    let record_len = parse_seed_record_len(bytes, path)?;
    let records = split_seed_records(bytes, record_len, path)?;
    let blockettes = extract_seed_blockettes(&records, path)?;

    let mut comment_dict: HashMap<u32, String> = HashMap::new();
    let mut abbrs: HashMap<u32, String> = HashMap::new();
    let mut units: HashMap<u32, String> = HashMap::new();
    let mut dict: HashMap<u32, SeedDictEntry> = HashMap::new();

    struct SeedStaAccum {
        station: StationEntry,
        channels: Vec<SeedChannelAccum>,
    }

    let mut stations: Vec<SeedStaAccum> = Vec::new();
    let mut cur_sta: Option<SeedStaAccum> = None;

    for (kind, payload) in blockettes {
        match kind.as_str() {
            "031" => {
                if let Some((code, desc)) = parse_b031(&payload) {
                    comment_dict.insert(code, desc);
                }
            }
            "033" => {
                if let Some((code, desc)) = parse_b033_b034(&payload) {
                    abbrs.insert(code, desc);
                }
            }
            "034" => {
                if let Some((code, unit_name)) = parse_b033_b034(&payload) {
                    units.insert(code, unit_name);
                }
            }
            "041" => {
                if let Some((key, entry)) = parse_b041(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Fir(entry));
                }
            }
            "042" => {
                if let Some((key, entry)) = parse_b042(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Poly(entry));
                }
            }
            "043" => {
                if let Some((key, entry)) = parse_b043(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Paz(entry));
                }
            }
            "044" => {
                if let Some((key, entry)) = parse_b044(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Coeff(entry));
                }
            }
            "045" => {
                if let Some((key, entry)) = parse_b045(&payload, path)? {
                    dict.insert(key, SeedDictEntry::List(entry));
                }
            }
            "047" => {
                if let Some((key, entry)) = parse_b047(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Decim(entry));
                }
            }
            "048" => {
                if let Some((key, entry)) = parse_b048(&payload, path)? {
                    dict.insert(key, SeedDictEntry::Gain(entry));
                }
            }
            "050" => {
                if let Some(sta) = cur_sta.take() {
                    stations.push(sta);
                }
                let sta = parse_b050(&payload, path, file_mtime_ns)?;
                cur_sta = Some(SeedStaAccum {
                    station: sta,
                    channels: Vec::new(),
                });
            }
            "051" => {
                if let Some(sta) = cur_sta.as_mut()
                    && let Some(comment) = parse_b051_b059(&payload, &comment_dict, path)
                {
                    sta.station.comments.push(comment);
                }
            }
            "052" => {
                let sta = cur_sta.as_mut().ok_or_else(|| StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: "Blockette 052 (Channel) encountered before Blockette 050 (Station)"
                        .to_string(),
                })?;
                let ch = parse_b052(
                    &payload,
                    &sta.station.network,
                    &sta.station.code,
                    &abbrs,
                    path,
                    file_mtime_ns,
                )?;
                sta.channels.push(ch);
            }
            "059" => {
                if let Some(sta) = cur_sta.as_mut()
                    && let Some(ch) = sta.channels.last_mut()
                    && let Some(comment) = parse_b051_b059(&payload, &comment_dict, path)
                {
                    ch.entry.comments.push(comment);
                }
            }
            "053" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let paz = parse_b053(&payload, path)?;
                    let stage = paz.stage;
                    ch.stages.entry(stage).or_default().paz = Some(paz);
                }
            }
            "054" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let coeff = parse_b054(&payload, path)?;
                    let stage = coeff.stage;
                    ch.stages.entry(stage).or_default().coeff = Some(coeff);
                }
            }
            "055" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let list = parse_b055(&payload, path)?;
                    let stage = list.stage;
                    ch.stages.entry(stage).or_default().list = Some(list);
                }
            }
            "057" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let decim = parse_b057(&payload, path)?;
                    let stage = decim.stage;
                    ch.stages.entry(stage).or_default().decim = Some(decim);
                }
            }
            "058" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let g = parse_b058(&payload, path)?;
                    if g.stage == 0 {
                        ch.stage0 = Some(g);
                    } else {
                        let stage = g.stage;
                        ch.stages.entry(stage).or_default().gain = Some(g);
                    }
                }
            }
            "060" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    apply_b060(&payload, &dict, ch, path)?;
                }
            }
            "061" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let fir = parse_b061(&payload, path)?;
                    let stage = fir.stage;
                    ch.stages.entry(stage).or_default().fir = Some(fir);
                }
            }
            "062" => {
                if let Some(ch) = cur_sta.as_mut().and_then(|s| s.channels.last_mut()) {
                    let poly = parse_b062(&payload, path)?;
                    let stage = poly.stage;
                    ch.stages.entry(stage).or_default().poly = Some(poly);
                }
            }
            _ => {}
        }
    }

    if let Some(sta) = cur_sta.take() {
        stations.push(sta);
    }

    let mut pool = ResponsePoolBuilder::new();
    let mut data = StationCacheData::empty();

    for mut sta_acc in stations {
        let mut built_channels = Vec::with_capacity(sta_acc.channels.len());
        for mut ch_acc in sta_acc.channels {
            if let Some(cr) = compile_seed_response(&ch_acc, &units, path)? {
                ch_acc.entry.scale = cr.scale;
                ch_acc.entry.scale_freq = cr.scale_freq;
                ch_acc.entry.scale_units = cr.scale_units;
                ch_acc.entry.response_blob_id = Some(pool.intern(cr.xml));
            } else if let Some(s0) = ch_acc.stage0 {
                ch_acc.entry.scale = Some(s0.gain);
                ch_acc.entry.scale_freq = Some(s0.freq);
                ch_acc.entry.scale_units = units.get(&ch_acc.signal_unit_code).cloned();
            }
            built_channels.push(ch_acc.entry);
        }
        sta_acc.station.channels = built_channels;

        if let Some(net) = data
            .networks
            .iter_mut()
            .find(|n| n.code == sta_acc.station.network)
        {
            net.stations.push(sta_acc.station);
        } else {
            data.networks.push(NetworkEntry {
                code: sta_acc.station.network.clone(),
                updated_ns: file_mtime_ns,
                stations: vec![sta_acc.station],
                ..NetworkEntry::default()
            });
        }
    }

    data.response_blobs = pool.into_blobs();
    data.normalize();
    Ok(data)
}

fn seed_poly_approx_type(code: u8) -> &'static str {
    match code {
        b'M' | 0 => "MACLAURIN",
        _ => "MACLAURIN",
    }
}

fn compile_seed_response(
    ch: &SeedChannelAccum,
    units: &HashMap<u32, String>,
    path: &Path,
) -> Result<Option<CompiledResponse>, StationError> {
    if ch.stage0.is_none() && ch.stages.is_empty() {
        return Ok(None);
    }

    let unit_name = |code: u32, fallback: &str| -> String {
        units
            .get(&code)
            .filter(|u| !u.is_empty())
            .cloned()
            .unwrap_or_else(|| fallback.to_string())
    };

    let ch_input_unit = unit_name(ch.signal_unit_code, "M/S");
    let mut compiled_stages: Vec<CompiledStage> = Vec::new();
    let mut poly_stage: Option<(CompiledPolynomial, String, String)> = None;

    for (&stage_no, st) in &ch.stages {
        let filter = if let Some(paz) = &st.paz {
            let code = seed_code_slice(paz.tf_type);
            let pz_type = pz_transfer_function_type(std::str::from_utf8(&code).unwrap_or(""));
            Some(CompiledFilter::PolesZeros {
                input_units: unit_name(paz.in_unit, &ch_input_unit),
                output_units: unit_name(paz.out_unit, "V"),
                pz_type: pz_type.to_string(),
                norm_factor: paz.a0,
                norm_freq: paz.norm_freq,
                zeros: paz.zeros.clone(),
                poles: paz.poles.clone(),
            })
        } else if let Some(coeff) = &st.coeff {
            let code = seed_code_slice(coeff.resp_type);
            let cf_type = cf_transfer_function_type(std::str::from_utf8(&code).unwrap_or(""));
            Some(CompiledFilter::Coefficients {
                input_units: unit_name(coeff.in_unit, "V"),
                output_units: unit_name(coeff.out_unit, "COUNTS"),
                cf_type: cf_type.to_string(),
                numerators: coeff.numerators.clone(),
                denominators: coeff.denominators.clone(),
            })
        } else if let Some(fir) = &st.fir {
            let code = seed_code_slice(fir.symmetry);
            let symmetry = fir_symmetry_name(std::str::from_utf8(&code).unwrap_or(""));
            Some(CompiledFilter::Fir {
                input_units: unit_name(fir.in_unit, "COUNTS"),
                output_units: unit_name(fir.out_unit, "COUNTS"),
                symmetry: symmetry.to_string(),
                coeffs: fir.coeffs.clone(),
            })
        } else if let Some(list) = &st.list {
            Some(CompiledFilter::ResponseList {
                input_units: unit_name(list.in_unit, &ch_input_unit),
                output_units: unit_name(list.out_unit, "V"),
                elements: list.elements.clone(),
            })
        } else if let Some(poly) = &st.poly {
            let in_u = unit_name(poly.in_unit, &ch_input_unit);
            let out_u = unit_name(poly.out_unit, "COUNTS");
            let compiled_poly = CompiledPolynomial {
                approx_type: seed_poly_approx_type(poly.approx_type).to_string(),
                freq_low: poly.freq_low,
                freq_high: poly.freq_high,
                approx_low: poly.approx_low,
                approx_high: poly.approx_high,
                max_error: poly.max_error,
                coeffs: poly.coeffs.clone(),
            };
            poly_stage = Some((compiled_poly.clone(), in_u.clone(), out_u.clone()));
            Some(CompiledFilter::Polynomial {
                input_units: in_u,
                output_units: out_u,
                poly: compiled_poly,
            })
        } else {
            None
        };

        let decimation = st.decim.as_ref().map(|d| CompiledDecimation {
            input_sample_rate: d.input_sample_rate,
            factor: d.factor.max(1),
            offset: d.offset,
            delay: d.delay,
            correction: d.correction,
        });

        let (gain, gain_freq) = st.gain.as_ref().map_or((1.0, 0.0), |g| (g.gain, g.freq));
        compiled_stages.push(CompiledStage {
            number: stage_no,
            filter,
            decimation,
            gain,
            gain_freq,
        });
    }

    if let Some((poly, in_u, out_u)) = poly_stage {
        let xml = render_polynomial_response_xml(
            &in_u,
            &out_u,
            &poly,
            &compiled_stages,
            FORMAT_SEED,
            path,
        )?;
        return Ok(Some(CompiledResponse {
            xml,
            scale: None,
            scale_freq: None,
            scale_units: Some(in_u),
        }));
    }

    let (overall_gain, overall_freq) = if let Some(s0) = &ch.stage0 {
        (s0.gain, s0.freq)
    } else {
        let prod: f64 = compiled_stages.iter().map(|s| s.gain).product();
        let f = compiled_stages.first().map_or(1.0, |s| s.gain_freq);
        (prod, f)
    };

    let first_in = compiled_stages
        .first()
        .and_then(|s| s.filter.as_ref().map(|f| f.input_units().to_string()))
        .unwrap_or_else(|| ch_input_unit.clone());
    let last_out = compiled_stages
        .last()
        .and_then(|s| s.filter.as_ref().map(|f| f.output_units().to_string()))
        .unwrap_or_else(|| "COUNTS".to_string());

    let xml = render_sensitivity_response_xml(
        overall_gain,
        overall_freq,
        &first_in,
        &last_out,
        &compiled_stages,
        FORMAT_SEED,
        path,
    )?;
    Ok(Some(CompiledResponse {
        xml,
        scale: Some(overall_gain),
        scale_freq: Some(overall_freq),
        scale_units: Some(first_in),
    }))
}

fn parse_seed_record_len(bytes: &[u8], path: &Path) -> Result<usize, StationError> {
    let exp_str = std::str::from_utf8(bytes.get(19..21).unwrap_or(b"")).map_err(|err| {
        StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("invalid Blockette 010 record length exponent: {err}"),
        }
    })?;
    let exp: u32 = exp_str.trim().parse().map_err(|err| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("invalid Blockette 010 record length exponent '{exp_str}': {err}"),
    })?;
    if !(8..=16).contains(&exp) {
        return Err(StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("unsupported SEED logical record length exponent {exp}"),
        });
    }
    Ok(1usize << exp)
}

fn split_seed_records<'a>(
    bytes: &'a [u8],
    record_len: usize,
    path: &Path,
) -> Result<Vec<SeedControlRecord<'a>>, StationError> {
    if !bytes.len().is_multiple_of(record_len) {
        return Err(StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!(
                "SEED volume length {} is not a multiple of logical record size {record_len}",
                bytes.len()
            ),
        });
    }
    let mut records = Vec::with_capacity(bytes.len() / record_len);
    for (idx, chunk) in bytes.chunks_exact(record_len).enumerate() {
        let seq_ok = chunk[..6].iter().all(u8::is_ascii_digit);
        let rec_type = chunk[6];
        let cont_byte = chunk[7];
        if !seq_ok
            || !matches!(rec_type, b'V' | b'A' | b'S' | b'T')
            || !matches!(cont_byte, b' ' | b'*')
        {
            return Err(StationError::Parse {
                format: FORMAT_SEED,
                path: path.to_path_buf(),
                reason: format!("invalid SEED control record header at record {}", idx + 1),
            });
        }
        records.push(SeedControlRecord {
            rec_type,
            cont: cont_byte == b'*',
            payload: &chunk[8..],
        });
    }
    Ok(records)
}

fn extract_seed_blockettes(
    records: &[SeedControlRecord<'_>],
    path: &Path,
) -> Result<Vec<(String, Vec<u8>)>, StationError> {
    let mut streams: Vec<Vec<u8>> = Vec::new();
    let mut prev_type: Option<u8> = None;

    for rec in records {
        if rec.cont {
            match streams.last_mut() {
                Some(last) if prev_type == Some(rec.rec_type) => {
                    last.extend_from_slice(rec.payload);
                    continue;
                }
                _ => {
                    return Err(StationError::Parse {
                        format: FORMAT_SEED,
                        path: path.to_path_buf(),
                        reason: "orphaned SEED continuation record ('*')".to_string(),
                    });
                }
            }
        }
        streams.push(rec.payload.to_vec());
        prev_type = Some(rec.rec_type);
    }

    let mut blockettes = Vec::new();
    for stream in streams {
        let mut cursor = 0usize;
        while cursor < stream.len() {
            if stream[cursor..].iter().all(|b| *b == b' ' || *b == b'\0') {
                break;
            }
            if stream[cursor] == b' ' {
                cursor += 1;
                continue;
            }
            if cursor + 7 > stream.len() {
                return Err(StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: "truncated SEED blockette header".to_string(),
                });
            }
            let kind = std::str::from_utf8(&stream[cursor..cursor + 3])
                .map_err(|err| StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: format!("non-ASCII blockette type: {err}"),
                })?
                .to_string();
            let len_str = std::str::from_utf8(&stream[cursor + 3..cursor + 7]).map_err(|err| {
                StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: format!("non-ASCII blockette length: {err}"),
                }
            })?;
            let total_len: usize = len_str.trim().parse().map_err(|err| StationError::Parse {
                format: FORMAT_SEED,
                path: path.to_path_buf(),
                reason: format!("invalid blockette {kind} length '{len_str}': {err}"),
            })?;
            if total_len < 7 || cursor + total_len > stream.len() {
                return Err(StationError::Parse {
                    format: FORMAT_SEED,
                    path: path.to_path_buf(),
                    reason: format!("blockette {kind} length {total_len} out of bounds"),
                });
            }
            blockettes.push((kind, stream[cursor..cursor + total_len].to_vec()));
            cursor += total_len;
        }
    }
    Ok(blockettes)
}

fn slice_str<'a>(
    buf: &'a [u8],
    range: std::ops::Range<usize>,
    label: &str,
    path: &Path,
) -> Result<&'a str, StationError> {
    let bytes = buf.get(range).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("truncated field '{label}' in SEED blockette"),
    })?;
    std::str::from_utf8(bytes).map_err(|err| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("invalid UTF-8/ASCII in SEED field '{label}': {err}"),
    })
}

fn parse_seed_f64(
    buf: &[u8],
    range: std::ops::Range<usize>,
    label: &str,
    path: &Path,
) -> Result<f64, StationError> {
    let raw = slice_str(buf, range, label, path)?;
    raw.trim()
        .parse::<f64>()
        .map_err(|err| StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("invalid float in SEED field '{label}' ('{raw}'): {err}"),
        })
}

fn parse_seed_u32(
    buf: &[u8],
    range: std::ops::Range<usize>,
    label: &str,
    path: &Path,
) -> Result<u32, StationError> {
    let raw = slice_str(buf, range, label, path)?;
    raw.trim()
        .parse::<u32>()
        .map_err(|err| StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("invalid integer in SEED field '{label}' ('{raw}'): {err}"),
        })
}

fn parse_seed_i32(
    buf: &[u8],
    range: std::ops::Range<usize>,
    label: &str,
    path: &Path,
) -> Result<i32, StationError> {
    let raw = slice_str(buf, range, label, path)?;
    raw.trim()
        .parse::<i32>()
        .map_err(|err| StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("invalid signed integer in SEED field '{label}' ('{raw}'): {err}"),
        })
}

fn read_tilde_field<'a>(
    buf: &'a [u8],
    cursor: &mut usize,
    label: &str,
    path: &Path,
) -> Result<&'a str, StationError> {
    let rest = buf.get(*cursor..).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("unexpected end of SEED blockette reading '{label}'"),
    })?;
    let rel_end = rest
        .iter()
        .position(|b| *b == b'~')
        .ok_or_else(|| StationError::Parse {
            format: FORMAT_SEED,
            path: path.to_path_buf(),
            reason: format!("missing '~' terminator for SEED field '{label}'"),
        })?;
    let field = std::str::from_utf8(&rest[..rel_end]).map_err(|err| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: format!("invalid text in SEED field '{label}': {err}"),
    })?;
    *cursor += rel_end + 1;
    Ok(field)
}

fn parse_b031(payload: &[u8]) -> Option<(u32, String)> {
    let code = std::str::from_utf8(payload.get(7..11)?)
        .ok()?
        .trim()
        .parse::<u32>()
        .ok()?;
    let _class_code = *payload.get(11)?;
    let rest = payload.get(12..)?;
    let end = rest.iter().position(|b| *b == b'~')?;
    let desc = std::str::from_utf8(&rest[..end]).ok()?.trim().to_string();
    Some((code, desc))
}

fn parse_b033_b034(payload: &[u8]) -> Option<(u32, String)> {
    let code = std::str::from_utf8(payload.get(7..10)?)
        .ok()?
        .trim()
        .parse::<u32>()
        .ok()?;
    let rest = payload.get(10..)?;
    let end = rest.iter().position(|b| *b == b'~')?;
    let val = std::str::from_utf8(&rest[..end]).ok()?.trim().to_string();
    Some((code, val))
}

fn parse_b050(
    payload: &[u8],
    path: &Path,
    file_mtime_ns: i64,
) -> Result<StationEntry, StationError> {
    let code = slice_str(payload, 7..12, "050.station", path)?
        .trim()
        .to_string();
    let latitude = parse_seed_f64(payload, 12..22, "050.latitude", path)?;
    let longitude = parse_seed_f64(payload, 22..33, "050.longitude", path)?;
    let elevation = parse_seed_f64(payload, 33..40, "050.elevation", path)?;
    let mut cursor = 47usize;
    let site_name = read_tilde_field(payload, &mut cursor, "050.site_name", path)?
        .trim()
        .to_string();
    cursor += 9;
    let start_ns = parse_optional_time_ns(Some(read_tilde_field(
        payload,
        &mut cursor,
        "050.start",
        path,
    )?));
    let end_ns = parse_seed_end_time_ns(read_tilde_field(payload, &mut cursor, "050.end", path)?);
    cursor += 1;
    let network = if payload.len() >= cursor + 2 {
        slice_str(payload, cursor..cursor + 2, "050.network", path)?
            .trim()
            .to_string()
    } else {
        "XX".to_string()
    };

    Ok(StationEntry {
        network,
        code,
        latitude,
        longitude,
        elevation,
        has_coordinates: true,
        site_name,
        start_ns,
        end_ns,
        updated_ns: file_mtime_ns,
        ..StationEntry::default()
    })
}

fn parse_b051_b059(
    payload: &[u8],
    comment_dict: &HashMap<u32, String>,
    path: &Path,
) -> Option<CommentEntry> {
    let mut cursor = 7usize;
    let begin = read_tilde_field(payload, &mut cursor, "comment.begin", path).ok()?;
    let end = read_tilde_field(payload, &mut cursor, "comment.end", path).ok()?;
    let code = parse_seed_u32(payload, cursor..cursor + 4, "comment.code", path).ok()?;
    let value = comment_dict.get(&code)?.clone();
    Some(CommentEntry {
        id: Some(code),
        subject: None,
        value,
        begin_effective_ns: parse_optional_time_ns(Some(begin)),
        end_effective_ns: parse_seed_end_time_ns(end),
        authors: Vec::new(),
    })
}

fn parse_b052(
    payload: &[u8],
    network: &str,
    station: &str,
    abbrs: &HashMap<u32, String>,
    path: &Path,
    file_mtime_ns: i64,
) -> Result<SeedChannelAccum, StationError> {
    let location = slice_str(payload, 7..9, "052.location", path)?
        .trim()
        .to_string();
    let code = slice_str(payload, 9..12, "052.channel", path)?
        .trim()
        .to_string();
    let inst_code = slice_str(payload, 16..19, "052.instrument", path)?
        .trim()
        .parse::<u32>()
        .unwrap_or(0);
    let mut cursor = 19usize;
    let _comment = read_tilde_field(payload, &mut cursor, "052.comment", path)?;

    let signal_unit_code = slice_str(payload, cursor..cursor + 3, "052.signal_unit", path)?
        .trim()
        .parse::<u32>()
        .unwrap_or(0);
    cursor += 6; // signal unit (3) + calibration unit (3)

    let latitude = parse_seed_f64(payload, cursor..cursor + 10, "052.latitude", path)?;
    cursor += 10;
    let longitude = parse_seed_f64(payload, cursor..cursor + 11, "052.longitude", path)?;
    cursor += 11;
    let elevation = parse_seed_f64(payload, cursor..cursor + 7, "052.elevation", path)?;
    cursor += 7;
    let depth = parse_seed_f64(payload, cursor..cursor + 5, "052.depth", path)?;
    cursor += 5;
    let azimuth = parse_seed_f64(payload, cursor..cursor + 5, "052.azimuth", path)?;
    cursor += 5;
    let dip = parse_seed_f64(payload, cursor..cursor + 5, "052.dip", path)?;
    cursor += 5;
    cursor += 6; // data format (4) + record len (2)
    let sample_rate = parse_seed_f64(payload, cursor..cursor + 10, "052.sample_rate", path)?;
    cursor += 10;
    let clock_drift = parse_seed_f64(payload, cursor..cursor + 10, "052.clock_drift", path).ok();
    cursor += 14; // clock drift (10) + num comments (4)
    let _flags = read_tilde_field(payload, &mut cursor, "052.flags", path)?;
    let start_ns = parse_optional_time_ns(Some(read_tilde_field(
        payload,
        &mut cursor,
        "052.start",
        path,
    )?));
    let end_ns = parse_seed_end_time_ns(read_tilde_field(payload, &mut cursor, "052.end", path)?);

    let sensor_description = abbrs.get(&inst_code).cloned().unwrap_or_default();
    let source_id = derive_channel_source_id(network, station, &location, &code);

    Ok(SeedChannelAccum {
        entry: ChannelEntry {
            network: network.to_string(),
            station: station.to_string(),
            location,
            code,
            latitude,
            longitude,
            elevation,
            depth,
            azimuth,
            dip,
            sample_rate,
            clock_drift,
            sensor_description,
            start_ns,
            end_ns,
            updated_ns: file_mtime_ns,
            restricted_status: RestrictedStatus::Open,
            source_id,
            ..ChannelEntry::default()
        },
        signal_unit_code,
        stage0: None,
        stages: BTreeMap::new(),
    })
}

fn parse_b053_body(
    payload: &[u8],
    start: usize,
    stage: Option<u32>,
    path: &Path,
) -> Result<SeedPaz, StationError> {
    let tf_type = *payload.get(start).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B053/043 transfer function".to_string(),
    })?;
    let mut c = start + 1;
    let stage = match stage {
        Some(s) => s,
        None => {
            let s = parse_seed_u32(payload, c..c + 2, "053.stage", path)?;
            c += 2;
            s
        }
    };
    let in_unit = parse_seed_u32(payload, c..c + 3, "053.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "053.out_unit", path)?;
    c += 3;
    let a0 = parse_seed_f64(payload, c..c + 12, "053.a0", path)?;
    c += 12;
    let norm_freq = parse_seed_f64(payload, c..c + 12, "053.norm_freq", path)?;
    c += 12;
    let num_zeros = parse_seed_u32(payload, c..c + 3, "053.num_zeros", path)? as usize;
    c += 3;
    let mut zeros = Vec::with_capacity(num_zeros);
    for _ in 0..num_zeros {
        let re = parse_seed_f64(payload, c..c + 12, "053.zero_re", path)?;
        let im = parse_seed_f64(payload, c + 12..c + 24, "053.zero_im", path)?;
        c += 48;
        zeros.push((re, im));
    }
    let num_poles = parse_seed_u32(payload, c..c + 3, "053.num_poles", path)? as usize;
    c += 3;
    let mut poles = Vec::with_capacity(num_poles);
    for _ in 0..num_poles {
        let re = parse_seed_f64(payload, c..c + 12, "053.pole_re", path)?;
        let im = parse_seed_f64(payload, c + 12..c + 24, "053.pole_im", path)?;
        c += 48;
        poles.push((re, im));
    }
    Ok(SeedPaz {
        stage,
        tf_type,
        in_unit,
        out_unit,
        a0,
        norm_freq,
        zeros,
        poles,
    })
}

fn parse_b053(payload: &[u8], path: &Path) -> Result<SeedPaz, StationError> {
    parse_b053_body(payload, 7, None, path)
}

fn parse_b043(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedPaz)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "043.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "043.name", path)?;
    let paz = parse_b053_body(payload, c, Some(0), path)?;
    Ok(Some((key, paz)))
}

fn parse_b054_body(
    payload: &[u8],
    start: usize,
    stage: Option<u32>,
    path: &Path,
) -> Result<SeedCoeff, StationError> {
    let resp_type = *payload.get(start).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B054/044 response type".to_string(),
    })?;
    let mut c = start + 1;
    let stage = match stage {
        Some(s) => s,
        None => {
            let s = parse_seed_u32(payload, c..c + 2, "054.stage", path)?;
            c += 2;
            s
        }
    };
    let in_unit = parse_seed_u32(payload, c..c + 3, "054.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "054.out_unit", path)?;
    c += 3;
    let num_n = parse_seed_u32(payload, c..c + 4, "054.num_n", path)? as usize;
    c += 4;
    let mut numerators = Vec::with_capacity(num_n);
    for _ in 0..num_n {
        numerators.push(parse_seed_f64(payload, c..c + 12, "054.num", path)?);
        c += 24;
    }
    let num_d = parse_seed_u32(payload, c..c + 4, "054.num_d", path)? as usize;
    c += 4;
    let mut denominators = Vec::with_capacity(num_d);
    for _ in 0..num_d {
        denominators.push(parse_seed_f64(payload, c..c + 12, "054.den", path)?);
        c += 24;
    }
    Ok(SeedCoeff {
        stage,
        resp_type,
        in_unit,
        out_unit,
        numerators,
        denominators,
    })
}

fn parse_b054(payload: &[u8], path: &Path) -> Result<SeedCoeff, StationError> {
    parse_b054_body(payload, 7, None, path)
}

fn parse_b044(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedCoeff)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "044.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "044.name", path)?;
    let coeff = parse_b054_body(payload, c, Some(0), path)?;
    Ok(Some((key, coeff)))
}

fn parse_b055_body(
    payload: &[u8],
    start: usize,
    stage: Option<u32>,
    path: &Path,
) -> Result<SeedRespList, StationError> {
    let mut c = start;
    let stage = match stage {
        Some(s) => s,
        None => {
            let s = parse_seed_u32(payload, c..c + 2, "055.stage", path)?;
            c += 2;
            s
        }
    };
    let in_unit = parse_seed_u32(payload, c..c + 3, "055.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "055.out_unit", path)?;
    c += 3;
    let count = parse_seed_u32(payload, c..c + 4, "055.count", path)? as usize;
    c += 4;
    let mut elements = Vec::with_capacity(count);
    for _ in 0..count {
        let freq = parse_seed_f64(payload, c..c + 12, "055.freq", path)?;
        let amp = parse_seed_f64(payload, c + 12..c + 24, "055.amp", path)?;
        let phase = parse_seed_f64(payload, c + 36..c + 48, "055.phase", path)?;
        c += 60;
        elements.push((freq, amp, phase));
    }
    Ok(SeedRespList {
        stage,
        in_unit,
        out_unit,
        elements,
    })
}

fn parse_b055(payload: &[u8], path: &Path) -> Result<SeedRespList, StationError> {
    parse_b055_body(payload, 7, None, path)
}

fn parse_b045(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedRespList)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "045.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "045.name", path)?;
    let list = parse_b055_body(payload, c, Some(0), path)?;
    Ok(Some((key, list)))
}

fn parse_b057_body(
    payload: &[u8],
    start: usize,
    stage: Option<u32>,
    path: &Path,
) -> Result<SeedDecim, StationError> {
    let mut c = start;
    let stage = match stage {
        Some(s) => s,
        None => {
            let s = parse_seed_u32(payload, c..c + 2, "057.stage", path)?;
            c += 2;
            s
        }
    };
    let input_sample_rate = parse_seed_f64(payload, c..c + 10, "057.rate", path)?;
    c += 10;
    let factor = parse_seed_u32(payload, c..c + 5, "057.factor", path)?;
    c += 5;
    let offset = parse_seed_i32(payload, c..c + 5, "057.offset", path)?;
    c += 5;
    let delay = parse_seed_f64(payload, c..c + 11, "057.delay", path)?;
    c += 11;
    let correction = parse_seed_f64(payload, c..c + 11, "057.corr", path)?;
    Ok(SeedDecim {
        stage,
        input_sample_rate,
        factor,
        offset,
        delay,
        correction,
    })
}

fn parse_b057(payload: &[u8], path: &Path) -> Result<SeedDecim, StationError> {
    parse_b057_body(payload, 7, None, path)
}

fn parse_b047(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedDecim)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "047.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "047.name", path)?;
    let d = parse_b057_body(payload, c, Some(0), path)?;
    Ok(Some((key, d)))
}

fn parse_b058(payload: &[u8], path: &Path) -> Result<SeedGain, StationError> {
    let stage = parse_seed_u32(payload, 7..9, "058.stage", path)?;
    let gain = parse_seed_f64(payload, 9..21, "058.gain", path)?;
    let freq = if payload.len() >= 33 {
        parse_seed_f64(payload, 21..33, "058.freq", path).unwrap_or(0.0)
    } else {
        0.0
    };
    Ok(SeedGain { stage, gain, freq })
}

fn parse_b048(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedGain)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "048.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "048.name", path)?;
    let gain = parse_seed_f64(payload, c..c + 12, "048.gain", path)?;
    let freq = parse_seed_f64(payload, c + 12..c + 24, "048.freq", path).unwrap_or(0.0);
    Ok(Some((
        key,
        SeedGain {
            stage: 0,
            gain,
            freq,
        },
    )))
}

fn parse_b061_body(
    payload: &[u8],
    start: usize,
    stage: u32,
    path: &Path,
) -> Result<SeedFir, StationError> {
    let mut c = start;
    let _name = read_tilde_field(payload, &mut c, "061.name", path)?;
    let symmetry = *payload.get(c).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B061/041 symmetry".to_string(),
    })?;
    c += 1;
    let in_unit = parse_seed_u32(payload, c..c + 3, "061.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "061.out_unit", path)?;
    c += 3;
    let count = parse_seed_u32(payload, c..c + 4, "061.count", path)? as usize;
    c += 4;
    let mut coeffs = Vec::with_capacity(count);
    for _ in 0..count {
        coeffs.push(parse_seed_f64(payload, c..c + 14, "061.coeff", path)?);
        c += 14;
    }
    Ok(SeedFir {
        stage,
        symmetry,
        in_unit,
        out_unit,
        coeffs,
    })
}

fn parse_b061(payload: &[u8], path: &Path) -> Result<SeedFir, StationError> {
    let stage = parse_seed_u32(payload, 7..9, "061.stage", path)?;
    parse_b061_body(payload, 9, stage, path)
}

fn parse_b041(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedFir)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "041.key", path)?;
    let fir = parse_b061_body(payload, 11, 0, path)?;
    Ok(Some((key, fir)))
}

fn parse_b062_body(
    payload: &[u8],
    start: usize,
    stage: Option<u32>,
    path: &Path,
) -> Result<SeedPoly, StationError> {
    let _tf_type = *payload.get(start).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B062/042 transfer function".to_string(),
    })?;
    let mut c = start + 1;
    let stage = match stage {
        Some(s) => s,
        None => {
            let s = parse_seed_u32(payload, c..c + 2, "062.stage", path)?;
            c += 2;
            s
        }
    };
    let in_unit = parse_seed_u32(payload, c..c + 3, "062.in_unit", path)?;
    c += 3;
    let out_unit = parse_seed_u32(payload, c..c + 3, "062.out_unit", path)?;
    c += 3;
    let approx_type = *payload.get(c).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B062/042 approximation type".to_string(),
    })?;
    let _freq_units = *payload.get(c + 1).ok_or_else(|| StationError::Parse {
        format: FORMAT_SEED,
        path: path.to_path_buf(),
        reason: "truncated B062/042 valid frequency units".to_string(),
    })?;
    c += 2;
    let freq_low = parse_seed_f64(payload, c..c + 12, "062.freq_low", path)?;
    c += 12;
    let freq_high = parse_seed_f64(payload, c..c + 12, "062.freq_high", path)?;
    c += 12;
    let approx_low = parse_seed_f64(payload, c..c + 12, "062.approx_low", path)?;
    c += 12;
    let approx_high = parse_seed_f64(payload, c..c + 12, "062.approx_high", path)?;
    c += 12;
    let max_error = parse_seed_f64(payload, c..c + 12, "062.max_error", path)?;
    c += 12;
    let count = parse_seed_u32(payload, c..c + 3, "062.count", path)? as usize;
    c += 3;
    let mut coeffs = Vec::with_capacity(count);
    for _ in 0..count {
        coeffs.push(parse_seed_f64(payload, c..c + 12, "062.coeff", path)?);
        c += 24;
    }
    Ok(SeedPoly {
        stage,
        approx_type,
        in_unit,
        out_unit,
        freq_low,
        freq_high,
        approx_low,
        approx_high,
        max_error,
        coeffs,
    })
}

fn parse_b062(payload: &[u8], path: &Path) -> Result<SeedPoly, StationError> {
    parse_b062_body(payload, 7, None, path)
}

fn parse_b042(payload: &[u8], path: &Path) -> Result<Option<(u32, SeedPoly)>, StationError> {
    let key = parse_seed_u32(payload, 7..11, "042.key", path)?;
    let mut c = 11usize;
    let _name = read_tilde_field(payload, &mut c, "042.name", path)?;
    let poly = parse_b062_body(payload, c, Some(0), path)?;
    Ok(Some((key, poly)))
}

fn apply_b060(
    payload: &[u8],
    dict: &HashMap<u32, SeedDictEntry>,
    ch: &mut SeedChannelAccum,
    path: &Path,
) -> Result<(), StationError> {
    let num_stages = parse_seed_u32(payload, 7..9, "060.num_stages", path)? as usize;
    let mut c = 9usize;
    for _ in 0..num_stages {
        let stage_no = parse_seed_u32(payload, c..c + 2, "060.stage", path)?;
        c += 2;
        let num_refs = parse_seed_u32(payload, c..c + 2, "060.num_refs", path)? as usize;
        c += 2;
        for _ in 0..num_refs {
            let key = parse_seed_u32(payload, c..c + 4, "060.ref", path)?;
            c += 4;
            if let Some(entry) = dict.get(&key) {
                match entry {
                    SeedDictEntry::Fir(f) => {
                        let mut f = f.clone();
                        f.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().fir = Some(f);
                    }
                    SeedDictEntry::Poly(p) => {
                        let mut p = p.clone();
                        p.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().poly = Some(p);
                    }
                    SeedDictEntry::Paz(p) => {
                        let mut p = p.clone();
                        p.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().paz = Some(p);
                    }
                    SeedDictEntry::Coeff(cf) => {
                        let mut cf = cf.clone();
                        cf.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().coeff = Some(cf);
                    }
                    SeedDictEntry::List(l) => {
                        let mut l = l.clone();
                        l.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().list = Some(l);
                    }
                    SeedDictEntry::Decim(d) => {
                        let mut d = d.clone();
                        d.stage = stage_no;
                        ch.stages.entry(stage_no).or_default().decim = Some(d);
                    }
                    SeedDictEntry::Gain(g) => {
                        let mut g = g.clone();
                        g.stage = stage_no;
                        if stage_no == 0 {
                            ch.stage0 = Some(g);
                        } else {
                            ch.stages.entry(stage_no).or_default().gain = Some(g);
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
