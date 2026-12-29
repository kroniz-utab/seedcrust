use std::io::{Cursor, Write};
use std::path::Path;

use quick_xml::Writer;
use quick_xml::events::{BytesEnd, BytesStart, BytesText, Event};

use crate::station::cache::StationError;

pub(crate) struct CompiledResponse {
    pub xml: String,
    pub scale: Option<f64>,
    pub scale_freq: Option<f64>,
    pub scale_units: Option<String>,
}

pub(crate) struct CompiledDecimation {
    pub input_sample_rate: f64,
    pub factor: u32,
    pub offset: i32,
    pub delay: f64,
    pub correction: f64,
}

#[derive(Clone)]
pub(crate) struct CompiledPolynomial {
    pub approx_type: String,
    pub freq_low: f64,
    pub freq_high: f64,
    pub approx_low: f64,
    pub approx_high: f64,
    pub max_error: f64,
    pub coeffs: Vec<f64>,
}

pub(crate) enum CompiledFilter {
    PolesZeros {
        input_units: String,
        output_units: String,
        pz_type: String,
        norm_factor: f64,
        norm_freq: f64,
        zeros: Vec<(f64, f64)>,
        poles: Vec<(f64, f64)>,
    },
    Coefficients {
        input_units: String,
        output_units: String,
        cf_type: String,
        numerators: Vec<f64>,
        denominators: Vec<f64>,
    },
    Fir {
        input_units: String,
        output_units: String,
        symmetry: String,
        coeffs: Vec<f64>,
    },
    ResponseList {
        input_units: String,
        output_units: String,
        elements: Vec<(f64, f64, f64)>,
    },
    Polynomial {
        input_units: String,
        output_units: String,
        poly: CompiledPolynomial,
    },
}

impl CompiledFilter {
    pub fn input_units(&self) -> &str {
        match self {
            Self::PolesZeros { input_units, .. }
            | Self::Coefficients { input_units, .. }
            | Self::Fir { input_units, .. }
            | Self::ResponseList { input_units, .. }
            | Self::Polynomial { input_units, .. } => input_units,
        }
    }

    pub fn output_units(&self) -> &str {
        match self {
            Self::PolesZeros { output_units, .. }
            | Self::Coefficients { output_units, .. }
            | Self::Fir { output_units, .. }
            | Self::ResponseList { output_units, .. }
            | Self::Polynomial { output_units, .. } => output_units,
        }
    }
}

pub(crate) struct CompiledStage {
    pub number: u32,
    pub filter: Option<CompiledFilter>,
    pub decimation: Option<CompiledDecimation>,
    pub gain: f64,
    pub gain_freq: f64,
}

/// Map SC3ML or SEED pole-zero transfer function code (`A`/`B`/`D`) to StationXML 1.2 string.
pub(crate) fn pz_transfer_function_type(code: &str) -> &'static str {
    match code.trim() {
        "B" => "LAPLACE (HERTZ)",
        "D" => "DIGITAL (Z-TRANSFORM)",
        _ => "LAPLACE (RADIANS/SECOND)",
    }
}

/// Map SC3ML or SEED coefficients transfer function code (`A`/`B`/`D`) to StationXML 1.2 string.
pub(crate) fn cf_transfer_function_type(code: &str) -> &'static str {
    match code.trim() {
        "A" => "ANALOG (RADIANS/SECOND)",
        "B" => "ANALOG (HERTZ)",
        _ => "DIGITAL",
    }
}

/// Map SC3ML or SEED FIR symmetry code (`A`/`B`/`C`) to StationXML 1.2 string.
pub(crate) fn fir_symmetry_name(code: &str) -> &'static str {
    match code.trim() {
        "B" => "ODD",
        "C" => "EVEN",
        _ => "NONE",
    }
}

/// Map a single SEED ASCII code byte via the shared `&str` code table.
pub(crate) fn seed_code_slice(byte: u8) -> [u8; 1] {
    [byte]
}

fn map_xml_err(format: &'static str, path: &Path, err: impl std::fmt::Display) -> StationError {
    StationError::Parse {
        format,
        path: path.to_path_buf(),
        reason: format!("failed to serialize canonical <Response> XML: {err}"),
    }
}

fn write_text_elem<W: Write>(w: &mut Writer<W>, name: &str, text: &str) -> std::io::Result<()> {
    w.write_event(Event::Start(BytesStart::new(name)))?;
    w.write_event(Event::Text(BytesText::new(text)))?;
    w.write_event(Event::End(BytesEnd::new(name)))?;
    Ok(())
}

fn write_units<W: Write>(w: &mut Writer<W>, tag: &str, unit_name: &str) -> std::io::Result<()> {
    w.write_event(Event::Start(BytesStart::new(tag)))?;
    write_text_elem(w, "Name", unit_name)?;
    w.write_event(Event::End(BytesEnd::new(tag)))?;
    Ok(())
}

fn write_polynomial_body<W: Write>(
    w: &mut Writer<W>,
    input_units: &str,
    output_units: &str,
    poly: &CompiledPolynomial,
) -> std::io::Result<()> {
    write_units(w, "InputUnits", input_units)?;
    write_units(w, "OutputUnits", output_units)?;
    write_text_elem(w, "ApproximationType", &poly.approx_type)?;
    write_text_elem(w, "FrequencyLowerBound", &poly.freq_low.to_string())?;
    write_text_elem(w, "FrequencyUpperBound", &poly.freq_high.to_string())?;
    write_text_elem(w, "ApproximationLowerBound", &poly.approx_low.to_string())?;
    write_text_elem(w, "ApproximationUpperBound", &poly.approx_high.to_string())?;
    write_text_elem(w, "MaximumError", &poly.max_error.to_string())?;
    for (idx, c) in poly.coeffs.iter().enumerate() {
        let mut coeff = BytesStart::new("Coefficient");
        let n_s = (idx + 1).to_string();
        coeff.push_attribute(("number", n_s.as_str()));
        w.write_event(Event::Start(coeff))?;
        w.write_event(Event::Text(BytesText::new(&c.to_string())))?;
        w.write_event(Event::End(BytesEnd::new("Coefficient")))?;
    }
    Ok(())
}

pub(crate) fn render_sensitivity_response_xml(
    sensitivity: f64,
    frequency: f64,
    input_unit: &str,
    output_unit: &str,
    stages: &[CompiledStage],
    format: &'static str,
    path: &Path,
) -> Result<String, StationError> {
    let mut w = Writer::new(Cursor::new(Vec::new()));
    let write_res = (|| -> std::io::Result<()> {
        w.write_event(Event::Start(BytesStart::new("Response")))?;
        w.write_event(Event::Start(BytesStart::new("InstrumentSensitivity")))?;
        write_text_elem(&mut w, "Value", &sensitivity.to_string())?;
        write_text_elem(&mut w, "Frequency", &frequency.to_string())?;
        write_units(&mut w, "InputUnits", input_unit)?;
        write_units(&mut w, "OutputUnits", output_unit)?;
        w.write_event(Event::End(BytesEnd::new("InstrumentSensitivity")))?;

        for stage in stages {
            write_compiled_stage(&mut w, stage)?;
        }

        w.write_event(Event::End(BytesEnd::new("Response")))?;
        Ok(())
    })();
    write_res.map_err(|e| map_xml_err(format, path, e))?;

    String::from_utf8(w.into_inner().into_inner()).map_err(|e| map_xml_err(format, path, e))
}

pub(crate) fn render_polynomial_response_xml(
    input_unit: &str,
    output_unit: &str,
    poly: &CompiledPolynomial,
    stages: &[CompiledStage],
    format: &'static str,
    path: &Path,
) -> Result<String, StationError> {
    let mut w = Writer::new(Cursor::new(Vec::new()));
    let write_res = (|| -> std::io::Result<()> {
        w.write_event(Event::Start(BytesStart::new("Response")))?;
        w.write_event(Event::Start(BytesStart::new("InstrumentPolynomial")))?;
        write_polynomial_body(&mut w, input_unit, output_unit, poly)?;
        w.write_event(Event::End(BytesEnd::new("InstrumentPolynomial")))?;

        for stage in stages {
            write_compiled_stage(&mut w, stage)?;
        }

        w.write_event(Event::End(BytesEnd::new("Response")))?;
        Ok(())
    })();
    write_res.map_err(|e| map_xml_err(format, path, e))?;

    String::from_utf8(w.into_inner().into_inner()).map_err(|e| map_xml_err(format, path, e))
}

fn write_compiled_stage<W: Write>(w: &mut Writer<W>, stage: &CompiledStage) -> std::io::Result<()> {
    let mut st = BytesStart::new("Stage");
    let num_s = stage.number.to_string();
    st.push_attribute(("number", num_s.as_str()));
    w.write_event(Event::Start(st))?;

    let mut is_poly = false;
    if let Some(filter) = &stage.filter {
        match filter {
            CompiledFilter::PolesZeros {
                input_units,
                output_units,
                pz_type,
                norm_factor,
                norm_freq,
                zeros,
                poles,
            } => {
                w.write_event(Event::Start(BytesStart::new("PolesZeros")))?;
                write_units(w, "InputUnits", input_units)?;
                write_units(w, "OutputUnits", output_units)?;
                write_text_elem(w, "PzTransferFunctionType", pz_type)?;
                write_text_elem(w, "NormalizationFactor", &norm_factor.to_string())?;
                write_text_elem(w, "NormalizationFrequency", &norm_freq.to_string())?;
                for (idx, (re, im)) in zeros.iter().enumerate() {
                    write_complex_elem(w, "Zero", idx, *re, *im)?;
                }
                for (idx, (re, im)) in poles.iter().enumerate() {
                    write_complex_elem(w, "Pole", idx, *re, *im)?;
                }
                w.write_event(Event::End(BytesEnd::new("PolesZeros")))?;
            }
            CompiledFilter::Coefficients {
                input_units,
                output_units,
                cf_type,
                numerators,
                denominators,
            } => {
                w.write_event(Event::Start(BytesStart::new("Coefficients")))?;
                write_units(w, "InputUnits", input_units)?;
                write_units(w, "OutputUnits", output_units)?;
                write_text_elem(w, "CfTransferFunctionType", cf_type)?;
                for num in numerators {
                    write_text_elem(w, "Numerator", &num.to_string())?;
                }
                for den in denominators {
                    write_text_elem(w, "Denominator", &den.to_string())?;
                }
                w.write_event(Event::End(BytesEnd::new("Coefficients")))?;
            }
            CompiledFilter::Fir {
                input_units,
                output_units,
                symmetry,
                coeffs,
            } => {
                w.write_event(Event::Start(BytesStart::new("FIR")))?;
                write_units(w, "InputUnits", input_units)?;
                write_units(w, "OutputUnits", output_units)?;
                write_text_elem(w, "Symmetry", symmetry)?;
                for (idx, c) in coeffs.iter().enumerate() {
                    let mut nc = BytesStart::new("NumeratorCoefficient");
                    let i_s = (idx + 1).to_string();
                    nc.push_attribute(("i", i_s.as_str()));
                    w.write_event(Event::Start(nc))?;
                    w.write_event(Event::Text(BytesText::new(&c.to_string())))?;
                    w.write_event(Event::End(BytesEnd::new("NumeratorCoefficient")))?;
                }
                w.write_event(Event::End(BytesEnd::new("FIR")))?;
            }
            CompiledFilter::ResponseList {
                input_units,
                output_units,
                elements,
            } => {
                w.write_event(Event::Start(BytesStart::new("ResponseList")))?;
                write_units(w, "InputUnits", input_units)?;
                write_units(w, "OutputUnits", output_units)?;
                for (freq, amp, phase) in elements {
                    w.write_event(Event::Start(BytesStart::new("ResponseListElement")))?;
                    write_text_elem(w, "Frequency", &freq.to_string())?;
                    write_text_elem(w, "Amplitude", &amp.to_string())?;
                    write_text_elem(w, "Phase", &phase.to_string())?;
                    w.write_event(Event::End(BytesEnd::new("ResponseListElement")))?;
                }
                w.write_event(Event::End(BytesEnd::new("ResponseList")))?;
            }
            CompiledFilter::Polynomial {
                input_units,
                output_units,
                poly,
            } => {
                is_poly = true;
                w.write_event(Event::Start(BytesStart::new("Polynomial")))?;
                write_polynomial_body(w, input_units, output_units, poly)?;
                w.write_event(Event::End(BytesEnd::new("Polynomial")))?;
            }
        }
    }

    if let Some(decim) = &stage.decimation {
        w.write_event(Event::Start(BytesStart::new("Decimation")))?;
        write_text_elem(w, "InputSampleRate", &decim.input_sample_rate.to_string())?;
        write_text_elem(w, "Factor", &decim.factor.to_string())?;
        write_text_elem(w, "Offset", &decim.offset.to_string())?;
        write_text_elem(w, "Delay", &decim.delay.to_string())?;
        write_text_elem(w, "Correction", &decim.correction.to_string())?;
        w.write_event(Event::End(BytesEnd::new("Decimation")))?;
    }

    // StationXML 1.1/1.2 prohibits <StageGain> inside a <Polynomial> stage.
    if !is_poly {
        w.write_event(Event::Start(BytesStart::new("StageGain")))?;
        write_text_elem(w, "Value", &stage.gain.to_string())?;
        write_text_elem(w, "Frequency", &stage.gain_freq.to_string())?;
        w.write_event(Event::End(BytesEnd::new("StageGain")))?;
    }

    w.write_event(Event::End(BytesEnd::new("Stage")))?;
    Ok(())
}

fn write_complex_elem<W: Write>(
    w: &mut Writer<W>,
    tag: &str,
    number: usize,
    re: f64,
    im: f64,
) -> std::io::Result<()> {
    let mut el = BytesStart::new(tag);
    let n_s = number.to_string();
    el.push_attribute(("number", n_s.as_str()));
    w.write_event(Event::Start(el))?;
    write_text_elem(w, "Real", &re.to_string())?;
    write_text_elem(w, "Imaginary", &im.to_string())?;
    w.write_event(Event::End(BytesEnd::new(tag)))?;
    Ok(())
}
