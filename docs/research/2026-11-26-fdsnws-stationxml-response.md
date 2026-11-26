# StationXML 1.2 response parsing and streaming serialization

Primary-source investigation for Wayfinder ticket #34 anchored to `2026-11-26`, `seedcrust@1fbdecf`, and `crustcomp@398d39c`.

## StationXML 1.2 XSD and ObsPy response contract

The FDSN StationXML v1.2 schema (`https://www.fdsn.org/xml/station/fdsn-station-1.2.xsd`) uses target namespace `http://www.fdsn.org/xml/station/1` and requires `schemaVersion="1.2"` on `<FDSNStationXML>`, along with `<Source>`, `<Created>`, and one or more `<Network>` children (`RootType`).

Under `BaseNodeType`, `<Network>`, `<Station>`, and `<Channel>` carry:

- Attributes: `code` (required), `startDate`, `endDate`, `sourceID` (`xs:anyURI`, typically `FDSN:NN_SSSSS_LL_B_S_SS`), `restrictedStatus` (`open`, `closed`, or `partial`), `alternateCode`, and `historicalCode`.
- Child elements: `<Description>`, `<Identifier>`, `<Comment>` (`id`, `subject`, `<Value>`, `<BeginEffectiveTime>`, `<EndEffectiveTime>`, `<Author>`), and `<DataAvailability>` (`<Extent start="..." end="..."/>` and `<Span start="..." end="..." numberSegments="..." maximumTimeTear="..."/>`).
- Station and Channel extras: `<Site>` (`<Name>`, `<Country>`, etc.), `<WaterLevel>`, `<Vault>`, `<Geology>`, `<CreationDate>`, `<TerminationDate>`, `<Operator>`, `<Equipment>`, `<Sensor>`, `<PreAmplifier>`, `<DataLogger>`, `<ClockDrift>`, `<CalibrationUnits>`, `<SampleRate>`, `<SampleRateRatio>`, `<Azimuth>`, `<Dip>`, and `<Depth>`.

For `level=response`, `<Channel>` contains `<Response resourceId="...">` (`ResponseType`) with:

1. Overall channel calibration: either `<InstrumentSensitivity>` (`SensitivityType`: `Value`, `Frequency`, `InputUnits`, `OutputUnits`, and optional `FrequencyStart`/`FrequencyEnd`/`FrequencyDBVariation`) or `<InstrumentPolynomial>` (`PolynomialType`).
2. Ordered stages `<Stage number="1..N">` (`ResponseStageType`):
   - Standard linear stage: optional filter element (`<PolesZeros>`, `<Coefficients>`, `<ResponseList>`, or `<FIR>`), optional `<Decimation>` (`InputSampleRate`, `Factor`, `Offset`, `Delay`, `Correction`), and required `<StageGain>` (`Value`, `Frequency`).
   - Non-linear stage: `<Polynomial>` (`ApproximationType` fixed to `MACLAURIN`, `FrequencyLowerBound`, `FrequencyUpperBound`, `ApproximationLowerBound`, `ApproximationUpperBound`, `MaximumError`, numbered `<Coefficient>`). As noted in `obspy/core/inventory/response.py` line 741, StationXML 1.1/1.2 prohibits `<StageGain>` inside a `<Polynomial>` stage.
3. Filter-specific required fields:
   - `<PolesZeros>`: `InputUnits`, `OutputUnits`, `PzTransferFunctionType` (`LAPLACE (RADIANS/SECOND)`, `LAPLACE (HERTZ)`, or `DIGITAL (Z-TRANSFORM)`), `NormalizationFactor`, `NormalizationFrequency`, and `<Zero>`/`<Pole>` (`number`, `<Real>`, `<Imaginary>`).
   - `<Coefficients>`: `InputUnits`, `OutputUnits`, `CfTransferFunctionType` (`ANALOG (RADIANS/SECOND)`, `ANALOG (HERTZ)`, or `DIGITAL`), `<Numerator>`, and `<Denominator>`.
   - `<FIR>`: `InputUnits`, `OutputUnits`, `Symmetry` (`NONE`, `EVEN`, `ODD`), and numbered `<NumeratorCoefficient i="...">`.
   - `<ResponseList>`: `InputUnits`, `OutputUnits`, and `<ResponseListElement>` (`Frequency`, `Amplitude`, `Phase`).

Inspection of ObsPy (`obspy/io/stationxml/core.py` and `obspy/core/inventory/response.py` lines 1020-1200) shows that `remove_response()` and `recalculate_overall_sensitivity()` depend on sequential `<Stage number="...">` ordering, consistent `InputUnits`/`OutputUnits` across stage boundaries (`M/S`, `M/S**2`, `M`, `V`, `COUNTS`), `NormalizationFrequency`, `StageGain` (`Value` and `Frequency`), and `Decimation` sample rates for `evalresp` transfer-function evaluation.

## Field audit of crust-inventory in crustcomp@398d39c

Reading `/home/utabdev/seis-project/crustcomp/crates/crust-inventory/src/` confirms that `crust-inventory` optimizes `var/cache/inventory.rkyv` (`MmapInventory`) for real-time acquisition Plugins and discards response cascades and several FDSN StationXML metadata attributes:

1. Canonical model (`model.rs` lines 125-196): `Network` stores only `code`, `description`, `start`, `end`, and `stations`. `Station` stores `network`, `code`, `latitude`, `longitude`, `elevation`, `site_name`, `start`, `end`, and `channels`. `Channel` stores `location`, `code`, `latitude`, `longitude`, `elevation`, `depth`, `azimuth`, `dip`, `sample_rate`, `sensor_description`, `stage_gain`, `gain_units`, `start`, and `end`.
2. StationXML parser (`parsers/stationxml.rs` lines 142-356): extracts only the fields above, dropping `restrictedStatus`, `sourceID`, `alternateCode`, `historicalCode`, `<WaterLevel>`, `<CreationDate>`, `<TerminationDate>`, `<Operator>`, `<Comment>`, `<Equipment>`/`<Sensor>` manufacturer and serial numbers, `<InstrumentSensitivity>` `Frequency`/`OutputUnits`, `<Stage>` filters (`PolesZeros`, `Coefficients`, `FIR`, `ResponseList`, `Polynomial`), `<Decimation>`, and `<StageGain>` frequencies.
3. SC3ML parser (`parsers/sc3ml.rs` lines 114-473): reads `<sensor>` (`name`, `description`, `model`, `unit`), `<datalogger>` (`gain`), and `<stream>` basic attributes; skips `<responsePAZ>`, `<responseFIR>`, `<responseIIR>`, `<responsePolynomial>`, `<responseFAP>`, `<decimation>`, `<restricted>`, `<shared>`, and `<comment>`. Mapping SC3ML into StationXML 1.2 requires resolving `sensor`/`datalogger` `publicID` references and translating `<responsePAZ>` to `<PolesZeros>`, `<responseFIR>` to `<FIR>`, `<responseIIR>` to `<Coefficients>`, `<responsePolynomial>` to `<Polynomial>`, `<responseFAP>` to `<ResponseList>`, `datalogger/decimation` to `<Decimation>`, and `restricted="true"` to `restrictedStatus="closed"`.
4. Dataless SEED parser (`parsers/seed.rs` lines 43-95, 348-493): reads Blockettes `010`, `033`, `034`, `050`, `052`, and `058` (and `parse_b058` at lines 482-493 drops gain frequency and calibration sensitivity metadata). It skips dictionary Blockettes `041`-`048` and channel response Blockettes `053` (`PolesZeros`), `054` (`Coefficients`), `055` (`ResponseList`), `057` (`Decimation`), `060` (dictionary references), `061` (`FIR`), `062` (`Polynomial`), and `051`/`059` (comments). Dataless SEED also has no native `restrictedStatus` or `sourceID` fields; those must be derived from `ScopeFilter` / TOML config and canonical FDSN `SourceId` formatting (`FDSN:NN_SSSSS_LL_B_S_SS`), and SEED `2038`/unbounded epoch end times should map to omitted `endDate` rather than far-future sentinel years per StationXML 1.2 `<Channel>` documentation.

Because `crust-inventory` keeps `inventory.rkyv` intentionally lean (per `kroniz-utab/crustcomp#22`), `crust-fdsnws` needs its own StationXML 1.2 / SC3ML / Dataless SEED response parser and compiled cache over `$CRUSTCOMP_ROOT/etc/inventory/` unless `crust-inventory` later adopts an opt-in full-response reader.

## Compact response cache and O(1)-memory streaming architecture

`crustcomp` (`Cargo.lock`) already pins `quick-xml = "0.42.0"`, which provides `quick_xml::writer::Writer` with both structured `create_element(...).with_attribute(...).write_text_content(...)` and low-level `write_event(Event::Start/Text/End)` plus raw slice passthrough via `get_mut().write_all(...)`.

A two-tier compiled cache (`var/cache/crust-fdsnws/station-cache.rkyv`, built atomically via temporary file + `rename()` on startup, `crustcomp reload`, and `crustcomp inventory sync`) keeps both memory footprint and response query latency low:

1. Tier 1 (Metadata and filter index): `rkyv`-serializable `Network`, `Station`, and `Channel` records carrying all `level=network|station|channel` fields (`latitude`, `longitude`, `elevation`, `depth`, `azimuth`, `dip`, `sample_rate`, `sensor_description`, `Scale`, `ScaleFrequency`, `ScaleUnits`, `start`, `end`, `updated_ns`, `source_id`, `restricted_status`, optional `WaterLevel`/`Comments`/`Equipment` summary, and `response_blob_id: Option<u32>`). This supports `format=text` and geo/temporal filtering without reading response payloads.
2. Tier 2 (Content-addressed response blob pool): each unique canonical `<Response>...</Response>` XML subtree is hashed (SHA-256) and stored once in a deduplicated `Vec<Vec<u8>>` table (optionally zstd-compressed). Typical seismic networks share identical sensor and datalogger combinations across dozens or hundreds of stations, yielding 10x to 50x deduplication. StationXML 1.x inputs retain their parsed `<Response>` elements directly; SC3ML and Dataless SEED inputs compile their response stages into canonical StationXML 1.2 `<Response>` XML once at cache build time so query serving is uniform across all inventory formats.

Streaming HTTP serialization avoids building any XML DOM in memory:

1. An Axum handler filters Tier 1 entries in sorted `(Network, Station, Location, Channel, StartDate)` order, applies `ScopeFilter` and `includerestricted`, and (when `includeavailability=true` or `matchtimeseries=true`) queries `availability.db` spans in a short read transaction before streaming starts.
2. A bounded chunk writer (for example 64 KiB `Vec<u8>` flushes piped through `tokio::sync::mpsc::channel` into `axum::body::Body::from_stream`) drives `quick_xml::Writer`, emitting `<FDSNStationXML>`, `<Network>`, `<Station>`, and `<Channel>` tags incrementally, injecting `<DataAvailability>` when requested, and writing the deduplicated `<Response>` XML bytes directly into the underlying writer when `level=response`.
3. Per-request RAM remains O(1) (one chunk buffer plus active XML tag state) regardless of catalog size.

## Primary sources

- Local `/home/utabdev/seis-project/crustcomp/crates/crust-inventory/src/model.rs` (`crustcomp@398d39c`): lines 125-196
- Local `/home/utabdev/seis-project/crustcomp/crates/crust-inventory/src/parsers/stationxml.rs` (`crustcomp@398d39c`): lines 142-356
- Local `/home/utabdev/seis-project/crustcomp/crates/crust-inventory/src/parsers/sc3ml.rs` (`crustcomp@398d39c`): lines 114-473
- Local `/home/utabdev/seis-project/crustcomp/crates/crust-inventory/src/parsers/seed.rs` (`crustcomp@398d39c`): lines 43-95, 348-493
- FDSN StationXML v1.2 XSD: https://www.fdsn.org/xml/station/fdsn-station-1.2.xsd
- FDSN StationXML repository: https://github.com/FDSN/StationXML
- ObsPy StationXML I/O and Response classes: https://github.com/obspy/obspy/blob/master/obspy/io/stationxml/core.py and https://github.com/obspy/obspy/blob/master/obspy/core/inventory/response.py
- `quick-xml` 0.42 documentation: https://docs.rs/quick-xml/latest/quick_xml/writer/struct.Writer.html
