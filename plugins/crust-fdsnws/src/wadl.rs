use std::io::Cursor;

use quick_xml::Writer;
use quick_xml::events::{BytesDecl, BytesEnd, BytesStart, BytesText, Event};

use crate::config::FdsnwsConfig;

const WADL_NS: &str = "http://wadl.dev.java.net/2009/02";
const XSD_NS: &str = "http://www.w3.org/2001/XMLSchema";
const XSI_NS: &str = "http://www.w3.org/2001/XMLSchema-instance";
const WADL_SCHEMA_LOCATION: &str =
    "http://wadl.dev.java.net/2009/02 http://www.w3.org/Submission/wadl/wadl.xsd";

const ERROR_STATUSES: &str = "204 400 401 403 404 413 414 500 503";

/// Target FDSN service for dynamic WADL generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WadlService {
    Dataselect,
    Station,
    Event,
    Availability,
    ExtAvailability,
}

impl WadlService {
    pub const fn path_prefix(self) -> &'static str {
        match self {
            Self::Dataselect => "/fdsnws/dataselect/1",
            Self::Station => "/fdsnws/station/1",
            Self::Event => "/fdsnws/event/1",
            Self::Availability => "/fdsnws/availability/1",
            Self::ExtAvailability => "/fdsnws/ext/availability/1",
        }
    }
}

struct ParamSpec<'a> {
    name: &'a str,
    xsd_type: &'a str,
    default: Option<&'a str>,
    repeating: bool,
    doc: &'a str,
    options: Vec<(&'a str, Option<&'a str>)>,
}

impl<'a> ParamSpec<'a> {
    fn new(name: &'a str, xsd_type: &'a str, doc: &'a str) -> Self {
        Self {
            name,
            xsd_type,
            default: None,
            repeating: false,
            doc,
            options: Vec::new(),
        }
    }

    fn with_default(mut self, default: &'a str) -> Self {
        self.default = Some(default);
        self
    }

    fn repeating(mut self) -> Self {
        self.repeating = true;
        self
    }

    fn with_options(mut self, options: Vec<(&'a str, Option<&'a str>)>) -> Self {
        self.options = options;
        self
    }
}

/// Dynamically render an ObsPy-hardened `application.wadl` XML document reflecting active config.
///
/// Guarantees:
/// - Namespace `http://wadl.dev.java.net/2009/02`.
/// - Every `<param>` carries a valid `xsd:*` type (`xsd:string` for `eventid` and `quality`)
///   and a non-empty `<doc>` child element for ObsPy `WADLParser` and Pyrocko compatibility.
/// - Dynamically mirrors `includerestricted` defaults, EIDA `<resource path="auth">`,
///   `allow_miniseed3`, `event_geojson`, and availability integration flags.
pub fn render_wadl(service: WadlService, cfg: &FdsnwsConfig, public_base_url: &str) -> String {
    let mut writer = Writer::new_with_indent(Cursor::new(Vec::new()), b' ', 2);
    let _ = write_wadl_doc(&mut writer, service, cfg, public_base_url);
    let bytes = writer.into_inner().into_inner();
    String::from_utf8(bytes).unwrap_or_default()
}

fn write_wadl_doc(
    w: &mut Writer<Cursor<Vec<u8>>>,
    service: WadlService,
    cfg: &FdsnwsConfig,
    public_base_url: &str,
) -> std::io::Result<()> {
    w.write_event(Event::Decl(BytesDecl::new("1.0", Some("UTF-8"), None)))?;

    let mut app = BytesStart::new("application");
    app.push_attribute(("xmlns", WADL_NS));
    app.push_attribute(("xmlns:xsd", XSD_NS));
    app.push_attribute(("xmlns:xsi", XSI_NS));
    app.push_attribute(("xsi:schemaLocation", WADL_SCHEMA_LOCATION));
    w.write_event(Event::Start(app))?;

    let base = format!(
        "{}{}",
        public_base_url.trim_end_matches('/'),
        service.path_prefix()
    );
    let mut resources = BytesStart::new("resources");
    resources.push_attribute(("base", base.as_str()));
    w.write_event(Event::Start(resources))?;

    match service {
        WadlService::Dataselect => write_dataselect_resources(w, cfg)?,
        WadlService::Station => write_station_resources(w, cfg)?,
        WadlService::Event => write_event_resources(w, cfg)?,
        WadlService::Availability | WadlService::ExtAvailability => {
            write_availability_resources(w)?;
        }
    }

    w.write_event(Event::End(BytesEnd::new("resources")))?;

    match service {
        WadlService::Dataselect => write_dataselect_methods(w, cfg)?,
        WadlService::Station | WadlService::Event => {}
        WadlService::Availability | WadlService::ExtAvailability => {
            write_availability_methods(w, cfg)?;
        }
    }

    w.write_event(Event::End(BytesEnd::new("application")))?;
    Ok(())
}

fn write_dataselect_resources(
    w: &mut Writer<Cursor<Vec<u8>>>,
    cfg: &FdsnwsConfig,
) -> std::io::Result<()> {
    write_ref_resource(w, "query", &["#queryGET", "#queryPOST"])?;
    write_ref_resource(w, "queryauth", &["#queryGET", "#queryPOST"])?;

    if cfg.auth.eida_auth_enabled {
        let mut res = BytesStart::new("resource");
        res.push_attribute(("path", "auth"));
        w.write_event(Event::Start(res))?;

        let mut method = BytesStart::new("method");
        method.push_attribute(("name", "POST"));
        method.push_attribute(("id", "authPOST"));
        w.write_event(Event::Start(method))?;
        write_response_block(w, Some("200"), &["text/plain"])?;
        write_response_block(w, Some("400 401 403 413 500 503"), &["text/plain"])?;
        w.write_event(Event::End(BytesEnd::new("method")))?;

        w.write_event(Event::End(BytesEnd::new("resource")))?;
    }

    write_simple_get_resource(w, "version", "text/plain")?;
    write_simple_get_resource(w, "application.wadl", "application/xml")?;
    Ok(())
}

fn write_dataselect_methods(
    w: &mut Writer<Cursor<Vec<u8>>>,
    cfg: &FdsnwsConfig,
) -> std::io::Result<()> {
    let mut format_options = vec![("miniseed", Some("application/vnd.fdsn.mseed"))];
    let mut media_types = vec!["application/vnd.fdsn.mseed"];
    if cfg.services.allow_miniseed3 {
        format_options.push(("miniseed3", Some("application/vnd.fdsn.mseed3")));
        media_types.push("application/vnd.fdsn.mseed3");
    }

    let params = vec![
        ParamSpec::new(
            "starttime",
            "xsd:dateTime",
            "Limit results to data samples on or after the specified UTC start time.",
        ),
        ParamSpec::new(
            "endtime",
            "xsd:dateTime",
            "Limit results to data samples on or before the specified UTC end time.",
        ),
        ParamSpec::new(
            "network",
            "xsd:string",
            "Select one or more network codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "station",
            "xsd:string",
            "Select one or more station codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "location",
            "xsd:string",
            "Select one or more location codes (use -- for empty location).",
        ),
        ParamSpec::new(
            "channel",
            "xsd:string",
            "Select one or more channel codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "quality",
            "xsd:string",
            "Select SEED data quality indicator (B selects best available among D, R, Q, M).",
        )
        .with_default("B")
        .with_options(vec![
            ("D", None),
            ("R", None),
            ("Q", None),
            ("M", None),
            ("B", None),
        ]),
        ParamSpec::new(
            "minimumlength",
            "xsd:float",
            "Limit results to continuous data segments of at least the specified length in seconds.",
        )
        .with_default("0.0"),
        ParamSpec::new(
            "longestonly",
            "xsd:boolean",
            "Limit results to the longest continuous segment per channel.",
        )
        .with_default("false"),
        ParamSpec::new(
            "format",
            "xsd:string",
            "Requested waveform output format.",
        )
        .with_default("miniseed")
        .with_options(format_options),
        ParamSpec::new(
            "nodata",
            "xsd:int",
            "HTTP status code returned when no data matches the request.",
        )
        .with_default("204")
        .with_options(vec![("204", None), ("404", None)]),
    ];

    write_method_block(
        w,
        "GET",
        Some("queryGET"),
        Some(&params),
        &media_types,
        ERROR_STATUSES,
    )?;
    write_method_block(
        w,
        "POST",
        Some("queryPOST"),
        None,
        &media_types,
        ERROR_STATUSES,
    )?;
    Ok(())
}

fn write_station_resources(
    w: &mut Writer<Cursor<Vec<u8>>>,
    cfg: &FdsnwsConfig,
) -> std::io::Result<()> {
    let mut res = BytesStart::new("resource");
    res.push_attribute(("path", "query"));
    w.write_event(Event::Start(res))?;

    let restricted_default = if cfg.services.station_includerestricted_default {
        "true"
    } else {
        "false"
    };

    let mut params = vec![
        ParamSpec::new(
            "starttime",
            "xsd:dateTime",
            "Limit to metadata epochs active on or after the specified UTC start time.",
        ),
        ParamSpec::new(
            "endtime",
            "xsd:dateTime",
            "Limit to metadata epochs active on or before the specified UTC end time.",
        ),
        ParamSpec::new(
            "startbefore",
            "xsd:dateTime",
            "Limit to metadata epochs starting strictly before the specified UTC time.",
        ),
        ParamSpec::new(
            "startafter",
            "xsd:dateTime",
            "Limit to metadata epochs starting strictly after the specified UTC time.",
        ),
        ParamSpec::new(
            "endbefore",
            "xsd:dateTime",
            "Limit to metadata epochs ending strictly before the specified UTC time.",
        ),
        ParamSpec::new(
            "endafter",
            "xsd:dateTime",
            "Limit to metadata epochs ending strictly after the specified UTC time.",
        ),
        ParamSpec::new(
            "network",
            "xsd:string",
            "Select one or more network codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "station",
            "xsd:string",
            "Select one or more station codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "location",
            "xsd:string",
            "Select one or more location codes (use -- for empty location).",
        ),
        ParamSpec::new(
            "channel",
            "xsd:string",
            "Select one or more channel codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "minlatitude",
            "xsd:float",
            "Southern latitude boundary in degrees (-90 to 90).",
        ),
        ParamSpec::new(
            "maxlatitude",
            "xsd:float",
            "Northern latitude boundary in degrees (-90 to 90).",
        ),
        ParamSpec::new(
            "minlongitude",
            "xsd:float",
            "Western longitude boundary in degrees (-180 to 180).",
        ),
        ParamSpec::new(
            "maxlongitude",
            "xsd:float",
            "Eastern longitude boundary in degrees (-180 to 180).",
        ),
        ParamSpec::new(
            "latitude",
            "xsd:float",
            "Center latitude in degrees for radial search.",
        ),
        ParamSpec::new(
            "longitude",
            "xsd:float",
            "Center longitude in degrees for radial search.",
        ),
        ParamSpec::new(
            "minradius",
            "xsd:float",
            "Minimum great-circle radius in degrees from center point.",
        ),
        ParamSpec::new(
            "maxradius",
            "xsd:float",
            "Maximum great-circle radius in degrees from center point.",
        ),
        ParamSpec::new(
            "level",
            "xsd:string",
            "Specify level of station metadata detail to return.",
        )
        .with_default("station")
        .with_options(vec![
            ("network", None),
            ("station", None),
            ("channel", None),
            ("response", None),
        ]),
        ParamSpec::new(
            "includerestricted",
            "xsd:boolean",
            "Specify if results should include restricted metadata.",
        )
        .with_default(restricted_default),
    ];

    if cfg.services.availability {
        params.push(
            ParamSpec::new(
                "includeavailability",
                "xsd:boolean",
                "Include data availability extent information in StationXML output.",
            )
            .with_default("false"),
        );
        params.push(
            ParamSpec::new(
                "matchtimeseries",
                "xsd:boolean",
                "Limit results to channels that have matching data availability.",
            )
            .with_default("false"),
        );
    }

    params.extend([
        ParamSpec::new(
            "updatedafter",
            "xsd:dateTime",
            "Limit to metadata updated after the specified UTC time.",
        ),
        ParamSpec::new(
            "format",
            "xsd:string",
            "Specify output format (StationXML 1.2 or pipe-delimited text).",
        )
        .with_default("xml")
        .with_options(vec![
            ("xml", Some("application/xml")),
            ("text", Some("text/plain")),
        ]),
        ParamSpec::new(
            "formatted",
            "xsd:boolean",
            "Control pretty-printed XML output.",
        )
        .with_default("false"),
        ParamSpec::new(
            "nodata",
            "xsd:int",
            "HTTP status code returned when no metadata matches the request.",
        )
        .with_default("204")
        .with_options(vec![("204", None), ("404", None)]),
    ]);

    let media_types = ["application/xml", "text/plain"];
    write_method_block(w, "GET", None, Some(&params), &media_types, ERROR_STATUSES)?;
    write_method_block(w, "POST", None, None, &media_types, ERROR_STATUSES)?;
    w.write_event(Event::End(BytesEnd::new("resource")))?;

    write_simple_get_resource(w, "version", "text/plain")?;
    write_simple_get_resource(w, "application.wadl", "application/xml")?;
    Ok(())
}

fn write_event_resources(
    w: &mut Writer<Cursor<Vec<u8>>>,
    cfg: &FdsnwsConfig,
) -> std::io::Result<()> {
    let mut res = BytesStart::new("resource");
    res.push_attribute(("path", "query"));
    w.write_event(Event::Start(res))?;

    let mut format_options = vec![
        ("xml", Some("application/xml")),
        ("text", Some("text/plain")),
    ];
    let mut media_types = vec!["application/xml", "text/plain"];
    if cfg.services.event_geojson {
        format_options.push(("geojson", Some("application/geo+json")));
        media_types.push("application/geo+json");
    }

    let params = vec![
        ParamSpec::new(
            "starttime",
            "xsd:dateTime",
            "Limit to events on or after the specified UTC start time.",
        ),
        ParamSpec::new(
            "endtime",
            "xsd:dateTime",
            "Limit to events on or before the specified UTC end time.",
        ),
        ParamSpec::new(
            "minlatitude",
            "xsd:float",
            "Southern latitude boundary in degrees (-90 to 90).",
        ),
        ParamSpec::new(
            "maxlatitude",
            "xsd:float",
            "Northern latitude boundary in degrees (-90 to 90).",
        ),
        ParamSpec::new(
            "minlongitude",
            "xsd:float",
            "Western longitude boundary in degrees (-180 to 180).",
        ),
        ParamSpec::new(
            "maxlongitude",
            "xsd:float",
            "Eastern longitude boundary in degrees (-180 to 180).",
        ),
        ParamSpec::new(
            "latitude",
            "xsd:float",
            "Center latitude in degrees for radial search.",
        ),
        ParamSpec::new(
            "longitude",
            "xsd:float",
            "Center longitude in degrees for radial search.",
        ),
        ParamSpec::new(
            "minradius",
            "xsd:float",
            "Minimum great-circle radius in degrees from center point.",
        ),
        ParamSpec::new(
            "maxradius",
            "xsd:float",
            "Maximum great-circle radius in degrees from center point.",
        ),
        ParamSpec::new(
            "mindepth",
            "xsd:float",
            "Limit to events with depth greater than or equal to the specified value in kilometers.",
        ),
        ParamSpec::new(
            "maxdepth",
            "xsd:float",
            "Limit to events with depth less than or equal to the specified value in kilometers.",
        ),
        ParamSpec::new(
            "minmagnitude",
            "xsd:float",
            "Limit to events with a magnitude larger than or equal to the specified minimum.",
        ),
        ParamSpec::new(
            "maxmagnitude",
            "xsd:float",
            "Limit to events with a magnitude smaller than or equal to the specified maximum.",
        ),
        ParamSpec::new(
            "magnitudetype",
            "xsd:string",
            "Specify a magnitude type to use for testing minimum and maximum limits.",
        ),
        ParamSpec::new(
            "eventtype",
            "xsd:string",
            "Limit to events with a specified QuakeML event type.",
        ),
        ParamSpec::new(
            "includeallorigins",
            "xsd:boolean",
            "Specify if all origins for the event should be included.",
        )
        .with_default("false"),
        ParamSpec::new(
            "includeallmagnitudes",
            "xsd:boolean",
            "Specify if all magnitudes for the event should be included.",
        )
        .with_default("false"),
        ParamSpec::new(
            "includearrivals",
            "xsd:boolean",
            "Specify if phase arrivals should be included.",
        )
        .with_default("false"),
        ParamSpec::new(
            "eventid",
            "xsd:string",
            "Select a specific event by public identifier (mutually exclusive with other filters).",
        )
        .repeating(),
        ParamSpec::new(
            "limit",
            "xsd:int",
            "Limit the results to the specified number of events.",
        ),
        ParamSpec::new(
            "offset",
            "xsd:int",
            "Return results starting at the 1-based event count specified.",
        )
        .with_default("1"),
        ParamSpec::new(
            "orderby",
            "xsd:string",
            "Order the result by origin time or magnitude.",
        )
        .with_default("time")
        .with_options(vec![
            ("time", None),
            ("time-asc", None),
            ("magnitude", None),
            ("magnitude-asc", None),
        ]),
        ParamSpec::new(
            "contributor",
            "xsd:string",
            "Limit to events contributed by a specified contributor.",
        ),
        ParamSpec::new(
            "catalog",
            "xsd:string",
            "Limit to events from a specified catalog.",
        ),
        ParamSpec::new(
            "updatedafter",
            "xsd:dateTime",
            "Limit to events updated after the specified UTC time.",
        ),
        ParamSpec::new(
            "format",
            "xsd:string",
            "Specify output format (QuakeML 1.2 XML, pipe-delimited text, or GeoJSON if enabled).",
        )
        .with_default("xml")
        .with_options(format_options),
        ParamSpec::new(
            "formatted",
            "xsd:boolean",
            "Control pretty-printed XML output.",
        )
        .with_default("false"),
        ParamSpec::new(
            "nodata",
            "xsd:int",
            "HTTP status code returned when no events match the request.",
        )
        .with_default("204")
        .with_options(vec![("204", None), ("404", None)]),
    ];

    write_method_block(w, "GET", None, Some(&params), &media_types, ERROR_STATUSES)?;
    w.write_event(Event::End(BytesEnd::new("resource")))?;

    write_simple_get_resource(w, "catalogs", "application/xml")?;
    write_simple_get_resource(w, "contributors", "application/xml")?;
    write_simple_get_resource(w, "version", "text/plain")?;
    write_simple_get_resource(w, "application.wadl", "application/xml")?;
    Ok(())
}

fn write_availability_resources(w: &mut Writer<Cursor<Vec<u8>>>) -> std::io::Result<()> {
    write_ref_resource(w, "query", &["#queryGET", "#queryPOST"])?;
    write_ref_resource(w, "queryauth", &["#queryGET", "#queryPOST"])?;
    write_ref_resource(w, "extent", &["#extentGET", "#extentPOST"])?;
    write_ref_resource(w, "extentauth", &["#extentGET", "#extentPOST"])?;
    write_simple_get_resource(w, "version", "text/plain")?;
    write_simple_get_resource(w, "application.wadl", "application/xml")?;
    Ok(())
}

fn write_availability_methods(
    w: &mut Writer<Cursor<Vec<u8>>>,
    cfg: &FdsnwsConfig,
) -> std::io::Result<()> {
    let restricted_default = if cfg.services.availability_includerestricted_default {
        "true"
    } else {
        "false"
    };
    let media_types = ["text/plain", "text/csv", "application/json"];

    let query_params = vec![
        ParamSpec::new(
            "starttime",
            "xsd:dateTime",
            "Limit results to time spans overlapping or after the specified UTC start time.",
        ),
        ParamSpec::new(
            "endtime",
            "xsd:dateTime",
            "Limit results to time spans overlapping or before the specified UTC end time.",
        ),
        ParamSpec::new(
            "network",
            "xsd:string",
            "Select one or more network codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "station",
            "xsd:string",
            "Select one or more station codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "location",
            "xsd:string",
            "Select one or more location codes (use -- for empty location).",
        ),
        ParamSpec::new(
            "channel",
            "xsd:string",
            "Select one or more channel codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "quality",
            "xsd:string",
            "Select one or more SEED quality indicators (D, R, Q, M, or *).",
        ),
        ParamSpec::new(
            "merge",
            "xsd:string",
            "Merge contiguous time spans across quality, sample rate, or overlapping segments.",
        )
        .repeating()
        .with_options(vec![
            ("samplerate", None),
            ("quality", None),
            ("overlap", None),
        ]),
        ParamSpec::new(
            "orderby",
            "xsd:string",
            "Order availability results by NSLC/time, latest update, or time span count.",
        )
        .with_default("nslc_time_quality_samplerate")
        .with_options(vec![
            ("nslc_time_quality_samplerate", None),
            ("latestupdate", None),
            ("latestupdate_desc", None),
            ("timespancount", None),
            ("timespancount_desc", None),
        ]),
        ParamSpec::new(
            "limit",
            "xsd:int",
            "Limit the number of returned availability records.",
        ),
        ParamSpec::new(
            "includerestricted",
            "xsd:boolean",
            "Specify if results should include restricted channels.",
        )
        .with_default(restricted_default),
        ParamSpec::new(
            "format",
            "xsd:string",
            "Specify availability output format.",
        )
        .with_default("text")
        .with_options(vec![
            ("text", Some("text/plain")),
            ("geocsv", Some("text/csv")),
            ("json", Some("application/json")),
            ("request", Some("text/plain")),
        ]),
        ParamSpec::new(
            "nodata",
            "xsd:int",
            "HTTP status code returned when no availability matches the request.",
        )
        .with_default("204")
        .with_options(vec![("204", None), ("404", None)]),
        ParamSpec::new(
            "show",
            "xsd:string",
            "Include additional fields such as latestupdate in query output.",
        )
        .with_options(vec![("latestupdate", None)]),
        ParamSpec::new(
            "mergegaps",
            "xsd:float",
            "Merge time spans separated by gaps shorter than or equal to the specified seconds.",
        )
        .with_default("0.0"),
        ParamSpec::new(
            "excludetoolarge",
            "xsd:boolean",
            "Exclude streams exceeding segment overflow limits rather than returning HTTP 413.",
        )
        .with_default("true"),
    ];

    let extent_params = vec![
        ParamSpec::new(
            "starttime",
            "xsd:dateTime",
            "Limit results to extents overlapping or after the specified UTC start time.",
        ),
        ParamSpec::new(
            "endtime",
            "xsd:dateTime",
            "Limit results to extents overlapping or before the specified UTC end time.",
        ),
        ParamSpec::new(
            "network",
            "xsd:string",
            "Select one or more network codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "station",
            "xsd:string",
            "Select one or more station codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "location",
            "xsd:string",
            "Select one or more location codes (use -- for empty location).",
        ),
        ParamSpec::new(
            "channel",
            "xsd:string",
            "Select one or more channel codes (wildcards * and ? supported).",
        ),
        ParamSpec::new(
            "quality",
            "xsd:string",
            "Select one or more SEED quality indicators (D, R, Q, M, or *).",
        ),
        ParamSpec::new(
            "merge",
            "xsd:string",
            "Merge extent summaries across quality or sample rate.",
        )
        .repeating()
        .with_options(vec![("samplerate", None), ("quality", None)]),
        ParamSpec::new(
            "orderby",
            "xsd:string",
            "Order extent results by NSLC/time, latest update, or time span count.",
        )
        .with_default("nslc_time_quality_samplerate")
        .with_options(vec![
            ("nslc_time_quality_samplerate", None),
            ("latestupdate", None),
            ("latestupdate_desc", None),
            ("timespancount", None),
            ("timespancount_desc", None),
        ]),
        ParamSpec::new(
            "limit",
            "xsd:int",
            "Limit the number of returned extent summaries.",
        ),
        ParamSpec::new(
            "includerestricted",
            "xsd:boolean",
            "Specify if results should include restricted channels.",
        )
        .with_default(restricted_default),
        ParamSpec::new(
            "format",
            "xsd:string",
            "Specify availability extent output format.",
        )
        .with_default("text")
        .with_options(vec![
            ("text", Some("text/plain")),
            ("geocsv", Some("text/csv")),
            ("json", Some("application/json")),
            ("request", Some("text/plain")),
        ]),
        ParamSpec::new(
            "nodata",
            "xsd:int",
            "HTTP status code returned when no extents match the request.",
        )
        .with_default("204")
        .with_options(vec![("204", None), ("404", None)]),
    ];

    write_method_block(
        w,
        "GET",
        Some("queryGET"),
        Some(&query_params),
        &media_types,
        ERROR_STATUSES,
    )?;
    write_method_block(
        w,
        "POST",
        Some("queryPOST"),
        None,
        &media_types,
        ERROR_STATUSES,
    )?;
    write_method_block(
        w,
        "GET",
        Some("extentGET"),
        Some(&extent_params),
        &media_types,
        ERROR_STATUSES,
    )?;
    write_method_block(
        w,
        "POST",
        Some("extentPOST"),
        None,
        &media_types,
        ERROR_STATUSES,
    )?;
    Ok(())
}

fn write_ref_resource(
    w: &mut Writer<Cursor<Vec<u8>>>,
    path: &str,
    hrefs: &[&str],
) -> std::io::Result<()> {
    let mut res = BytesStart::new("resource");
    res.push_attribute(("path", path));
    w.write_event(Event::Start(res))?;
    for href in hrefs {
        let mut m = BytesStart::new("method");
        m.push_attribute(("href", *href));
        w.write_event(Event::Empty(m))?;
    }
    w.write_event(Event::End(BytesEnd::new("resource")))?;
    Ok(())
}

fn write_simple_get_resource(
    w: &mut Writer<Cursor<Vec<u8>>>,
    path: &str,
    media_type: &str,
) -> std::io::Result<()> {
    let mut res = BytesStart::new("resource");
    res.push_attribute(("path", path));
    w.write_event(Event::Start(res))?;
    let mut method = BytesStart::new("method");
    method.push_attribute(("name", "GET"));
    w.write_event(Event::Start(method))?;
    write_response_block(w, None, &[media_type])?;
    w.write_event(Event::End(BytesEnd::new("method")))?;
    w.write_event(Event::End(BytesEnd::new("resource")))?;
    Ok(())
}

fn write_method_block(
    w: &mut Writer<Cursor<Vec<u8>>>,
    http_method: &str,
    id: Option<&str>,
    params: Option<&[ParamSpec<'_>]>,
    ok_media_types: &[&str],
    err_statuses: &str,
) -> std::io::Result<()> {
    let mut method = BytesStart::new("method");
    method.push_attribute(("name", http_method));
    if let Some(id_val) = id {
        method.push_attribute(("id", id_val));
    }
    w.write_event(Event::Start(method))?;

    if let Some(param_list) = params {
        w.write_event(Event::Start(BytesStart::new("request")))?;
        for param in param_list {
            write_param(w, param)?;
        }
        w.write_event(Event::End(BytesEnd::new("request")))?;
    }

    write_response_block(w, Some("200"), ok_media_types)?;
    write_response_block(w, Some(err_statuses), &["text/plain"])?;

    w.write_event(Event::End(BytesEnd::new("method")))?;
    Ok(())
}

fn write_param(w: &mut Writer<Cursor<Vec<u8>>>, spec: &ParamSpec<'_>) -> std::io::Result<()> {
    let mut param = BytesStart::new("param");
    param.push_attribute(("name", spec.name));
    param.push_attribute(("style", "query"));
    param.push_attribute(("type", spec.xsd_type));
    if let Some(default) = spec.default {
        param.push_attribute(("default", default));
    }
    if spec.repeating {
        param.push_attribute(("repeating", "true"));
    }
    w.write_event(Event::Start(param))?;

    let mut doc = BytesStart::new("doc");
    doc.push_attribute(("xml:lang", "en"));
    doc.push_attribute(("title", "definition"));
    w.write_event(Event::Start(doc))?;
    w.write_event(Event::Text(BytesText::new(spec.doc)))?;
    w.write_event(Event::End(BytesEnd::new("doc")))?;

    for (val, media_type) in &spec.options {
        let mut opt = BytesStart::new("option");
        opt.push_attribute(("value", *val));
        if let Some(mt) = media_type {
            opt.push_attribute(("mediaType", *mt));
        }
        w.write_event(Event::Empty(opt))?;
    }

    w.write_event(Event::End(BytesEnd::new("param")))?;
    Ok(())
}

fn write_response_block(
    w: &mut Writer<Cursor<Vec<u8>>>,
    status: Option<&str>,
    media_types: &[&str],
) -> std::io::Result<()> {
    let mut resp = BytesStart::new("response");
    if let Some(code) = status {
        resp.push_attribute(("status", code));
    }
    w.write_event(Event::Start(resp))?;
    for mt in media_types {
        let mut rep = BytesStart::new("representation");
        rep.push_attribute(("mediaType", *mt));
        w.write_event(Event::Empty(rep))?;
    }
    w.write_event(Event::End(BytesEnd::new("response")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use quick_xml::Reader;
    use quick_xml::events::Event;

    use super::*;

    struct WadlSummary {
        resources: Vec<String>,
        params: Vec<(String, String, Option<String>)>,
    }

    /// Verify all ObsPy `WADLParser` invariants on a generated WADL document:
    /// - Valid XML with root `<application xmlns="http://wadl.dev.java.net/2009/02">`
    /// - Every `<param>` has `name`, `style="query"`, valid `type="xsd:*"`, and a non-empty `<doc>` child.
    fn assert_obspy_wadl_invariants(xml: &str) -> WadlSummary {
        let mut reader = Reader::from_str(xml);
        reader.config_mut().trim_text(true);

        let mut saw_application = false;
        let mut param_count = 0usize;
        let mut resource_paths = Vec::new();
        let mut params_meta = Vec::new();

        let mut in_param: Option<(String, bool)> = None;
        let mut in_doc = false;

        loop {
            match reader.read_event().expect("valid WADL XML") {
                Event::Start(e) => match e.name().as_ref() {
                    "application" => {
                        let ns = e
                            .attributes()
                            .filter_map(Result::ok)
                            .find(|a| a.key.as_ref() == "xmlns")
                            .map(|a| a.value.into_owned());
                        assert_eq!(ns.as_deref(), Some(WADL_NS));
                        saw_application = true;
                    }
                    "resource" => {
                        let path = e
                            .attributes()
                            .filter_map(Result::ok)
                            .find(|a| a.key.as_ref() == "path")
                            .map(|a| a.value.into_owned())
                            .expect("resource path");
                        resource_paths.push(path);
                    }
                    "param" => {
                        param_count += 1;
                        let mut name = None;
                        let mut style = None;
                        let mut xsd_type = None;
                        let mut default = None;
                        for attr in e.attributes().filter_map(Result::ok) {
                            let val = attr.value.into_owned();
                            match attr.key.as_ref() {
                                "name" => name = Some(val),
                                "style" => style = Some(val),
                                "type" => xsd_type = Some(val),
                                "default" => default = Some(val),
                                _ => {}
                            }
                        }
                        let name = name.expect("param name");
                        assert_eq!(style.as_deref(), Some("query"), "param {name} style");
                        let xsd_type =
                            xsd_type.unwrap_or_else(|| panic!("param {name} missing type"));
                        assert!(
                            xsd_type.starts_with("xsd:"),
                            "param {name} type must start with xsd:, got {xsd_type}"
                        );
                        params_meta.push((name.clone(), xsd_type, default));
                        in_param = Some((name, false));
                    }
                    "doc" if in_param.is_some() => {
                        in_doc = true;
                    }
                    _ => {}
                },
                Event::Empty(e) => {
                    assert_ne!(
                        e.name().as_ref(),
                        "param",
                        "empty <param/> lacks required <doc> element"
                    );
                }
                Event::Text(t) if in_doc => {
                    if let Some((_, ref mut has_doc)) = in_param
                        && !t.as_ref().trim().is_empty()
                    {
                        *has_doc = true;
                    }
                }
                Event::End(e) => match e.name().as_ref() {
                    "doc" => in_doc = false,
                    "param" => {
                        let (name, has_doc) = in_param.take().expect("matching param");
                        assert!(has_doc, "param '{name}' missing non-empty <doc> element");
                    }
                    _ => {}
                },
                Event::Eof => break,
                _ => {}
            }
        }

        assert!(saw_application, "missing <application> root");
        assert!(param_count > 0, "expected at least one <param>");
        WadlSummary {
            resources: resource_paths,
            params: params_meta,
        }
    }

    #[test]
    fn all_services_satisfy_obspy_wadl_invariants_and_reflect_dynamic_config() {
        let default_cfg = FdsnwsConfig::default();

        // Default dataselect: no auth resource, no miniseed3, quality is xsd:string
        let ds_default = render_wadl(
            WadlService::Dataselect,
            &default_cfg,
            "https://fdsn.example.org",
        );
        let ds_def = assert_obspy_wadl_invariants(&ds_default);
        assert!(!ds_def.resources.contains(&"auth".to_string()));
        assert!(!ds_default.contains("miniseed3"));
        assert!(
            ds_def
                .params
                .iter()
                .any(|(n, t, d)| n == "quality" && t == "xsd:string" && d.as_deref() == Some("B"))
        );

        // Enabled EIDA auth + miniseed3 + geojson + includerestricted defaults
        let mut custom_cfg = FdsnwsConfig::default();
        custom_cfg.auth.eida_auth_enabled = true;
        custom_cfg.auth.eida_hmac_secret = "super-secret-key".to_string();
        custom_cfg.services.allow_miniseed3 = true;
        custom_cfg.services.event_geojson = true;
        custom_cfg.services.station_includerestricted_default = true;
        custom_cfg.services.availability_includerestricted_default = true;

        let ds_custom = render_wadl(
            WadlService::Dataselect,
            &custom_cfg,
            "https://fdsn.example.org",
        );
        let ds_c = assert_obspy_wadl_invariants(&ds_custom);
        assert!(ds_c.resources.contains(&"auth".to_string()));
        assert!(ds_custom.contains("miniseed3"));
        assert!(ds_custom.contains("application/vnd.fdsn.mseed3"));

        let sta_custom = render_wadl(
            WadlService::Station,
            &custom_cfg,
            "https://fdsn.example.org",
        );
        let sta_c = assert_obspy_wadl_invariants(&sta_custom);
        assert!(sta_c.params.iter().any(|(n, t, d)| {
            n == "includerestricted" && t == "xsd:boolean" && d.as_deref() == Some("true")
        }));
        assert!(sta_c.params.iter().any(|(n, _, _)| n == "updatedafter"));

        let ev_custom = render_wadl(WadlService::Event, &custom_cfg, "https://fdsn.example.org");
        let ev_c = assert_obspy_wadl_invariants(&ev_custom);
        assert!(
            ev_c.params
                .iter()
                .any(|(n, t, _)| n == "eventid" && t == "xsd:string")
        );
        assert!(ev_custom.contains("application/geo+json"));

        let avail_custom = render_wadl(
            WadlService::Availability,
            &custom_cfg,
            "https://fdsn.example.org",
        );
        let av_c = assert_obspy_wadl_invariants(&avail_custom);
        assert!(av_c.params.iter().any(|(n, t, d)| {
            n == "includerestricted" && t == "xsd:boolean" && d.as_deref() == Some("true")
        }));

        let ext_avail = render_wadl(
            WadlService::ExtAvailability,
            &custom_cfg,
            "https://fdsn.example.org",
        );
        assert_obspy_wadl_invariants(&ext_avail);
        assert!(ext_avail.contains("https://fdsn.example.org/fdsnws/ext/availability/1"));
    }
}
