use std::fmt::Write as _;

use crate::config::FdsnwsConfig;
use crate::ui::UiService;
use crate::ui::scripts::{BUILDER_JS, SHELL_JS, THEME_INIT_JS};
use crate::ui::styles::BASE_CSS;

const SEISMO_MARK_SVG: &str = "<svg class=\"seismo-mark\" width=\"32\" height=\"16\" viewBox=\"0 0 32 16\" fill=\"none\" aria-hidden=\"true\" focusable=\"false\"><path d=\"M1 8H7L9 6L11 10L13 2L15 14L17 4.5L19 11.5L21 6.5L23 9.5L25 8H31\" stroke=\"currentColor\" stroke-width=\"1.5\" stroke-linecap=\"round\" stroke-linejoin=\"round\"/></svg>";

const THEME_TOGGLE_SVG: &str = "<svg class=\"icon-moon\" width=\"18\" height=\"18\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\" aria-hidden=\"true\" focusable=\"false\"><path d=\"M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z\"/></svg><svg class=\"icon-sun\" width=\"18\" height=\"18\" viewBox=\"0 0 24 24\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" stroke-linecap=\"round\" stroke-linejoin=\"round\" aria-hidden=\"true\" focusable=\"false\"><circle cx=\"12\" cy=\"12\" r=\"5\"/><line x1=\"12\" y1=\"1\" x2=\"12\" y2=\"3\"/><line x1=\"12\" y1=\"21\" x2=\"12\" y2=\"23\"/><line x1=\"4.22\" y1=\"4.22\" x2=\"5.64\" y2=\"5.64\"/><line x1=\"18.36\" y1=\"18.36\" x2=\"19.78\" y2=\"19.78\"/><line x1=\"1\" y1=\"12\" x2=\"3\" y2=\"12\"/><line x1=\"21\" y1=\"12\" x2=\"23\" y2=\"12\"/><line x1=\"4.22\" y1=\"19.78\" x2=\"5.64\" y2=\"18.36\"/><line x1=\"18.36\" y1=\"5.64\" x2=\"19.78\" y2=\"4.22\"/></svg>";

fn escape_html(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            other => out.push(other),
        }
    }
    out
}

fn normalized_base(public_base: &str) -> String {
    public_base.trim().trim_end_matches('/').to_string()
}

fn service_url(base: &str, path: &str) -> String {
    if base.is_empty() {
        path.to_string()
    } else {
        format!("{base}{path}")
    }
}

const fn service_role_label(service: UiService) -> &'static str {
    match service {
        UiService::Dataselect => "Waveform Streaming",
        UiService::Station => "Station Metadata",
        UiService::Event => "Event Catalog",
        UiService::Availability => "Data Availability",
        UiService::ExtAvailability => "Compatibility Alias",
    }
}

const fn service_description(service: UiService) -> &'static str {
    match service {
        UiService::Dataselect => "Stream archival and real-time miniSEED waveform segments.",
        UiService::Station => {
            "Query StationXML 1.2 and pipe-delimited network, station, channel, and response metadata."
        }
        UiService::Event => {
            "Search QuakeML 1.2 seismic event catalogs, magnitudes, origins, and GeoJSON summaries."
        }
        UiService::Availability => {
            "Inspect contiguous waveform time spans and per-stream availability extents."
        }
        UiService::ExtAvailability => {
            "Legacy SeisComP-compatible availability alias mounted at /fdsnws/ext/availability/1/."
        }
    }
}

struct ServiceUrls {
    index: String,
    builder: String,
    wadl: String,
    version: String,
}

fn build_service_urls(service: UiService, base: &str) -> ServiceUrls {
    let prefix = service.path_prefix();
    ServiceUrls {
        index: escape_html(&service_url(base, &format!("{prefix}/"))),
        builder: escape_html(&service_url(base, &format!("{prefix}/builder"))),
        wadl: escape_html(&service_url(base, &format!("{prefix}/application.wadl"))),
        version: escape_html(&service_url(base, &format!("{prefix}/version"))),
    }
}

fn render_inline_links(urls: &ServiceUrls) -> String {
    format!(
        "<div class=\"inline-links\">\n\
           <a href=\"{}\">Overview</a>\n\
           <span class=\"dot-sep\" aria-hidden=\"true\">&middot;</span>\n\
           <a href=\"{}\">application.wadl</a>\n\
           <span class=\"dot-sep\" aria-hidden=\"true\">&middot;</span>\n\
           <a href=\"{}\">version</a>\n\
         </div>",
        urls.index, urls.wadl, urls.version,
    )
}

fn render_utility_links(
    base: &str,
    cfg: &FdsnwsConfig,
    link_attr: &str,
    include_index: bool,
) -> String {
    let mut out = String::new();
    if include_index {
        let root_url = escape_html(&service_url(base, "/"));
        let _ = writeln!(out, "<a{link_attr} href=\"{root_url}\">Services Index</a>");
    }
    let openapi_url = escape_html(&service_url(base, "/openapi.json"));
    let health_url = escape_html(&service_url(base, "/healthz"));
    let _ = writeln!(out, "<a{link_attr} href=\"{openapi_url}\">OpenAPI 3.1</a>");
    let _ = writeln!(out, "<a{link_attr} href=\"{health_url}\">Health</a>");
    if cfg.metrics.prometheus_enabled {
        let m_url = escape_html(&service_url(base, "/metrics"));
        let _ = writeln!(
            out,
            "<a{link_attr} href=\"{m_url}\">Prometheus /metrics</a>"
        );
    }
    out
}

fn render_page_shell(
    title: &str,
    header_subtitle: &str,
    cfg: &FdsnwsConfig,
    base: &str,
    breadcrumbs: &str,
    body_html: &str,
    include_builder_js: bool,
) -> String {
    let brand_href = escape_html(&service_url(base, "/"));
    let footer_links = render_utility_links(base, cfg, "", true);
    let builder_script_block = if include_builder_js {
        format!("<script>{BUILDER_JS}</script>\n")
    } else {
        String::new()
    };

    format!(
        "<!DOCTYPE html>\n\
<html lang=\"en\">\n\
<head>\n\
<meta charset=\"utf-8\">\n\
<meta name=\"viewport\" content=\"width=device-width, initial-scale=1, viewport-fit=cover\">\n\
<title>{}</title>\n\
<script>{THEME_INIT_JS}</script>\n\
<style>{BASE_CSS}</style>\n\
</head>\n\
<body>\n\
<a href=\"#main-content\" class=\"skip-link\">Skip to main content</a>\n\
<header class=\"site-header\">\n\
  <div class=\"header-inner\">\n\
    <div class=\"brand-lockup\">\n\
      {SEISMO_MARK_SVG}\n\
      <a class=\"brand\" href=\"{brand_href}\">SeedCrust FDSN Web Services</a>\n\
      <span class=\"meta version-tag\">{}</span>\n\
    </div>\n\
    <div class=\"header-controls\">\n\
      <button type=\"button\" id=\"theme-toggle\" class=\"theme-toggle\" aria-pressed=\"false\" aria-label=\"Dark mode\">\n\
        <span class=\"theme-icon\" aria-hidden=\"true\">{THEME_TOGGLE_SVG}</span>\n\
        <span class=\"theme-toggle-text\">Dark mode</span>\n\
      </button>\n\
    </div>\n\
  </div>\n\
</header>\n\
<div class=\"crumb-bar\">\n\
  <nav class=\"crumbs\" aria-label=\"Breadcrumb\">\n\
    <ol class=\"crumb-list\">{breadcrumbs}</ol>\n\
  </nav>\n\
</div>\n\
<main id=\"main-content\" tabindex=\"-1\">\n\
{body_html}\n\
</main>\n\
<footer class=\"site-footer\">\n\
  <div class=\"footer-inner\">\n\
    <p class=\"footer-meta\">SeedCrust FDSN Web Services v{} | Operator: {} ({})</p>\n\
    <nav class=\"footer-nav\" aria-label=\"Utility links\">\n\
{footer_links}\
    </nav>\n\
  </div>\n\
</footer>\n\
<div id=\"live-status\" class=\"sr-only\" role=\"status\" aria-live=\"polite\" aria-atomic=\"true\"></div>\n\
<script>{SHELL_JS}</script>\n\
{builder_script_block}</body>\n\
</html>\n",
        escape_html(title),
        escape_html(header_subtitle),
        escape_html(env!("CARGO_PKG_VERSION")),
        escape_html(&cfg.services.source),
        escape_html(&cfg.services.agency_id),
    )
}

fn render_lead_service(svc: UiService, base: &str) -> String {
    let urls = build_service_urls(svc, base);
    let inline = render_inline_links(&urls);
    format!(
        "<article class=\"svc-lead\">\n\
           <div class=\"svc-lead-info\">\n\
             <span class=\"eyebrow\">{}</span>\n\
             <h3>{} <span class=\"version-tag\">v{}</span></h3>\n\
             <p>{}</p>\n\
             <code class=\"svc-path\">{}/</code>\n\
           </div>\n\
           <div class=\"svc-lead-actions\">\n\
             <a class=\"btn primary\" href=\"{}\">Open Query Builder</a>\n\
             {inline}\n\
           </div>\n\
         </article>\n",
        escape_html(service_role_label(svc)),
        escape_html(svc.title()),
        escape_html(svc.version()),
        escape_html(service_description(svc)),
        escape_html(svc.path_prefix()),
        urls.builder,
    )
}

fn render_card_service(svc: UiService, base: &str) -> String {
    let urls = build_service_urls(svc, base);
    let inline = render_inline_links(&urls);
    format!(
        "<article class=\"svc-card\">\n\
           <span class=\"eyebrow\">{}</span>\n\
           <h3>{} <span class=\"version-tag\">v{}</span></h3>\n\
           <p>{}<br><code class=\"svc-path\">{}/</code></p>\n\
           <div class=\"svc-card-foot\">\n\
             <a class=\"btn btn-accent-outline\" href=\"{}\">Open Query Builder</a>\n\
             {inline}\n\
           </div>\n\
         </article>\n",
        escape_html(service_role_label(svc)),
        escape_html(svc.title()),
        escape_html(svc.version()),
        escape_html(service_description(svc)),
        escape_html(svc.path_prefix()),
        urls.builder,
    )
}

/// Render the root `/` landing page listing all enabled FDSN services and discovery descriptors.
pub fn render_root_index_html(cfg: &FdsnwsConfig, public_base: &str) -> String {
    let base = normalized_base(public_base);
    let core_candidates = [
        UiService::Dataselect,
        UiService::Station,
        UiService::Event,
        UiService::Availability,
    ];
    let enabled_core: Vec<UiService> = core_candidates
        .into_iter()
        .filter(|svc| svc.is_enabled(cfg))
        .collect();

    let mut core_html = String::new();
    if let Some((&first, rest)) = enabled_core.split_first() {
        core_html.push_str(&render_lead_service(first, &base));
        if !rest.is_empty() {
            core_html.push_str("<div class=\"svc-grid\">\n");
            for &svc in rest {
                core_html.push_str(&render_card_service(svc, &base));
            }
            core_html.push_str("</div>\n");
        }
    } else {
        core_html.push_str(
            "<div class=\"empty-state\" role=\"status\">No core FDSN services are currently enabled in this node configuration.</div>\n",
        );
    }

    let compat_html = if UiService::ExtAvailability.is_enabled(cfg) {
        let urls = build_service_urls(UiService::ExtAvailability, &base);
        let inline = render_inline_links(&urls);
        format!(
            "<section aria-labelledby=\"compat-heading\" class=\"compat-section\">\n\
               <h2 id=\"compat-heading\" class=\"section-heading\">Compatibility Alias</h2>\n\
               <article class=\"compat-bar\">\n\
                 <div class=\"compat-info\">\n\
                   <span class=\"eyebrow\">{}</span>\n\
                   <h3>{} <span class=\"version-tag\">v{}</span></h3>\n\
                   <p>{}</p>\n\
                 </div>\n\
                 <div class=\"compat-actions\">\n\
                   <a class=\"btn btn-accent-outline\" href=\"{}\">Open Query Builder</a>\n\
                   {inline}\n\
                 </div>\n\
               </article>\n\
             </section>\n",
            escape_html(service_role_label(UiService::ExtAvailability)),
            escape_html(UiService::ExtAvailability.title()),
            escape_html(UiService::ExtAvailability.version()),
            escape_html(service_description(UiService::ExtAvailability)),
            urls.builder,
        )
    } else {
        String::new()
    };

    let utility_links = render_utility_links(&base, cfg, " class=\"btn\"", false);
    let base_display = escape_html(if base.is_empty() { "/" } else { &base });

    let body = format!(
        "<div class=\"page-masthead\">\n\
           <div class=\"masthead-copy\">\n\
             <h1>FDSN Web Services Index</h1>\n\
             <p class=\"lead\">FDSN Web Services v1.x endpoints, interactive query builders, and service descriptors.</p>\n\
             <dl class=\"meta-strip\">\n\
               <div class=\"meta-item\"><dt><strong>Operator</strong></dt><dd>{} ({})</dd></div>\n\
               <div class=\"meta-item\"><dt><strong>Base URL</strong></dt><dd><code>{base_display}</code></dd></div>\n\
             </dl>\n\
           </div>\n\
           <div class=\"masthead-actions\">\n\
             <div class=\"utility-links\">\n\
{utility_links}\
             </div>\n\
           </div>\n\
         </div>\n\
         <section aria-labelledby=\"services-heading\">\n\
           <h2 id=\"services-heading\" class=\"section-heading\">Core FDSN Services</h2>\n\
           {core_html}\
         </section>\n\
         {compat_html}",
        escape_html(&cfg.services.source),
        escape_html(&cfg.services.agency_id),
    );

    let crumbs = "<li><span aria-current=\"page\">Index</span></li>";
    render_page_shell(
        "SeedCrust FDSN Web Services",
        &format!("v{}", env!("CARGO_PKG_VERSION")),
        cfg,
        &base,
        crumbs,
        &body,
        false,
    )
}

/// Render the `/fdsnws/{service}/1/` service information page.
pub fn render_service_index_html(
    service: UiService,
    cfg: &FdsnwsConfig,
    public_base: &str,
) -> String {
    let base = normalized_base(public_base);
    let prefix = service.path_prefix();

    let urls = build_service_urls(service, &base);
    let root_url = escape_html(&service_url(&base, "/"));
    let openapi_url = escape_html(&service_url(&base, "/openapi.json"));

    let mut endpoint_rows = String::new();
    match service {
        UiService::Dataselect => {
            let q = escape_html(&service_url(&base, &format!("{prefix}/query")));
            let qa = escape_html(&service_url(&base, &format!("{prefix}/queryauth")));
            let _ = writeln!(
                endpoint_rows,
                "<tr><th scope=\"row\">query</th><td><code>{q}</code> <span class=\"method-chip\">GET</span> <span class=\"method-chip\">POST</span></td></tr>\n\
                 <tr><th scope=\"row\">queryauth</th><td><code>{qa}</code> <span class=\"method-chip\">GET</span> <span class=\"method-chip\">POST</span> (Digest/Bearer)</td></tr>"
            );
            if cfg.auth.eida_auth_enabled {
                let auth = escape_html(&service_url(&base, &format!("{prefix}/auth")));
                let _ = writeln!(
                    endpoint_rows,
                    "<tr><th scope=\"row\">auth</th><td><code>{auth}</code> <span class=\"method-chip\">POST</span> (EIDA token exchange)</td></tr>"
                );
            }
            let formats = if cfg.services.allow_miniseed3 {
                "miniseed, miniseed3"
            } else {
                "miniseed"
            };
            let _ = writeln!(
                endpoint_rows,
                "<tr><th scope=\"row\">Formats</th><td><code>{formats}</code></td></tr>"
            );
        }
        UiService::Station => {
            let q = escape_html(&service_url(&base, &format!("{prefix}/query")));
            let _ = writeln!(
                endpoint_rows,
                "<tr><th scope=\"row\">query</th><td><code>{q}</code> <span class=\"method-chip\">GET</span> <span class=\"method-chip\">POST</span></td></tr>\n\
                 <tr><th scope=\"row\">Formats</th><td><code>xml</code> (StationXML 1.2), <code>text</code></td></tr>\n\
                 <tr><th scope=\"row\">includerestricted default</th><td><code>{}</code></td></tr>",
                cfg.services.station_includerestricted_default
            );
        }
        UiService::Event => {
            let q = escape_html(&service_url(&base, &format!("{prefix}/query")));
            let cat = escape_html(&service_url(&base, &format!("{prefix}/catalogs")));
            let con = escape_html(&service_url(&base, &format!("{prefix}/contributors")));
            let formats = if cfg.services.event_geojson {
                "xml (QuakeML 1.2), text, geojson"
            } else {
                "xml (QuakeML 1.2), text"
            };
            let _ = writeln!(
                endpoint_rows,
                "<tr><th scope=\"row\">query</th><td><code>{q}</code> <span class=\"method-chip\">GET</span></td></tr>\n\
                 <tr><th scope=\"row\">catalogs</th><td><a href=\"{cat}\"><code>{cat}</code></a> <span class=\"method-chip\">GET</span></td></tr>\n\
                 <tr><th scope=\"row\">contributors</th><td><a href=\"{con}\"><code>{con}</code></a> <span class=\"method-chip\">GET</span></td></tr>\n\
                 <tr><th scope=\"row\">Formats</th><td><code>{formats}</code></td></tr>"
            );
        }
        UiService::Availability | UiService::ExtAvailability => {
            let q = escape_html(&service_url(&base, &format!("{prefix}/query")));
            let qa = escape_html(&service_url(&base, &format!("{prefix}/queryauth")));
            let e = escape_html(&service_url(&base, &format!("{prefix}/extent")));
            let ea = escape_html(&service_url(&base, &format!("{prefix}/extentauth")));
            let _ = writeln!(
                endpoint_rows,
                "<tr><th scope=\"row\">query / queryauth</th><td><code>{q}</code>, <code>{qa}</code> <span class=\"method-chip\">GET</span> <span class=\"method-chip\">POST</span></td></tr>\n\
                 <tr><th scope=\"row\">extent / extentauth</th><td><code>{e}</code>, <code>{ea}</code> <span class=\"method-chip\">GET</span> <span class=\"method-chip\">POST</span></td></tr>\n\
                 <tr><th scope=\"row\">Formats</th><td><code>text</code>, <code>geocsv</code>, <code>json</code>, <code>request</code></td></tr>\n\
                 <tr><th scope=\"row\">includerestricted default</th><td><code>{}</code></td></tr>",
                cfg.services.availability_includerestricted_default
            );
        }
    }

    let esc_title = escape_html(service.title());
    let esc_version = escape_html(service.version());
    let esc_prefix = escape_html(prefix);

    let body = format!(
        "<div class=\"page-masthead\">\n\
           <div class=\"masthead-copy\">\n\
             <span class=\"eyebrow\">{}</span>\n\
             <h1>{esc_title}</h1>\n\
             <p class=\"lead\">Service version <code class=\"version-tag\">{esc_version}</code> mounted at <code>{esc_prefix}/</code></p>\n\
           </div>\n\
           <div class=\"masthead-actions\">\n\
             <div class=\"links overview-actions\">\n\
               <a class=\"btn primary\" href=\"{}\">Open Query Builder</a>\n\
               <a class=\"btn\" href=\"{}\">application.wadl</a>\n\
               <a class=\"btn\" href=\"{}\">version</a>\n\
               <a class=\"btn\" href=\"{openapi_url}\">openapi.json</a>\n\
             </div>\n\
           </div>\n\
         </div>\n\
         <section aria-labelledby=\"endpoints-heading\">\n\
           <h2 id=\"endpoints-heading\" class=\"section-heading\">Service Endpoints and Formats</h2>\n\
           <div class=\"table-wrap\" tabindex=\"0\" role=\"region\" aria-labelledby=\"endpoints-heading\">\n\
             <table class=\"kv\">\n\
               <caption class=\"sr-only\">{esc_title} endpoints and configuration defaults</caption>\n\
               <tbody>\n\
                 {endpoint_rows}\n\
                 <tr><th scope=\"row\">Builder</th><td><a href=\"{}\"><code>{}</code></a></td></tr>\n\
                 <tr><th scope=\"row\">WADL</th><td><a href=\"{}\"><code>{}</code></a></td></tr>\n\
                 <tr><th scope=\"row\">Version</th><td><a href=\"{}\"><code>{}</code></a></td></tr>\n\
               </tbody>\n\
             </table>\n\
           </div>\n\
         </section>\n",
        escape_html(service_role_label(service)),
        urls.builder,
        urls.wadl,
        urls.version,
        urls.builder,
        urls.builder,
        urls.wadl,
        urls.wadl,
        urls.version,
        urls.version,
    );

    let crumbs = format!(
        "<li><a href=\"{root_url}\">Index</a></li><li><span class=\"crumb-sep\" aria-hidden=\"true\">/</span><span aria-current=\"page\">{}</span></li>",
        escape_html(service.slug()),
    );
    render_page_shell(
        &format!("{} - Overview", service.title()),
        &format!("v{}", service.version()),
        cfg,
        &base,
        &crumbs,
        &body,
        false,
    )
}

/// Render the `/fdsnws/{service}/1/builder` interactive query URL builder page.
pub fn render_service_builder_html(
    service: UiService,
    cfg: &FdsnwsConfig,
    public_base: &str,
) -> String {
    let base = normalized_base(public_base);
    let prefix = service.path_prefix();

    let root_url = escape_html(&service_url(&base, "/"));
    let svc_url = escape_html(&service_url(&base, &format!("{prefix}/")));
    let wadl_url = escape_html(&service_url(&base, &format!("{prefix}/application.wadl")));
    let initial_url = escape_html(&service_url(&base, &format!("{prefix}/query")));

    let kind = match service {
        UiService::Dataselect => "dataselect",
        UiService::Station => "station",
        UiService::Event => "event",
        UiService::Availability | UiService::ExtAvailability => "availability",
    };

    let form_fields = match service {
        UiService::Dataselect => render_dataselect_fields(cfg),
        UiService::Station => render_station_fields(cfg),
        UiService::Event => render_event_fields(cfg),
        UiService::Availability | UiService::ExtAvailability => render_availability_fields(cfg),
    };

    let event_lookup_html = if matches!(
        service,
        UiService::Dataselect | UiService::Availability | UiService::ExtAvailability
    ) && cfg.services.event
    {
        "<fieldset class=\"fieldset--helper\">\n\
           <legend>Event Time Window Lookup (optional)</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field field--span-tablet\">\n\
               <label for=\"lookup-event-id\">Event ID</label>\n\
               <input id=\"lookup-event-id\" type=\"text\" placeholder=\"smi:org.example/event/1\" aria-describedby=\"lookup-status\" spellcheck=\"false\" autocomplete=\"off\">\n\
             </div>\n\
             <div class=\"field\">\n\
               <label for=\"lookup-mins-before\">Minutes before origin</label>\n\
               <input id=\"lookup-mins-before\" type=\"number\" step=\"any\" inputmode=\"decimal\" value=\"2\">\n\
             </div>\n\
             <div class=\"field\">\n\
               <label for=\"lookup-mins-after\">Minutes after origin</label>\n\
               <input id=\"lookup-mins-after\" type=\"number\" step=\"any\" inputmode=\"decimal\" value=\"10\">\n\
             </div>\n\
           </div>\n\
           <div class=\"lookup-bar\">\n\
             <button type=\"button\" class=\"btn\" id=\"event-lookup-btn\">Fill Start/End from Event</button>\n\
             <div id=\"lookup-status\" class=\"status-msg\" role=\"status\" aria-live=\"polite\" aria-atomic=\"true\"></div>\n\
           </div>\n\
         </fieldset>\n"
    } else {
        ""
    };

    let esc_title = escape_html(service.title());
    let esc_version = escape_html(service.version());
    let esc_prefix = escape_html(prefix);

    let body = format!(
        "<div class=\"builder-header\">\n\
           <span class=\"eyebrow\">{}</span>\n\
           <h1>{esc_title} Query Builder</h1>\n\
           <p class=\"lead\">Service version <code class=\"version-tag\">{esc_version}</code> mounted at <code>{esc_prefix}/</code></p>\n\
         </div>\n\
         <div id=\"fdsn-builder\" data-base-url=\"{}\" data-service-prefix=\"{esc_prefix}\" data-service-kind=\"{kind}\" data-default-endpoint=\"query\">\n\
           <div id=\"url-bar\" class=\"url-bar\">\n\
             <div class=\"url-bar-head\">\n\
               <h2 id=\"url-bar-heading\" class=\"panel-heading\">Live GET Request URL</h2>\n\
               <span class=\"method-chip\">GET</span>\n\
             </div>\n\
             <code id=\"built-url\" class=\"url-preview\" tabindex=\"0\" role=\"region\" aria-label=\"Constructed GET request URL\">{initial_url}</code>\n\
             <div class=\"action-bar\">\n\
               <a id=\"open-url-btn\" class=\"btn primary\" href=\"{initial_url}\" target=\"_blank\" rel=\"noopener noreferrer\">Open URL<span class=\"sr-only\"> (opens in new tab)</span></a>\n\
               <button type=\"button\" id=\"copy-url-btn\" class=\"btn\">Copy URL</button>\n\
               <button type=\"button\" id=\"fetch-url-btn\" class=\"btn\">Fetch Preview</button>\n\
               <button type=\"button\" id=\"reset-btn\" class=\"btn btn-quiet\">Reset</button>\n\
               <a class=\"btn btn-quiet\" href=\"{wadl_url}\">application.wadl</a>\n\
             </div>\n\
           </div>\n\
           <h2 id=\"params-heading\" class=\"sr-only\">Query Parameters</h2>\n\
           <form id=\"builder-form\" aria-labelledby=\"params-heading\">\n\
             {event_lookup_html}\n\
             {form_fields}\n\
             <div class=\"mobile-jump-bar\"><a class=\"btn\" href=\"#url-bar\">Back to Live Request URL</a></div>\n\
           </form>\n\
           <section id=\"response-inspector\" class=\"inspector\" aria-labelledby=\"preview-heading\">\n\
             <div class=\"inspector-head\">\n\
               <h2 id=\"preview-heading\" class=\"panel-heading\">Response Inspector</h2>\n\
               <div id=\"preview-actions\" class=\"links\"></div>\n\
             </div>\n\
             <div id=\"preview-meta\" class=\"preview-meta state-empty\" role=\"status\" aria-live=\"polite\" aria-atomic=\"true\"><span class=\"status-badge neutral\">Idle</span><span>Ready to send request.</span></div>\n\
             <div id=\"preview-truncation-notice\" class=\"notice is-info hidden\" role=\"status\"></div>\n\
             <pre id=\"preview-output\" class=\"output state-empty\" tabindex=\"0\" role=\"region\" aria-label=\"Response body\" aria-busy=\"false\">No response fetched yet. Adjust query parameters above, then select Fetch Preview to inspect the live response.</pre>\n\
           </section>\n\
         </div>\n",
        escape_html(service_role_label(service)),
        escape_html(&base),
    );

    let crumbs = format!(
        "<li><a href=\"{root_url}\">Index</a></li><li><span class=\"crumb-sep\" aria-hidden=\"true\">/</span><a href=\"{svc_url}\">{}</a></li><li><span class=\"crumb-sep\" aria-hidden=\"true\">/</span><span aria-current=\"page\">builder</span></li>",
        escape_html(service.slug()),
    );
    render_page_shell(
        &format!("{} - Query Builder", service.title()),
        &format!("v{}", service.version()),
        cfg,
        &base,
        &crumbs,
        &body,
        true,
    )
}

fn render_group_field(group_id: &str, label: &str, span_all: bool, inner_html: &str) -> String {
    let span_class = if span_all { " field--span-all" } else { "" };
    format!(
        "<div class=\"field{span_class}\" role=\"group\" aria-labelledby=\"{group_id}\">\n\
           <span id=\"{group_id}\" class=\"field-group-label\">{label}</span>\n\
           {inner_html}\n\
         </div>\n"
    )
}

fn render_stream_fieldset() -> &'static str {
    "<fieldset>\n\
       <legend>Streams (wildcards * and ?, comma-separated)</legend>\n\
       <div class=\"form-grid form-grid--4\">\n\
         <div class=\"field\"><label for=\"f-net\">Network (net)</label><input id=\"f-net\" type=\"text\" data-param=\"network\" placeholder=\"IU,GE\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
         <div class=\"field\"><label for=\"f-sta\">Station (sta)</label><input id=\"f-sta\" type=\"text\" data-param=\"station\" placeholder=\"ANMO,B*\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
         <div class=\"field\"><label for=\"f-loc\">Location (loc)</label><input id=\"f-loc\" type=\"text\" data-param=\"location\" placeholder=\"00,--\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
         <div class=\"field\"><label for=\"f-cha\">Channel (cha)</label><input id=\"f-cha\" type=\"text\" data-param=\"channel\" placeholder=\"BH?\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
       </div>\n\
     </fieldset>\n"
}

fn render_time_fieldset(include_window_bounds: bool, is_event: bool) -> String {
    let attr = if is_event {
        " data-event-filter=\"1\""
    } else {
        ""
    };
    let mut extra = String::new();
    if include_window_bounds {
        extra.push_str(
            "<div class=\"field\"><label for=\"f-sb\">startbefore</label><input id=\"f-sb\" type=\"text\" data-param=\"startbefore\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-sa\">startafter</label><input id=\"f-sa\" type=\"text\" data-param=\"startafter\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-eb\">endbefore</label><input id=\"f-eb\" type=\"text\" data-param=\"endbefore\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-ea\">endafter</label><input id=\"f-ea\" type=\"text\" data-param=\"endafter\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-ua\">updatedafter</label><input id=\"f-ua\" type=\"text\" data-param=\"updatedafter\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\" spellcheck=\"false\" autocomplete=\"off\"></div>\n",
        );
    } else if is_event {
        extra.push_str(
            "<div class=\"field\"><label for=\"f-ua\">updatedafter</label><input id=\"f-ua\" type=\"text\" data-param=\"updatedafter\" data-event-filter=\"1\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\" spellcheck=\"false\" autocomplete=\"off\"></div>\n",
        );
    }
    let grid_class = if extra.is_empty() {
        "form-grid form-grid--2"
    } else {
        "form-grid"
    };
    format!(
        "<fieldset>\n\
           <legend>Time Range (ISO 8601 UTC)</legend>\n\
           <div class=\"{grid_class}\">\n\
             <div class=\"field\"><label for=\"f-start\">starttime</label><input id=\"f-start\" type=\"text\" data-param=\"starttime\"{attr} placeholder=\"2024-01-01T00:00:00Z\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-end\">endtime</label><input id=\"f-end\" type=\"text\" data-param=\"endtime\"{attr} placeholder=\"2024-01-02T00:00:00Z\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             {extra}\n\
           </div>\n\
         </fieldset>\n"
    )
}

fn render_geo_fieldset(is_event: bool) -> String {
    let attr = if is_event {
        " data-event-filter=\"1\""
    } else {
        ""
    };
    format!(
        "<fieldset>\n\
           <legend>Geographic Filter</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field field--span-all\">\n\
               <div class=\"choice-group\" role=\"radiogroup\" aria-label=\"Geographic filter mode\">\n\
                 <label class=\"check-row\"><input type=\"radio\" name=\"geo-mode\" value=\"none\"{attr} checked><span>None</span></label>\n\
                 <label class=\"check-row\"><input type=\"radio\" name=\"geo-mode\" value=\"box\"{attr}><span>Bounding Box</span></label>\n\
                 <label class=\"check-row\"><input type=\"radio\" name=\"geo-mode\" value=\"circle\"{attr}><span>Radial Circle</span></label>\n\
               </div>\n\
             </div>\n\
             <div id=\"geo-box-fields\" class=\"form-grid form-grid--4 field--span-all hidden\">\n\
               <div class=\"field\"><label for=\"f-minlat\">minlatitude</label><input id=\"f-minlat\" type=\"text\" inputmode=\"decimal\" data-param=\"minlatitude\"{attr} placeholder=\"-90\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
               <div class=\"field\"><label for=\"f-maxlat\">maxlatitude</label><input id=\"f-maxlat\" type=\"text\" inputmode=\"decimal\" data-param=\"maxlatitude\"{attr} placeholder=\"90\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
               <div class=\"field\"><label for=\"f-minlon\">minlongitude</label><input id=\"f-minlon\" type=\"text\" inputmode=\"decimal\" data-param=\"minlongitude\"{attr} placeholder=\"-180\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
               <div class=\"field\"><label for=\"f-maxlon\">maxlongitude</label><input id=\"f-maxlon\" type=\"text\" inputmode=\"decimal\" data-param=\"maxlongitude\"{attr} placeholder=\"180\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             </div>\n\
             <div id=\"geo-circle-fields\" class=\"form-grid form-grid--4 field--span-all hidden\">\n\
               <div class=\"field\"><label for=\"f-lat\">latitude</label><input id=\"f-lat\" type=\"text\" inputmode=\"decimal\" data-param=\"latitude\"{attr} placeholder=\"0.0\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
               <div class=\"field\"><label for=\"f-lon\">longitude</label><input id=\"f-lon\" type=\"text\" inputmode=\"decimal\" data-param=\"longitude\"{attr} placeholder=\"0.0\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
               <div class=\"field\"><label for=\"f-minr\">minradius (deg)</label><input id=\"f-minr\" type=\"text\" inputmode=\"decimal\" data-param=\"minradius\"{attr} placeholder=\"0.0\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
               <div class=\"field\"><label for=\"f-maxr\">maxradius (deg)</label><input id=\"f-maxr\" type=\"text\" inputmode=\"decimal\" data-param=\"maxradius\"{attr} placeholder=\"10.0\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             </div>\n\
           </div>\n\
         </fieldset>\n"
    )
}

fn render_dataselect_fields(cfg: &FdsnwsConfig) -> String {
    let mseed3_opt = if cfg.services.allow_miniseed3 {
        "<option value=\"miniseed3\">miniseed3</option>"
    } else {
        ""
    };
    let auth_group = render_group_field(
        "grp-auth-endpoint",
        "Authentication Endpoint",
        false,
        "<label for=\"use-auth-endpoint\" class=\"check-row\"><input id=\"use-auth-endpoint\" type=\"checkbox\"><span>Use <code>queryauth</code> (restricted streams)</span></label>",
    );
    let longestonly_group = render_group_field(
        "grp-longestonly",
        "longestonly",
        false,
        "<label class=\"check-row\"><input type=\"checkbox\" data-param=\"longestonly\" data-default=\"false\" value=\"true\"><span>Longest continuous segment only</span></label>",
    );
    format!(
        "<fieldset>\n\
           <legend>Endpoint &amp; Output</legend>\n\
           <div class=\"form-grid\">\n\
             {auth_group}\
             <div class=\"field\">\n\
               <label for=\"f-quality\">quality</label>\n\
               <select id=\"f-quality\" data-param=\"quality\" data-default=\"B\">\n\
                 <option value=\"B\" selected>B (Best available)</option>\n\
                 <option value=\"D\">D</option>\n\
                 <option value=\"R\">R</option>\n\
                 <option value=\"Q\">Q</option>\n\
                 <option value=\"M\">M</option>\n\
               </select>\n\
             </div>\n\
             <div class=\"field\">\n\
               <label for=\"f-minlen\">minimumlength (s)</label>\n\
               <input id=\"f-minlen\" type=\"text\" inputmode=\"decimal\" data-param=\"minimumlength\" data-default=\"0.0\" value=\"0.0\" spellcheck=\"false\" autocomplete=\"off\">\n\
             </div>\n\
             {longestonly_group}\
             <div class=\"field\">\n\
               <label for=\"f-format\">format</label>\n\
               <select id=\"f-format\" data-param=\"format\" data-default=\"miniseed\">\n\
                 <option value=\"miniseed\" selected>miniseed</option>\n\
                 {mseed3_opt}\n\
               </select>\n\
             </div>\n\
             <div class=\"field\">\n\
               <label for=\"f-nodata\">nodata</label>\n\
               <select id=\"f-nodata\" data-param=\"nodata\" data-default=\"204\">\n\
                 <option value=\"204\" selected>204 No Content</option>\n\
                 <option value=\"404\">404 Not Found</option>\n\
               </select>\n\
             </div>\n\
           </div>\n\
         </fieldset>\n\
         {}\n\
         {}\n",
        render_time_fieldset(false, false),
        render_stream_fieldset(),
    )
}

fn render_station_fields(cfg: &FdsnwsConfig) -> String {
    let restricted_default = if cfg.services.station_includerestricted_default {
        "true"
    } else {
        "false"
    };
    let restricted_checked = if cfg.services.station_includerestricted_default {
        " checked"
    } else {
        ""
    };
    let restricted_group = render_group_field(
        "grp-includerestricted",
        "includerestricted",
        false,
        &format!(
            "<label class=\"check-row\"><input type=\"checkbox\" data-param=\"includerestricted\" data-default=\"{restricted_default}\" value=\"true\"{restricted_checked}><span>Include restricted metadata</span></label>"
        ),
    );
    let avail_fields = if cfg.services.availability {
        let includeavail = render_group_field(
            "grp-includeavailability",
            "includeavailability",
            false,
            "<label class=\"check-row\"><input type=\"checkbox\" data-param=\"includeavailability\" data-default=\"false\" value=\"true\"><span>Include DataAvailability</span></label>",
        );
        let matchts = render_group_field(
            "grp-matchtimeseries",
            "matchtimeseries",
            false,
            "<label class=\"check-row\"><input type=\"checkbox\" data-param=\"matchtimeseries\" data-default=\"false\" value=\"true\"><span>Match timeseries extent</span></label>",
        );
        format!("{includeavail}{matchts}")
    } else {
        String::new()
    };
    let formatted_group = render_group_field(
        "grp-formatted",
        "formatted",
        false,
        "<label class=\"check-row\"><input type=\"checkbox\" data-param=\"formatted\" data-default=\"false\" value=\"true\"><span>Pretty-print XML</span></label>",
    );

    format!(
        "<fieldset>\n\
           <legend>Output &amp; Detail</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field\">\n\
               <label for=\"f-level\">level</label>\n\
               <select id=\"f-level\" data-param=\"level\" data-default=\"station\">\n\
                 <option value=\"network\">network</option>\n\
                 <option value=\"station\" selected>station</option>\n\
                 <option value=\"channel\">channel</option>\n\
                 <option value=\"response\">response</option>\n\
               </select>\n\
             </div>\n\
             {restricted_group}\
             {avail_fields}\
             <div class=\"field\">\n\
               <label for=\"f-format\">format</label>\n\
               <select id=\"f-format\" data-param=\"format\" data-default=\"xml\">\n\
                 <option value=\"xml\" selected>xml (StationXML 1.2)</option>\n\
                 <option value=\"text\">text</option>\n\
               </select>\n\
             </div>\n\
             {formatted_group}\
             <div class=\"field\">\n\
               <label for=\"f-nodata\">nodata</label>\n\
               <select id=\"f-nodata\" data-param=\"nodata\" data-default=\"204\">\n\
                 <option value=\"204\" selected>204 No Content</option>\n\
                 <option value=\"404\">404 Not Found</option>\n\
               </select>\n\
             </div>\n\
           </div>\n\
         </fieldset>\n\
         {}\n\
         {}\n\
         {}\n",
        render_stream_fieldset(),
        render_time_fieldset(true, false),
        render_geo_fieldset(false),
    )
}

fn render_event_fields(cfg: &FdsnwsConfig) -> String {
    let geojson_opt = if cfg.services.event_geojson {
        "<option value=\"geojson\">geojson</option>"
    } else {
        ""
    };
    let quakeml_group = render_group_field(
        "grp-quakeml-options",
        "QuakeML Options",
        true,
        "<div class=\"check-stack\">\n\
           <label class=\"check-row\"><input type=\"checkbox\" data-param=\"includeallorigins\" data-default=\"false\" value=\"true\"><span>includeallorigins</span></label>\n\
           <label class=\"check-row\"><input type=\"checkbox\" data-param=\"includeallmagnitudes\" data-default=\"false\" value=\"true\"><span>includeallmagnitudes</span></label>\n\
           <label class=\"check-row\"><input type=\"checkbox\" data-param=\"includearrivals\" data-default=\"false\" value=\"true\"><span>includearrivals</span></label>\n\
           <label class=\"check-row\"><input type=\"checkbox\" data-param=\"formatted\" data-default=\"false\" value=\"true\"><span>formatted (pretty XML)</span></label>\n\
         </div>",
    );
    format!(
        "<fieldset>\n\
           <legend>Event Identifier (mutually exclusive with search filters)</legend>\n\
           <div id=\"eventid-notice\" class=\"notice is-warn hidden\" role=\"status\" aria-live=\"polite\" aria-atomic=\"true\"><span class=\"status-badge warn\">Locked</span><span><code>eventid</code> is set: search filter parameters below are disabled per FDSN fdsnws-event v1.2 strict mutual exclusion.</span></div>\n\
           <div class=\"form-grid form-grid--1\">\n\
             <div class=\"field\">\n\
               <label for=\"f-eventid\">eventid (comma-separated generates repeated keys)</label>\n\
               <input id=\"f-eventid\" type=\"text\" data-param=\"eventid\" data-repeat=\"csv-keys\" placeholder=\"smi:org.example/event/1\" spellcheck=\"false\" autocomplete=\"off\">\n\
             </div>\n\
           </div>\n\
         </fieldset>\n\
         {}\n\
         {}\n\
         <fieldset>\n\
           <legend>Depth, Magnitude, Catalog &amp; Type</legend>\n\
           <div class=\"form-grid form-grid--4\">\n\
             <div class=\"field\"><label for=\"f-mindepth\">mindepth (km)</label><input id=\"f-mindepth\" type=\"text\" inputmode=\"decimal\" data-param=\"mindepth\" data-event-filter=\"1\" placeholder=\"0\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-maxdepth\">maxdepth (km)</label><input id=\"f-maxdepth\" type=\"text\" inputmode=\"decimal\" data-param=\"maxdepth\" data-event-filter=\"1\" placeholder=\"700\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-minmag\">minmagnitude</label><input id=\"f-minmag\" type=\"text\" inputmode=\"decimal\" data-param=\"minmagnitude\" data-event-filter=\"1\" placeholder=\"3.0\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-maxmag\">maxmagnitude</label><input id=\"f-maxmag\" type=\"text\" inputmode=\"decimal\" data-param=\"maxmagnitude\" data-event-filter=\"1\" placeholder=\"9.5\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-magtype\">magnitudetype</label><input id=\"f-magtype\" type=\"text\" data-param=\"magnitudetype\" data-event-filter=\"1\" placeholder=\"Mw\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-evtype\">eventtype</label><input id=\"f-evtype\" type=\"text\" data-param=\"eventtype\" data-event-filter=\"1\" placeholder=\"earthquake,quarry blast\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-catalog\">catalog</label><input id=\"f-catalog\" type=\"text\" data-param=\"catalog\" data-repeat=\"csv-keys\" data-event-filter=\"1\" placeholder=\"GFZ\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-contrib\">contributor</label><input id=\"f-contrib\" type=\"text\" data-param=\"contributor\" data-repeat=\"csv-keys\" data-event-filter=\"1\" placeholder=\"GFZ\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
           </div>\n\
         </fieldset>\n\
         <fieldset>\n\
           <legend>Ordering, Pagination &amp; Output</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field\">\n\
               <label for=\"f-orderby\">orderby</label>\n\
               <select id=\"f-orderby\" data-param=\"orderby\" data-default=\"time\" data-event-filter=\"1\">\n\
                 <option value=\"time\" selected>time (descending)</option>\n\
                 <option value=\"time-asc\">time-asc</option>\n\
                 <option value=\"magnitude\">magnitude (descending)</option>\n\
                 <option value=\"magnitude-asc\">magnitude-asc</option>\n\
               </select>\n\
             </div>\n\
             <div class=\"field\"><label for=\"f-limit\">limit</label><input id=\"f-limit\" type=\"text\" inputmode=\"numeric\" data-param=\"limit\" data-event-filter=\"1\" placeholder=\"100\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\"><label for=\"f-offset\">offset (1-based)</label><input id=\"f-offset\" type=\"text\" inputmode=\"numeric\" data-param=\"offset\" data-default=\"1\" data-event-filter=\"1\" value=\"1\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field\">\n\
               <label for=\"f-format\">format</label>\n\
               <select id=\"f-format\" data-param=\"format\" data-default=\"xml\">\n\
                 <option value=\"xml\" selected>xml (QuakeML 1.2)</option>\n\
                 <option value=\"text\">text</option>\n\
                 {geojson_opt}\n\
               </select>\n\
             </div>\n\
             <div class=\"field\">\n\
               <label for=\"f-nodata\">nodata</label>\n\
               <select id=\"f-nodata\" data-param=\"nodata\" data-default=\"204\">\n\
                 <option value=\"204\" selected>204 No Content</option>\n\
                 <option value=\"404\">404 Not Found</option>\n\
               </select>\n\
             </div>\n\
             {quakeml_group}\
           </div>\n\
         </fieldset>\n",
        render_time_fieldset(false, true),
        render_geo_fieldset(true),
    )
}

fn render_availability_fields(cfg: &FdsnwsConfig) -> String {
    let restricted_default = if cfg.services.availability_includerestricted_default {
        "true"
    } else {
        "false"
    };
    let restricted_checked = if cfg.services.availability_includerestricted_default {
        " checked"
    } else {
        ""
    };
    let merge_group = render_group_field(
        "grp-merge",
        "merge",
        true,
        "<div class=\"check-stack\">\n\
           <label class=\"check-row\"><input type=\"checkbox\" data-param=\"merge\" data-multi=\"merge\" value=\"samplerate\"><span>samplerate</span></label>\n\
           <label class=\"check-row\"><input type=\"checkbox\" data-param=\"merge\" data-multi=\"merge\" value=\"quality\"><span>quality</span></label>\n\
           <label id=\"merge-overlap-wrap\" class=\"check-row\"><input type=\"checkbox\" data-param=\"merge\" data-multi=\"merge\" value=\"overlap\"><span>overlap (query only)</span></label>\n\
         </div>",
    );
    let restricted_group = render_group_field(
        "grp-includerestricted",
        "includerestricted",
        false,
        &format!(
            "<label class=\"check-row\"><input type=\"checkbox\" data-param=\"includerestricted\" data-default=\"{restricted_default}\" value=\"true\"{restricted_checked}><span>Include restricted</span></label>"
        ),
    );
    let show_group = "<div class=\"field avail-query-only\" role=\"group\" aria-labelledby=\"grp-show\">\n\
                        <span id=\"grp-show\" class=\"field-group-label\">show</span>\n\
                        <label class=\"check-row\"><input type=\"checkbox\" data-param=\"show\" value=\"latestupdate\"><span>latestupdate</span></label>\n\
                      </div>\n";
    let exclude_group = "<div class=\"field avail-query-only\" role=\"group\" aria-labelledby=\"grp-excludetoolarge\">\n\
                           <span id=\"grp-excludetoolarge\" class=\"field-group-label\">excludetoolarge</span>\n\
                           <label class=\"check-row\"><input type=\"checkbox\" data-param=\"excludetoolarge\" data-default=\"true\" value=\"true\" checked><span>Exclude oversized streams</span></label>\n\
                         </div>\n";

    format!(
        "<fieldset>\n\
           <legend>Endpoint Mode (query vs extent, public vs auth)</legend>\n\
           <div class=\"choice-group choice-group--4\" role=\"radiogroup\" aria-label=\"Availability endpoint mode\">\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"endpoint-mode\" value=\"query\" checked><span><code>query</code></span></label>\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"endpoint-mode\" value=\"queryauth\"><span><code>queryauth</code></span></label>\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"endpoint-mode\" value=\"extent\"><span><code>extent</code></span></label>\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"endpoint-mode\" value=\"extentauth\"><span><code>extentauth</code></span></label>\n\
           </div>\n\
         </fieldset>\n\
         {}\n\
         {}\n\
         <fieldset>\n\
           <legend>Filtering, Merging &amp; Output</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field\"><label for=\"f-quality\">quality (D,R,Q,M,*)</label><input id=\"f-quality\" type=\"text\" data-param=\"quality\" placeholder=\"D,M\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             <div class=\"field avail-query-only\">\n\
               <label for=\"f-mergegaps\">mergegaps (seconds)</label>\n\
               <input id=\"f-mergegaps\" type=\"text\" inputmode=\"decimal\" data-param=\"mergegaps\" data-default=\"0.0\" placeholder=\"0.0\" spellcheck=\"false\" autocomplete=\"off\">\n\
             </div>\n\
             <div class=\"field\">\n\
               <label for=\"f-orderby\">orderby</label>\n\
               <select id=\"f-orderby\" data-param=\"orderby\" data-default=\"nslc_time_quality_samplerate\">\n\
                 <option value=\"nslc_time_quality_samplerate\" selected>nslc_time_quality_samplerate</option>\n\
                 <option value=\"latestupdate\">latestupdate</option>\n\
                 <option value=\"latestupdate_desc\">latestupdate_desc</option>\n\
                 <option value=\"timespancount\">timespancount</option>\n\
                 <option value=\"timespancount_desc\">timespancount_desc</option>\n\
               </select>\n\
             </div>\n\
             <div class=\"field\"><label for=\"f-limit\">limit</label><input id=\"f-limit\" type=\"text\" inputmode=\"numeric\" data-param=\"limit\" placeholder=\"1000\" spellcheck=\"false\" autocomplete=\"off\"></div>\n\
             {restricted_group}\
             {show_group}\
             {exclude_group}\
             <div class=\"field\">\n\
               <label for=\"f-format\">format</label>\n\
               <select id=\"f-format\" data-param=\"format\" data-default=\"text\">\n\
                 <option value=\"text\" selected>text</option>\n\
                 <option value=\"geocsv\">geocsv</option>\n\
                 <option value=\"json\">json</option>\n\
                 <option value=\"request\">request</option>\n\
               </select>\n\
             </div>\n\
             <div class=\"field\">\n\
               <label for=\"f-nodata\">nodata</label>\n\
               <select id=\"f-nodata\" data-param=\"nodata\" data-default=\"204\">\n\
                 <option value=\"204\" selected>204 No Content</option>\n\
                 <option value=\"404\">404 Not Found</option>\n\
               </select>\n\
             </div>\n\
             {merge_group}\
           </div>\n\
         </fieldset>\n",
        render_stream_fieldset(),
        render_time_fieldset(false, false),
    )
}
