use std::fmt::Write as _;

use crate::config::FdsnwsConfig;
use crate::ui::UiService;

const BASE_CSS: &str = r#"
:root {
  --bg: #f6f7f9;
  --surface: #ffffff;
  --surface-alt: #f0f3f7;
  --border: #d5dce4;
  --text: #16202a;
  --muted: #526273;
  --accent: #0c5aa6;
  --accent-hover: #094580;
  --code-bg: #eef2f6;
  --warn-bg: #fff8e6;
  --warn-border: #e0b94b;
}
* { box-sizing: border-box; }
body {
  margin: 0;
  padding: 0;
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
  background: var(--bg);
  color: var(--text);
  line-height: 1.5;
}
header {
  background: var(--surface);
  border-bottom: 1px solid var(--border);
  padding: 1rem 1.5rem;
}
.header-inner {
  max-width: 1080px;
  margin: 0 auto;
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  justify-content: space-between;
  gap: 0.75rem;
}
.brand { font-size: 1.15rem; font-weight: 700; color: var(--text); text-decoration: none; }
.meta { font-size: 0.85rem; color: var(--muted); }
nav.crumbs {
  font-size: 0.875rem;
  color: var(--muted);
  display: flex;
  gap: 0.5rem;
  flex-wrap: wrap;
}
nav.crumbs a { color: var(--accent); text-decoration: none; }
nav.crumbs a:hover { text-decoration: underline; }
main {
  max-width: 1080px;
  margin: 1.5rem auto;
  padding: 0 1.5rem 2.5rem;
}
h1 { font-size: 1.5rem; margin: 0 0 0.5rem; }
h2 { font-size: 1.1rem; margin: 1.5rem 0 0.65rem; }
p.lead { color: var(--muted); margin-top: 0; }
.grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
  gap: 1rem;
  margin-top: 1rem;
}
.card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 1rem 1.15rem;
}
.card h3 { margin: 0 0 0.35rem; font-size: 1.05rem; }
.card p { margin: 0 0 0.75rem; font-size: 0.9rem; color: var(--muted); }
.badge {
  display: inline-block;
  font-size: 0.75rem;
  font-weight: 600;
  padding: 0.1rem 0.45rem;
  border-radius: 4px;
  background: var(--surface-alt);
  border: 1px solid var(--border);
  color: var(--text);
  margin-left: 0.35rem;
}
.links { display: flex; flex-wrap: wrap; gap: 0.5rem; }
a.btn, button.btn {
  display: inline-block;
  font-size: 0.85rem;
  font-weight: 600;
  padding: 0.4rem 0.75rem;
  border-radius: 4px;
  border: 1px solid var(--border);
  background: var(--surface);
  color: var(--text);
  text-decoration: none;
  cursor: pointer;
}
a.btn.primary, button.btn.primary {
  background: var(--accent);
  border-color: var(--accent);
  color: #ffffff;
}
a.btn.primary:hover, button.btn.primary:hover {
  background: var(--accent-hover);
  border-color: var(--accent-hover);
}
a.btn:hover, button.btn:hover { background: var(--surface-alt); }
table.kv {
  width: 100%;
  border-collapse: collapse;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 6px;
  overflow: hidden;
  font-size: 0.9rem;
}
table.kv th, table.kv td {
  text-align: left;
  padding: 0.55rem 0.8rem;
  border-bottom: 1px solid var(--border);
  vertical-align: top;
}
table.kv th { width: 220px; background: var(--surface-alt); font-weight: 600; }
code, pre {
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 0.85rem;
}
code { background: var(--code-bg); padding: 0.1rem 0.35rem; border-radius: 3px; }
pre.output {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 0.85rem;
  max-height: 360px;
  overflow: auto;
  white-space: pre-wrap;
  word-break: break-word;
}
.url-bar {
  position: sticky;
  top: 0;
  z-index: 10;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 0.85rem 1rem;
  margin-bottom: 1rem;
}
.url-preview {
  display: block;
  width: 100%;
  padding: 0.55rem 0.7rem;
  margin: 0.45rem 0 0.65rem;
  background: var(--code-bg);
  border: 1px solid var(--border);
  border-radius: 4px;
  word-break: break-all;
}
.form-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: 0.8rem;
}
fieldset {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 0.9rem 1rem;
  margin: 0 0 1rem;
}
legend {
  font-weight: 700;
  font-size: 0.95rem;
  padding: 0 0.35rem;
}
.field { display: flex; flex-direction: column; gap: 0.25rem; }
.field label { font-size: 0.82rem; font-weight: 600; color: var(--text); }
.field input[type="text"],
.field input[type="number"],
.field select {
  padding: 0.42rem 0.55rem;
  border: 1px solid var(--border);
  border-radius: 4px;
  font-size: 0.88rem;
  background: #ffffff;
  color: var(--text);
}
.field input:disabled, .field select:disabled {
  background: var(--surface-alt);
  color: var(--muted);
}
.check-row {
  display: flex;
  align-items: center;
  gap: 0.45rem;
  font-size: 0.88rem;
  padding-top: 0.35rem;
}
.hint { font-size: 0.78rem; color: var(--muted); }
.notice {
  background: var(--warn-bg);
  border: 1px solid var(--warn-border);
  border-radius: 4px;
  padding: 0.55rem 0.75rem;
  font-size: 0.84rem;
  margin-bottom: 0.75rem;
}
.hidden { display: none; }
"#;

const BUILDER_JS: &str = r#"
(function() {
  var root = document.getElementById("fdsn-builder");
  if (!root) return;

  var baseUrl = root.getAttribute("data-base-url") || "";
  var servicePrefix = root.getAttribute("data-service-prefix") || "";
  var serviceKind = root.getAttribute("data-service-kind") || "";
  var defaultEndpoint = root.getAttribute("data-default-endpoint") || "query";

  var urlEl = document.getElementById("built-url");
  var openBtn = document.getElementById("open-url-btn");
  var copyBtn = document.getElementById("copy-url-btn");
  var fetchBtn = document.getElementById("fetch-url-btn");
  var resetBtn = document.getElementById("reset-btn");
  var previewMeta = document.getElementById("preview-meta");
  var previewOut = document.getElementById("preview-output");

  function activeEndpoint() {
    var radios = root.querySelectorAll('input[name="endpoint-mode"]');
    for (var i = 0; i < radios.length; i++) {
      if (radios[i].checked) return radios[i].value;
    }
    var authBox = document.getElementById("use-auth-endpoint");
    if (authBox && authBox.checked) return "queryauth";
    return defaultEndpoint;
  }

  function syncAvailabilityVisibility() {
    if (serviceKind !== "availability") return;
    var ep = activeEndpoint();
    var isQuery = ep === "query" || ep === "queryauth";
    var qOnly = root.querySelectorAll(".avail-query-only");
    for (var i = 0; i < qOnly.length; i++) {
      qOnly[i].classList.toggle("hidden", !isQuery);
    }
    var overlapOpt = document.getElementById("merge-overlap-wrap");
    if (overlapOpt) overlapOpt.classList.toggle("hidden", !isQuery);
  }

  function syncGeoVisibility() {
    var modeSel = root.querySelector('input[name="geo-mode"]:checked');
    var mode = modeSel ? modeSel.value : "none";
    var boxFs = document.getElementById("geo-box-fields");
    var radFs = document.getElementById("geo-circle-fields");
    if (boxFs) boxFs.classList.toggle("hidden", mode !== "box");
    if (radFs) radFs.classList.toggle("hidden", mode !== "circle");
  }

  function syncEventIdMutualExclusion() {
    if (serviceKind !== "event") return;
    var evInput = root.querySelector('[data-param="eventid"]');
    var hasEv = evInput && evInput.value.trim().length > 0;
    var filterEls = root.querySelectorAll("[data-event-filter]");
    for (var i = 0; i < filterEls.length; i++) {
      filterEls[i].disabled = hasEv;
    }
    var notice = document.getElementById("eventid-notice");
    if (notice) notice.classList.toggle("hidden", !hasEv);
  }

  function collectParams() {
    var params = [];
    var inputs = root.querySelectorAll("[data-param]");
    var mergeChecked = [];

    for (var i = 0; i < inputs.length; i++) {
      var el = inputs[i];
      if (el.disabled) continue;
      if (el.closest(".hidden")) continue;

      var name = el.getAttribute("data-param");
      var defVal = el.getAttribute("data-default");

      if (el.type === "checkbox") {
        if (el.getAttribute("data-multi") === "merge") {
          if (el.checked) mergeChecked.push(el.value);
          continue;
        }
        if (el.checked) {
          var checkedVal = el.value || "true";
          if (defVal === null || checkedVal !== defVal) {
            params.push([name, checkedVal]);
          }
        } else if (defVal === "true") {
          params.push([name, "false"]);
        }
        continue;
      }

      var val = (el.value || "").trim();
      if (!val) continue;
      if (defVal !== null && val === defVal) continue;

      if (el.getAttribute("data-repeat") === "csv-keys") {
        var parts = val.split(",");
        for (var j = 0; j < parts.length; j++) {
          var part = parts[j].trim();
          if (part) params.push([name, part]);
        }
      } else {
        params.push([name, val]);
      }
    }

    if (mergeChecked.length > 0) {
      params.push(["merge", mergeChecked.join(",")]);
    }

    return params;
  }

  function buildUrl() {
    syncAvailabilityVisibility();
    syncGeoVisibility();
    syncEventIdMutualExclusion();

    var endpoint = activeEndpoint();
    var path = baseUrl + servicePrefix + "/" + endpoint;
    var pairs = collectParams();
    if (pairs.length === 0) return path;

    var qs = pairs.map(function(p) {
      return encodeURIComponent(p[0]) + "=" + encodeURIComponent(p[1]);
    }).join("&");
    return path + "?" + qs;
  }

  function updateUrl() {
    var url = buildUrl();
    if (urlEl) urlEl.textContent = url;
    if (openBtn) openBtn.setAttribute("href", url);
  }

  root.addEventListener("input", updateUrl);
  root.addEventListener("change", updateUrl);

  if (copyBtn) {
    copyBtn.addEventListener("click", function() {
      var text = urlEl ? urlEl.textContent : "";
      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).then(function() {
          copyBtn.textContent = "Copied";
          setTimeout(function() { copyBtn.textContent = "Copy URL"; }, 1200);
        });
      }
    });
  }

  if (resetBtn) {
    resetBtn.addEventListener("click", function() {
      var form = document.getElementById("builder-form");
      if (form) form.reset();
      updateUrl();
      if (previewMeta) previewMeta.textContent = "";
      if (previewOut) previewOut.textContent = "";
    });
  }

  if (fetchBtn) {
    fetchBtn.addEventListener("click", function() {
      var url = buildUrl();
      if (previewMeta) previewMeta.textContent = "Fetching...";
      if (previewOut) previewOut.textContent = "";
      fetch(url).then(function(resp) {
        var ct = resp.headers.get("content-type") || "(none)";
        if (previewMeta) {
          previewMeta.textContent = "HTTP " + resp.status + " " + resp.statusText + " | Content-Type: " + ct;
        }
        if (resp.status === 204) {
          if (previewOut) previewOut.textContent = "(204 No Content - empty body)";
          return null;
        }
        if (ct.indexOf("mseed") !== -1 || ct.indexOf("octet-stream") !== -1) {
          return resp.arrayBuffer().then(function(buf) {
            if (previewOut) {
              previewOut.textContent = "Binary waveform payload received: " + buf.byteLength + " bytes. Use Open URL to download.";
            }
          });
        }
        return resp.text().then(function(txt) {
          if (previewOut) previewOut.textContent = txt.slice(0, 65536);
        });
      }).catch(function(err) {
        if (previewMeta) previewMeta.textContent = "Request error: " + err;
      });
    });
  }

  var lookupBtn = document.getElementById("event-lookup-btn");
  if (lookupBtn) {
    lookupBtn.addEventListener("click", function() {
      var evIdEl = document.getElementById("lookup-event-id");
      var beforeEl = document.getElementById("lookup-mins-before");
      var afterEl = document.getElementById("lookup-mins-after");
      var statusEl = document.getElementById("lookup-status");
      var startEl = root.querySelector('[data-param="starttime"]');
      var endEl = root.querySelector('[data-param="endtime"]');

      var evId = evIdEl ? evIdEl.value.trim() : "";
      if (!evId) {
        if (statusEl) statusEl.textContent = "Enter an eventid first.";
        return;
      }
      var minsBefore = parseFloat(beforeEl ? beforeEl.value : "2") || 0;
      var minsAfter = parseFloat(afterEl ? afterEl.value : "10") || 0;
      var lookupUrl = baseUrl + "/fdsnws/event/1/query?eventid=" + encodeURIComponent(evId) + "&format=text&nodata=404";
      if (statusEl) statusEl.textContent = "Looking up event...";

      fetch(lookupUrl).then(function(resp) {
        if (!resp.ok) throw new Error("HTTP " + resp.status);
        return resp.text();
      }).then(function(txt) {
        var lines = txt.trim().split(/\r?\n/);
        if (lines.length < 2) throw new Error("No event row returned");
        var cols = lines[1].split("|");
        if (cols.length < 2) throw new Error("Unexpected event text row");
        var isoStr = cols[1].trim();
        isoStr = isoStr.replace(/(\.\d{3})\d+/, "$1");
        if (isoStr.charAt(isoStr.length - 1) !== "Z") isoStr += "Z";
        var ms = Date.parse(isoStr);
        if (isNaN(ms)) throw new Error("Unparseable origin time: " + cols[1]);
        var tStart = new Date(ms - minsBefore * 60000).toISOString().replace(/\.\d{3}Z$/, "Z");
        var tEnd = new Date(ms + minsAfter * 60000).toISOString().replace(/\.\d{3}Z$/, "Z");
        if (startEl) startEl.value = tStart;
        if (endEl) endEl.value = tEnd;
        if (statusEl) statusEl.textContent = "Origin " + cols[1] + " applied.";
        updateUrl();
      }).catch(function(err) {
        if (statusEl) statusEl.textContent = "Lookup failed: " + err.message;
      });
    });
  }

  updateUrl();
})();
"#;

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

fn render_page_shell(
    title: &str,
    header_subtitle: &str,
    brand_href: &str,
    breadcrumbs: &str,
    body_html: &str,
    include_builder_js: bool,
) -> String {
    let script_block = if include_builder_js {
        format!("<script>{BUILDER_JS}</script>")
    } else {
        String::new()
    };
    format!(
        "<!DOCTYPE html>\n\
<html lang=\"en\">\n\
<head>\n\
<meta charset=\"utf-8\">\n\
<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
<title>{}</title>\n\
<style>{BASE_CSS}</style>\n\
</head>\n\
<body>\n\
<header>\n\
  <div class=\"header-inner\">\n\
    <div>\n\
      <a class=\"brand\" href=\"{}\">SeedCrust FDSN Web Services</a>\n\
      <span class=\"meta\">{}</span>\n\
    </div>\n\
    <nav class=\"crumbs\">{breadcrumbs}</nav>\n\
  </div>\n\
</header>\n\
<main>\n\
{body_html}\n\
</main>\n\
{script_block}\n\
</body>\n\
</html>\n",
        escape_html(title),
        escape_html(brand_href),
        escape_html(header_subtitle),
    )
}

/// Render the root `/` landing page listing all enabled FDSN services and discovery descriptors.
pub fn render_root_index_html(cfg: &FdsnwsConfig, public_base: &str) -> String {
    let base = normalized_base(public_base);
    let mut cards = String::new();

    let services: &[(UiService, &str)] = &[
        (
            UiService::Dataselect,
            "Stream archival and real-time miniSEED waveform segments.",
        ),
        (
            UiService::Station,
            "Query StationXML 1.2 and pipe-delimited network, station, channel, and response metadata.",
        ),
        (
            UiService::Event,
            "Search QuakeML 1.2 seismic event catalogs, magnitudes, origins, and GeoJSON summaries.",
        ),
        (
            UiService::Availability,
            "Inspect contiguous waveform time spans and per-stream availability extents.",
        ),
        (
            UiService::ExtAvailability,
            "Legacy SeisComP-compatible availability alias mounted at /fdsnws/ext/availability/1/.",
        ),
    ];

    for (svc, desc) in services {
        if !svc.is_enabled(cfg) {
            continue;
        }
        let prefix = svc.path_prefix();
        let idx_url = escape_html(&service_url(&base, &format!("{prefix}/")));
        let builder_url = escape_html(&service_url(&base, &format!("{prefix}/builder")));
        let wadl_url = escape_html(&service_url(&base, &format!("{prefix}/application.wadl")));
        let ver_url = escape_html(&service_url(&base, &format!("{prefix}/version")));
        let _ = write!(
            cards,
            "<section class=\"card\">\n\
               <h3>{} <span class=\"badge\">v{}</span></h3>\n\
               <p>{}</p>\n\
               <div class=\"links\">\n\
                 <a class=\"btn primary\" href=\"{builder_url}\">Query Builder</a>\n\
                 <a class=\"btn\" href=\"{idx_url}\">Overview</a>\n\
                 <a class=\"btn\" href=\"{wadl_url}\">application.wadl</a>\n\
                 <a class=\"btn\" href=\"{ver_url}\">version</a>\n\
               </div>\n\
             </section>\n",
            escape_html(svc.title()),
            escape_html(svc.version()),
            escape_html(desc),
        );
    }

    let openapi_url = escape_html(&service_url(&base, "/openapi.json"));
    let health_url = escape_html(&service_url(&base, "/healthz"));
    let metrics_link = if cfg.metrics.prometheus_enabled {
        let m_url = escape_html(&service_url(&base, "/metrics"));
        format!(" <a class=\"btn\" href=\"{m_url}\">Prometheus /metrics</a>")
    } else {
        String::new()
    };

    let body = format!(
        "<h1>FDSN Web Services Index</h1>\n\
         <p class=\"lead\">Operator: {} ({}) | Base URL: <code>{}</code></p>\n\
         <div class=\"links\">\n\
           <a class=\"btn\" href=\"{openapi_url}\">OpenAPI 3.1 (/openapi.json)</a>\n\
           <a class=\"btn\" href=\"{health_url}\">Health (/healthz)</a>\n\
           {metrics_link}\n\
         </div>\n\
         <h2>Enabled Services</h2>\n\
         <div class=\"grid\">\n{cards}</div>\n",
        escape_html(&cfg.services.source),
        escape_html(&cfg.services.agency_id),
        escape_html(if base.is_empty() { "/" } else { &base }),
    );

    let brand_url = service_url(&base, "/");
    let crumbs = format!("<a href=\"{openapi_url}\">openapi.json</a>");
    render_page_shell(
        "SeedCrust FDSN Web Services",
        &format!("v{}", env!("CARGO_PKG_VERSION")),
        &brand_url,
        &crumbs,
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

    let builder_url = escape_html(&service_url(&base, &format!("{prefix}/builder")));
    let wadl_url = escape_html(&service_url(&base, &format!("{prefix}/application.wadl")));
    let ver_url = escape_html(&service_url(&base, &format!("{prefix}/version")));
    let root_url = escape_html(&service_url(&base, "/"));
    let openapi_url = escape_html(&service_url(&base, "/openapi.json"));

    let mut endpoint_rows = String::new();
    match service {
        UiService::Dataselect => {
            let q = escape_html(&service_url(&base, &format!("{prefix}/query")));
            let qa = escape_html(&service_url(&base, &format!("{prefix}/queryauth")));
            let _ = writeln!(
                endpoint_rows,
                "<tr><th>query</th><td><code>{q}</code> (GET, POST)</td></tr>\n\
                 <tr><th>queryauth</th><td><code>{qa}</code> (GET, POST; Digest/Bearer)</td></tr>"
            );
            if cfg.auth.eida_auth_enabled {
                let auth = escape_html(&service_url(&base, &format!("{prefix}/auth")));
                let _ = writeln!(
                    endpoint_rows,
                    "<tr><th>auth</th><td><code>{auth}</code> (POST EIDA token exchange)</td></tr>"
                );
            }
            let formats = if cfg.services.allow_miniseed3 {
                "miniseed, miniseed3"
            } else {
                "miniseed"
            };
            let _ = writeln!(
                endpoint_rows,
                "<tr><th>Formats</th><td><code>{formats}</code></td></tr>"
            );
        }
        UiService::Station => {
            let q = escape_html(&service_url(&base, &format!("{prefix}/query")));
            let _ = writeln!(
                endpoint_rows,
                "<tr><th>query</th><td><code>{q}</code> (GET, POST)</td></tr>\n\
                 <tr><th>Formats</th><td><code>xml</code> (StationXML 1.2), <code>text</code></td></tr>\n\
                 <tr><th>includerestricted default</th><td><code>{}</code></td></tr>",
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
                "<tr><th>query</th><td><code>{q}</code> (GET only)</td></tr>\n\
                 <tr><th>catalogs</th><td><a href=\"{cat}\"><code>{cat}</code></a></td></tr>\n\
                 <tr><th>contributors</th><td><a href=\"{con}\"><code>{con}</code></a></td></tr>\n\
                 <tr><th>Formats</th><td><code>{formats}</code></td></tr>"
            );
        }
        UiService::Availability | UiService::ExtAvailability => {
            let q = escape_html(&service_url(&base, &format!("{prefix}/query")));
            let qa = escape_html(&service_url(&base, &format!("{prefix}/queryauth")));
            let e = escape_html(&service_url(&base, &format!("{prefix}/extent")));
            let ea = escape_html(&service_url(&base, &format!("{prefix}/extentauth")));
            let _ = writeln!(
                endpoint_rows,
                "<tr><th>query / queryauth</th><td><code>{q}</code>, <code>{qa}</code> (GET, POST)</td></tr>\n\
                 <tr><th>extent / extentauth</th><td><code>{e}</code>, <code>{ea}</code> (GET, POST)</td></tr>\n\
                 <tr><th>Formats</th><td><code>text</code>, <code>geocsv</code>, <code>json</code>, <code>request</code></td></tr>\n\
                 <tr><th>includerestricted default</th><td><code>{}</code></td></tr>",
                cfg.services.availability_includerestricted_default
            );
        }
    }

    let body = format!(
        "<h1>{}</h1>\n\
         <p class=\"lead\">Service version <code>{}</code></p>\n\
         <div class=\"links\" style=\"margin-bottom: 1rem;\">\n\
           <a class=\"btn primary\" href=\"{builder_url}\">Open Interactive Query Builder</a>\n\
           <a class=\"btn\" href=\"{wadl_url}\">application.wadl</a>\n\
           <a class=\"btn\" href=\"{ver_url}\">version</a>\n\
           <a class=\"btn\" href=\"{openapi_url}\">openapi.json</a>\n\
         </div>\n\
         <table class=\"kv\">\n\
           {endpoint_rows}\n\
           <tr><th>Builder</th><td><a href=\"{builder_url}\"><code>{builder_url}</code></a></td></tr>\n\
           <tr><th>WADL</th><td><a href=\"{wadl_url}\"><code>{wadl_url}</code></a></td></tr>\n\
           <tr><th>Version</th><td><a href=\"{ver_url}\"><code>{ver_url}</code></a></td></tr>\n\
         </table>\n",
        escape_html(service.title()),
        escape_html(service.version()),
    );

    let brand_url = service_url(&base, "/");
    let crumbs = format!(
        "<a href=\"{root_url}\">Index</a> / <span>{}</span>",
        escape_html(service.slug())
    );
    render_page_shell(
        &format!("{} - Overview", service.title()),
        &format!("v{}", service.version()),
        &brand_url,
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
        "<fieldset>\n\
           <legend>Event Time Window Lookup (optional)</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field\">\n\
               <label for=\"lookup-event-id\">Event ID</label>\n\
               <input id=\"lookup-event-id\" type=\"text\" placeholder=\"smi:... or event publicID\">\n\
             </div>\n\
             <div class=\"field\">\n\
               <label for=\"lookup-mins-before\">Minutes before origin</label>\n\
               <input id=\"lookup-mins-before\" type=\"number\" step=\"any\" value=\"2\">\n\
             </div>\n\
             <div class=\"field\">\n\
               <label for=\"lookup-mins-after\">Minutes after origin</label>\n\
               <input id=\"lookup-mins-after\" type=\"number\" step=\"any\" value=\"10\">\n\
             </div>\n\
           </div>\n\
           <div class=\"links\" style=\"margin-top:0.65rem;align-items:center;\">\n\
             <button type=\"button\" class=\"btn\" id=\"event-lookup-btn\">Fill Start/End from Event</button>\n\
             <span id=\"lookup-status\" class=\"hint\"></span>\n\
           </div>\n\
         </fieldset>\n"
    } else {
        ""
    };

    let body = format!(
        "<h1>{} Query Builder</h1>\n\
         <div id=\"fdsn-builder\" data-base-url=\"{}\" data-service-prefix=\"{}\" data-service-kind=\"{kind}\" data-default-endpoint=\"query\">\n\
           <div class=\"url-bar\">\n\
             <div style=\"font-size:0.82rem;font-weight:700;color:var(--muted);\">Live GET Request URL</div>\n\
             <code id=\"built-url\" class=\"url-preview\"></code>\n\
             <div class=\"links\">\n\
               <a id=\"open-url-btn\" class=\"btn primary\" href=\"#\" target=\"_blank\" rel=\"noopener\">Open URL</a>\n\
               <button type=\"button\" id=\"copy-url-btn\" class=\"btn\">Copy URL</button>\n\
               <button type=\"button\" id=\"fetch-url-btn\" class=\"btn\">Fetch Preview</button>\n\
               <button type=\"button\" id=\"reset-btn\" class=\"btn\">Reset</button>\n\
               <a class=\"btn\" href=\"{wadl_url}\">application.wadl</a>\n\
             </div>\n\
           </div>\n\
           <form id=\"builder-form\" onsubmit=\"return false;\">\n\
             {event_lookup_html}\n\
             {form_fields}\n\
           </form>\n\
           <div id=\"preview-meta\" class=\"hint\" style=\"margin-top:0.5rem;\"></div>\n\
           <pre id=\"preview-output\" class=\"output\"></pre>\n\
         </div>\n",
        escape_html(service.title()),
        escape_html(&base),
        escape_html(prefix),
    );

    let brand_url = service_url(&base, "/");
    let crumbs = format!(
        "<a href=\"{root_url}\">Index</a> / <a href=\"{svc_url}\">{}</a> / <span>builder</span>",
        escape_html(service.slug())
    );
    render_page_shell(
        &format!("{} - Query Builder", service.title()),
        &format!("v{}", service.version()),
        &brand_url,
        &crumbs,
        &body,
        true,
    )
}

fn render_stream_fieldset(include_event_filter_attr: bool) -> String {
    let _ = include_event_filter_attr;
    "<fieldset>\n\
       <legend>Streams (wildcards * and ?, comma-separated)</legend>\n\
       <div class=\"form-grid\">\n\
         <div class=\"field\"><label for=\"f-net\">Network (net)</label><input id=\"f-net\" type=\"text\" data-param=\"network\" placeholder=\"IU,GE\"></div>\n\
         <div class=\"field\"><label for=\"f-sta\">Station (sta)</label><input id=\"f-sta\" type=\"text\" data-param=\"station\" placeholder=\"ANMO,B*\"></div>\n\
         <div class=\"field\"><label for=\"f-loc\">Location (loc)</label><input id=\"f-loc\" type=\"text\" data-param=\"location\" placeholder=\"00,--\"></div>\n\
         <div class=\"field\"><label for=\"f-cha\">Channel (cha)</label><input id=\"f-cha\" type=\"text\" data-param=\"channel\" placeholder=\"BH?\"></div>\n\
       </div>\n\
     </fieldset>\n"
        .to_string()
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
            "<div class=\"field\"><label for=\"f-sb\">startbefore</label><input id=\"f-sb\" type=\"text\" data-param=\"startbefore\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\"></div>\n\
             <div class=\"field\"><label for=\"f-sa\">startafter</label><input id=\"f-sa\" type=\"text\" data-param=\"startafter\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\"></div>\n\
             <div class=\"field\"><label for=\"f-eb\">endbefore</label><input id=\"f-eb\" type=\"text\" data-param=\"endbefore\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\"></div>\n\
             <div class=\"field\"><label for=\"f-ea\">endafter</label><input id=\"f-ea\" type=\"text\" data-param=\"endafter\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\"></div>\n\
             <div class=\"field\"><label for=\"f-ua\">updatedafter</label><input id=\"f-ua\" type=\"text\" data-param=\"updatedafter\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\"></div>\n",
        );
    } else if is_event {
        extra.push_str(
            "<div class=\"field\"><label for=\"f-ua\">updatedafter</label><input id=\"f-ua\" type=\"text\" data-param=\"updatedafter\" data-event-filter=\"1\" placeholder=\"YYYY-MM-DDTHH:MM:SSZ\"></div>\n",
        );
    }
    format!(
        "<fieldset>\n\
           <legend>Time Range (ISO 8601 UTC)</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field\"><label for=\"f-start\">starttime</label><input id=\"f-start\" type=\"text\" data-param=\"starttime\"{attr} placeholder=\"2024-01-01T00:00:00Z\"></div>\n\
             <div class=\"field\"><label for=\"f-end\">endtime</label><input id=\"f-end\" type=\"text\" data-param=\"endtime\"{attr} placeholder=\"2024-01-02T00:00:00Z\"></div>\n\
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
           <div class=\"links\" style=\"margin-bottom:0.75rem;\">\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"geo-mode\" value=\"none\"{attr} checked> None</label>\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"geo-mode\" value=\"box\"{attr}> Bounding Box</label>\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"geo-mode\" value=\"circle\"{attr}> Radial Circle</label>\n\
           </div>\n\
           <div id=\"geo-box-fields\" class=\"form-grid hidden\">\n\
             <div class=\"field\"><label for=\"f-minlat\">minlatitude</label><input id=\"f-minlat\" type=\"text\" data-param=\"minlatitude\"{attr} placeholder=\"-90\"></div>\n\
             <div class=\"field\"><label for=\"f-maxlat\">maxlatitude</label><input id=\"f-maxlat\" type=\"text\" data-param=\"maxlatitude\"{attr} placeholder=\"90\"></div>\n\
             <div class=\"field\"><label for=\"f-minlon\">minlongitude</label><input id=\"f-minlon\" type=\"text\" data-param=\"minlongitude\"{attr} placeholder=\"-180\"></div>\n\
             <div class=\"field\"><label for=\"f-maxlon\">maxlongitude</label><input id=\"f-maxlon\" type=\"text\" data-param=\"maxlongitude\"{attr} placeholder=\"180\"></div>\n\
           </div>\n\
           <div id=\"geo-circle-fields\" class=\"form-grid hidden\">\n\
             <div class=\"field\"><label for=\"f-lat\">latitude</label><input id=\"f-lat\" type=\"text\" data-param=\"latitude\"{attr} placeholder=\"0.0\"></div>\n\
             <div class=\"field\"><label for=\"f-lon\">longitude</label><input id=\"f-lon\" type=\"text\" data-param=\"longitude\"{attr} placeholder=\"0.0\"></div>\n\
             <div class=\"field\"><label for=\"f-minr\">minradius (deg)</label><input id=\"f-minr\" type=\"text\" data-param=\"minradius\"{attr} placeholder=\"0.0\"></div>\n\
             <div class=\"field\"><label for=\"f-maxr\">maxradius (deg)</label><input id=\"f-maxr\" type=\"text\" data-param=\"maxradius\"{attr} placeholder=\"10.0\"></div>\n\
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
    format!(
        "<fieldset>\n\
           <legend>Endpoint &amp; Output</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field\">\n\
               <label>Authentication Endpoint</label>\n\
               <label class=\"check-row\"><input id=\"use-auth-endpoint\" type=\"checkbox\"> Use <code>queryauth</code> (restricted streams)</label>\n\
             </div>\n\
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
               <input id=\"f-minlen\" type=\"text\" data-param=\"minimumlength\" data-default=\"0.0\" value=\"0.0\">\n\
             </div>\n\
             <div class=\"field\">\n\
               <label>longestonly</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"longestonly\" data-default=\"false\" value=\"true\"> Longest continuous segment only</label>\n\
             </div>\n\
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
        render_stream_fieldset(false),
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
    let avail_fields = if cfg.services.availability {
        "<div class=\"field\">\n\
           <label>includeavailability</label>\n\
           <label class=\"check-row\"><input type=\"checkbox\" data-param=\"includeavailability\" data-default=\"false\" value=\"true\"> Include DataAvailability</label>\n\
         </div>\n\
         <div class=\"field\">\n\
           <label>matchtimeseries</label>\n\
           <label class=\"check-row\"><input type=\"checkbox\" data-param=\"matchtimeseries\" data-default=\"false\" value=\"true\"> Match timeseries extent</label>\n\
         </div>\n"
    } else {
        ""
    };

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
             <div class=\"field\">\n\
               <label>includerestricted</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"includerestricted\" data-default=\"{restricted_default}\" value=\"true\"{restricted_checked}> Include restricted metadata</label>\n\
             </div>\n\
             {avail_fields}\n\
             <div class=\"field\">\n\
               <label for=\"f-format\">format</label>\n\
               <select id=\"f-format\" data-param=\"format\" data-default=\"xml\">\n\
                 <option value=\"xml\" selected>xml (StationXML 1.2)</option>\n\
                 <option value=\"text\">text</option>\n\
               </select>\n\
             </div>\n\
             <div class=\"field\">\n\
               <label>formatted</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"formatted\" data-default=\"false\" value=\"true\"> Pretty-print XML</label>\n\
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
         {}\n\
         {}\n",
        render_stream_fieldset(false),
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
    format!(
        "<fieldset>\n\
           <legend>Event Identifier (mutually exclusive with search filters)</legend>\n\
           <div id=\"eventid-notice\" class=\"notice hidden\">eventid is set: filter parameters below are disabled per FDSN fdsnws-event v1.2 strict mutual exclusion.</div>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field\">\n\
               <label for=\"f-eventid\">eventid (comma-separated generates repeated keys)</label>\n\
               <input id=\"f-eventid\" type=\"text\" data-param=\"eventid\" data-repeat=\"csv-keys\" placeholder=\"smi:org.example/event/1\">\n\
             </div>\n\
           </div>\n\
         </fieldset>\n\
         {}\n\
         {}\n\
         <fieldset>\n\
           <legend>Depth, Magnitude, Catalog &amp; Type</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field\"><label for=\"f-mindepth\">mindepth (km)</label><input id=\"f-mindepth\" type=\"text\" data-param=\"mindepth\" data-event-filter=\"1\" placeholder=\"0\"></div>\n\
             <div class=\"field\"><label for=\"f-maxdepth\">maxdepth (km)</label><input id=\"f-maxdepth\" type=\"text\" data-param=\"maxdepth\" data-event-filter=\"1\" placeholder=\"700\"></div>\n\
             <div class=\"field\"><label for=\"f-minmag\">minmagnitude</label><input id=\"f-minmag\" type=\"text\" data-param=\"minmagnitude\" data-event-filter=\"1\" placeholder=\"3.0\"></div>\n\
             <div class=\"field\"><label for=\"f-maxmag\">maxmagnitude</label><input id=\"f-maxmag\" type=\"text\" data-param=\"maxmagnitude\" data-event-filter=\"1\" placeholder=\"9.5\"></div>\n\
             <div class=\"field\"><label for=\"f-magtype\">magnitudetype</label><input id=\"f-magtype\" type=\"text\" data-param=\"magnitudetype\" data-event-filter=\"1\" placeholder=\"Mw\"></div>\n\
             <div class=\"field\"><label for=\"f-evtype\">eventtype</label><input id=\"f-evtype\" type=\"text\" data-param=\"eventtype\" data-event-filter=\"1\" placeholder=\"earthquake,quarry blast\"></div>\n\
             <div class=\"field\"><label for=\"f-catalog\">catalog</label><input id=\"f-catalog\" type=\"text\" data-param=\"catalog\" data-repeat=\"csv-keys\" data-event-filter=\"1\" placeholder=\"GFZ\"></div>\n\
             <div class=\"field\"><label for=\"f-contrib\">contributor</label><input id=\"f-contrib\" type=\"text\" data-param=\"contributor\" data-repeat=\"csv-keys\" data-event-filter=\"1\" placeholder=\"GFZ\"></div>\n\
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
             <div class=\"field\"><label for=\"f-limit\">limit</label><input id=\"f-limit\" type=\"text\" data-param=\"limit\" data-event-filter=\"1\" placeholder=\"100\"></div>\n\
             <div class=\"field\"><label for=\"f-offset\">offset (1-based)</label><input id=\"f-offset\" type=\"text\" data-param=\"offset\" data-default=\"1\" data-event-filter=\"1\" value=\"1\"></div>\n\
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
             <div class=\"field\">\n\
               <label>QuakeML Options</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"includeallorigins\" data-default=\"false\" value=\"true\"> includeallorigins</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"includeallmagnitudes\" data-default=\"false\" value=\"true\"> includeallmagnitudes</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"includearrivals\" data-default=\"false\" value=\"true\"> includearrivals</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"formatted\" data-default=\"false\" value=\"true\"> formatted (pretty XML)</label>\n\
             </div>\n\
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
    format!(
        "<fieldset>\n\
           <legend>Endpoint Mode (query vs extent, public vs auth)</legend>\n\
           <div class=\"links\">\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"endpoint-mode\" value=\"query\" checked> <code>query</code></label>\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"endpoint-mode\" value=\"queryauth\"> <code>queryauth</code></label>\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"endpoint-mode\" value=\"extent\"> <code>extent</code></label>\n\
             <label class=\"check-row\"><input type=\"radio\" name=\"endpoint-mode\" value=\"extentauth\"> <code>extentauth</code></label>\n\
           </div>\n\
         </fieldset>\n\
         {}\n\
         {}\n\
         <fieldset>\n\
           <legend>Filtering, Merging &amp; Output</legend>\n\
           <div class=\"form-grid\">\n\
             <div class=\"field\"><label for=\"f-quality\">quality (D,R,Q,M,*)</label><input id=\"f-quality\" type=\"text\" data-param=\"quality\" placeholder=\"D,M\"></div>\n\
             <div class=\"field\">\n\
               <label>merge</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"merge\" data-multi=\"merge\" value=\"samplerate\"> samplerate</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"merge\" data-multi=\"merge\" value=\"quality\"> quality</label>\n\
               <label id=\"merge-overlap-wrap\" class=\"check-row\"><input type=\"checkbox\" data-param=\"merge\" data-multi=\"merge\" value=\"overlap\"> overlap (query only)</label>\n\
             </div>\n\
             <div class=\"field avail-query-only\">\n\
               <label for=\"f-mergegaps\">mergegaps (seconds)</label>\n\
               <input id=\"f-mergegaps\" type=\"text\" data-param=\"mergegaps\" data-default=\"0.0\" placeholder=\"0.0\">\n\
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
             <div class=\"field\"><label for=\"f-limit\">limit</label><input id=\"f-limit\" type=\"text\" data-param=\"limit\" placeholder=\"1000\"></div>\n\
             <div class=\"field\">\n\
               <label>includerestricted</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"includerestricted\" data-default=\"{restricted_default}\" value=\"true\"{restricted_checked}> Include restricted</label>\n\
             </div>\n\
             <div class=\"field avail-query-only\">\n\
               <label>show</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"show\" value=\"latestupdate\"> latestupdate</label>\n\
             </div>\n\
             <div class=\"field avail-query-only\">\n\
               <label>excludetoolarge</label>\n\
               <label class=\"check-row\"><input type=\"checkbox\" data-param=\"excludetoolarge\" data-default=\"true\" value=\"true\" checked> Exclude oversized streams</label>\n\
             </div>\n\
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
           </div>\n\
         </fieldset>\n",
        render_stream_fieldset(false),
        render_time_fieldset(false, false),
    )
}
