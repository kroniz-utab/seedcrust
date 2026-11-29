/// Synchronous FOUC-prevention script that applies the resolved theme before `<style>` loads.
pub(super) const THEME_INIT_JS: &str = r#"
(function() {
  var stored = null;
  try {
    stored = localStorage.getItem("crust_fdsnws_theme");
  } catch (_) {}
  var resolved = (stored === "dark" || stored === "light")
    ? stored
    : (window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
  document.documentElement.setAttribute("data-theme", resolved);
})();
"#;

/// Shared UI shell script for live-region announcements and theme toggling.
pub(super) const SHELL_JS: &str = r#"
(function() {
  var announceSeq = 0;

  window.__crustAnnounce = function(msg) {
    var live = document.getElementById("live-status");
    if (!live) return;
    announceSeq += 1;
    var seq = announceSeq;
    var text = msg == null ? "" : String(msg);
    live.textContent = "";
    var write = function() {
      if (seq !== announceSeq) return;
      live.textContent = text;
    };
    if (typeof window.requestAnimationFrame === "function") {
      window.requestAnimationFrame(write);
    } else {
      window.setTimeout(write, 16);
    }
  };

  var toggleBtn = document.getElementById("theme-toggle");

  function currentTheme() {
    var attr = document.documentElement.getAttribute("data-theme");
    return attr === "dark" ? "dark" : "light";
  }

  function hasStoredTheme() {
    try {
      var stored = localStorage.getItem("crust_fdsnws_theme");
      return stored === "dark" || stored === "light";
    } catch (_) {
      return false;
    }
  }

  function syncThemeButton(theme) {
    if (!toggleBtn) return;
    toggleBtn.setAttribute("aria-pressed", theme === "dark" ? "true" : "false");
  }

  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    syncThemeButton(theme);
  }

  syncThemeButton(currentTheme());

  if (toggleBtn) {
    toggleBtn.addEventListener("click", function() {
      var next = currentTheme() === "dark" ? "light" : "dark";
      applyTheme(next);
      try {
        localStorage.setItem("crust_fdsnws_theme", next);
      } catch (_) {}
      window.__crustAnnounce(next === "dark" ? "Dark mode enabled." : "Light mode enabled.");
    });
  }

  if (window.matchMedia) {
    var mq = window.matchMedia("(prefers-color-scheme: dark)");
    var onMqChange = function(e) {
      if (hasStoredTheme()) return;
      var prefersDark = e && typeof e.matches === "boolean" ? e.matches : mq.matches;
      applyTheme(prefersDark ? "dark" : "light");
    };
    if (mq.addEventListener) {
      mq.addEventListener("change", onMqChange);
    } else if (mq.addListener) {
      mq.addListener(onMqChange);
    }
  }
})();
"#;

/// Interactive query builder, event time window lookup, and response inspector script.
pub(super) const BUILDER_JS: &str = r#"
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
  var builderForm = document.getElementById("builder-form");
  var responseInspector = document.getElementById("response-inspector");
  var previewMeta = document.getElementById("preview-meta");
  var previewOut = document.getElementById("preview-output");
  var previewActions = document.getElementById("preview-actions");
  var truncationNotice = document.getElementById("preview-truncation-notice");

  var lookupBtn = document.getElementById("event-lookup-btn");
  var evIdEl = document.getElementById("lookup-event-id");
  var beforeEl = document.getElementById("lookup-mins-before");
  var afterEl = document.getElementById("lookup-mins-after");
  var statusEl = document.getElementById("lookup-status");

  var PREVIEW_MAX_CHARS = 65536;
  var BINARY_PREVIEW_MAX_BYTES = 16 * 1024 * 1024;
  var STATE_CLASSES = [
    "state-empty",
    "state-loading",
    "state-info",
    "state-success",
    "state-error"
  ];
  var LOOKUP_STATES = ["is-loading", "is-success", "is-error"];

  var initEvInput = root.querySelector('[data-param="eventid"]');
  var wasEventLocked = !!(initEvInput && initEvInput.value.trim().length > 0);
  var copyResetTimer = null;
  var copyDefaultLabel = copyBtn ? copyBtn.textContent : "Copy URL";
  var fetchDefaultLabel = fetchBtn ? fetchBtn.textContent : "Fetch Preview";
  var lookupDefaultLabel = lookupBtn ? lookupBtn.textContent : "Fill Start/End from Event";

  var activeFetchController = null;
  var activeBlobUrl = null;
  var fetchSeq = 0;

  var activeLookupController = null;
  var lookupSeq = 0;

  function announce(msg) {
    if (typeof window.__crustAnnounce === "function") {
      window.__crustAnnounce(msg);
    }
  }

  function clearNode(el) {
    if (!el) return;
    while (el.firstChild) {
      el.removeChild(el.firstChild);
    }
  }

  function setStateClass(el, stateClass) {
    if (!el) return;
    for (var i = 0; i < STATE_CLASSES.length; i++) {
      el.classList.remove(STATE_CLASSES[i]);
    }
    if (stateClass) el.classList.add(stateClass);
  }

  function revokeBlobUrl() {
    if (activeBlobUrl && typeof URL !== "undefined" && URL.revokeObjectURL) {
      try { URL.revokeObjectURL(activeBlobUrl); } catch (_) {}
    }
    activeBlobUrl = null;
  }

  function abortActiveFetch() {
    if (activeFetchController) {
      try { activeFetchController.abort(); } catch (_) {}
      activeFetchController = null;
    }
  }

  function abortActiveLookup() {
    if (activeLookupController) {
      try { activeLookupController.abort(); } catch (_) {}
      activeLookupController = null;
    }
  }

  function restoreFetchBtn() {
    if (!fetchBtn) return;
    fetchBtn.disabled = false;
    fetchBtn.setAttribute("aria-busy", "false");
    fetchBtn.textContent = fetchDefaultLabel || "Fetch Preview";
  }

  function restoreLookupBtn() {
    if (!lookupBtn) return;
    lookupBtn.disabled = false;
    lookupBtn.setAttribute("aria-busy", "false");
    lookupBtn.textContent = lookupDefaultLabel || "Fill Start/End from Event";
  }

  function formatBytes(bytes) {
    if (bytes < 1024) return bytes + " bytes";
    if (bytes < 1048576) return (bytes / 1024).toFixed(1) + " KB (" + bytes + " bytes)";
    return (bytes / 1048576).toFixed(2) + " MB (" + bytes + " bytes)";
  }

  function parseContentLength(resp) {
    if (!resp || !resp.headers || typeof resp.headers.get !== "function") return null;
    var raw = resp.headers.get("content-length");
    if (raw === null || raw === undefined) return null;
    var trimmed = String(raw).trim();
    if (!/^\d+$/.test(trimmed)) return null;
    var parsed = Number(trimmed);
    return isFinite(parsed) && parsed >= 0 ? parsed : null;
  }

  function safeCancelStream(target) {
    if (!target || typeof target.cancel !== "function") return;
    try {
      var p = target.cancel();
      if (p && typeof p.then === "function") {
        p.then(null, function() {});
      }
    } catch (_) {}
  }

  function decodeBytesFallback(chunk) {
    // Loop per byte instead of Function.apply to avoid call-stack limits on large chunks.
    var view = chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk);
    var out = "";
    for (var i = 0; i < view.length; i++) {
      out += String.fromCharCode(view[i]);
    }
    return out;
  }

  function readBoundedText(resp, maxChars) {
    var contentLength = parseContentLength(resp);
    if (resp.body && typeof resp.body.getReader === "function") {
      var reader = resp.body.getReader();
      var decoder = typeof TextDecoder !== "undefined" ? new TextDecoder("utf-8") : null;
      var acc = "";
      var bytesRead = 0;

      // Cancel stream once the character budget is exceeded to avoid buffering huge payloads.
      function pump() {
        return reader.read().then(function(step) {
          if (step.done) {
            if (decoder) acc += decoder.decode();
            return {
              text: acc.slice(0, maxChars),
              truncated: acc.length > maxChars,
              bytesRead: bytesRead,
              totalChars: acc.length,
              contentLength: contentLength
            };
          }
          var chunk = step.value;
          if (chunk) {
            bytesRead += chunk.byteLength;
            acc += decoder ? decoder.decode(chunk, { stream: true }) : decodeBytesFallback(chunk);
          }
          if (acc.length > maxChars) {
            safeCancelStream(reader);
            return {
              text: acc.slice(0, maxChars),
              truncated: true,
              bytesRead: bytesRead,
              totalChars: null,
              contentLength: contentLength
            };
          }
          return pump();
        });
      }

      return pump().then(null, function(err) {
        safeCancelStream(reader);
        throw err;
      });
    }

    return resp.text().then(function(txt) {
      return {
        text: txt.slice(0, maxChars),
        truncated: txt.length > maxChars,
        bytesRead: contentLength !== null ? contentLength : txt.length,
        totalChars: txt.length,
        contentLength: contentLength
      };
    });
  }

  function readBoundedBinary(resp, maxBytes) {
    var contentLength = parseContentLength(resp);
    if (contentLength !== null && contentLength > maxBytes) {
      safeCancelStream(resp.body);
      return Promise.resolve({ oversized: true, bytes: contentLength, chunks: null });
    }

    if (resp.body && typeof resp.body.getReader === "function") {
      var reader = resp.body.getReader();
      var chunks = [];
      var total = 0;

      function pump() {
        return reader.read().then(function(step) {
          if (step.done) {
            return { oversized: false, bytes: total, chunks: chunks };
          }
          var chunk = step.value;
          if (chunk && chunk.byteLength > 0) {
            if (total + chunk.byteLength > maxBytes) {
              chunks.length = 0;
              safeCancelStream(reader);
              return {
                oversized: true,
                bytes: contentLength !== null ? contentLength : total + chunk.byteLength,
                chunks: null
              };
            }
            chunks.push(chunk);
            total += chunk.byteLength;
          }
          return pump();
        });
      }

      return pump().then(null, function(err) {
        chunks.length = 0;
        safeCancelStream(reader);
        throw err;
      });
    }

    return resp.arrayBuffer().then(function(buf) {
      if (buf.byteLength > maxBytes) {
        return { oversized: true, bytes: buf.byteLength, chunks: null };
      }
      return { oversized: false, bytes: buf.byteLength, chunks: [buf] };
    });
  }

  function sanitizeDispositionFilename(raw) {
    if (!raw) return "";
    var base = raw.split(/[\/\\]/).pop().trim();
    if (!base || base === "." || base === "..") return "";
    return base;
  }

  function resolveDownloadFilename(resp, ctLower) {
    var cd = resp && resp.headers && typeof resp.headers.get === "function"
      ? resp.headers.get("content-disposition")
      : null;
    if (cd) {
      var extMatch = cd.match(/(?:^|[;\s])filename\*\s*=\s*utf-8'[^']*'([^;\r\n]+)/i);
      if (extMatch && extMatch[1]) {
        var extVal = extMatch[1].trim().replace(/^"(.*)"$/, "$1");
        try { extVal = decodeURIComponent(extVal); } catch (_) {}
        var extBase = sanitizeDispositionFilename(extVal);
        if (extBase) return extBase;
      }
      var plainMatch = cd.match(/(?:^|[;\s])filename\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;\r\n]+))/i);
      if (plainMatch) {
        var plainVal = plainMatch[1] !== undefined
          ? plainMatch[1].replace(/\\(.)/g, "$1")
          : plainMatch[2];
        var plainBase = sanitizeDispositionFilename(plainVal);
        if (plainBase) return plainBase;
      }
    }
    return ctLower.indexOf("mseed3") !== -1 ? "fdsnws-waveform.mseed3" : "fdsnws-waveform.mseed";
  }

  function countLines(str) {
    if (!str) return 0;
    var count = 1;
    for (var i = 0; i < str.length; i++) {
      if (str.charCodeAt(i) === 10) count += 1;
    }
    if (str.charCodeAt(str.length - 1) === 10) count -= 1;
    return count;
  }

  function hideTruncationNotice() {
    if (!truncationNotice) return;
    truncationNotice.classList.add("hidden");
    clearNode(truncationNotice);
  }

  function showTruncationNotice(shownChars, totalChars) {
    if (!truncationNotice) return;
    clearNode(truncationNotice);
    var badge = document.createElement("span");
    badge.className = "status-badge info";
    badge.textContent = "Truncated";
    truncationNotice.appendChild(badge);
    var msgSpan = document.createElement("span");
    if (totalChars !== null && totalChars !== undefined) {
      msgSpan.textContent =
        "Preview truncated to " +
        shownChars.toLocaleString() +
        " of " +
        totalChars.toLocaleString() +
        " characters. Use Open Full Response to inspect the complete payload.";
    } else {
      msgSpan.textContent =
        "Preview truncated at " +
        shownChars.toLocaleString() +
        " characters (stream stopped early to protect browser memory). Use Open Full Response to inspect the complete payload.";
    }
    truncationNotice.appendChild(msgSpan);
    truncationNotice.classList.remove("hidden");
  }

  function setPreviewMeta(stateClass, badgeText, badgeKind, messageText) {
    if (!previewMeta) return;
    setStateClass(previewMeta, stateClass);
    clearNode(previewMeta);

    var badge = document.createElement("span");
    badge.className = "status-badge" + (badgeKind ? " " + badgeKind : "");
    badge.textContent = badgeText;
    previewMeta.appendChild(badge);

    if (messageText) {
      previewMeta.appendChild(document.createTextNode(" "));
      var msgSpan = document.createElement("span");
      msgSpan.textContent = messageText;
      previewMeta.appendChild(msgSpan);
    }
  }

  function setPreviewOutput(stateClass, text, isBusy) {
    if (!previewOut) return;
    setStateClass(previewOut, stateClass);
    previewOut.setAttribute("aria-busy", isBusy ? "true" : "false");
    previewOut.textContent = text;
  }

  function resetPreviewToEmpty() {
    setPreviewMeta("state-empty", "Idle", "neutral", "Ready to send request.");
    setPreviewOutput(
      "state-empty",
      "No response fetched yet. Adjust query parameters above, then select Fetch Preview to inspect the live response.",
      false
    );
  }

  function appendRetryButton() {
    if (!previewActions) return;
    var retryBtn = document.createElement("button");
    retryBtn.type = "button";
    retryBtn.id = "retry-fetch-btn";
    retryBtn.className = "btn primary";
    retryBtn.textContent = "Retry Request";
    retryBtn.addEventListener("click", function() {
      runFetch();
    });
    previewActions.appendChild(retryBtn);
  }

  function appendOpenFullLink(url) {
    if (!previewActions) return;
    var fullLink = document.createElement("a");
    fullLink.className = "btn";
    fullLink.setAttribute("href", url);
    fullLink.setAttribute("target", "_blank");
    fullLink.setAttribute("rel", "noopener noreferrer");
    fullLink.textContent = "Open Full Response";
    previewActions.appendChild(fullLink);
  }

  function cancelFetchState() {
    fetchSeq += 1;
    abortActiveFetch();
    revokeBlobUrl();
    restoreFetchBtn();
    clearNode(previewActions);
    hideTruncationNotice();
  }

  function finishFetch(seq) {
    if (seq !== fetchSeq) return false;
    activeFetchController = null;
    restoreFetchBtn();
    clearNode(previewActions);
    return true;
  }

  function appendCancelButton() {
    if (!previewActions) return;
    var cancelBtn = document.createElement("button");
    cancelBtn.type = "button";
    cancelBtn.id = "cancel-fetch-btn";
    cancelBtn.className = "btn";
    cancelBtn.textContent = "Cancel Request";
    cancelBtn.addEventListener("click", function() {
      cancelFetchState();
      setPreviewMeta("state-empty", "Cancelled", "neutral", "Request cancelled by user.");
      setPreviewOutput(
        "state-empty",
        "No active preview. Request was cancelled before completion.",
        false
      );
      if (fetchBtn && fetchBtn.focus) fetchBtn.focus();
      announce("Request cancelled.");
    });
    previewActions.appendChild(cancelBtn);
  }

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
    var hasEv = !!(evInput && evInput.value.trim().length > 0);
    var filterEls = root.querySelectorAll("[data-event-filter]");
    for (var i = 0; i < filterEls.length; i++) {
      var el = filterEls[i];
      el.disabled = hasEv;
      if (hasEv) {
        el.setAttribute("aria-disabled", "true");
      } else {
        el.removeAttribute("aria-disabled");
      }
      var fieldWrap = el.closest(".field");
      if (fieldWrap) fieldWrap.classList.toggle("is-locked", hasEv);
      var checkWrap = el.closest(".check-row");
      if (checkWrap) checkWrap.classList.toggle("is-locked", hasEv);
    }
    var notice = document.getElementById("eventid-notice");
    if (notice) notice.classList.toggle("hidden", !hasEv);

    if (hasEv !== wasEventLocked) {
      wasEventLocked = hasEv;
      announce(
        hasEv
          ? "Event ID set. Search filter parameters are now disabled."
          : "Event ID cleared. Search filter parameters are now enabled."
      );
    }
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

  function resolveLocalBase() {
    // Strip the service prefix from the current pathname so fetch stays same-origin.
    if (
      typeof window !== "undefined" &&
      window.location &&
      typeof window.location.pathname === "string" &&
      servicePrefix
    ) {
      var idx = window.location.pathname.indexOf(servicePrefix);
      if (idx >= 0) return window.location.pathname.slice(0, idx);
    }
    return baseUrl;
  }

  function buildEndpointAndQuery() {
    syncAvailabilityVisibility();
    syncGeoVisibility();
    syncEventIdMutualExclusion();

    var endpoint = activeEndpoint();
    var pairs = collectParams();
    var qs = pairs.length === 0
      ? ""
      : pairs.map(function(p) {
          return encodeURIComponent(p[0]) + "=" + encodeURIComponent(p[1]);
        }).join("&");
    return { endpoint: endpoint, qs: qs };
  }

  function formatServiceUrl(base, parts) {
    var path = base + servicePrefix + "/" + parts.endpoint;
    return parts.qs ? path + "?" + parts.qs : path;
  }

  function buildUrl() {
    return formatServiceUrl(baseUrl, buildEndpointAndQuery());
  }

  function buildFetchUrl() {
    return formatServiceUrl(resolveLocalBase(), buildEndpointAndQuery());
  }

  function renderBreakableUrl(el, url) {
    if (!el) return;
    clearNode(el);
    var parts = url.split(/([/?&])/);
    for (var i = 0; i < parts.length; i++) {
      var part = parts[i];
      if (!part) continue;
      el.appendChild(document.createTextNode(part));
      if (part === "/" || part === "?" || part === "&") {
        el.appendChild(document.createElement("wbr"));
      }
    }
  }

  function updateUrl() {
    var url = buildUrl();
    if (urlEl) renderBreakableUrl(urlEl, url);
    if (openBtn) openBtn.setAttribute("href", url);
  }

  function setCopyFeedback(label, announceMsg) {
    if (!copyBtn) return;
    if (copyResetTimer !== null) {
      clearTimeout(copyResetTimer);
      copyResetTimer = null;
    }
    copyBtn.textContent = label;
    announce(announceMsg);
    copyResetTimer = setTimeout(function() {
      copyResetTimer = null;
      copyBtn.textContent = copyDefaultLabel || "Copy URL";
    }, 1500);
  }

  function fallbackCopyText(text) {
    var ta = document.createElement("textarea");
    ta.value = text;
    ta.setAttribute("readonly", "");
    ta.style.position = "fixed";
    ta.style.top = "-9999px";
    ta.style.left = "-9999px";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    var ok = false;
    try {
      ta.focus();
      ta.select();
      if (ta.setSelectionRange) {
        ta.setSelectionRange(0, text.length);
      }
      ok = !!document.execCommand("copy");
    } catch (_) {
      ok = false;
    }
    document.body.removeChild(ta);
    if (copyBtn && copyBtn.focus) copyBtn.focus();
    return ok;
  }

  function selectBuiltUrl() {
    if (!urlEl || !window.getSelection || !document.createRange) return;
    try {
      var range = document.createRange();
      range.selectNodeContents(urlEl);
      var sel = window.getSelection();
      if (sel) {
        sel.removeAllRanges();
        sel.addRange(range);
      }
    } catch (_) {}
  }

  function runCopyFallback(text) {
    if (fallbackCopyText(text)) {
      setCopyFeedback("Copied URL", "Request URL copied to clipboard.");
      return;
    }
    selectBuiltUrl();
    setCopyFeedback(
      "Copy failed",
      "Automatic copy failed. Request URL selected; press Ctrl+C or Cmd+C to copy."
    );
  }

  function handleNoContentResponse(seq, ct) {
    if (!finishFetch(seq)) return;
    hideTruncationNotice();
    setPreviewMeta("state-info", "HTTP 204", "info", "No Content | Content-Type: " + ct);
    setPreviewOutput(
      "state-empty",
      "HTTP 204 No Content: query succeeded with no matching data (empty body). Adjust filters or select nodata=404 for a 404 status.",
      false
    );
    announce("Query succeeded with HTTP 204 No Content.");
  }

  function handleErrorResponse(seq, resp, ct, displayUrl) {
    return readBoundedText(resp, PREVIEW_MAX_CHARS).then(function(res) {
      if (!finishFetch(seq)) return;
      appendRetryButton();
      var errStatusDesc = (resp.statusText ? resp.statusText + " | " : "") + "Content-Type: " + ct;
      setPreviewMeta("state-error", "HTTP " + resp.status, "err", errStatusDesc);
      if (res.text && res.text.length > 0) {
        if (res.truncated) {
          showTruncationNotice(PREVIEW_MAX_CHARS, res.totalChars);
          appendOpenFullLink(displayUrl);
        } else {
          hideTruncationNotice();
        }
        setPreviewOutput("state-error", res.text, false);
      } else {
        hideTruncationNotice();
        setPreviewOutput(
          "state-error",
          "HTTP " + resp.status + " error response with empty body.",
          false
        );
      }
      announce("Request failed with HTTP " + resp.status + ".");
    });
  }

  function handleBinaryResponse(seq, resp, ct, ctLower, displayUrl) {
    return readBoundedBinary(resp, BINARY_PREVIEW_MAX_BYTES).then(function(res) {
      if (!finishFetch(seq)) return;
      hideTruncationNotice();

      var filename = resolveDownloadFilename(resp, ctLower);
      var sizeText = formatBytes(res.bytes);

      if (res.oversized) {
        if (previewActions) {
          var directLink = document.createElement("a");
          directLink.className = "btn primary";
          directLink.setAttribute("href", displayUrl);
          directLink.setAttribute("download", filename);
          directLink.setAttribute("target", "_blank");
          directLink.setAttribute("rel", "noopener noreferrer");
          directLink.textContent = "Download miniSEED";
          previewActions.appendChild(directLink);
        }

        setPreviewMeta(
          "state-success",
          "HTTP " + resp.status,
          "ok",
          sizeText + " (preview skipped) | Content-Type: " + ct
        );
        setPreviewOutput(
          "state-success",
          "Binary waveform payload exceeds the 16 MB preview limit (" +
            sizeText +
            "). Preview buffering was skipped above 16 MB to protect browser memory. Use Download miniSEED or Open URL to save the payload.",
          false
        );
        announce("Binary waveform payload preview skipped above 16 MB. Use Download miniSEED or Open URL.");
        return;
      }

      if (
        previewActions &&
        typeof Blob !== "undefined" &&
        typeof URL !== "undefined" &&
        URL.createObjectURL
      ) {
        var blob = new Blob(res.chunks, { type: ct === "(none)" ? "application/octet-stream" : ct });
        activeBlobUrl = URL.createObjectURL(blob);
        var dlLink = document.createElement("a");
        dlLink.className = "btn primary";
        dlLink.setAttribute("href", activeBlobUrl);
        dlLink.setAttribute("download", filename);
        dlLink.textContent = "Download miniSEED";
        previewActions.appendChild(dlLink);
      }

      setPreviewMeta(
        "state-success",
        "HTTP " + resp.status,
        "ok",
        sizeText + " | Content-Type: " + ct
      );
      setPreviewOutput(
        "state-success",
        "Binary waveform payload received (" +
          sizeText +
          "). Binary miniSEED data cannot be displayed as text. Use Download miniSEED or Open URL to save the payload.",
        false
      );
      announce("Binary waveform payload received: " + sizeText + ".");
    });
  }

  function handleTextResponse(seq, resp, ct, displayUrl) {
    return readBoundedText(resp, PREVIEW_MAX_CHARS).then(function(res) {
      if (!finishFetch(seq)) return;

      var lineCount = countLines(res.text);
      var lineLabel = res.truncated
        ? lineCount + "+ lines"
        : (lineCount === 1 ? "1 line" : lineCount + " lines");
      var byteTotal = res.contentLength !== null ? res.contentLength : res.bytesRead;
      var sizeUnknown = res.truncated && res.totalChars === null && res.contentLength === null;
      var sizeText = sizeUnknown ? formatBytes(byteTotal) + "+" : formatBytes(byteTotal);
      var okStatusDesc = (resp.statusText ? resp.statusText + " | " : "") +
        lineLabel +
        " | " +
        sizeText +
        " | Content-Type: " +
        ct;

      setPreviewMeta("state-success", "HTTP " + resp.status, "ok", okStatusDesc);

      if (res.truncated) {
        showTruncationNotice(PREVIEW_MAX_CHARS, res.totalChars);
        appendOpenFullLink(displayUrl);
      } else {
        hideTruncationNotice();
      }

      setPreviewOutput("state-success", res.text, false);
      announce("Response loaded: HTTP " + resp.status + ", " + lineLabel + ", " + sizeText + ".");
    });
  }

  function handleFetchFailure(seq, err) {
    if (err && err.name === "AbortError") return;
    if (!finishFetch(seq)) return;
    hideTruncationNotice();
    appendRetryButton();
    var detail = err && err.message ? err.message : String(err || "Unknown network error");
    setPreviewMeta("state-error", "Error", "err", "Network or request failure");
    setPreviewOutput(
      "state-error",
      "Request failed: " +
        detail +
        ". Verify that the service is reachable and retry the request.",
      false
    );
    announce("Request failed: " + detail);
  }

  function runFetch() {
    var displayUrl = buildUrl();
    var fetchUrl = buildFetchUrl();
    fetchSeq += 1;
    var seq = fetchSeq;

    abortActiveFetch();
    revokeBlobUrl();

    if (fetchBtn) {
      fetchBtn.disabled = true;
      fetchBtn.setAttribute("aria-busy", "true");
      fetchBtn.textContent = "Fetching...";
    }

    hideTruncationNotice();
    clearNode(previewActions);
    appendCancelButton();

    setPreviewMeta("state-loading", "Loading", "neutral", "Request in progress...");
    setPreviewOutput("state-loading", "Fetching response from " + displayUrl + "...", true);

    var controller = typeof AbortController !== "undefined" ? new AbortController() : null;
    activeFetchController = controller;

    var fetchPromise = controller ? fetch(fetchUrl, { signal: controller.signal }) : fetch(fetchUrl);
    fetchPromise.then(function(resp) {
      if (seq !== fetchSeq) return null;
      var ct = resp.headers.get("content-type") || "(none)";
      var ctLower = ct.toLowerCase();

      if (resp.status === 204) {
        handleNoContentResponse(seq, ct);
        return null;
      }
      if (!resp.ok) {
        return handleErrorResponse(seq, resp, ct, displayUrl);
      }
      if (ctLower.indexOf("mseed") !== -1 || ctLower.indexOf("octet-stream") !== -1) {
        return handleBinaryResponse(seq, resp, ct, ctLower, displayUrl);
      }
      return handleTextResponse(seq, resp, ct, displayUrl);
    }).then(null, function(err) {
      handleFetchFailure(seq, err);
    });
  }

  function setLookupStatus(stateClass, text) {
    if (!statusEl) return;
    for (var i = 0; i < LOOKUP_STATES.length; i++) {
      statusEl.classList.remove(LOOKUP_STATES[i]);
    }
    if (stateClass) statusEl.classList.add(stateClass);
    statusEl.textContent = text;
  }

  function clearLookupInvalid() {
    var fields = [evIdEl, beforeEl, afterEl];
    for (var i = 0; i < fields.length; i++) {
      if (fields[i]) fields[i].removeAttribute("aria-invalid");
    }
  }

  function failLookupValidation(fieldEl, msg) {
    if (fieldEl) {
      fieldEl.setAttribute("aria-invalid", "true");
      if (fieldEl.focus) fieldEl.focus();
    }
    setLookupStatus("is-error", msg);
    announce(msg);
  }

  function parseMinutesField(el, defaultVal) {
    if (!el) return defaultVal;
    if (el.validity && el.validity.badInput) return NaN;
    var raw = (el.value || "").trim();
    if (!raw) return NaN;
    var num = Number(raw);
    if (isNaN(num) || !isFinite(num) || num < 0) return NaN;
    return num;
  }

  root.addEventListener("input", updateUrl);
  root.addEventListener("change", updateUrl);

  if (copyBtn) {
    copyBtn.addEventListener("click", function() {
      var text = buildUrl();
      if (navigator.clipboard && navigator.clipboard.writeText) {
        try {
          var p = navigator.clipboard.writeText(text);
          if (p && typeof p.then === "function") {
            p.then(function() {
              setCopyFeedback("Copied URL", "Request URL copied to clipboard.");
            }, function() {
              runCopyFallback(text);
            });
          } else {
            runCopyFallback(text);
          }
        } catch (_) {
          runCopyFallback(text);
        }
      } else {
        runCopyFallback(text);
      }
    });
  }

  if (fetchBtn) {
    fetchBtn.addEventListener("click", runFetch);
  }

  if (resetBtn) {
    resetBtn.addEventListener("click", function() {
      cancelFetchState();

      lookupSeq += 1;
      abortActiveLookup();
      restoreLookupBtn();

      if (builderForm) builderForm.reset();
      clearLookupInvalid();
      setLookupStatus("", "");

      updateUrl();
      resetPreviewToEmpty();
      announce("Query parameters and preview reset to defaults.");
    });
  }

  var lookupFields = [evIdEl, beforeEl, afterEl];
  for (var lf = 0; lf < lookupFields.length; lf++) {
    if (lookupFields[lf]) {
      lookupFields[lf].addEventListener("input", function(e) {
        if (e && e.target) e.target.removeAttribute("aria-invalid");
      });
    }
  }

  if (lookupBtn) {
    lookupBtn.addEventListener("click", function() {
      var startEl = root.querySelector('[data-param="starttime"]');
      var endEl = root.querySelector('[data-param="endtime"]');

      clearLookupInvalid();

      var evId = evIdEl ? evIdEl.value.trim() : "";
      if (!evId) {
        failLookupValidation(evIdEl, "Enter an event ID first.");
        return;
      }

      var minsBefore = parseMinutesField(beforeEl, 2);
      if (isNaN(minsBefore)) {
        failLookupValidation(beforeEl, "Minutes before origin must be a non-negative number.");
        return;
      }

      var minsAfter = parseMinutesField(afterEl, 10);
      if (isNaN(minsAfter)) {
        failLookupValidation(afterEl, "Minutes after origin must be a non-negative number.");
        return;
      }

      lookupSeq += 1;
      var lSeq = lookupSeq;
      abortActiveLookup();

      lookupBtn.disabled = true;
      lookupBtn.setAttribute("aria-busy", "true");
      lookupBtn.textContent = "Looking up...";
      setLookupStatus("is-loading", "Looking up event origin time...");

      var lookupUrl = resolveLocalBase() + "/fdsnws/event/1/query?eventid=" + encodeURIComponent(evId) + "&format=text&nodata=404";
      var controller = typeof AbortController !== "undefined" ? new AbortController() : null;
      activeLookupController = controller;

      var lookupPromise = controller ? fetch(lookupUrl, { signal: controller.signal }) : fetch(lookupUrl);
      lookupPromise.then(function(resp) {
        if (!resp.ok) throw new Error("HTTP " + resp.status);
        return resp.text();
      }).then(function(txt) {
        if (lSeq !== lookupSeq) return;
        activeLookupController = null;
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
        restoreLookupBtn();
        setLookupStatus("is-success", "Origin " + cols[1].trim() + " applied.");
        updateUrl();
        announce("Event origin time applied to start and end times.");
      }).then(null, function(err) {
        if (err && err.name === "AbortError") return;
        if (lSeq !== lookupSeq) return;
        activeLookupController = null;
        restoreLookupBtn();
        if (evIdEl) evIdEl.setAttribute("aria-invalid", "true");
        var msg = err && err.message ? err.message : String(err || "Unknown error");
        setLookupStatus("is-error", "Lookup failed: " + msg);
        announce("Event lookup failed: " + msg);
      });
    });
  }

  if (builderForm) {
    builderForm.addEventListener("submit", function(e) {
      e.preventDefault();
      var active = document.activeElement;
      if (
        lookupBtn &&
        active &&
        (active === evIdEl || active === beforeEl || active === afterEl)
      ) {
        if (!lookupBtn.disabled) lookupBtn.click();
      } else if (fetchBtn && !fetchBtn.disabled) {
        runFetch();
      }
    });
  }

  if (typeof window !== "undefined" && window.addEventListener) {
    window.addEventListener("pagehide", revokeBlobUrl);
  }

  if (responseInspector) {
    responseInspector.setAttribute("data-initialized", "true");
  }

  updateUrl();
})();
"#;
