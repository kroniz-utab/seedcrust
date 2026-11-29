/// Embedded Observatory Precision CSS shared across the FDSNWS web UI pages.
pub(super) const BASE_CSS: &str = r#"
:root {
  color-scheme: light;
  --bg: #f4f1ea;
  --surface: #fcfbf8;
  --surface-inset: #ebe6da;
  --surface-hover: #efebe1;
  --surface-active: #e5dfd2;
  --input-bg: #ffffff;
  --rule: #d5cec0;
  --border: #857d70;
  --border-strong: #4f4a41;
  --text: #1a1c1e;
  --muted: #524e46;
  --disabled-bg: #ebe6da;
  --disabled-text: #524e46;
  --accent: #ae381c;
  --accent-hover: #8e2b13;
  --accent-active: #70200d;
  --accent-on: #fcfbf8;
  --accent-soft: #f8e7e1;
  --focus: #ae381c;
  --skip-bg: #1a1c1e;
  --skip-text: #fcfbf8;
  --ok-bg: #e7f3ed;
  --ok-border: #2d7353;
  --ok-text: #1b4d36;
  --warn-bg: #f8eed5;
  --warn-border: #8a6212;
  --warn-text: #5c3f07;
  --err-bg: #fae7ea;
  --err-border: #a82438;
  --err-text: #781525;
  --info-bg: #e8f0f6;
  --info-border: #2b5c82;
  --info-text: #1a3f5c;
  --shadow-elev: 0 2px 10px rgba(26, 28, 30, 0.08), 0 1px 2px rgba(26, 28, 30, 0.06);
  --radius-xs: 2px;
  --radius-sm: 4px;
  --radius-md: 6px;
  --radius-lg: 8px;
  --container-max: 70rem;
  --gutter: 1rem;
  --tap-min: 2.75rem;
  --font-sans: system-ui, -apple-system, "Segoe UI", Roboto, "Noto Sans", "Liberation Sans", sans-serif;
  --font-mono: ui-monospace, "SFMono-Regular", Menlo, Consolas, "Liberation Mono", "DejaVu Sans Mono", monospace;
  --text-h1: clamp(1.375rem, 1.15rem + 1.125vw, 1.95rem);
  --text-h2: clamp(1.0625rem, 0.975rem + 0.4375vw, 1.3125rem);
  --text-h3: clamp(1rem, 0.95rem + 0.25vw, 1.125rem);
  --text-body: 0.9375rem;
  --text-lead: clamp(0.9375rem, 0.9rem + 0.18vw, 1.025rem);
  --text-label: 0.875rem;
  --text-meta: 0.8125rem;
  --text-mono: clamp(0.8125rem, 0.785rem + 0.125vw, 0.875rem);
}

:root[data-theme="dark"] {
  color-scheme: dark;
  --bg: #12161b;
  --surface: #1a2027;
  --surface-inset: #101419;
  --surface-hover: #232b34;
  --surface-active: #2c3641;
  --input-bg: #141920;
  --rule: #2d3640;
  --border: #6f7d8b;
  --border-strong: #9eaab6;
  --text: #ebe8e1;
  --muted: #a8b0b8;
  --disabled-bg: #161c23;
  --disabled-text: #95a0ac;
  --accent: #e27051;
  --accent-hover: #ec896d;
  --accent-active: #d66242;
  --accent-on: #12161b;
  --accent-soft: #2d1d19;
  --focus: #f08f73;
  --skip-bg: #e27051;
  --skip-text: #12161b;
  --ok-bg: #14261f;
  --ok-border: #4fa37a;
  --ok-text: #8ad4ae;
  --warn-bg: #292112;
  --warn-border: #c49435;
  --warn-text: #ecc46e;
  --err-bg: #2c161b;
  --err-border: #db5a6e;
  --err-text: #f498a6;
  --info-bg: #15222e;
  --info-border: #558cb5;
  --info-text: #9bc8eb;
  --shadow-elev: 0 4px 16px rgba(0, 0, 0, 0.45), 0 1px 2px rgba(0, 0, 0, 0.35);
}

@media (prefers-color-scheme: dark) {
  :root:not([data-theme="light"]) {
    color-scheme: dark;
    --bg: #12161b;
    --surface: #1a2027;
    --surface-inset: #101419;
    --surface-hover: #232b34;
    --surface-active: #2c3641;
    --input-bg: #141920;
    --rule: #2d3640;
    --border: #6f7d8b;
    --border-strong: #9eaab6;
    --text: #ebe8e1;
    --muted: #a8b0b8;
    --disabled-bg: #161c23;
    --disabled-text: #95a0ac;
    --accent: #e27051;
    --accent-hover: #ec896d;
    --accent-active: #d66242;
    --accent-on: #12161b;
    --accent-soft: #2d1d19;
    --focus: #f08f73;
    --skip-bg: #e27051;
    --skip-text: #12161b;
    --ok-bg: #14261f;
    --ok-border: #4fa37a;
    --ok-text: #8ad4ae;
    --warn-bg: #292112;
    --warn-border: #c49435;
    --warn-text: #ecc46e;
    --err-bg: #2c161b;
    --err-border: #db5a6e;
    --err-text: #f498a6;
    --info-bg: #15222e;
    --info-border: #558cb5;
    --info-text: #9bc8eb;
    --shadow-elev: 0 4px 16px rgba(0, 0, 0, 0.45), 0 1px 2px rgba(0, 0, 0, 0.35);
  }
}

*,
*::before,
*::after {
  box-sizing: border-box;
}

html {
  -webkit-text-size-adjust: 100%;
  scroll-padding-top: 1.5rem;
  scroll-padding-bottom: 5rem;
}

body {
  margin: 0;
  padding: 0;
  min-width: 0;
  font-family: var(--font-sans);
  font-size: var(--text-body);
  line-height: 1.55;
  background: var(--bg);
  color: var(--text);
  overflow-wrap: break-word;
}

code,
pre,
.meta,
.version-tag,
table.kv td,
#built-url,
#preview-meta,
input[type="number"],
#f-start,
#f-end,
#f-sb,
#f-sa,
#f-eb,
#f-ea,
#f-ua {
  font-variant-numeric: tabular-nums;
}

code,
pre {
  font-family: var(--font-mono);
  font-size: var(--text-mono);
}

code {
  font-family: var(--font-mono);
  font-size: var(--text-mono);
  background: var(--surface-inset);
  padding: 0.1rem 0.35rem;
  border-radius: var(--radius-xs);
  overflow-wrap: anywhere;
  word-break: normal;
}

.sr-only {
  position: absolute;
  width: 1px;
  height: 1px;
  padding: 0;
  margin: -1px;
  overflow: hidden;
  clip: rect(0, 0, 0, 0);
  clip-path: inset(50%);
  white-space: nowrap;
  border: 0;
}

.skip-link {
  position: fixed;
  top: -120px;
  left: 0.75rem;
  z-index: 200;
  display: inline-flex;
  align-items: center;
  min-height: 44px;
  padding: 0.5rem 0.9rem;
  background: var(--skip-bg);
  color: var(--skip-text);
  border: 2px solid var(--skip-text);
  border-radius: var(--radius-sm);
  font-size: var(--text-label);
  font-weight: 600;
  text-decoration: none;
}

.skip-link:focus,
.skip-link:focus-visible {
  top: 0.75rem;
  left: 0.75rem;
  z-index: 200;
}

a[href],
button,
summary,
select,
label[for],
label:has(> input[type="checkbox"], > input[type="radio"]),
.check-row,
[role="button"],
[role="link"],
[role="tab"],
[role="menuitem"],
[role="option"],
[role="switch"],
input[type="checkbox"],
input[type="radio"],
input[type="file"],
input[type="submit"],
input[type="button"],
input[type="reset"],
input[type="range"],
input[type="color"] {
  cursor: pointer;
}

:disabled,
[aria-disabled="true"],
label:has(> :disabled),
label:has(> [aria-disabled="true"]),
.check-row:has(input:disabled),
.check-row.is-locked,
.field.is-locked label[for] {
  cursor: not-allowed;
}

:is(a[href], button, input, select, textarea, summary, [tabindex]:not([tabindex="-1"])):focus-visible {
  outline: 2px solid var(--focus);
  outline-offset: 2px;
}

main#main-content:focus {
  outline: none;
}

main#main-content:focus-visible {
  outline: 2px solid var(--focus);
  outline-offset: 4px;
}

input::placeholder,
textarea::placeholder {
  color: var(--muted);
  opacity: 1;
}

input,
select,
button,
a,
fieldset,
[tabindex] {
  scroll-margin-top: 2rem;
  scroll-margin-bottom: 5rem;
}

h1,
h2,
h3 {
  color: var(--text);
  line-height: 1.25;
  letter-spacing: -0.015em;
}

h1 {
  font-size: var(--text-h1);
  font-weight: 700;
  margin: 0 0 0.5rem;
}

h2 {
  font-size: var(--text-h2);
  font-weight: 700;
  margin: 1.75rem 0 0.75rem;
}

h3 {
  font-size: var(--text-h3);
  font-weight: 700;
  margin: 0 0 0.35rem;
}

p.lead {
  font-size: var(--text-lead);
  color: var(--muted);
  margin: 0 0 1rem;
  max-width: 68ch;
}

a {
  color: var(--accent);
}

/* Shell */
.site-header {
  border-top: 3px solid var(--accent);
  border-bottom: 1px solid var(--rule);
  background: var(--surface);
  padding: 0.75rem 0;
}

.header-inner {
  max-width: var(--container-max);
  margin: 0 auto;
  padding-left: max(var(--gutter), env(safe-area-inset-left));
  padding-right: max(var(--gutter), env(safe-area-inset-right));
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.625rem 1rem;
}

.brand-lockup {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.45rem 0.625rem;
  min-width: 0;
  flex: 1 1 auto;
}

.seismo-mark {
  display: block;
  color: var(--accent);
  flex-shrink: 0;
}

.brand {
  display: inline-flex;
  align-items: center;
  min-height: var(--tap-min);
  min-width: 0;
  max-width: 100%;
  font-size: clamp(1rem, 0.94rem + 0.3vw, 1.15rem);
  font-weight: 700;
  letter-spacing: -0.01em;
  line-height: 1.25;
  color: var(--text);
  text-decoration: none;
  padding: 0.3rem 0;
}

.meta {
  font-size: var(--text-meta);
  color: var(--muted);
}

.version-tag {
  display: inline-block;
  font-family: var(--font-mono);
  font-size: var(--text-meta);
  font-weight: 600;
  color: var(--muted);
  background: var(--surface-inset);
  border: 1px solid var(--rule);
  border-radius: var(--radius-xs);
  padding: 0.1rem 0.4rem;
  line-height: 1.35;
  white-space: nowrap;
}

.header-controls {
  display: flex;
  align-items: center;
  gap: 0.5rem;
  flex-shrink: 0;
}

#theme-toggle.theme-toggle {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 0.45rem;
  min-height: var(--tap-min);
  min-width: var(--tap-min);
  padding: 0.45rem 0.75rem;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--surface);
  color: var(--text);
  font-family: inherit;
  font-size: var(--text-label);
  font-weight: 600;
  line-height: 1.2;
  transition: background-color 140ms ease, border-color 140ms ease, color 140ms ease, transform 90ms ease;
}

#theme-toggle.theme-toggle:active {
  background: var(--surface-active);
  transform: translateY(1px);
}

#theme-toggle.theme-toggle[aria-pressed="true"] {
  background: var(--accent-soft);
  border-color: var(--accent);
  color: var(--text);
}

.theme-icon {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 1.125rem;
  height: 1.125rem;
  flex-shrink: 0;
}

.icon-sun {
  display: none;
}

.icon-moon {
  display: block;
}

:root[data-theme="dark"] .icon-sun {
  display: block;
}

:root[data-theme="dark"] .icon-moon {
  display: none;
}

@media (prefers-color-scheme: dark) {
  :root:not([data-theme="light"]) .icon-sun {
    display: block;
  }

  :root:not([data-theme="light"]) .icon-moon {
    display: none;
  }
}

@media (max-width: 22.49rem) {
  #theme-toggle.theme-toggle {
    padding: 0;
    width: var(--tap-min);
    height: var(--tap-min);
  }

  .theme-toggle-text {
    position: absolute;
    width: 1px;
    height: 1px;
    padding: 0;
    margin: -1px;
    overflow: hidden;
    clip: rect(0, 0, 0, 0);
    clip-path: inset(50%);
    white-space: nowrap;
    border: 0;
  }
}

/* Breadcrumbs */
.crumb-bar {
  background: var(--surface-inset);
  border-bottom: 1px solid var(--rule);
}

nav.crumbs {
  max-width: var(--container-max);
  margin: 0 auto;
  padding-top: 0.2rem;
  padding-bottom: 0.2rem;
  padding-left: max(var(--gutter), env(safe-area-inset-left));
  padding-right: max(var(--gutter), env(safe-area-inset-right));
  font-size: var(--text-meta);
  color: var(--muted);
  min-width: 0;
}

ol.crumb-list {
  list-style: none;
  margin: 0;
  padding: 0;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.125rem 0.25rem;
  min-width: 0;
}

ol.crumb-list li {
  display: inline-flex;
  align-items: center;
  gap: 0.25rem;
  min-width: 0;
  max-width: 100%;
}

nav.crumbs a {
  display: inline-flex;
  align-items: center;
  min-height: var(--tap-min);
  padding: 0.25rem 0.35rem;
  color: var(--accent);
  font-weight: 600;
  text-decoration: none;
  border-radius: var(--radius-xs);
  overflow-wrap: anywhere;
}

nav.crumbs span:not(.crumb-sep),
nav.crumbs [aria-current="page"] {
  display: inline-flex;
  align-items: center;
  min-height: var(--tap-min);
  padding: 0.25rem 0.2rem;
  color: var(--text);
  font-weight: 500;
  overflow-wrap: anywhere;
}

.crumb-sep {
  color: var(--muted);
  user-select: none;
  padding: 0 0.125rem;
  min-height: 0;
}

/* Main & Footer */
main {
  flex: 1 0 auto;
  width: 100%;
  min-width: 0;
  max-width: var(--container-max);
  margin: 1.25rem auto 0;
  padding-top: 0;
  padding-left: max(var(--gutter), env(safe-area-inset-left));
  padding-right: max(var(--gutter), env(safe-area-inset-right));
  padding-bottom: calc(4.5rem + env(safe-area-inset-bottom));
}

.site-footer {
  background: var(--surface);
  border-top: 1px solid var(--rule);
  padding-top: 1rem;
  padding-bottom: max(1rem, env(safe-area-inset-bottom));
  font-size: var(--text-meta);
  color: var(--muted);
}

.footer-inner {
  max-width: var(--container-max);
  margin: 0 auto;
  padding-left: max(var(--gutter), env(safe-area-inset-left));
  padding-right: max(var(--gutter), env(safe-area-inset-right));
  display: flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 0.65rem;
}

.footer-meta {
  margin: 0;
  min-width: 0;
}

.footer-nav {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.25rem 0.85rem;
}

.footer-nav a {
  display: inline-flex;
  align-items: center;
  min-height: var(--tap-min);
  color: var(--accent);
  font-weight: 600;
  text-decoration: none;
}

/* Buttons & Links */
.links,
.action-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.5rem;
}

a.btn,
button.btn {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: 0.4rem;
  min-height: var(--tap-min);
  min-width: var(--tap-min);
  padding: 0.5rem 0.9rem;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--surface);
  color: var(--text);
  font-family: inherit;
  font-size: var(--text-label);
  font-weight: 600;
  line-height: 1.2;
  text-align: center;
  text-decoration: none;
  white-space: normal;
  transition: background-color 140ms ease, border-color 140ms ease, color 140ms ease, transform 90ms ease;
}

a.btn:not([aria-disabled="true"]):active,
button.btn:not(:disabled):not([aria-disabled="true"]):active {
  background: var(--surface-active);
  transform: translateY(1px);
}

a.btn.primary,
button.btn.primary {
  background: var(--accent);
  border-color: var(--accent);
  color: var(--accent-on);
}

a.btn.primary:not([aria-disabled="true"]):active,
button.btn.primary:not(:disabled):not([aria-disabled="true"]):active {
  background: var(--accent-active);
  border-color: var(--accent-active);
}

a.btn.btn-accent-outline,
button.btn.btn-accent-outline {
  border: 1.5px solid var(--accent);
  color: var(--accent);
  background: var(--surface);
}

a.btn.btn-accent-outline:not([aria-disabled="true"]):active,
button.btn.btn-accent-outline:not(:disabled):not([aria-disabled="true"]):active {
  background: var(--accent-soft);
  border-color: var(--accent-active);
  color: var(--accent);
}

a.btn.btn-quiet,
button.btn.btn-quiet {
  background: var(--surface-inset);
  border-color: var(--border);
  color: var(--text);
}

a.btn.btn-quiet:not([aria-disabled="true"]):active,
button.btn.btn-quiet:not(:disabled):not([aria-disabled="true"]):active {
  background: var(--surface-active);
  border-color: var(--border-strong);
}

a.btn[aria-disabled="true"],
button.btn:disabled,
button.btn[aria-disabled="true"] {
  background: var(--disabled-bg);
  color: var(--disabled-text);
  border-style: dashed;
  border-color: var(--border);
  opacity: 1;
  box-shadow: none;
  transform: none;
}

.inline-links {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.25rem 0.5rem;
  font-size: var(--text-label);
}

.inline-links a {
  display: inline-flex;
  align-items: center;
  min-height: var(--tap-min);
  padding: 0.2rem 0.25rem;
  color: var(--accent);
  font-weight: 600;
  text-decoration: none;
}

.dot-sep {
  color: var(--muted);
  user-select: none;
}

.eyebrow {
  display: block;
  margin: 0 0 0.25rem;
  font-size: var(--text-meta);
  font-weight: 700;
  letter-spacing: 0.04em;
  text-transform: uppercase;
  color: var(--accent);
}

/* Root Index */
.page-masthead {
  display: flex;
  flex-direction: column;
  gap: 1rem;
  padding-bottom: 1.25rem;
  margin-bottom: 1.5rem;
  border-bottom: 1px solid var(--rule);
}

.masthead-copy {
  min-width: 0;
}

.masthead-actions {
  display: flex;
  flex-direction: column;
  gap: 0.5rem;
  min-width: 0;
}

.utility-links {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem;
}

.meta-strip {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 0.35rem 1.25rem;
  margin: 0.5rem 0 0;
  padding: 0;
  list-style: none;
  font-size: var(--text-meta);
  color: var(--muted);
}

.meta-item {
  display: inline-flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 0.35rem;
  min-width: 0;
  max-width: 100%;
}

.meta-item dt,
.meta-item dd {
  margin: 0;
}

.meta-item dt,
.meta-item strong {
  color: var(--text);
  font-weight: 600;
}

.section-heading {
  font-size: var(--text-h2);
  font-weight: 700;
  margin: 1.75rem 0 0.85rem;
  padding-bottom: 0.4rem;
  border-bottom: 1px solid var(--rule);
}

.svc-lead {
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 1rem;
  background: var(--surface);
  border: 1px solid var(--rule);
  border-top: 3px solid var(--accent);
  border-radius: var(--radius-md);
  padding: 1.125rem;
  margin-bottom: 1rem;
}

.svc-lead-info {
  min-width: 0;
}

.svc-lead-info p {
  margin: 0.35rem 0 0;
  color: var(--muted);
}

.svc-lead-actions {
  display: flex;
  flex-direction: column;
  align-items: stretch;
  justify-content: center;
  gap: 0.5rem;
  min-width: 0;
}

.svc-lead-actions .links {
  width: 100%;
}

.svc-path {
  display: inline-block;
  margin-top: 0.5rem;
  font-family: var(--font-mono);
  font-size: var(--text-mono);
  color: var(--muted);
  background: var(--surface-inset);
  padding: 0.15rem 0.4rem;
  border-radius: var(--radius-xs);
  overflow-wrap: anywhere;
}

.svc-grid {
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 0.875rem;
}

.svc-card {
  display: flex;
  flex-direction: column;
  min-width: 0;
  background: var(--surface);
  border: 1px solid var(--rule);
  border-radius: var(--radius-md);
  padding: 1.125rem;
}

.svc-lead-info h3,
.svc-card h3,
.compat-info h3 {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.4rem 0.5rem;
  margin: 0 0 0.45rem;
}

.svc-card p {
  margin: 0 0 0.85rem;
  color: var(--muted);
  flex: 1 0 auto;
}

.svc-card-foot {
  margin-top: auto;
  padding-top: 0.75rem;
  border-top: 1px solid var(--rule);
  display: flex;
  flex-direction: column;
  gap: 0.65rem;
}

.compat-section {
  margin-top: 1.5rem;
}

.compat-bar {
  display: flex;
  flex-direction: column;
  align-items: stretch;
  gap: 0.85rem;
  background: var(--surface-inset);
  border: 1px solid var(--rule);
  border-radius: var(--radius-md);
  padding: 1rem 1.125rem;
}

.compat-info {
  min-width: 0;
}

.compat-info h3 {
  margin: 0 0 0.25rem;
}

.compat-info p {
  margin: 0;
  color: var(--muted);
  font-size: var(--text-label);
}

.compat-actions {
  display: flex;
  flex-direction: column;
  align-items: stretch;
  gap: 0.5rem;
  width: 100%;
}

.compat-actions .btn {
  min-height: var(--tap-min);
}

.empty-state {
  background: var(--surface);
  border: 1px dashed var(--border);
  border-radius: var(--radius-md);
  padding: 1.5rem 1.25rem;
  color: var(--muted);
}

.empty-state h2,
.empty-state h3 {
  color: var(--text);
  margin-top: 0;
}

/* Service Overview */
.overview-actions {
  margin: 1rem 0 1.25rem;
}

.table-wrap {
  min-width: 0;
  max-width: 100%;
  overflow-x: auto;
}

table.kv {
  display: block;
  width: 100%;
  border-collapse: separate;
  border-spacing: 0;
  background: var(--surface);
  border: 1px solid var(--rule);
  border-radius: var(--radius-md);
  font-size: var(--text-body);
}

table.kv tbody,
table.kv tr,
table.kv th,
table.kv td {
  display: block;
  width: 100%;
}

table.kv tr {
  border-bottom: 1px solid var(--rule);
  padding: 0.65rem 0.9rem;
}

table.kv tr:last-child {
  border-bottom: 0;
}

table.kv th {
  text-align: left;
  font-size: var(--text-meta);
  font-weight: 700;
  color: var(--muted);
  padding: 0 0 0.25rem;
  background: transparent;
}

table.kv td {
  text-align: left;
  padding: 0;
  color: var(--text);
  overflow-wrap: anywhere;
  word-break: normal;
}

table.kv td a {
  display: inline-flex;
  align-items: center;
  flex-wrap: wrap;
  min-height: var(--tap-min);
  color: var(--accent);
  font-weight: 600;
  text-decoration: none;
  overflow-wrap: anywhere;
}

.method-chip {
  display: inline-block;
  font-family: var(--font-mono);
  font-size: var(--text-meta);
  font-weight: 600;
  line-height: 1.3;
  padding: 0.1rem 0.4rem;
  border-radius: var(--radius-xs);
  background: var(--surface-inset);
  border: 1px solid var(--rule);
  color: var(--text);
  vertical-align: baseline;
}

/* Builder */
#fdsn-builder,
#builder-form {
  min-width: 0;
}

.builder-header {
  margin-bottom: 1rem;
}

.url-bar {
  position: static;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius-md);
  padding: 0.875rem 1rem;
  margin-bottom: 1rem;
}

.url-bar-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
}

.panel-heading {
  margin: 0;
  font-size: var(--text-meta);
  font-weight: 700;
  letter-spacing: 0.03em;
  text-transform: uppercase;
  color: var(--muted);
}

.url-preview {
  display: block;
  width: 100%;
  min-width: 0;
  margin: 0.5rem 0 0.75rem;
  padding: 0.6rem 0.75rem;
  background: var(--surface-inset);
  border: 1px solid var(--rule);
  border-radius: var(--radius-sm);
  font-family: var(--font-mono);
  font-size: var(--text-mono);
  line-height: 1.45;
  color: var(--text);
  white-space: normal;
  overflow-wrap: anywhere;
  word-break: normal;
  max-height: 7.5rem;
  overflow-x: hidden;
  overflow-y: auto;
}

.url-bar .action-bar {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 0.5rem;
}

.url-bar .action-bar .btn {
  width: 100%;
  min-width: 0;
}

.url-bar .action-bar .btn.primary {
  grid-column: 1 / -1;
}

.url-bar .action-bar > .btn:last-child:nth-child(even):not(.primary) {
  grid-column: 1 / -1;
}

.mobile-jump-bar {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem;
  margin-bottom: 1rem;
}

.mobile-jump-bar a,
.mobile-jump-bar button {
  flex: 1 1 auto;
  min-height: var(--tap-min);
  display: inline-flex;
  align-items: center;
  justify-content: center;
}

fieldset {
  min-inline-size: 0;
  min-width: 0;
  width: 100%;
  max-width: 100%;
  background: var(--surface);
  border: 1px solid var(--rule);
  border-radius: var(--radius-md);
  padding: 0.9rem 1rem 1.05rem;
  margin: 0 0 1rem;
}

fieldset::after {
  content: "";
  display: table;
  clear: both;
}

fieldset > legend {
  float: left;
  width: 100%;
  padding: 0 0 0.55rem;
  margin: 0 0 0.85rem;
  border-bottom: 1px solid var(--rule);
  font-size: var(--text-h3);
  font-weight: 700;
  line-height: 1.3;
  color: var(--text);
}

fieldset > :not(legend) {
  clear: both;
}

.fieldset--helper {
  background: var(--surface-inset);
  border-style: dashed;
  border-color: var(--border);
}

.form-grid,
.form-grid--1,
.form-grid--2,
.form-grid--4 {
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 0.85rem;
}

.form-grid--1 {
  max-width: 42rem;
}

.field {
  display: flex;
  flex-direction: column;
  gap: 0.35rem;
  min-width: 0;
}

.field > label,
.field-group-label {
  font-size: var(--text-label);
  font-weight: 600;
  line-height: 1.3;
  color: var(--text);
  margin: 0;
}

.field.is-locked > label,
.field.is-locked .field-group-label,
.field.is-locked .hint {
  color: var(--disabled-text);
}

.field input[type="text"],
.field input[type="number"],
.field input[type="search"],
.field select,
.field textarea {
  width: 100%;
  min-width: 0;
  max-width: 100%;
  min-height: var(--tap-min);
  padding: 0.5rem 0.7rem;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--input-bg);
  color: var(--text);
  font-family: inherit;
  font-size: 1rem;
  line-height: 1.35;
  transition: border-color 140ms ease, background-color 140ms ease;
}

.field select {
  text-overflow: ellipsis;
}

.field input:disabled,
.field select:disabled,
.field textarea:disabled,
.field [aria-disabled="true"] {
  background: var(--disabled-bg);
  color: var(--disabled-text);
  border-style: dashed;
  border-color: var(--border);
  opacity: 1;
}

.field [aria-invalid="true"],
input[aria-invalid="true"],
select[aria-invalid="true"],
textarea[aria-invalid="true"] {
  border: 2px solid var(--err-border);
  background: var(--err-bg);
  color: var(--text);
}

.hint {
  font-size: var(--text-meta);
  color: var(--muted);
  line-height: 1.4;
}

.choice-group,
.choice-group--4 {
  display: grid;
  grid-template-columns: minmax(0, 1fr);
  gap: 0.5rem;
  min-width: 0;
}

.choice-group--4 {
  grid-template-columns: repeat(2, minmax(0, 1fr));
}

@media (max-width: 22.49rem) {
  .choice-group--4 {
    grid-template-columns: minmax(0, 1fr);
  }
}

.check-stack {
  display: flex;
  flex-direction: column;
  gap: 0.45rem;
  min-width: 0;
}

.check-row {
  display: flex;
  align-items: center;
  gap: 0.55rem;
  min-height: var(--tap-min);
  min-width: 0;
  padding: 0.45rem 0.75rem;
  border: 1px solid var(--border);
  border-radius: var(--radius-sm);
  background: var(--surface-inset);
  color: var(--text);
  font-size: var(--text-label);
  font-weight: 500;
  line-height: 1.35;
  transition: background-color 140ms ease, border-color 140ms ease, transform 90ms ease;
}

.check-row > span {
  min-width: 0;
  overflow-wrap: break-word;
  word-break: normal;
}

.check-row > span code {
  white-space: nowrap;
}

.check-row input[type="checkbox"],
.check-row input[type="radio"] {
  flex-shrink: 0;
  width: 1.125rem;
  height: 1.125rem;
  margin: 0;
  accent-color: var(--accent);
}

.check-row:not(.is-locked):not(:has(input:disabled)):active {
  background: var(--surface-active);
  transform: translateY(1px);
}

.check-row:has(input:checked) {
  background: var(--accent-soft);
  border-color: var(--accent);
  font-weight: 600;
}

.check-row:has(input:checked) code {
  background: var(--surface);
  border: 1px solid var(--rule);
}

.check-row:has(input:focus-visible) {
  border-color: var(--focus);
}

.check-row.is-locked,
.check-row:has(input:disabled) {
  background: var(--disabled-bg);
  color: var(--disabled-text);
  border-style: dashed;
  border-color: var(--border);
}

.lookup-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.65rem 0.85rem;
  margin-top: 0.85rem;
}

.status-msg {
  display: inline-flex;
  align-items: center;
  min-height: 2rem;
  padding: 0.35rem 0.65rem;
  border-radius: var(--radius-sm);
  border: 1px solid transparent;
  font-size: var(--text-meta);
  font-weight: 500;
  color: var(--muted);
  min-width: 0;
  overflow-wrap: anywhere;
}

.status-msg:empty {
  display: none;
}

.status-msg.is-loading {
  background: var(--info-bg);
  border-color: var(--info-border);
  color: var(--info-text);
}

.status-msg.is-success {
  background: var(--ok-bg);
  border-color: var(--ok-border);
  color: var(--ok-text);
}

.status-msg.is-error {
  background: var(--err-bg);
  border-color: var(--err-border);
  color: var(--err-text);
}

.notice {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.45rem 0.65rem;
  background: var(--warn-bg);
  border: 1px solid var(--warn-border);
  border-left: 4px solid var(--warn-border);
  color: var(--warn-text);
  border-radius: var(--radius-sm);
  padding: 0.65rem 0.85rem;
  font-size: var(--text-label);
  line-height: 1.45;
  margin-bottom: 0.85rem;
}

.notice > span:not(.status-badge),
.preview-meta > span:not(.status-badge) {
  min-width: 0;
  overflow-wrap: anywhere;
}

.notice.is-warn {
  background: var(--warn-bg);
  border-color: var(--warn-border);
  color: var(--warn-text);
}

.notice.is-info {
  background: var(--info-bg);
  border-color: var(--info-border);
  color: var(--info-text);
}

/* Response Inspector */
.inspector {
  margin-top: 1.25rem;
  background: var(--surface);
  border: 1px solid var(--rule);
  border-radius: var(--radius-md);
  padding: 1rem;
}

.inspector-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem 0.75rem;
  margin-bottom: 0.65rem;
}

.status-badge {
  display: inline-flex;
  align-items: center;
  gap: 0.35rem;
  padding: 0.2rem 0.55rem;
  border-radius: var(--radius-sm);
  border: 1px solid var(--rule);
  background: var(--surface-inset);
  color: var(--text);
  font-family: var(--font-mono);
  font-size: var(--text-meta);
  font-weight: 600;
  line-height: 1.3;
}

.status-badge.neutral {
  background: var(--surface-inset);
  border-color: var(--border);
  color: var(--muted);
}

.status-badge.ok {
  background: var(--ok-bg);
  border-color: var(--ok-border);
  color: var(--ok-text);
}

.status-badge.warn {
  background: var(--warn-bg);
  border-color: var(--warn-border);
  color: var(--warn-text);
}

.status-badge.err {
  background: var(--err-bg);
  border-color: var(--err-border);
  color: var(--err-text);
}

.status-badge.info {
  background: var(--info-bg);
  border-color: var(--info-border);
  color: var(--info-text);
}

.preview-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.45rem 0.65rem;
  margin: 0 0 0.65rem;
  padding: 0.5rem 0.75rem;
  border-radius: var(--radius-sm);
  border: 1px solid var(--rule);
  background: var(--surface-inset);
  font-family: var(--font-mono);
  font-size: var(--text-meta);
  line-height: 1.45;
  color: var(--muted);
  overflow-wrap: anywhere;
}

.preview-meta:empty {
  display: none;
}

.preview-meta.state-empty {
  background: var(--surface-inset);
  border-color: var(--rule);
  color: var(--muted);
}

.preview-meta.state-loading {
  background: var(--info-bg);
  border-color: var(--info-border);
  color: var(--info-text);
}

.preview-meta.state-success {
  background: var(--ok-bg);
  border-color: var(--ok-border);
  color: var(--ok-text);
}

.preview-meta.state-info {
  background: var(--info-bg);
  border-color: var(--info-border);
  color: var(--info-text);
}

.preview-meta.state-error {
  background: var(--err-bg);
  border-color: var(--err-border);
  color: var(--err-text);
}

pre.output {
  margin: 0;
  padding: 0.85rem;
  background: var(--surface-inset);
  border: 1px solid var(--rule);
  border-radius: var(--radius-sm);
  color: var(--text);
  font-family: var(--font-mono);
  font-size: var(--text-mono);
  line-height: 1.5;
  min-height: 5.5rem;
  max-height: 20rem;
  overflow: auto;
  white-space: pre-wrap;
  overflow-wrap: anywhere;
  word-break: normal;
  tab-size: 2;
}

pre.output.state-empty {
  color: var(--muted);
  border-style: dashed;
  border-color: var(--border);
}

pre.output.state-loading {
  background: var(--info-bg);
  border-color: var(--info-border);
  color: var(--info-text);
}

pre.output.state-success {
  background: var(--input-bg);
  border-color: var(--ok-border);
  color: var(--text);
}

pre.output.state-info {
  background: var(--info-bg);
  border-color: var(--info-border);
  color: var(--info-text);
}

pre.output.state-error {
  background: var(--err-bg);
  border-color: var(--err-border);
  color: var(--err-text);
}

/* Phone action proportions */
@media (max-width: 39.99rem) {
  .svc-card .links .btn,
  .svc-lead-actions .links .btn,
  .overview-actions .btn {
    flex: 1 1 auto;
    min-height: var(--tap-min);
  }

  .svc-card .links .btn.primary,
  .svc-lead-actions .links .btn.primary,
  .overview-actions .btn.primary {
    flex: 1 1 100%;
  }

  .lookup-bar .btn {
    width: 100%;
  }

  table.kv td code {
    font-size: 0.75rem;
    line-height: 1.45;
  }
}

@media (min-width: 34rem) {
  .header-inner {
    flex-wrap: nowrap;
  }
}

/* State 2: Tablet (40rem - 59.99rem) */
@media (min-width: 40rem) {
  :root {
    --gutter: 1.5rem;
  }

  main {
    margin-top: 1.75rem;
  }

  .footer-inner {
    flex-direction: row;
    align-items: center;
    justify-content: space-between;
    gap: 1rem;
  }

  .svc-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 1rem;
  }

  .svc-grid > .svc-card:only-child,
  .svc-grid > .svc-card:first-child:nth-last-child(3) {
    grid-column: 1 / -1;
  }

  .compat-actions {
    width: auto;
    align-items: flex-end;
  }

  .compat-actions .btn {
    flex: 0 0 auto;
  }

  table.kv {
    display: table;
    table-layout: fixed;
    width: 100%;
  }

  table.kv tbody {
    display: table-row-group;
    width: auto;
  }

  table.kv tr {
    display: table-row;
    padding: 0;
    border-bottom: 0;
  }

  table.kv th,
  table.kv td {
    display: table-cell;
    width: auto;
    vertical-align: top;
    padding: 0.7rem 0.9rem;
    border-bottom: 1px solid var(--rule);
  }

  table.kv tr:last-child th,
  table.kv tr:last-child td {
    border-bottom: 0;
  }

  table.kv th {
    width: clamp(9.375rem, 30%, 13.125rem);
    background: var(--surface-inset);
    color: var(--text);
    font-size: var(--text-label);
  }

  table.kv tr:first-child th {
    border-top-left-radius: calc(var(--radius-md) - 1px);
  }

  table.kv tr:last-child th {
    border-bottom-left-radius: calc(var(--radius-md) - 1px);
  }

  table.kv td a {
    min-height: 0;
    padding: 0.15rem 0;
  }

  .url-bar {
    padding: 0.45rem 0.85rem;
  }

  .url-preview {
    margin: 0.2rem 0 0.3rem;
    padding: 0.28rem 0.6rem;
    line-height: 1.35;
    white-space: nowrap;
    overflow-x: auto;
    overflow-y: hidden;
    max-height: none;
    scrollbar-width: thin;
  }

  .url-bar .action-bar {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
  }

  .url-bar .action-bar .btn {
    width: auto;
  }

  .url-bar .action-bar .btn.primary,
  .url-bar .action-bar > .btn:last-child:nth-child(even):not(.primary) {
    grid-column: auto;
  }

  .mobile-jump-bar {
    display: none;
  }

  fieldset {
    padding: 1.05rem 1.25rem 1.2rem;
  }

  .form-grid,
  .form-grid--2,
  .form-grid--4 {
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 0.95rem 1rem;
  }

  .form-grid--1 {
    grid-template-columns: minmax(0, 1fr);
  }

  .field--span-all {
    grid-column: 1 / -1;
  }

  .choice-group {
    grid-template-columns: repeat(auto-fit, minmax(10.5rem, 1fr));
  }

  .choice-group--4 {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }

  .inspector {
    padding: 1.125rem 1.25rem;
  }
}

@media (min-width: 40rem) and (max-width: 59.99rem) {
  .field--span-tablet {
    grid-column: 1 / -1;
  }
}

@media (min-width: 40rem) and (min-height: 621px) {
  .url-bar {
    position: sticky;
    top: 0;
    z-index: 20;
    box-shadow: var(--shadow-elev);
  }

  input,
  select,
  button,
  a,
  fieldset,
  [tabindex] {
    scroll-margin-top: 9.5rem;
  }
}

@media (min-width: 48rem) {
  .page-masthead {
    flex-direction: row;
    flex-wrap: wrap;
    align-items: flex-end;
    justify-content: space-between;
    gap: 1rem 1.5rem;
  }

  .masthead-copy {
    flex: 1 1 24rem;
  }

  .masthead-actions {
    flex: 0 1 auto;
  }

  .svc-lead {
    grid-template-columns: minmax(0, 1fr) auto;
    align-items: center;
    gap: 1rem 1.5rem;
    border-top: 1px solid var(--rule);
    border-left: 4px solid var(--accent);
    padding: 1.25rem 1.375rem;
  }

  .svc-lead-actions {
    align-items: flex-end;
  }

  .svc-lead-actions .links {
    justify-content: flex-end;
  }

  .compat-bar {
    flex-direction: row;
    align-items: center;
    justify-content: space-between;
    gap: 1.25rem;
  }

  .compat-actions {
    flex-shrink: 0;
  }

  .compat-actions .inline-links {
    font-size: var(--text-meta);
    gap: 0.1rem 0.35rem;
    justify-content: flex-end;
    white-space: nowrap;
  }
}

/* State 3: Desktop (>= 60rem) */
@media (min-width: 60rem) {
  nav.crumbs a,
  nav.crumbs span:not(.crumb-sep),
  nav.crumbs [aria-current="page"],
  .footer-nav a,
  .inline-links a {
    min-height: 2.25rem;
  }

  .svc-card .inline-links {
    font-size: var(--text-meta);
    gap: 0.1rem 0.3rem;
  }

  .svc-grid {
    grid-template-columns: repeat(auto-fit, minmax(17.5rem, 1fr));
  }

  .svc-grid > .svc-card:first-child:nth-last-child(3) {
    grid-column: auto;
  }

  .svc-grid:has(> .svc-card:nth-child(4):last-child) {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }

  table.kv th {
    width: 13.75rem;
  }

  .url-preview {
    white-space: normal;
    overflow-x: hidden;
    overflow-y: auto;
    max-height: 4.25rem;
  }

  .form-grid {
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 1rem 1.125rem;
  }

  .form-grid--1 {
    grid-template-columns: minmax(0, 1fr);
  }

  .form-grid--2 {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }

  .form-grid--4,
  .choice-group--4 {
    grid-template-columns: repeat(4, minmax(0, 1fr));
  }

  pre.output {
    max-height: 25rem;
  }
}

/* Link active touch & pointer feedback */
.brand:active {
  background: var(--accent-soft);
  color: var(--text);
  text-decoration: underline;
  text-underline-offset: 0.18em;
  border-radius: var(--radius-xs);
}

nav.crumbs a:active,
.footer-nav a:active,
.inline-links a:active,
table.kv td a:active {
  background: var(--accent-soft);
  color: var(--accent);
  text-decoration: underline;
  text-underline-offset: 0.18em;
  border-radius: var(--radius-xs);
}

/* Pointer capability refinements */
@media (hover: hover) and (pointer: fine) {
  .brand:hover,
  nav.crumbs a:hover,
  .footer-nav a:hover,
  .inline-links a:hover,
  table.kv td a:hover {
    text-decoration: underline;
    text-underline-offset: 0.18em;
  }

  nav.crumbs a:hover {
    background: var(--surface-hover);
  }

  #theme-toggle.theme-toggle:hover {
    background: var(--surface-hover);
    border-color: var(--border-strong);
  }

  #theme-toggle.theme-toggle[aria-pressed="true"]:hover {
    border-color: var(--accent-hover);
  }

  a.btn:not([aria-disabled="true"]):hover,
  button.btn:not(:disabled):not([aria-disabled="true"]):hover {
    background: var(--surface-hover);
    border-color: var(--border-strong);
  }

  a.btn.primary:not([aria-disabled="true"]):hover,
  button.btn.primary:not(:disabled):not([aria-disabled="true"]):hover {
    background: var(--accent-hover);
    border-color: var(--accent-hover);
  }

  a.btn.btn-accent-outline:not([aria-disabled="true"]):hover,
  button.btn.btn-accent-outline:not(:disabled):not([aria-disabled="true"]):hover {
    background: var(--accent-soft);
    border-color: var(--accent);
  }

  a.btn.btn-quiet:not([aria-disabled="true"]):hover,
  button.btn.btn-quiet:not(:disabled):not([aria-disabled="true"]):hover {
    background: var(--surface-hover);
    border-color: var(--border-strong);
  }

  .field input[type="text"]:not(:disabled):hover,
  .field input[type="number"]:not(:disabled):hover,
  .field input[type="search"]:not(:disabled):hover,
  .field select:not(:disabled):hover,
  .field textarea:not(:disabled):hover {
    border-color: var(--border-strong);
  }

  .check-row:not(.is-locked):not(:has(input:disabled)):hover {
    background: var(--surface-hover);
    border-color: var(--border-strong);
  }

  .check-row:has(input:checked):not(.is-locked):not(:has(input:disabled)):hover {
    border-color: var(--accent-hover);
  }
}

@media (min-width: 60rem) and (pointer: fine) {
  .field input[type="text"],
  .field input[type="number"],
  .field input[type="search"],
  .field select,
  .field textarea {
    font-size: 0.9375rem;
  }
}

@media (pointer: coarse) {
  nav.crumbs a,
  nav.crumbs span:not(.crumb-sep),
  nav.crumbs [aria-current="page"],
  .footer-nav a,
  .inline-links a,
  table.kv td a {
    min-height: var(--tap-min);
  }
}

/* Visibility utility kept last in cascade */
[hidden],
.hidden {
  display: none;
}

@media (prefers-reduced-motion: reduce) {
  *,
  *::before,
  *::after {
    animation-duration: 0.01ms !important;
    animation-iteration-count: 1 !important;
    transition-duration: 0.01ms !important;
    scroll-behavior: auto !important;
  }

  a.btn:active,
  button.btn:active,
  #theme-toggle.theme-toggle:active,
  .check-row:active {
    transform: none !important;
  }
}
"#;
