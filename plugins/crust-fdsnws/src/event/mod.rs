//! `fdsnws-event` v1.2 catalog backend, pluggable [`EventDriver`] trait, [`SqlEventDriver`]
//! (SQLite WAL, PostgreSQL, MySQL/MariaDB), QuakeML 1.2 ingestion/watching, and HTTP handlers.

pub mod driver;
pub mod format;
pub mod handler;
pub mod quakeml;
pub mod sql;

pub use driver::{
    BoxFuture, EventDriver, EventError, EventMagnitudeRecord, EventOrderBy, EventQuery, EventRecord,
};
pub use format::{
    QuakeMlRenderOptions, render_catalogs_xml, render_contributors_xml, render_events_geojson,
    render_events_quakeml, render_events_text,
};
pub use quakeml::{
    ImportStats, filter_quakeml_event_xml, import_quakeml_dir, import_quakeml_file,
    import_quakeml_path, parse_quakeml_str, spawn_quakeml_ingest_task,
};
pub use sql::{SqlEventDriver, resolve_database_url};
