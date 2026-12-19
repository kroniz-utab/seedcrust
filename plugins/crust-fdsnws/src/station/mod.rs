//! Two-tier `rkyv` [`StationCache`], multi-format Inventory parser (StationXML 1.x, SC3ML,
//! Dataless SEED), debounced `notify` watcher, and O(1)-memory `fdsnws-station` v1.1 streaming.

pub mod cache;
pub mod format;
pub mod handler;
pub mod parser;
pub mod tier2;
pub mod watcher;

pub use cache::{
    ChannelEntry, CommentEntry, EquipmentEntry, NetworkEntry, OperatorEntry, RestrictedStatus,
    STATION_CACHE_SCHEMA_VERSION, StationCache, StationCacheData, StationEntry, StationError,
};
pub use parser::{InventoryFormat, detect_format, parse_inventory_bytes, parse_inventory_file};
pub use tier2::{Tier2LoadOutcome, try_load_tier2_from_context, try_load_tier2_from_root};
pub use watcher::spawn_station_cache_watcher;
