use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use crust_inventory::InventoryReader;
use crust_plugin_sdk::{PluginContext, ScopeFilter, ScopeRule, ScopedStation};
use tokio::sync::watch;

/// Metadata for a station tracked by `Inventory` and/or active `Scope` rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VisibleStationMeta {
    /// Canonical `NET_STA` identifier used on SeedLink wire.
    pub station_id: String,
    pub network: String,
    pub station: String,
    pub description: String,
}

#[derive(Debug, Clone)]
struct ScopeInner {
    inventory_mapped: bool,
    inventory_stations: Vec<VisibleStationMeta>,
    station_tags: BTreeMap<String, Vec<String>>,
    default_tags: Vec<String>,
    assigned_stations: Option<BTreeSet<String>>,
    scope_rules: Vec<ScopeRule>,
    fencing_generation: u64,
}

/// Thread-safe, live-updatable station visibility coordinator bridging CrustComP
/// `PluginContext` (`Inventory`, `Station Binding` tags), `AssignStations`/`UnassignStations`,
/// and `SetScope` into async SeedLink server sessions.
#[derive(Clone)]
pub struct ScopeState {
    inner: Arc<RwLock<ScopeInner>>,
    rev_tx: watch::Sender<u64>,
}

impl ScopeState {
    pub fn new(ctx: Option<&PluginContext>) -> Self {
        let (rev_tx, _) = watch::channel(0u64);
        let mut inner = ScopeInner {
            inventory_mapped: false,
            inventory_stations: Vec::new(),
            station_tags: BTreeMap::new(),
            default_tags: Vec::new(),
            assigned_stations: None,
            scope_rules: Vec::new(),
            fencing_generation: 0,
        };
        if let Some(c) = ctx {
            apply_context(&mut inner, c);
        }
        Self {
            inner: Arc::new(RwLock::new(inner)),
            rev_tx,
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.rev_tx.subscribe()
    }

    pub fn reload_from_context(&self, ctx: &PluginContext) {
        if let Ok(mut guard) = self.inner.write() {
            apply_context(&mut guard, ctx);
        }
        self.bump_revision();
    }

    pub fn assign_stations(&self, generation: u64, stations: &[String]) {
        if let Ok(mut guard) = self.inner.write() {
            if generation <= guard.fencing_generation {
                return;
            }
            guard.fencing_generation = generation;
            guard.assigned_stations = Some(stations.iter().cloned().collect());
        }
        self.bump_revision();
    }

    pub fn unassign_stations(&self, generation: u64, stations: &[String]) {
        if let Ok(mut guard) = self.inner.write() {
            if generation <= guard.fencing_generation {
                return;
            }
            guard.fencing_generation = generation;
            let assigned = guard.assigned_stations.get_or_insert_with(BTreeSet::new);
            for s in stations {
                assigned.remove(s);
            }
        }
        self.bump_revision();
    }

    pub fn set_scope_rules(&self, rules: &[String]) -> Result<(), String> {
        let parsed = ScopeFilter::parse_rules(rules)?;
        if let Ok(mut guard) = self.inner.write() {
            guard.scope_rules = parsed;
        }
        self.bump_revision();
        Ok(())
    }

    /// Check whether `station_id` (`NET_STA` or `NET.STA`) is currently visible.
    pub fn is_station_visible(&self, station_id: &str) -> bool {
        let Ok(guard) = self.inner.read() else {
            return false;
        };
        let (net, sta) = split_net_sta(station_id);
        let dot_id = if net.is_empty() {
            sta.to_string()
        } else {
            format!("{net}.{sta}")
        };

        if guard.inventory_mapped
            && !guard
                .inventory_stations
                .iter()
                .any(|s| s.network == net && s.station == sta)
        {
            return false;
        }

        is_allowed_by_rules(&guard, &dot_id, net, sta)
    }

    /// Return all visible stations currently declared in `Inventory` (empty if no `inventory.rkyv`
    /// is mapped; callers merge with Ringbuffer stations when unmapped).
    pub fn inventory_visible_stations(&self) -> (bool, Vec<VisibleStationMeta>) {
        let Ok(guard) = self.inner.read() else {
            return (false, Vec::new());
        };
        if !guard.inventory_mapped {
            return (false, Vec::new());
        }
        let visible = guard
            .inventory_stations
            .iter()
            .filter(|meta| {
                let dot_id = format!("{}.{}", meta.network, meta.station);
                is_allowed_by_rules(&guard, &dot_id, &meta.network, &meta.station)
            })
            .cloned()
            .collect();
        (true, visible)
    }

    fn bump_revision(&self) {
        let next = self.rev_tx.borrow().wrapping_add(1);
        let _ = self.rev_tx.send(next);
    }
}

fn is_allowed_by_rules(guard: &ScopeInner, dot_id: &str, net: &str, sta: &str) -> bool {
    if let Some(assigned) = &guard.assigned_stations
        && !assigned.contains(dot_id)
    {
        return false;
    }
    let tags = guard
        .station_tags
        .get(dot_id)
        .map(Vec::as_slice)
        .unwrap_or_else(|| guard.default_tags.as_slice());
    let scoped = ScopedStation {
        network: net,
        station: sta,
        tags,
    };
    ScopeFilter::matches_parsed(&guard.scope_rules, &scoped)
}

fn apply_context(inner: &mut ScopeInner, ctx: &PluginContext) {
    inner.default_tags = ctx.config().tags().to_vec();
    inner.station_tags.clear();
    inner.inventory_stations.clear();

    if let Some(inv) = ctx.inventory() {
        inner.inventory_mapped = true;
        let mut seen = BTreeSet::new();
        for st in inv.stations() {
            let net = st.network.to_string();
            let sta = st.code.to_string();
            let dot_id = format!("{net}.{sta}");
            if !seen.insert(dot_id.clone()) {
                continue;
            }
            let tags = ctx.cached_station_tags(&net, &sta).to_vec();
            inner.station_tags.insert(dot_id, tags);
            let station_id = if net.is_empty() {
                sta.clone()
            } else {
                format!("{net}_{sta}")
            };
            inner.inventory_stations.push(VisibleStationMeta {
                station_id,
                network: net,
                station: sta,
                description: if st.site_name.is_empty() {
                    format!("{}.{}", st.network, st.code)
                } else {
                    st.site_name.to_string()
                },
            });
        }
    } else {
        inner.inventory_mapped = false;
    }
}

/// Split canonical `NET_STA` or `NET.STA` into `(net, sta)`.
pub fn split_net_sta(station_id: &str) -> (&str, &str) {
    if let Some((n, s)) = station_id.split_once('_') {
        (n, s)
    } else if let Some((n, s)) = station_id.split_once('.') {
        (n, s)
    } else {
        ("", station_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_fencing_generation_is_rejected() {
        let scope = ScopeState::new(None);
        let rev_rx = scope.subscribe();

        scope.assign_stations(2, &["XX.STA1".to_string()]);
        assert_eq!(*rev_rx.borrow(), 1);
        assert!(scope.is_station_visible("XX_STA1"));
        assert!(!scope.is_station_visible("XX_STA2"));

        // Equal and lower generations must be rejected without mutating state or bumping revision.
        scope.assign_stations(2, &["XX.STA2".to_string()]);
        assert_eq!(*rev_rx.borrow(), 1);
        assert!(scope.is_station_visible("XX_STA1"));
        assert!(!scope.is_station_visible("XX_STA2"));

        scope.assign_stations(1, &["XX.STA2".to_string()]);
        assert_eq!(*rev_rx.borrow(), 1);
        assert!(scope.is_station_visible("XX_STA1"));
        assert!(!scope.is_station_visible("XX_STA2"));

        scope.unassign_stations(2, &["XX.STA1".to_string()]);
        assert_eq!(*rev_rx.borrow(), 1);
        assert!(scope.is_station_visible("XX_STA1"));

        // Strictly newer generation succeeds.
        scope.unassign_stations(3, &["XX.STA1".to_string()]);
        assert_eq!(*rev_rx.borrow(), 2);
        assert!(!scope.is_station_visible("XX_STA1"));
    }
}
