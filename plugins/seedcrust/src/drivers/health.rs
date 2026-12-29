//! Driver health: running state, quiet time and the warn-once-per-episode rule (#163).

use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime};

/// Statuses published by the health task, read by `INFO` and the plugin health reply.
pub type SharedStatuses = Arc<RwLock<Vec<DriverStatus>>>;

/// What the operator sees per configured Driver.
#[derive(Debug, Clone, PartialEq)]
pub struct DriverStatus {
    pub name: String,
    pub running: bool,
    pub last_record: Option<SystemTime>,
    pub reconnects: u64,
    pub last_error: Option<String>,
    pub problem: Option<String>,
}

/// Reconnect count and last error a Driver can report; `None` / `0` when it has neither.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DriverHealth {
    pub reconnects: u64,
    pub last_error: Option<String>,
}

/// Why a Driver is a problem. A change of kind starts a new episode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProblemKind {
    NotRunning,
    Quiet,
}

/// `quiet_warn_secs = 0` switches the quiet check off.
pub fn assess(running: bool, quiet_for: Duration, quiet_warn_secs: u64) -> Option<ProblemKind> {
    if !running {
        Some(ProblemKind::NotRunning)
    } else if quiet_warn_secs > 0 && quiet_for >= Duration::from_secs(quiet_warn_secs) {
        Some(ProblemKind::Quiet)
    } else {
        None
    }
}

pub fn problem_text(kind: ProblemKind, quiet_for: Duration) -> String {
    match kind {
        ProblemKind::NotRunning => "not running".to_string(),
        ProblemKind::Quiet => format!("no record for {} s", quiet_for.as_secs()),
    }
}

/// The log line (level, message) for a move from `prev` to `now`, or `None` within an episode.
pub fn transition(
    name: &str,
    prev: Option<ProblemKind>,
    now: Option<ProblemKind>,
    quiet_for: Duration,
) -> Option<(&'static str, String)> {
    match (prev, now) {
        (a, Some(k)) if a != Some(k) => Some((
            "WARN",
            format!("driver '{name}': {}", problem_text(k, quiet_for)),
        )),
        (Some(_), None) => Some(("INFO", format!("driver '{name}' recovered"))),
        _ => None,
    }
}

/// Text for the plugin health reply, `None` when every Driver is fine.
pub fn degraded_text(statuses: &[DriverStatus]) -> Option<String> {
    let parts: Vec<String> = statuses
        .iter()
        .filter_map(|s| s.problem.as_ref().map(|p| format!("{}: {p}", s.name)))
        .collect();
    (!parts.is_empty()).then(|| parts.join("; "))
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);

    #[test]
    fn a_stopped_driver_is_a_problem_even_with_the_quiet_check_off() {
        assert_eq!(assess(false, S, 0), Some(ProblemKind::NotRunning));
    }

    #[test]
    fn quiet_needs_a_limit_and_enough_silence() {
        assert_eq!(assess(true, S * 100, 0), None);
        assert_eq!(assess(true, S * 9, 10), None);
        assert_eq!(assess(true, S * 10, 10), Some(ProblemKind::Quiet));
    }

    #[test]
    fn an_episode_warns_once_and_recovery_informs_once() {
        let q = Some(ProblemKind::Quiet);
        let (lvl, msg) = transition("a", None, q, S).unwrap();
        assert_eq!(lvl, "WARN");
        assert!(msg.contains("'a'") && msg.contains("no record"));
        assert!(transition("a", q, q, S * 5).is_none());
        assert_eq!(transition("a", q, None, S).unwrap().0, "INFO");
        assert!(transition("a", None, None, S).is_none());
        let dead = Some(ProblemKind::NotRunning);
        assert_eq!(transition("a", q, dead, S).unwrap().0, "WARN");
    }

    #[test]
    fn degraded_text_joins_only_problems() {
        let st = |name: &str, problem: Option<&str>| DriverStatus {
            name: name.into(),
            running: true,
            last_record: None,
            reconnects: 0,
            last_error: None,
            problem: problem.map(Into::into),
        };
        assert_eq!(degraded_text(&[st("a", None)]), None);
        let all = [
            st("a", Some("not running")),
            st("b", None),
            st("c", Some("x")),
        ];
        assert_eq!(degraded_text(&all).as_deref(), Some("a: not running; c: x"));
    }
}
