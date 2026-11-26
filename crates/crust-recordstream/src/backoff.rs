use std::time::Duration;

/// Exponential backoff reconnection policy.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BackoffPolicy {
    pub initial: Duration,
    pub max: Duration,
    pub multiplier: f64,
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self {
            initial: Duration::from_secs(1),
            max: Duration::from_secs(30),
            multiplier: 2.0,
        }
    }
}

/// Stateful exponential backoff tracker.
#[derive(Debug, Clone, Copy)]
pub struct BackoffState {
    policy: BackoffPolicy,
    current: Duration,
    attempts: u32,
}

impl BackoffState {
    pub fn new(policy: BackoffPolicy) -> Self {
        Self {
            policy,
            current: policy.initial,
            attempts: 0,
        }
    }

    /// Return the next delay and advance the backoff window.
    pub fn next_delay(&mut self) -> Duration {
        let delay = self.current.min(self.policy.max);
        self.attempts = self.attempts.saturating_add(1);
        let scaled_secs = delay.as_secs_f64() * self.policy.multiplier.max(1.0);
        let next = if scaled_secs.is_finite() {
            Duration::from_secs_f64(scaled_secs.min(self.policy.max.as_secs_f64()))
        } else {
            self.policy.max
        };
        self.current = next.max(self.policy.initial).min(self.policy.max);
        delay
    }

    /// Reset backoff delay after a healthy connection/packet receipt.
    pub fn reset(&mut self) {
        self.current = self.policy.initial;
        self.attempts = 0;
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }
}
