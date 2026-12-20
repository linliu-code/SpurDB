// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Refuses writes while snapshot commits keep failing. See docs/configurations.md#iceberg-catalog-and-commits.

use std::sync::Mutex;
use std::time::{Duration, Instant};

const MAX_COOLDOWN: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub struct CommitHealth {
    max_failures: u32,
    grace: Duration,
    first_cooldown: Duration,
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    failures: u32,
    streak_start: Option<Instant>,
    last_success: Instant,
    open_until: Option<Instant>,
    probing: bool,
    cooldown: Duration,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Refused {
    pub failures: u32,
    pub retry_after_secs: u64,
}

impl CommitHealth {
    pub fn new(max_failures: u32, grace: Duration, commit_interval: Duration) -> Self {
        let first_cooldown = commit_interval
            .max(Duration::from_secs(1))
            .min(MAX_COOLDOWN);
        Self {
            max_failures: max_failures.max(1),
            grace,
            first_cooldown,
            state: Mutex::new(State {
                failures: 0,
                streak_start: None,
                last_success: Instant::now(),
                open_until: None,
                probing: false,
                cooldown: first_cooldown,
            }),
        }
    }

    /// One finished commit attempt that carried files.
    pub fn record(&self, ok: bool) {
        self.record_at(ok, Instant::now());
    }

    fn record_at(&self, ok: bool, now: Instant) {
        let mut s = self.state.lock().unwrap();
        if ok {
            s.failures = 0;
            s.streak_start = None;
            s.last_success = now;
            s.open_until = None;
            s.probing = false;
            s.cooldown = self.first_cooldown;
            return;
        }
        s.failures = s.failures.saturating_add(1);
        let streak_start = *s.streak_start.get_or_insert(now);
        match s.open_until {
            // Still cooling down: files admitted before the breaker opened are still failing.
            Some(until) if now < until && !s.probing => {}
            // Half-open, and the probe failed.
            Some(_) => {
                s.cooldown = (s.cooldown * 2).min(MAX_COOLDOWN);
                s.open_until = Some(now + s.cooldown);
                s.probing = false;
            }
            None if s.failures >= self.max_failures
                && now.duration_since(streak_start) >= self.grace =>
            {
                s.open_until = Some(now + s.cooldown);
            }
            None => {}
        }
    }

    /// `Err` while cooling down; each cooldown that ends admits one write, whose commit decides.
    pub fn admit(&self) -> Result<(), Refused> {
        self.admit_at(Instant::now())
    }

    fn admit_at(&self, now: Instant) -> Result<(), Refused> {
        let mut s = self.state.lock().unwrap();
        match s.open_until {
            Some(until) if now < until => Err(Refused {
                failures: s.failures,
                retry_after_secs: (until - now).as_secs_f64().ceil().max(1.0) as u64,
            }),
            // A hanging catalog would otherwise admit every write for a whole commit timeout.
            Some(_) => {
                s.open_until = Some(now + s.cooldown);
                s.probing = true;
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// Open or half-open: no commit has succeeded since the breaker opened.
    pub fn is_open(&self) -> bool {
        self.state.lock().unwrap().open_until.is_some()
    }

    pub fn consecutive_failures(&self) -> u32 {
        self.state.lock().unwrap().failures
    }

    /// Since the last successful commit, or since the writer started.
    pub fn since_last_commit(&self) -> Duration {
        self.state.lock().unwrap().last_success.elapsed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);

    fn health() -> (CommitHealth, Instant) {
        (CommitHealth::new(3, 30 * S, 2 * S), Instant::now())
    }

    #[test]
    fn opens_only_after_enough_failures_and_the_grace_period() {
        let (h, t) = health();
        for i in 0..5 {
            h.record_at(false, t + i * S);
        }
        assert_eq!(
            h.admit_at(t + 5 * S),
            Ok(()),
            "five failures inside the grace period"
        );
        h.record_at(false, t + 30 * S);
        assert_eq!(
            h.admit_at(t + 30 * S),
            Err(Refused {
                failures: 6,
                retry_after_secs: 2
            })
        );
        assert!(h.is_open());
    }

    #[test]
    fn an_idle_writer_does_not_open_early_in_a_blip() {
        let (h, t) = health();
        let later = t + 3600 * S;
        for i in 0..3 {
            h.record_at(false, later + i * S);
        }
        assert_eq!(h.admit_at(later + 3 * S), Ok(()));
    }

    #[test]
    fn a_success_resets_the_streak() {
        let (h, t) = health();
        h.record_at(false, t);
        h.record_at(false, t + S);
        h.record_at(true, t + 2 * S);
        h.record_at(false, t + 31 * S);
        h.record_at(false, t + 32 * S);
        h.record_at(false, t + 33 * S);
        assert_eq!(
            h.admit_at(t + 33 * S),
            Ok(()),
            "the new streak started at 31s"
        );
        assert_eq!(h.consecutive_failures(), 3);
    }

    #[test]
    fn half_open_admits_then_a_failed_probe_doubles_the_cooldown() {
        let (h, t) = health();
        for i in [0, 1, 30] {
            h.record_at(false, t + i * S);
        }
        assert!(h.admit_at(t + 31 * S).is_err());
        h.record_at(false, t + 31 * S);
        assert!(
            h.admit_at(t + 31 * S).is_err(),
            "a failure while cooling down changes nothing"
        );
        assert_eq!(
            h.admit_at(t + 32 * S),
            Ok(()),
            "half-open after the 2s cooldown"
        );
        h.record_at(false, t + 33 * S);
        assert_eq!(
            h.admit_at(t + 33 * S),
            Err(Refused {
                failures: 5,
                retry_after_secs: 4
            })
        );
        h.record_at(true, t + 40 * S);
        assert!(!h.is_open());
        assert_eq!(h.admit_at(t + 40 * S), Ok(()));
    }

    #[test]
    fn half_open_admits_one_probe_per_cooldown() {
        let (h, t) = health();
        for i in [0, 1, 30] {
            h.record_at(false, t + i * S);
        }
        assert_eq!(h.admit_at(t + 32 * S), Ok(()), "the probe");
        assert_eq!(
            h.admit_at(t + 32 * S),
            Err(Refused {
                failures: 3,
                retry_after_secs: 2
            }),
            "only one write while the probe's commit is pending"
        );
        assert_eq!(
            h.admit_at(t + 34 * S),
            Ok(()),
            "a probe whose commit never ran does not wedge the breaker"
        );
    }

    #[test]
    fn the_cooldown_is_capped() {
        let h = CommitHealth::new(1, Duration::ZERO, 600 * S);
        let t = Instant::now();
        h.record_at(false, t);
        assert_eq!(h.admit_at(t).unwrap_err().retry_after_secs, 60);
        let mut now = t;
        for _ in 0..5 {
            now += 61 * S;
            h.record_at(false, now);
        }
        assert_eq!(h.admit_at(now).unwrap_err().retry_after_secs, 60);
    }
}
