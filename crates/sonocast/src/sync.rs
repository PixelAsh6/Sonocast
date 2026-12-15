//! Sync engine primitives (P3): per-link clock offset estimation and the
//! drift controller (decision 7).
//!
//! Threshold evidence (docs/spec.md A7): two sources in one room fuse below
//! ~40 ms and echo above 50-100 ms; a non-pitch-compensating 2% rate change
//! is +34 cents. Defaults: deadband 10 ms, seek beyond 150 ms (same room),
//! nudge rate bounded by the player's capabilities.

use std::collections::VecDeque;

/// NTP-style clock offset estimator for one link.
///
/// Offsets are `peer_mono - my_mono` in ms. The estimate uses the min-RTT
/// window, which discards asymmetric-delay outliers.
#[derive(Debug)]
pub struct ClockSync {
    samples: VecDeque<(u64, i64)>, // (rtt_ms, offset_ms)
    window: usize,
    keep_best: usize,
}

impl Default for ClockSync {
    fn default() -> Self {
        Self::new()
    }
}

impl ClockSync {
    pub fn new() -> Self {
        ClockSync {
            samples: VecDeque::new(),
            window: 12,
            keep_best: 4,
        }
    }

    /// Observe one exchange. `t0` my mono at send, `t1`/`t2` peer mono at
    /// receive/reply (the peer stamps once: t1 == t2 is acceptable), `t3` my
    /// mono at reply receive.
    pub fn observe(&mut self, t0: u64, t1: u64, t2: u64, t3: u64) {
        let rtt = t3.saturating_sub(t0).saturating_sub(t2.saturating_sub(t1));
        // My clock at the peer's reply instant, minus half the round trip.
        let my_at_peer = t3 as i64 - (rtt as f64 / 2.0).round() as i64;
        let offset = t2 as i64 - my_at_peer;
        self.samples.push_back((rtt, offset));
        while self.samples.len() > self.window {
            self.samples.pop_front();
        }
    }

    /// Offset estimate (peer - me, ms) from the lowest-RTT samples, or
    /// `None` until data exists.
    pub fn offset(&self) -> Option<i64> {
        if self.samples.is_empty() {
            return None;
        }
        let mut by_rtt: Vec<_> = self.samples.iter().copied().collect();
        by_rtt.sort_by_key(|(rtt, _)| *rtt);
        let n = by_rtt.len().min(self.keep_best);
        let sum: i64 = by_rtt[..n].iter().map(|(_, off)| off).sum();
        Some(sum / n as i64)
    }

    pub fn rtt(&self) -> Option<u64> {
        self.samples.iter().map(|(rtt, _)| *rtt).min()
    }
}

/// One correction decision of the drift controller.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Action {
    /// In tolerance, rate 1.0, nothing to do.
    None,
    /// Set the player rate (pitch-safe cap applied by the caller).
    Rate(f32),
    /// Error beyond the seek threshold: seek to the target.
    SeekTo,
}

/// Policy knobs (decision 7 / default K).
#[derive(Debug, Clone, Copy)]
pub struct DriftPolicy {
    /// Errors inside this are ignored (ms).
    pub deadband_ms: i64,
    /// Errors past the deadband but below this only reset the rate to 1.0;
    /// nudging below the floor just rings (ms).
    pub nudge_floor_ms: i64,
    /// Errors beyond this trigger a hard seek (ms).
    pub seek_ms: i64,
    /// Error over this window converts into a rate delta (ms).
    pub nudge_window_ms: i64,
    /// Biggest rate step per correction pass.
    pub max_step: f32,
    /// Rate-change cap when the player pitch-compensates.
    pub cap_pitch_preserving: f32,
    /// Rate-change cap when it does not.
    pub cap_plain: f32,
}

impl Default for DriftPolicy {
    fn default() -> Self {
        DriftPolicy {
            deadband_ms: 10,
            nudge_floor_ms: 25,
            seek_ms: 150,
            nudge_window_ms: 2_000,
            max_step: 0.005,
            cap_pitch_preserving: 0.02,
            cap_plain: 0.003,
        }
    }
}

/// Follower drift control (decision 7): shared-clock start, rate nudge
/// within the seek threshold, hard seek beyond.
#[derive(Debug)]
pub struct DriftController {
    policy: DriftPolicy,
    rate: f32,
    was_nudging: bool,
}

impl DriftController {
    pub fn new(policy: DriftPolicy) -> Self {
        DriftController {
            policy,
            rate: 1.0,
            was_nudging: false,
        }
    }

    /// Feed the current error (target - local, ms). `pitch_preserving`
    /// selects the wider rate cap (both hosts support it today).
    pub fn step(&mut self, err_ms: i64, pitch_preserving: bool) -> Action {
        let cap = if pitch_preserving {
            self.policy.cap_pitch_preserving
        } else {
            self.policy.cap_plain
        };
        let aerr = err_ms.abs();
        if aerr <= self.policy.deadband_ms {
            self.was_nudging = false;
            if self.rate != 1.0 {
                self.rate = 1.0;
                return Action::Rate(1.0);
            }
            return Action::None;
        }
        if aerr > self.policy.seek_ms {
            self.rate = 1.0;
            self.was_nudging = false;
            return Action::SeekTo;
        }
        if aerr <= self.policy.nudge_floor_ms {
            // Small drift: hold rate 1.0; nudging here only rings.
            self.was_nudging = false;
            if self.rate != 1.0 {
                self.rate = 1.0;
                return Action::Rate(1.0);
            }
            return Action::None;
        }
        // Inside the nudge band: steer toward the desired rate smoothly.
        let desired = 1.0 + (err_ms as f32 / self.policy.nudge_window_ms as f32).clamp(-cap, cap);
        let step = ((desired - self.rate) * 0.5).clamp(-self.policy.max_step, self.policy.max_step);
        self.rate += step;
        self.was_nudging = true;
        Action::Rate(self.rate)
    }

    pub fn rate(&self) -> f32 {
        self.rate
    }

    pub fn nudging(&self) -> bool {
        self.was_nudging
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clock_offset_recovers_peer_lead() {
        let mut cs = ClockSync::new();
        // Peer clock leads mine by 250 ms, symmetric 40 ms RTT.
        // t0=1000 (mine), peer receives at 1020 its-clock = 1000+20+250=1270,
        // replies instantly, arrives mine at 1040.
        cs.observe(1_000, 1_270, 1_270, 1_040);
        let off = cs.offset().expect("sample");
        assert!((off - 250).abs() <= 1, "offset {off}");
        assert_eq!(cs.rtt(), Some(40));
    }

    #[test]
    fn clock_offset_prefers_low_rtt_samples() {
        let mut cs = ClockSync::new();
        // Biased sample: slow in BOTH directions, so its measured RTT is the
        // highest and the min-RTT window drops it.
        cs.observe(1_000, 1_360, 1_360, 1_060); // rtt 60, offset ~330
        // Clean samples at rtt 40.
        for i in 0..6 {
            cs.observe(
                2_000 + i * 100,
                2_270 + i * 100,
                2_270 + i * 100,
                2_040 + i * 100,
            );
        }
        let off = cs.offset().expect("samples");
        assert!(
            (off - 250).abs() <= 5,
            "offset {off} should ignore the slow outlier"
        );
    }

    #[test]
    fn drift_deadband_is_silent() {
        let mut dc = DriftController::new(DriftPolicy::default());
        assert_eq!(dc.step(8, true), Action::None);
        assert_eq!(dc.step(-8, true), Action::None);
    }

    #[test]
    fn drift_nudge_direction_and_cap() {
        let mut dc = DriftController::new(DriftPolicy::default());
        let mut r = 1.0f32;
        // 60 ms behind: speed up, at most cap per step and max_step per pass.
        // Once the cap is reached the rate holds (no strict increase).
        let mut reached_cap = false;
        for _ in 0..20 {
            match dc.step(60, true) {
                Action::Rate(new) => {
                    assert!(new >= r, "rate should not decrease while behind");
                    assert!((new - r).abs() <= 0.005 + 1e-6);
                    if (new - (1.0 + 0.02)).abs() <= 1e-4 {
                        reached_cap = true;
                    }
                    r = new;
                }
                other => panic!("expected Rate, got {other:?}"),
            }
        }
        assert!(reached_cap, "rate {r} reached the pitch-preserving cap");
        // Plain player: tighter cap.
        let mut dc2 = DriftController::new(DriftPolicy::default());
        let mut r2 = 1.0f32;
        for _ in 0..20 {
            if let Action::Rate(new) = dc2.step(100, false) {
                assert!(new <= 1.0 + 0.003 + 1e-4, "plain cap {new}");
                r2 = new;
            }
        }
        assert!(r2 > 1.0);
    }

    #[test]
    fn drift_seeks_beyond_threshold_and_recovers() {
        let mut dc = DriftController::new(DriftPolicy::default());
        assert_eq!(dc.step(400, true), Action::SeekTo);
        // After the seek the error is small and the rate is already 1.0.
        assert_eq!(dc.step(4, true), Action::None);
        assert_eq!(dc.step(4, true), Action::None);
    }
}
