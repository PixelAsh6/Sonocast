//! Virtual player: a `PlayerPort` that advances a fake position on a shared
//! simulated clock. Supports configurable load delay, load failures, and
//! initial volume, so scenarios can steer outcomes.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use sonocast::model::QueueItem;
use sonocast::port::{
    Capabilities, PlayerPort, PlayerSnapshot, PlayerState, PortError, VolumeOutcome,
};

/// Wall clock shared by every player in a scenario (one origin).
#[derive(Clone)]
pub struct SimClock(Arc<Instant>);

impl SimClock {
    pub fn new() -> Self {
        SimClock(Arc::new(Instant::now()))
    }

    pub fn now_ms(&self) -> u64 {
        self.0.elapsed().as_millis() as u64
    }
}

impl Default for SimClock {
    fn default() -> Self {
        Self::new()
    }
}

struct VState {
    clock: SimClock,
    state: PlayerState,
    pos_ms: u64,
    at_mono: u64,
    duration_ms: Option<u64>,
    rate: f32,
    volume: f32,
    load_delay_ms: u64,
    fails_for: BTreeSet<String>,
    /// (video id, start_ms, ready_mono_ms) while "downloading".
    loading: Option<(String, u64, u64)>,
    seeks: u64,
}

/// A scripted player backed by virtual time.
#[derive(Clone)]
pub struct VirtualPlayer {
    s: Arc<Mutex<VState>>,
}

impl VirtualPlayer {
    pub fn new(clock: SimClock, volume: f32, load_delay_ms: u64) -> Self {
        VirtualPlayer {
            s: Arc::new(Mutex::new(VState {
                clock,
                state: PlayerState::Idle,
                pos_ms: 0,
                at_mono: 0,
                duration_ms: None,
                rate: 1.0,
                volume: volume.clamp(0.0, 1.0),
                load_delay_ms,
                fails_for: BTreeSet::new(),
                loading: None,
                seeks: 0,
            })),
        }
    }

    /// Make loads of this video id fail (decision 11 scenarios).
    pub fn fail_for(&self, video: &str) {
        self.s.lock().unwrap().fails_for.insert(video.to_string());
    }

    pub fn volume_value(&self) -> f32 {
        self.s.lock().unwrap().volume
    }

    /// Real seeks performed (metrics for the drift scenarios).
    pub fn seek_count(&self) -> u64 {
        self.s.lock().unwrap().seeks
    }
}

impl PlayerPort for VirtualPlayer {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            pitch_preserving_rate: true,
            max_rate_delta: 0.02,
            sample_accurate_seek: true,
        }
    }

    fn rate(&self) -> f32 {
        self.s.lock().unwrap().rate
    }

    fn load(&self, item: &QueueItem, start_ms: u64) -> Result<(), PortError> {
        let mut s = self.s.lock().unwrap();
        if s.fails_for.contains(&item.track.video_id) {
            return Err(PortError::Load(
                item.track.video_id.clone(),
                "simulated".into(),
            ));
        }
        let now = s.clock.now_ms();
        s.state = PlayerState::Loading;
        s.loading = Some((item.track.video_id.clone(), start_ms, now + s.load_delay_ms));
        Ok(())
    }

    fn set_playing(&self, playing: bool) -> Result<(), PortError> {
        let mut s = self.s.lock().unwrap();
        if s.state == PlayerState::Idle || s.state == PlayerState::Loading {
            return Ok(()); // nothing to play yet; the conductor retries
        }
        s.state = if playing {
            PlayerState::Playing
        } else {
            PlayerState::Paused
        };
        s.at_mono = s.clock.now_ms();
        Ok(())
    }

    fn seek(&self, pos_ms: u64) -> Result<(), PortError> {
        let mut s = self.s.lock().unwrap();
        if s.state == PlayerState::Idle || s.state == PlayerState::Loading {
            return Ok(());
        }
        s.pos_ms = pos_ms;
        s.at_mono = s.clock.now_ms();
        s.seeks += 1;
        Ok(())
    }

    fn set_rate(&self, rate: f32) -> Result<(), PortError> {
        let mut s = self.s.lock().unwrap();
        if s.state == PlayerState::Playing {
            // Fold elapsed time at the old rate into the position first.
            let now = s.clock.now_ms();
            s.pos_ms += ((now - s.at_mono) as f64 * s.rate as f64) as u64;
            s.at_mono = now;
        }
        s.rate = rate;
        Ok(())
    }

    fn snapshot(&self) -> PlayerSnapshot {
        let mut s = self.s.lock().unwrap();
        let now = s.clock.now_ms();
        if let Some((_, start_ms, ready)) = s.loading
            && now >= ready
        {
            s.loading = None;
            s.pos_ms = start_ms;
            s.at_mono = now;
            s.state = PlayerState::Paused;
        }
        let (pos, at) = if s.state == PlayerState::Playing {
            let adv = ((now - s.at_mono) as f64 * s.rate as f64) as u64;
            (s.pos_ms + adv, now)
        } else {
            (s.pos_ms, s.at_mono)
        };
        PlayerSnapshot {
            state: s.state,
            position_ms: pos,
            position_mono_ms: at,
            duration_ms: s.duration_ms,
            buffering: s.state == PlayerState::Loading,
        }
    }

    fn volume(&self) -> f32 {
        self.s.lock().unwrap().volume
    }

    fn set_volume(&self, level: f32) -> VolumeOutcome {
        let mut s = self.s.lock().unwrap();
        let v = level.clamp(0.0, 1.0);
        s.volume = v;
        VolumeOutcome::Set(v)
    }
}
