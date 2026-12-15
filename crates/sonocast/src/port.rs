//! Ports the host app implements (decision A). The core never touches
//! platform APIs directly: players implement `PlayerPort`, and OS services
//! that Rust cannot reach cleanly (Android Wi-Fi Direct, iOS hotspot join)
//! arrive through `PlatformHooks` callbacks or the bindings layer.

use crate::model::QueueItem;

/// What the local player can do; sync policy reads this (decision 7).
#[derive(Clone, Copy, Debug)]
pub struct Capabilities {
    /// Rate changes keep pitch (rubato / ExoPlayer / mpv rubberband).
    pub pitch_preserving_rate: bool,
    /// Largest rate deviation the player accepts, e.g. 0.02.
    pub max_rate_delta: f32,
    /// Seek lands on the requested position without a decoder restart gap.
    pub sample_accurate_seek: bool,
}

impl Default for Capabilities {
    fn default() -> Self {
        Capabilities {
            pitch_preserving_rate: false,
            max_rate_delta: 0.003,
            sample_accurate_seek: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlayerState {
    Idle,
    Loading,
    Playing,
    Paused,
}

/// Position snapshot. `position_mono_ms` is the local monotonic clock the
/// position was sampled at, so readers extrapolate instead of trusting a
/// stale poll (SimpMusic polls at 50 ms).
#[derive(Clone, Copy, Debug)]
pub struct PlayerSnapshot {
    pub state: PlayerState,
    pub position_ms: u64,
    pub position_mono_ms: u64,
    pub duration_ms: Option<u64>,
    pub buffering: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VolumeOutcome {
    Set(f32),
    Capped(f32),
    Unsupported,
}

#[derive(Debug, thiserror::Error)]
pub enum PortError {
    #[error("unsupported by this player or platform")]
    Unsupported,
    #[error("cannot load track {0}: {1}")]
    Load(String, String),
    #[error("player error: {0}")]
    Player(String),
}

/// The playback seam. Implement once per host (ytm-rs maps to `AudioCmd`,
/// SimpMusic maps to `MediaPlayerInterface`).
pub trait PlayerPort: Send + Sync {
    fn capabilities(&self) -> Capabilities;
    /// Current playback rate (1.0 = normal). Used by the anchor ticker.
    fn rate(&self) -> f32 {
        1.0
    }
    /// Resolve the track with the device's own provider session and start
    /// buffering (decision 4). `start_ms` is where playback should begin.
    fn load(&self, item: &QueueItem, start_ms: u64) -> Result<(), PortError>;
    fn set_playing(&self, playing: bool) -> Result<(), PortError>;
    fn seek(&self, pos_ms: u64) -> Result<(), PortError>;
    fn set_rate(&self, rate: f32) -> Result<(), PortError>;
    fn snapshot(&self) -> PlayerSnapshot;
    fn volume(&self) -> f32;
    fn set_volume(&self, level: f32) -> VolumeOutcome;
}

/// Background-execution hints for the host app (Android foreground service
/// type, iOS audio session). Fire-and-forget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackgroundHint {
    None,
    /// Keep a network link alive while silent (controller role).
    Controller,
    /// Media playback service (playing role).
    Player,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SoftapCreds {
    pub ssid: String,
    pub passphrase: String,
}

#[derive(Clone, Debug)]
pub struct SoftapInfo {
    pub ssid: String,
    pub passphrase: String,
    /// The address peers can reach this device on once associated.
    pub local_ip: std::net::IpAddr,
}

pub enum SoftapCommand {
    Start {
        ssid: Option<String>,
        passphrase: Option<String>,
    },
    Stop,
}

/// OS services the host app owns (decision A, P10). Defaults refuse, so
/// hosts implement only what their platform can do.
pub trait PlatformHooks: Send + Sync {
    fn set_background_hint(&self, _hint: BackgroundHint) {}
    /// Host an offline Soft-AP. Windows / Android / Linux only.
    fn softap(&self, _cmd: SoftapCommand) -> Result<Option<SoftapInfo>, PortError> {
        Err(PortError::Unsupported)
    }
    /// Join an external Soft-AP (iOS / macOS).
    fn join_softap(&self, _creds: &SoftapCreds) -> Result<(), PortError> {
        Err(PortError::Unsupported)
    }
}
