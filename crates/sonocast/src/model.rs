//! Wire and state model: device ids, tracks, queue items, roles, operations,
//! and session-level messages. Everything here is serde-stable: it is the
//! contract between devices and with the bindings.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

/// A device identity: its Noise static public key. Doubles as the routing
/// handle on every transport.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DeviceId(pub [u8; 32]);

impl DeviceId {
    pub const ZERO: DeviceId = DeviceId([0u8; 32]);

    pub fn to_b64(&self) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(self.0)
    }

    pub fn from_b64(s: &str) -> Option<DeviceId> {
        use base64::Engine as _;
        let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(s)
            .ok()?;
        if raw.len() != 32 {
            return None;
        }
        let mut id = [0u8; 32];
        id.copy_from_slice(&raw);
        Some(DeviceId(id))
    }
}

impl fmt::Debug for DeviceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeviceId({})", self.to_b64())
    }
}

impl fmt::Display for DeviceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_b64())
    }
}

impl FromStr for DeviceId {
    type Err = &'static str;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_b64(s).ok_or("invalid device id")
    }
}

impl Serialize for DeviceId {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_b64())
    }
}

impl<'de> Deserialize<'de> for DeviceId {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Self::from_b64(&s).ok_or_else(|| serde::de::Error::custom("invalid device id"))
    }
}

/// A playable track. YouTube Music first: `video_id` is the canonical key
/// (decision 17). The optional provider tag keeps the format extensible.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Track {
    pub video_id: String,
    pub title: String,
    pub artist: String,
    pub duration_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thumbnail_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
}

impl Track {
    pub fn ytm(
        video_id: impl Into<String>,
        title: impl Into<String>,
        artist: impl Into<String>,
        duration_ms: u64,
    ) -> Self {
        Track {
            video_id: video_id.into(),
            title: title.into(),
            artist: artist.into(),
            duration_ms,
            thumbnail_url: None,
            provider: None,
        }
    }
}

/// One entry of the replicated queue. The item id is chosen by the caller so
/// every replica applies the identical op.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueItem {
    pub id: Uuid,
    pub track: Track,
    pub added_by: DeviceId,
}

/// What a device does in the session. Connect = exactly one `Playing`
/// device; Jam = 1..N `Playing` (decision 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Playing,
    Controller,
}

/// Trust tier of a session member (decision 14).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Permission {
    ListenOnly,
    QueueOnly,
    FullControl,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Repeat {
    Off,
    All,
    One,
}

/// Where the shared timeline is right now, expressed on the authority's
/// monotonic clock. Followers map it through their per-link clock offset.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Anchor {
    pub item_id: Uuid,
    pub pos_ms: u64,
    /// Authority monotonic ms at which the item sits at `pos_ms`.
    pub mono_ms: u64,
    pub playing: bool,
    pub rate: f32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EnqueueAt {
    Next,
    End,
}

/// One state change. Ops are idempotent (client op id in the envelope) and
/// applied in the authority's sequence order (decision 13).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Op {
    Play,
    Pause,
    Seek {
        pos_ms: u64,
    },
    Enqueue {
        item: QueueItem,
        at: EnqueueAt,
    },
    Remove {
        item_id: Uuid,
    },
    Move {
        item_id: Uuid,
        to: usize,
    },
    SkipNext,
    SkipPrev,
    SetRepeat {
        mode: Repeat,
    },
    /// The seed makes shuffling deterministic across replicas.
    SetShuffle {
        on: bool,
        seed: u64,
    },
    SetRole {
        device: DeviceId,
        role: Role,
    },
    SetPermission {
        device: DeviceId,
        permission: Permission,
    },
    /// Atomic Connect handoff: `to` becomes the only Playing device and the
    /// timeline moves with it (decision 6).
    Handoff {
        to: DeviceId,
        anchor: Anchor,
    },
    /// Authority transfer when the host leaves (default C).
    SetAuthority {
        device: DeviceId,
    },
    /// Absolute volume on one device (handoff cap lives on the target).
    SetDeviceVolume {
        device: DeviceId,
        level: f32,
    },
    /// Relative volume step mirrored by every Playing device (decision 9).
    VolumeStep {
        delta: f32,
    },
    /// Authority-only timeline correction/start (Jam anchor, decision 7).
    Anchor {
        anchor: Anchor,
    },
    /// Moderation: admit a device into the session (pairing flow records it).
    AddMember {
        id: DeviceId,
        name: String,
        permission: Permission,
    },
    /// Moderation: remove a device (leave, kick, forget).
    RemoveMember {
        id: DeviceId,
    },
    /// A device reports it cannot play the current item (decision 11).
    Availability {
        item_id: Uuid,
        can_play: bool,
    },
    /// Authority-only session end.
    End,
}

/// Envelope: who sent it, the sender's own counter (idempotency key), and
/// the authority-assigned sequence (0 while still pending at the authority).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OpEnvelope {
    pub origin: DeviceId,
    pub origin_seq: u64,
    pub seq: u64,
    pub op: Op,
}

/// Session-level messages over any link.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Msg {
    Op(OpEnvelope),
    SnapshotReq,
    Snapshot {
        state: crate::session::SessionState,
    },
    /// Clock offset probe, NTP style (P3). `t0`/`t1` are sender monotonic ms.
    ClockPing {
        t0: u64,
    },
    ClockPong {
        t0: u64,
        t1: u64,
    },
    /// A Playing device reports its position so the authority can anchor.
    PosReport {
        item_id: Uuid,
        pos_ms: u64,
        playing: bool,
        rate: f32,
    },
    /// The authority refused a pending op.
    Rejected {
        origin_seq: u64,
        reason: String,
    },
    /// Pairing: first message on a fresh link from an unpaired device.
    PairRequest {
        token_b64: String,
        name: String,
    },
    /// Pairing: the inviter's verdict.
    PairResponse {
        ok: bool,
        reason: Option<String>,
    },
    Bye {
        reason: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn did(byte: u8) -> DeviceId {
        let mut id = [0u8; 32];
        id[0] = byte;
        DeviceId(id)
    }

    #[test]
    fn device_id_b64_round_trip() {
        let id = did(7);
        assert_eq!(DeviceId::from_b64(&id.to_b64()), Some(id));
        assert_eq!(id.to_b64().len(), 43); // 32 bytes, unpadded url-safe
        assert_eq!(DeviceId::from_b64("not-base64!!"), None);
    }

    #[test]
    fn device_id_serde_round_trip() {
        let id = did(9);
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json.trim_matches('"'), id.to_b64());
        assert_eq!(serde_json::from_str::<DeviceId>(&json).unwrap(), id);
    }

    #[test]
    fn track_helper_defaults_to_ytm() {
        let t = Track::ytm("abc", "T", "A", 100);
        assert_eq!(t.provider, None);
        assert_eq!(t.video_id, "abc");
    }

    #[test]
    fn op_envelope_json_round_trip() {
        let env = OpEnvelope {
            origin: did(1),
            origin_seq: 3,
            seq: 12,
            op: Op::Enqueue {
                item: QueueItem {
                    id: Uuid::now_v7(),
                    track: Track::ytm("v", "t", "a", 5),
                    added_by: did(1),
                },
                at: EnqueueAt::Next,
            },
        };
        let json = serde_json::to_string(&env).unwrap();
        assert_eq!(serde_json::from_str::<OpEnvelope>(&json).unwrap(), env);
    }
}
