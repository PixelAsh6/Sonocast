//! Replicated session state: a host-authoritative op log (decision 13).
//!
//! Every replica applies the same envelopes in sequence order, so states
//! converge. `apply` rejects gaps, ignores duplicates, and enforces the
//! permission tiers from decision 14.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{Hash, Hasher};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::model::{
    Anchor, DeviceId, EnqueueAt, Op, OpEnvelope, Permission, QueueItem, Repeat, Role,
};

/// One participant of the session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Member {
    pub name: String,
    pub role: Role,
    pub permission: Permission,
}

#[derive(Debug, thiserror::Error)]
pub enum ApplyError {
    #[error("sequence gap: expected {expected}, got {got}")]
    Gap { expected: u64, got: u64 },
    #[error("{origin} lacks permission for {op}")]
    Denied { origin: DeviceId, op: &'static str },
    #[error("unknown device {0}")]
    UnknownDevice(DeviceId),
    #[error("invalid op: {0}")]
    Invalid(&'static str),
}

/// What a kind of op requires from its origin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Class {
    /// Transport control.
    Transport,
    /// Queue edits on any item.
    QueueEdit,
    /// Roles, permissions, handoff, volume: FullControl territory.
    Moderation,
    /// Timeline anchors: authority only.
    Authority,
    /// Self reports (availability).
    SelfReport,
}

fn class_of(op: &Op) -> Class {
    match op {
        Op::Play
        | Op::Pause
        | Op::Seek { .. }
        | Op::SkipNext
        | Op::SkipPrev
        | Op::SetRepeat { .. }
        | Op::SetShuffle { .. } => Class::Transport,
        Op::Enqueue { .. } | Op::Remove { .. } | Op::Move { .. } => Class::QueueEdit,
        Op::SetRole { .. }
        | Op::SetPermission { .. }
        | Op::Handoff { .. }
        | Op::SetDeviceVolume { .. }
        | Op::VolumeStep { .. }
        | Op::AddMember { .. }
        | Op::RemoveMember { .. } => Class::Moderation,
        Op::SetAuthority { .. } | Op::Anchor { .. } | Op::End => Class::Authority,
        Op::Availability { .. } => Class::SelfReport,
    }
}

/// Replicated session. `authority` runs the op log; everyone else mirrors it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionState {
    pub authority: DeviceId,
    pub members: BTreeMap<DeviceId, Member>,
    pub queue: Vec<QueueItem>,
    pub index: Option<usize>,
    pub repeat: Repeat,
    pub shuffle: bool,
    pub timeline: Option<Anchor>,
    pub last_seq: u64,
    pub ended: bool,
    /// Per-device items reported unplayable there (decision 11).
    pub unavailable: BTreeMap<DeviceId, BTreeSet<Uuid>>,
}

impl SessionState {
    pub fn new(authority: DeviceId, authority_name: impl Into<String>) -> Self {
        let mut members = BTreeMap::new();
        members.insert(
            authority,
            Member {
                name: authority_name.into(),
                role: Role::Playing,
                permission: Permission::FullControl,
            },
        );
        SessionState {
            authority,
            members,
            queue: Vec::new(),
            index: None,
            repeat: Repeat::Off,
            shuffle: false,
            timeline: None,
            last_seq: 0,
            ended: false,
            unavailable: BTreeMap::new(),
        }
    }

    /// Join flow bookkeeping (invoked by the pairing/room protocol, not an op).
    pub fn add_member(&mut self, id: DeviceId, name: impl Into<String>, permission: Permission) {
        self.members.entry(id).or_insert_with(|| Member {
            name: name.into(),
            role: Role::Controller,
            permission,
        });
    }

    pub fn remove_member(&mut self, id: DeviceId) {
        self.members.remove(&id);
        self.unavailable.remove(&id);
        if self.authority == id {
            // Oldest remaining member takes over (default C).
            if let Some((&next, _)) = self.members.iter().next() {
                self.authority = next;
                if let Some(m) = self.members.get_mut(&next) {
                    m.permission = Permission::FullControl;
                }
            }
        }
        if self.playing_devices().is_empty() {
            self.timeline = None;
        }
    }

    pub fn playing_devices(&self) -> Vec<DeviceId> {
        self.members
            .iter()
            .filter(|(_, m)| m.role == Role::Playing)
            .map(|(id, _)| *id)
            .collect()
    }

    pub fn current_item(&self) -> Option<&QueueItem> {
        self.index.and_then(|i| self.queue.get(i))
    }

    /// Apply one envelope. Returns `Ok(true)` when it changed state,
    /// `Ok(false)` when it was already applied (idempotent replays).
    pub fn apply(&mut self, env: &OpEnvelope) -> Result<bool, ApplyError> {
        if env.seq <= self.last_seq {
            return Ok(false);
        }
        if env.seq != self.last_seq + 1 {
            return Err(ApplyError::Gap {
                expected: self.last_seq + 1,
                got: env.seq,
            });
        }
        if self.ended {
            return Err(ApplyError::Invalid("session has ended"));
        }
        if !self.members.contains_key(&env.origin) {
            return Err(ApplyError::UnknownDevice(env.origin));
        }
        let class = class_of(&env.op);
        let name = class_name(&env.op);
        let allowed = env.origin == self.authority
            || match self.members.get(&env.origin).map(|m| m.permission) {
                Some(Permission::FullControl) => matches!(
                    class,
                    Class::Transport | Class::QueueEdit | Class::Moderation | Class::SelfReport
                ),
                Some(Permission::QueueOnly) => {
                    matches!(class, Class::QueueEdit | Class::SelfReport)
                }
                _ => matches!(class, Class::SelfReport),
            };
        if !allowed {
            return Err(ApplyError::Denied {
                origin: env.origin,
                op: name,
            });
        }
        self.mutate(env)?;
        self.last_seq = env.seq;
        Ok(true)
    }

    fn mutate(&mut self, env: &OpEnvelope) -> Result<(), ApplyError> {
        match &env.op {
            Op::Play | Op::Pause => {
                let playing = matches!(env.op, Op::Play);
                match self.timeline.as_mut() {
                    Some(t) => t.playing = playing,
                    None => return Err(ApplyError::Invalid("nothing loaded")),
                }
            }
            Op::Seek { pos_ms } => match self.timeline.as_mut() {
                Some(t) => {
                    t.pos_ms = *pos_ms;
                    // mono stays: the position moved "now"; the authority's
                    // next Anchor op re-stamps the clock.
                }
                None => return Err(ApplyError::Invalid("nothing loaded")),
            },
            Op::Enqueue { item, at } => {
                let at = match at {
                    EnqueueAt::End => self.queue.len(),
                    EnqueueAt::Next => self.index.map(|i| i + 1).unwrap_or(0),
                };
                self.queue.insert(at.min(self.queue.len()), item.clone());
                if self.index.is_none() {
                    self.index = Some(0);
                }
            }
            Op::Remove { item_id } => {
                let origin = env.origin;
                if self.members.get(&origin).map(|m| m.permission) == Some(Permission::QueueOnly) {
                    // QueueOnly guests may only remove their own items.
                    if !self
                        .queue
                        .iter()
                        .any(|i| i.id == *item_id && i.added_by == origin)
                    {
                        return Err(ApplyError::Denied {
                            origin,
                            op: "remove foreign item",
                        });
                    }
                }
                if let Some(pos) = self.queue.iter().position(|i| i.id == *item_id) {
                    self.queue.remove(pos);
                    if let Some(idx) = self.index {
                        if pos < idx {
                            self.index = Some(idx - 1);
                        } else if pos == idx {
                            self.index = if self.queue.is_empty() {
                                None
                            } else {
                                Some(idx.min(self.queue.len() - 1))
                            };
                        }
                    }
                }
            }
            Op::Move { item_id, to } => {
                let Some(pos) = self.queue.iter().position(|i| i.id == *item_id) else {
                    return Err(ApplyError::Invalid("unknown item"));
                };
                let item = self.queue.remove(pos);
                let to = (*to).min(self.queue.len());
                self.queue.insert(to, item);
                if let Some(idx) = self.index {
                    // Keep pointing at the same item id after the move.
                    if let Some(new_idx) = self.queue.iter().position(|i| i.id == *item_id) {
                        if pos == idx || idx == new_idx {
                            self.index = Some(new_idx);
                        } else if pos < idx && new_idx > idx {
                            self.index = Some(idx - 1);
                        } else if pos > idx && new_idx < idx {
                            self.index = Some(idx + 1);
                        }
                    }
                }
            }
            Op::SkipNext => self.skip(1)?,
            Op::SkipPrev => self.skip(-1)?,
            Op::SetRepeat { mode } => self.repeat = *mode,
            Op::SetShuffle { on, seed } => {
                self.shuffle = *on;
                if *on {
                    // Deterministic Fisher-Yates over everything after the
                    // current item, so every replica lands identically.
                    let start = self.index.map(|i| i + 1).unwrap_or(0);
                    let mut s = *seed;
                    let len = self.queue.len();
                    for i in (start + 1..len).rev() {
                        s = s
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        let j = start + (s >> 33) as usize % (i - start + 1);
                        self.queue.swap(i, j);
                    }
                }
            }
            Op::SetRole { device, role } => {
                let Some(m) = self.members.get_mut(device) else {
                    return Err(ApplyError::UnknownDevice(*device));
                };
                m.role = *role;
                if self.playing_devices().is_empty() {
                    self.timeline = None;
                }
            }
            Op::SetPermission { device, permission } => {
                let Some(m) = self.members.get_mut(device) else {
                    return Err(ApplyError::UnknownDevice(*device));
                };
                m.permission = *permission;
            }
            Op::Handoff { to, anchor } => {
                if !self.members.contains_key(to) {
                    return Err(ApplyError::UnknownDevice(*to));
                }
                let idx = self.queue.iter().position(|i| i.id == anchor.item_id);
                let Some(idx) = idx else {
                    return Err(ApplyError::Invalid("handoff item not in queue"));
                };
                for (id, m) in self.members.iter_mut() {
                    m.role = if *id == *to {
                        Role::Playing
                    } else {
                        Role::Controller
                    };
                }
                self.index = Some(idx);
                self.timeline = Some(*anchor);
            }
            Op::SetAuthority { device } => {
                if env.origin != self.authority {
                    return Err(ApplyError::Denied {
                        origin: env.origin,
                        op: "set authority",
                    });
                }
                if !self.members.contains_key(device) {
                    return Err(ApplyError::UnknownDevice(*device));
                }
                self.authority = *device;
                if let Some(m) = self.members.get_mut(device) {
                    m.permission = Permission::FullControl;
                }
            }
            Op::SetDeviceVolume { .. } | Op::VolumeStep { .. } => {
                // Pass-through: the owning device applies it to its player.
                // No replicated state, so hashes still converge.
            }
            Op::Anchor { anchor } => {
                if env.origin != self.authority {
                    return Err(ApplyError::Denied {
                        origin: env.origin,
                        op: "anchor",
                    });
                }
                let Some(idx) = self.queue.iter().position(|i| i.id == anchor.item_id) else {
                    return Err(ApplyError::Invalid("anchor item not in queue"));
                };
                self.index = Some(idx);
                self.timeline = Some(*anchor);
            }
            Op::Availability { item_id, can_play } => {
                let entry = self.unavailable.entry(env.origin).or_default();
                if *can_play {
                    entry.remove(item_id);
                } else {
                    entry.insert(*item_id);
                }
            }
            Op::AddMember {
                id,
                name,
                permission,
            } => {
                let role = if self.members.is_empty() {
                    Role::Playing
                } else {
                    Role::Controller
                };
                self.members.insert(
                    *id,
                    Member {
                        name: name.clone(),
                        role,
                        permission: *permission,
                    },
                );
            }
            Op::RemoveMember { id } => {
                self.remove_member(*id);
            }
            Op::End => {
                self.ended = true;
                self.timeline = None;
            }
        }
        Ok(())
    }

    fn skip(&mut self, dir: i64) -> Result<(), ApplyError> {
        let Some(idx) = self.index else {
            return Err(ApplyError::Invalid("nothing loaded"));
        };
        let len = self.queue.len();
        if len == 0 {
            return Err(ApplyError::Invalid("empty queue"));
        }
        let new = match dir {
            1 => match self.repeat {
                Repeat::All => (idx + 1) % len,
                _ if idx + 1 < len => idx + 1,
                _ => {
                    // Past the end under Off/One: stop.
                    self.timeline = None;
                    return Ok(());
                }
            },
            _ => idx.saturating_sub(1),
        };
        self.index = Some(new);
        self.timeline = None; // authority re-anchors on the new item
        Ok(())
    }

    /// Convergence check: replicas that applied the same envelope sequence
    /// hash identically. Not cryptographic.
    pub fn hash(&self) -> u64 {
        let bytes = serde_json::to_vec(self).expect("session serializes");
        let mut h = std::collections::hash_map::DefaultHasher::new();
        bytes.hash(&mut h);
        h.finish()
    }
}

fn class_name(op: &Op) -> &'static str {
    match op {
        Op::Play => "play",
        Op::Pause => "pause",
        Op::Seek { .. } => "seek",
        Op::Enqueue { .. } => "enqueue",
        Op::Remove { .. } => "remove",
        Op::Move { .. } => "move",
        Op::SkipNext => "skip next",
        Op::SkipPrev => "skip previous",
        Op::SetRepeat { .. } => "set repeat",
        Op::SetShuffle { .. } => "set shuffle",
        Op::SetRole { .. } => "set role",
        Op::SetPermission { .. } => "set permission",
        Op::Handoff { .. } => "handoff",
        Op::SetAuthority { .. } => "set authority",
        Op::SetDeviceVolume { .. } => "set device volume",
        Op::VolumeStep { .. } => "volume step",
        Op::Anchor { .. } => "anchor",
        Op::AddMember { .. } => "add member",
        Op::RemoveMember { .. } => "remove member",
        Op::Availability { .. } => "availability",
        Op::End => "end",
    }
}

/// Volume behavior on handoff (decision 9): the target resumes at its own
/// remembered level, capped. Never mirrors the source's absolute level.
pub fn handoff_volume(remembered: f32, cap: f32) -> f32 {
    remembered.clamp(0.0, cap.max(0.0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Track;

    fn did(byte: u8) -> DeviceId {
        let mut id = [0u8; 32];
        id[0] = byte;
        DeviceId(id)
    }

    fn track(video: &str) -> Track {
        Track::ytm(video, "Title", "Artist", 180_000)
    }

    fn item(id: Uuid, video: &str, by: DeviceId) -> QueueItem {
        QueueItem {
            id,
            track: track(video),
            added_by: by,
        }
    }

    struct Env;
    impl Env {
        fn op(authority: DeviceId, seq: u64, op: Op) -> OpEnvelope {
            OpEnvelope {
                origin: authority,
                origin_seq: seq,
                seq,
                op,
            }
        }
        fn as_dev(origin: DeviceId, seq: u64, op: Op) -> OpEnvelope {
            OpEnvelope {
                origin,
                origin_seq: seq,
                seq,
                op,
            }
        }
    }

    fn anchored_state() -> (SessionState, Uuid, Uuid) {
        let host = did(1);
        let mut s = SessionState::new(host, "host");
        let a = Uuid::now_v7();
        let b = Uuid::now_v7();
        let mut seq = 0u64;
        for it in [item(a, "aaa", host), item(b, "bbb", host)] {
            seq += 1;
            s.apply(&Env::op(
                host,
                seq,
                Op::Enqueue {
                    item: it,
                    at: EnqueueAt::End,
                },
            ))
            .unwrap();
        }
        seq += 1;
        s.apply(&Env::op(
            host,
            seq,
            Op::Anchor {
                anchor: Anchor {
                    item_id: a,
                    pos_ms: 0,
                    mono_ms: 1_000,
                    playing: true,
                    rate: 1.0,
                },
            },
        ))
        .unwrap();
        (s, a, b)
    }

    #[test]
    fn replay_is_deterministic() {
        let host = did(1);
        let guest = did(2);
        let a = Uuid::now_v7();
        let y = Uuid::now_v7();
        // The offset shifts only the senders' own counters; the authority
        // assigns its own sequence from 1 either way.
        let build = |offset: u64| {
            let mut s = SessionState::new(host, "host");
            s.add_member(guest, "guest", Permission::FullControl);
            let mut seq = 0u64;
            seq += 1;
            s.apply(&OpEnvelope {
                origin: host,
                origin_seq: offset + 1,
                seq,
                op: Op::Enqueue {
                    item: item(a, "x", host),
                    at: EnqueueAt::End,
                },
            })
            .unwrap();
            seq += 1;
            s.apply(&OpEnvelope {
                origin: guest,
                origin_seq: offset + 1,
                seq,
                op: Op::Enqueue {
                    item: item(y, "y", guest),
                    at: EnqueueAt::End,
                },
            })
            .unwrap();
            seq += 1;
            s.apply(&OpEnvelope {
                origin: host,
                origin_seq: offset + 2,
                seq,
                op: Op::Anchor {
                    anchor: Anchor {
                        item_id: a,
                        pos_ms: 0,
                        mono_ms: 1,
                        playing: false,
                        rate: 1.0,
                    },
                },
            })
            .unwrap();
            seq += 1;
            s.apply(&OpEnvelope {
                origin: host,
                origin_seq: offset + 3,
                seq,
                op: Op::Play,
            })
            .unwrap();
            seq += 1;
            s.apply(&OpEnvelope {
                origin: host,
                origin_seq: offset + 4,
                seq,
                op: Op::Seek { pos_ms: 4_000 },
            })
            .unwrap();
            seq += 1;
            s.apply(&OpEnvelope {
                origin: host,
                origin_seq: offset + 5,
                seq,
                op: Op::SetShuffle { on: true, seed: 42 },
            })
            .unwrap();
            s.hash()
        };
        assert_eq!(
            build(0),
            build(100),
            "origin_seq offsets must not change the hash"
        );
    }

    #[test]
    fn duplicates_ignored_and_gaps_rejected() {
        let (mut s, _a, _b) = anchored_state();
        let host = did(1);
        let op = Env::op(host, 4, Op::Pause);
        assert!(s.apply(&op).unwrap());
        assert!(!s.apply(&op).unwrap(), "duplicate seq must be a no-op");
        assert!(
            !s.apply(&Env::op(host, 3, Op::Play)).unwrap(),
            "stale seq must be a no-op"
        );
        let err = s.apply(&Env::op(host, 9, Op::Play)).unwrap_err();
        assert!(matches!(err, ApplyError::Gap { .. }));
    }

    #[test]
    fn handoff_keeps_exactly_one_playing() {
        let (mut s, a, _b) = anchored_state();
        let host = did(1);
        let target = did(2);
        s.add_member(target, "laptop", Permission::FullControl);
        s.apply(&Env::op(
            host,
            4,
            Op::Handoff {
                to: target,
                anchor: Anchor {
                    item_id: a,
                    pos_ms: 30_000,
                    mono_ms: 9_000,
                    playing: true,
                    rate: 1.0,
                },
            },
        ))
        .unwrap();
        assert_eq!(s.playing_devices(), vec![target]);
        assert_eq!(s.timeline.unwrap().pos_ms, 30_000);
        assert_eq!(s.index, Some(0));
        // only members may take a handoff
        let stranger = did(9);
        assert!(matches!(
            s.apply(&Env::op(
                host,
                5,
                Op::Handoff {
                    to: stranger,
                    anchor: Anchor {
                        item_id: a,
                        pos_ms: 0,
                        mono_ms: 0,
                        playing: true,
                        rate: 1.0
                    }
                }
            )),
            Err(ApplyError::UnknownDevice(_))
        ));
    }

    #[test]
    fn permission_matrix() {
        let host = did(1);
        let mut s = SessionState::new(host, "host");
        let a = Uuid::now_v7();
        s.apply(&Env::op(
            host,
            1,
            Op::Enqueue {
                item: item(a, "x", host),
                at: EnqueueAt::End,
            },
        ))
        .unwrap();

        let listener = did(2);
        let queuer = did(3);
        let controller = did(4);
        s.add_member(listener, "listener", Permission::ListenOnly);
        s.add_member(queuer, "queuer", Permission::QueueOnly);
        s.add_member(controller, "controller", Permission::FullControl);

        // ListenOnly: nothing but self reports. Denied attempts do not
        // consume a sequence, so the next applied op keeps the same seq.
        assert!(matches!(
            s.apply(&Env::as_dev(listener, 2, Op::Play)),
            Err(ApplyError::Denied { .. })
        ));
        assert!(matches!(
            s.apply(&Env::as_dev(
                listener,
                2,
                Op::Enqueue {
                    item: item(Uuid::now_v7(), "z", listener),
                    at: EnqueueAt::End
                }
            )),
            Err(ApplyError::Denied { .. })
        ));
        assert!(
            s.apply(&Env::as_dev(
                listener,
                2,
                Op::Availability {
                    item_id: a,
                    can_play: false
                }
            ))
            .unwrap()
        );

        // QueueOnly: queue yes, transport no, foreign removal no.
        let own = Uuid::now_v7();
        assert!(
            s.apply(&Env::as_dev(
                queuer,
                3,
                Op::Enqueue {
                    item: item(own, "q", queuer),
                    at: EnqueueAt::End
                }
            ))
            .unwrap()
        );
        assert!(matches!(
            s.apply(&Env::as_dev(queuer, 4, Op::Play)),
            Err(ApplyError::Denied { .. })
        ));
        assert!(matches!(
            s.apply(&Env::as_dev(queuer, 4, Op::Remove { item_id: a })),
            Err(ApplyError::Denied { .. })
        ));
        assert!(
            s.apply(&Env::as_dev(queuer, 4, Op::Remove { item_id: own }))
                .unwrap()
        );

        // FullControl: moderation yes, authority-only ops no.
        assert!(
            s.apply(&Env::as_dev(
                controller,
                5,
                Op::SetRole {
                    device: listener,
                    role: Role::Playing
                }
            ))
            .unwrap()
        );
        assert!(matches!(
            s.apply(&Env::as_dev(
                controller,
                6,
                Op::SetAuthority { device: controller }
            )),
            Err(ApplyError::Denied { .. })
        ));
        assert!(matches!(
            s.apply(&Env::as_dev(
                controller,
                6,
                Op::Anchor {
                    anchor: Anchor {
                        item_id: a,
                        pos_ms: 0,
                        mono_ms: 0,
                        playing: true,
                        rate: 1.0
                    }
                }
            )),
            Err(ApplyError::Denied { .. })
        ));

        // Authority can do the authority-only ops.
        assert!(
            s.apply(&Env::op(
                host,
                6,
                Op::Anchor {
                    anchor: Anchor {
                        item_id: a,
                        pos_ms: 5,
                        mono_ms: 7,
                        playing: true,
                        rate: 1.0
                    }
                }
            ))
            .unwrap()
        );
        assert!(
            s.apply(&Env::op(host, 7, Op::SetAuthority { device: controller }))
                .unwrap()
        );
        assert_eq!(s.authority, controller);
    }

    #[test]
    fn move_preserves_current_item() {
        let host = did(1);
        let mut s = SessionState::new(host, "host");
        let a = Uuid::now_v7();
        let b = Uuid::now_v7();
        let c = Uuid::now_v7();
        for it in [item(a, "a", host), item(b, "b", host), item(c, "c", host)] {
            s.queue.push(it);
        }
        s.index = Some(1); // current is b
        s.apply(&Env::op(host, 1, Op::Move { item_id: c, to: 0 }))
            .unwrap();
        assert_eq!(
            s.queue
                .iter()
                .map(|i| i.track.video_id.as_str())
                .collect::<Vec<_>>(),
            ["c", "a", "b"]
        );
        assert_eq!(s.current_item().unwrap().track.video_id, "b");
        s.apply(&Env::op(host, 2, Op::Move { item_id: b, to: 0 }))
            .unwrap();
        assert_eq!(
            s.current_item().unwrap().track.video_id,
            "b",
            "moving the current item tracks it"
        );
    }

    #[test]
    fn authority_migrates_to_oldest_on_leave() {
        let (mut s, _a, _b) = anchored_state();
        let g1 = did(2);
        let g2 = did(3);
        s.add_member(g1, "g1", Permission::FullControl);
        s.add_member(g2, "g2", Permission::QueueOnly);
        s.remove_member(did(1));
        assert_eq!(s.authority, g1);
        assert_eq!(s.members[&g1].permission, Permission::FullControl);
    }

    #[test]
    fn availability_is_per_device() {
        let (mut s, a, _b) = anchored_state();
        let phone = did(2);
        s.add_member(phone, "phone", Permission::ListenOnly);
        assert!(
            s.apply(&Env::as_dev(
                phone,
                4,
                Op::Availability {
                    item_id: a,
                    can_play: false
                }
            ))
            .unwrap()
        );
        assert!(s.unavailable[&phone].contains(&a));
        assert!(!s.unavailable.contains_key(&did(1)), "host unaffected");
        assert!(
            s.apply(&Env::as_dev(
                phone,
                5,
                Op::Availability {
                    item_id: a,
                    can_play: true
                }
            ))
            .unwrap()
        );
        assert!(s.unavailable[&phone].is_empty());
    }

    #[test]
    fn shuffle_seed_decides_order() {
        let host = did(1);
        let mut s = SessionState::new(host, "host");
        for i in 0..12 {
            s.queue.push(item(Uuid::now_v7(), &format!("t{i}"), host));
        }
        s.index = Some(0);
        let mut clone = s.clone();
        s.apply(&Env::op(host, 1, Op::SetShuffle { on: true, seed: 7 }))
            .unwrap();
        clone
            .apply(&Env::op(host, 1, Op::SetShuffle { on: true, seed: 7 }))
            .unwrap();
        assert_eq!(s.hash(), clone.hash(), "same seed converges");
        let before: Vec<String> = s.queue.iter().map(|i| i.track.video_id.clone()).collect();
        s.apply(&Env::op(host, 2, Op::SetShuffle { on: true, seed: 99 }))
            .unwrap();
        let after: Vec<String> = s.queue.iter().map(|i| i.track.video_id.clone()).collect();
        assert_ne!(before, after, "different seed reorders");
        assert_eq!(
            s.queue.first().unwrap().track.video_id,
            "t0",
            "current item stays put"
        );
    }

    #[test]
    fn skip_end_stops_under_off() {
        let (mut s, _a, b) = anchored_state();
        let host = did(1);
        s.apply(&Env::op(host, 4, Op::SkipNext)).unwrap();
        assert_eq!(s.index, Some(1));
        assert!(
            s.timeline.is_none(),
            "timeline cleared, authority re-anchors"
        );
        s.apply(&Env::op(
            host,
            5,
            Op::Anchor {
                anchor: Anchor {
                    item_id: b,
                    pos_ms: 0,
                    mono_ms: 10,
                    playing: true,
                    rate: 1.0,
                },
            },
        ))
        .unwrap();
        s.apply(&Env::op(host, 6, Op::SkipNext)).unwrap();
        assert!(s.timeline.is_none(), "end of queue under Repeat::Off stops");
    }

    #[test]
    fn handoff_volume_is_capped() {
        assert_eq!(handoff_volume(0.9, 0.5), 0.5);
        assert_eq!(handoff_volume(0.2, 0.5), 0.2);
        assert_eq!(handoff_volume(1.5, 0.5), 0.5);
    }

    #[test]
    fn end_locks_the_session() {
        let (mut s, _a, _b) = anchored_state();
        let host = did(1);
        assert!(s.apply(&Env::op(host, 4, Op::End)).unwrap());
        assert!(matches!(
            s.apply(&Env::op(host, 5, Op::Play)),
            Err(ApplyError::Invalid("session has ended"))
        ));
    }
}
