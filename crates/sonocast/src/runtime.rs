//! Per-device runtime (P2): one task that mirrors session state, drives the
//! local player through [`PlayerPort`], and exchanges ops with the authority.
//!
//! The transport layer (simulator mesh now, LAN/relay links in P4/P6) feeds
//! [`Inbound::Msg`] in and drains [`Outbound`] out. The host app drives the
//! node through [`NodeHandle::send_local`] and watches state.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};
use tokio::time::MissedTickBehavior;
use tokio::time::interval;
use uuid::Uuid;

use crate::model::{Anchor, DeviceId, Msg, Op, OpEnvelope, Role};
use crate::port::{BackgroundHint, PlatformHooks, PlayerPort, PlayerState, VolumeOutcome};
use crate::session::{ApplyError, SessionState, handoff_volume};
use crate::sync::{Action, ClockSync, DriftController, DriftPolicy};

/// Node tunables (decisions 7 and 9).
#[derive(Clone, Debug)]
pub struct NodeConfig {
    /// Handoff volume cap (decision 9).
    pub volume_cap: f32,
    /// Position deltas beyond this trigger a seek instead of drifting on.
    pub jump_resync_ms: u64,
    /// Fast control tick (drift corrections, probe scheduling).
    pub tick_ms: u64,
    /// Anchors go out every N fast ticks (1 s at the default 200 ms).
    pub anchor_every_ticks: u32,
    /// Clock-offset probe cadence toward the authority.
    pub clock_probe_ms: u64,
    /// Drift policy (decision 7): deadband, seek threshold, nudge caps.
    pub sync: DriftPolicy,
}

impl Default for NodeConfig {
    fn default() -> Self {
        NodeConfig {
            volume_cap: 0.5,
            jump_resync_ms: 2_000,
            tick_ms: 200,
            anchor_every_ticks: 5,
            clock_probe_ms: 15_000,
            sync: DriftPolicy::default(),
        }
    }
}

impl NodeConfig {
    /// Loose profile for relay-linked rooms (default K): wider deadband and
    /// seek threshold, targets 60 ms steady.
    pub fn remote() -> Self {
        let mut cfg = Self::default();
        cfg.sync.deadband_ms = 25;
        cfg.sync.nudge_floor_ms = 40;
        cfg.sync.seek_ms = 500;
        cfg
    }
}

/// What the node consumes.
pub enum Inbound {
    /// A message from a transport link.
    Msg {
        from: DeviceId,
        msg: Msg,
    },
    /// A user or host-app action expressed as an op.
    Local(Op),
    /// Ask a session to join (snapshot resync bootstrap).
    Join {
        authority: DeviceId,
    },
    /// Recompute player state now.
    Poke,
    Shutdown,
}

/// What the node emits toward a transport link.
pub struct Outbound {
    pub to: DeviceId,
    pub msg: Msg,
}

#[derive(Debug)]
pub enum NodeEvent {
    /// The authority refused one of our ops.
    Rejected { origin_seq: u64, reason: String },
}

/// Handle to a running node. Cloneable: every clone drives the same node.
#[derive(Clone)]
pub struct NodeHandle {
    inbound: mpsc::Sender<Inbound>,
    outbound_rx: Arc<tokio::sync::Mutex<mpsc::Receiver<Outbound>>>,
    events_rx: Arc<tokio::sync::Mutex<mpsc::Receiver<NodeEvent>>>,
    state_rx: watch::Receiver<Arc<SessionState>>,
    me: DeviceId,
    clock_report: Arc<std::sync::Mutex<BTreeMap<DeviceId, i64>>>,
}

impl NodeHandle {
    pub fn me(&self) -> DeviceId {
        self.me
    }

    pub async fn send_local(&self, op: Op) {
        let _ = self.inbound.send(Inbound::Local(op)).await;
    }

    pub async fn join(&self, authority: DeviceId) {
        let _ = self.inbound.send(Inbound::Join { authority }).await;
    }

    pub async fn poke(&self) {
        let _ = self.inbound.send(Inbound::Poke).await;
    }

    pub async fn shutdown(&self) {
        let _ = self.inbound.send(Inbound::Shutdown).await;
    }

    /// Feed a message that arrived from a transport.
    pub async fn feed(&self, from: DeviceId, msg: Msg) {
        let _ = self.inbound.send(Inbound::Msg { from, msg }).await;
    }

    pub fn state(&self) -> Arc<SessionState> {
        self.state_rx.borrow().clone()
    }

    pub fn subscribe(&self) -> watch::Receiver<Arc<SessionState>> {
        self.state_rx.clone()
    }

    /// Latest clock-offset estimate toward a peer (peer - me, ms), for
    /// diagnostics and UI.
    pub fn clock_offset_ms(&self, peer: DeviceId) -> Option<i64> {
        self.clock_report.lock().ok()?.get(&peer).copied()
    }

    pub async fn next_outbound(&mut self) -> Option<Outbound> {
        self.outbound_rx.lock().await.recv().await
    }

    pub async fn next_event(&mut self) -> Option<NodeEvent> {
        self.events_rx.lock().await.recv().await
    }

    /// A clone of the inbound sender, for transport adapters that feed the
    /// node from their own task.
    pub fn inbound_sender(&self) -> mpsc::Sender<Inbound> {
        self.inbound.clone()
    }

    /// Take over outbound draining (one consumer at a time).
    pub fn take_outbound(&mut self) -> Arc<tokio::sync::Mutex<mpsc::Receiver<Outbound>>> {
        self.outbound_rx.clone()
    }
}

struct Node {
    me: DeviceId,
    cfg: NodeConfig,
    port: Arc<dyn PlayerPort>,
    hooks: Option<Arc<dyn PlatformHooks>>,
    /// False until we adopted a session (snapshot) or are its authority.
    joined: bool,
    /// True once our state came from a real session snapshot. A solo node
    /// may adopt any snapshot; an adopted authority may not.
    adopted: bool,
    /// Who we asked for a snapshot (join or resync); snapshot replies are
    /// only valid from that peer.
    join_pending: Option<DeviceId>,
    state: SessionState,
    state_tx: watch::Sender<Arc<SessionState>>,
    inbound_rx: mpsc::Receiver<Inbound>,
    outbound_tx: mpsc::Sender<Outbound>,
    events_tx: mpsc::Sender<NodeEvent>,
    origin_seq: u64,
    loaded_item: Option<Uuid>,
    prev_role: Option<Role>,
    remembered_volume: f32,
    start: Instant,
    /// Per-peer clock offset estimators (peer mono - my mono, ms).
    clocks: BTreeMap<DeviceId, ClockSync>,
    /// Follower drift correction state.
    drift: DriftController,
    last_probe_ms: u64,
    probes_sent: u32,
    tick_count: u64,
    /// Diagnostics mirror of the latest per-peer offset estimates (ms).
    clock_report: Arc<std::sync::Mutex<BTreeMap<DeviceId, i64>>>,
}

/// Spawn a node task. The device starts as a solo session (its own
/// authority); joining a real session happens through [`Msg::Snapshot`].
pub fn spawn_node(
    me: DeviceId,
    name: impl Into<String>,
    port: Arc<dyn PlayerPort>,
    hooks: Option<Arc<dyn PlatformHooks>>,
    cfg: NodeConfig,
) -> NodeHandle {
    let state = SessionState::new(me, name);
    let (state_tx, state_rx) = watch::channel(Arc::new(state.clone()));
    let (inbound_tx, inbound_rx) = mpsc::channel(64);
    let (outbound_tx, outbound_rx) = mpsc::channel(64);
    let (events_tx, events_rx) = mpsc::channel(16);
    let remembered_volume = port.volume();
    let drift = DriftController::new(cfg.sync);
    let clock_report: Arc<std::sync::Mutex<BTreeMap<DeviceId, i64>>> =
        Arc::new(std::sync::Mutex::new(BTreeMap::new()));
    let node = Node {
        me,
        cfg,
        port,
        hooks,
        joined: true,
        adopted: false,
        join_pending: None,
        state,
        state_tx,
        inbound_rx,
        outbound_tx,
        events_tx,
        origin_seq: 0,
        loaded_item: None,
        prev_role: None,
        remembered_volume,
        start: Instant::now(),
        clocks: BTreeMap::new(),
        drift,
        last_probe_ms: 0,
        probes_sent: 0,
        tick_count: 0,
        clock_report: clock_report.clone(),
    };
    tokio::spawn(node.run());
    NodeHandle {
        inbound: inbound_tx,
        outbound_rx: Arc::new(tokio::sync::Mutex::new(outbound_rx)),
        events_rx: Arc::new(tokio::sync::Mutex::new(events_rx)),
        state_rx,
        me,
        clock_report,
    }
}

impl Node {
    async fn run(mut self) {
        let mut tick = interval(Duration::from_millis(self.cfg.tick_ms));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                maybe = self.inbound_rx.recv() => match maybe {
                    Some(Inbound::Msg { from, msg }) => self.on_msg(from, msg).await,
                    Some(Inbound::Local(op)) => self.on_local(op).await,
                    Some(Inbound::Join { authority }) => {
                        self.join_pending = Some(authority);
                        let _ = self
                            .outbound_tx
                            .send(Outbound { to: authority, msg: Msg::SnapshotReq })
                            .await;
                    }
                    Some(Inbound::Poke) => self.reconcile(None).await,
                    Some(Inbound::Shutdown) | None => break,
                },
                _ = tick.tick() => self.on_tick().await,
            }
        }
    }

    fn now_mono(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }

    fn bump(&mut self) -> u64 {
        self.origin_seq += 1;
        self.origin_seq
    }

    async fn emit(&self, event: NodeEvent) {
        let _ = self.events_tx.send(event).await;
    }

    /// Submit an op: commit directly when we are the authority, otherwise
    /// hand it to the authority for sequencing.
    async fn on_local(&mut self, op: Op) {
        if self.me == self.state.authority {
            let env = OpEnvelope {
                origin: self.me,
                origin_seq: self.bump(),
                seq: self.state.last_seq + 1,
                op,
            };
            self.commit(env).await;
        } else {
            let env = OpEnvelope {
                origin: self.me,
                origin_seq: self.bump(),
                seq: 0,
                op,
            };
            let to = self.state.authority;
            let _ = self
                .outbound_tx
                .send(Outbound {
                    to,
                    msg: Msg::Op(env),
                })
                .await;
        }
    }

    async fn on_msg(&mut self, from: DeviceId, msg: Msg) {
        match msg {
            Msg::Op(env) if env.seq == 0 => {
                // A pending op for the authority to sequence and broadcast.
                if self.me != self.state.authority {
                    return;
                }
                if !self.state.members.contains_key(&env.origin) {
                    return;
                }
                // The authority timestamps handoffs in its own clock frame.
                let assigned = match env.op {
                    Op::Handoff { to, mut anchor } => {
                        anchor.mono_ms = self.now_mono();
                        OpEnvelope {
                            seq: self.state.last_seq + 1,
                            op: Op::Handoff { to, anchor },
                            ..env
                        }
                    }
                    _ => OpEnvelope {
                        seq: self.state.last_seq + 1,
                        ..env
                    },
                };
                self.commit(assigned).await;
            }
            Msg::Op(env) => {
                if !self.joined {
                    return; // ops before the snapshot are dropped; the snapshot fixes state
                }
                let mut next = self.state.clone();
                match next.apply(&env) {
                    Ok(true) => {
                        let authority_changed = matches!(env.op, Op::SetAuthority { .. });
                        self.state = next;
                        self.publish();
                        self.reconcile(Some(&env)).await;
                        if authority_changed {
                            if self.state.authority == self.me {
                                // We now define the timeline: drop any nudge
                                // state inherited from follower days.
                                self.drift = DriftController::new(self.cfg.sync);
                                let _ = self.port.set_rate(1.0);
                            }
                            // Re-learn the clock offset against the new
                            // authority quickly.
                            self.last_probe_ms = 0;
                            self.probes_sent = 0;
                        }
                    }
                    Ok(false) => {}
                    Err(_) => {
                        // Sequence gap: ask the authority for a fresh
                        // snapshot. Never talk to ourselves.
                        if self.state.authority != self.me {
                            self.join_pending = Some(self.state.authority);
                            let to = self.state.authority;
                            let _ = self
                                .outbound_tx
                                .send(Outbound {
                                    to,
                                    msg: Msg::SnapshotReq,
                                })
                                .await;
                        }
                    }
                }
            }
            Msg::SnapshotReq => {
                // Any session member may serve a snapshot; replicas hold
                // identical state, and the requester filters by who it asked.
                if self.joined && self.state.members.contains_key(&from) {
                    let _ = self
                        .outbound_tx
                        .send(Outbound {
                            to: from,
                            msg: Msg::Snapshot {
                                state: self.state.clone(),
                            },
                        })
                        .await;
                }
            }
            Msg::Snapshot { state } => {
                // Only snapshots we asked for are acceptable, and never one
                // that would drop our own adopted session while we are its
                // authority.
                if self.join_pending != Some(from)
                    || (self.adopted && self.me == self.state.authority)
                {
                    return;
                }
                self.join_pending = None;
                self.joined = true;
                self.adopted = true;
                self.loaded_item = None;
                self.state = state;
                self.publish();
                self.reconcile(None).await;
            }
            Msg::ClockPing { t0 } => {
                let _ = self
                    .outbound_tx
                    .send(Outbound {
                        to: from,
                        msg: Msg::ClockPong {
                            t0,
                            t1: self.now_mono(),
                        },
                    })
                    .await;
            }
            Msg::ClockPong { t0, t1 } => {
                // Peer stamped t1 once (recv == reply in the same handler).
                let now = self.now_mono();
                let cs = self.clocks.entry(from).or_default();
                cs.observe(t0, t1, t1, now);
                if let Some(offset) = cs.offset()
                    && let Ok(mut report) = self.clock_report.lock()
                {
                    report.insert(from, offset);
                }
            }
            Msg::PosReport {
                item_id,
                pos_ms,
                playing,
                rate,
            } => {
                // Only the authority turns position reports into anchors, and
                // only for the first Playing device (BTreeMap order).
                if self.me != self.state.authority || self.state.ended {
                    return;
                }
                let Some(t) = self.state.timeline else { return };
                if t.item_id != item_id {
                    return;
                }
                let Some(&leader) = self.state.playing_devices().first() else {
                    return;
                };
                if from != leader {
                    return;
                }
                let env = OpEnvelope {
                    origin: self.me,
                    origin_seq: self.bump(),
                    seq: self.state.last_seq + 1,
                    op: Op::Anchor {
                        anchor: Anchor {
                            item_id,
                            pos_ms,
                            mono_ms: self.now_mono(),
                            playing,
                            rate,
                        },
                    },
                };
                self.commit(env).await;
            }
            Msg::Rejected { origin_seq, reason } => {
                self.emit(NodeEvent::Rejected { origin_seq, reason }).await;
            }
            Msg::PairRequest { .. } | Msg::PairResponse { .. } => {
                // Pairing is handled by the transport layer, never the node.
                tracing::debug!("pairing message reached session layer; ignoring");
            }
            Msg::Bye { reason } => {
                tracing::info!(%from, %reason, "peer said bye");
            }
        }
    }

    /// Validate, apply, broadcast, reconcile. Authority-side only.
    async fn commit(&mut self, env: OpEnvelope) {
        let mut env = env;
        loop {
            let mut next = self.state.clone();
            match next.apply(&env) {
                Ok(true) => {
                    self.state = next;
                    self.publish();
                    for id in self.state.members.keys().copied().collect::<Vec<_>>() {
                        if id != self.me {
                            let _ = self
                                .outbound_tx
                                .send(Outbound {
                                    to: id,
                                    msg: Msg::Op(env.clone()),
                                })
                                .await;
                        }
                    }
                    self.reconcile(Some(&env)).await;
                    return;
                }
                Ok(false) => return,
                Err(ApplyError::Invalid("nothing loaded"))
                    if matches!(env.op, Op::Play | Op::Seek { .. })
                        && next.current_item().is_some() =>
                {
                    // Start-of-session Play/Seek: anchor the current item now
                    // instead of failing.
                    let item = next.current_item().cloned().expect("checked above");
                    let pos = match &env.op {
                        Op::Seek { pos_ms } => *pos_ms,
                        _ => 0,
                    };
                    env = OpEnvelope {
                        origin_seq: env.origin_seq,
                        origin: env.origin,
                        seq: env.seq,
                        op: Op::Anchor {
                            anchor: Anchor {
                                item_id: item.id,
                                pos_ms: pos,
                                mono_ms: self.now_mono(),
                                playing: matches!(env.op, Op::Play),
                                rate: self.port.rate(),
                            },
                        },
                    };
                }
                Err(e) => {
                    if env.origin != self.me {
                        let _ = self
                            .outbound_tx
                            .send(Outbound {
                                to: env.origin,
                                msg: Msg::Rejected {
                                    origin_seq: env.origin_seq,
                                    reason: e.to_string(),
                                },
                            })
                            .await;
                    } else {
                        tracing::debug!(error = %e, "local op rejected");
                        self.emit(NodeEvent::Rejected {
                            origin_seq: env.origin_seq,
                            reason: e.to_string(),
                        })
                        .await;
                    }
                    return;
                }
            }
        }
    }

    fn publish(&self) {
        let _ = self.state_tx.send(Arc::new(self.state.clone()));
    }

    /// Where the shared timeline says we should be right now, mapped through
    /// the per-link clock offset.
    fn target_pos(&self, t: &Anchor) -> u64 {
        let now = self.now_mono();
        let offset = self
            .clocks
            .get(&self.state.authority)
            .and_then(|c| c.offset())
            .unwrap_or(0);
        let peer_now = (now as i64 + offset).max(0) as u64;
        if t.playing && peer_now > t.mono_ms {
            t.pos_ms + (((peer_now - t.mono_ms) as f64) * t.rate as f64) as u64
        } else {
            t.pos_ms
        }
    }

    async fn apply_volume(&mut self, level: f32) {
        let clamped = level.clamp(0.0, 1.0);
        match self.port.set_volume(clamped) {
            VolumeOutcome::Set(v) | VolumeOutcome::Capped(v) => self.remembered_volume = v,
            VolumeOutcome::Unsupported => {}
        }
    }

    /// Conductor: make the local player match the session (decision 6, 9, 11).
    async fn reconcile(&mut self, applied: Option<&OpEnvelope>) {
        let my_role = self.state.members.get(&self.me).map(|m| m.role);

        if let Some(hooks) = &self.hooks {
            let hint = match my_role {
                Some(Role::Playing) => BackgroundHint::Player,
                Some(_) => BackgroundHint::Controller,
                None => BackgroundHint::None,
            };
            hooks.set_background_hint(hint);
        }

        // Volume-directed ops apply regardless of role.
        if let Some(env) = applied {
            match &env.op {
                Op::SetDeviceVolume { device, level } if *device == self.me => {
                    self.apply_volume(*level).await;
                }
                Op::VolumeStep { delta } if my_role == Some(Role::Playing) => {
                    let v = self.port.volume() + *delta;
                    self.apply_volume(v).await;
                }
                _ => {}
            }
        }

        let Some(my_role) = my_role else {
            self.prev_role = None;
            return;
        };
        let became_playing = my_role == Role::Playing && self.prev_role != Some(Role::Playing);
        self.prev_role = Some(my_role);

        match my_role {
            Role::Controller => {
                // We do not render. Stop if we were.
                if self.loaded_item.take().is_some()
                    || matches!(self.port.snapshot().state, PlayerState::Playing)
                {
                    let _ = self.port.set_playing(false);
                }
            }
            Role::Playing => {
                let Some(item) = self.state.current_item().cloned() else {
                    let _ = self.port.set_playing(false);
                    self.loaded_item = None;
                    return;
                };
                let Some(t) = self.state.timeline else {
                    let _ = self.port.set_playing(false);
                    return;
                };
                if t.item_id != item.id {
                    return; // transient; the authority's next anchor fixes it
                }
                let unavailable_here = self
                    .state
                    .unavailable
                    .get(&self.me)
                    .map(|s| s.contains(&item.id))
                    .unwrap_or(false);
                if unavailable_here {
                    // Silent for this track (decision 11).
                    if !matches!(
                        self.port.snapshot().state,
                        PlayerState::Idle | PlayerState::Loading
                    ) {
                        let _ = self.port.set_playing(false);
                    }
                    return;
                }

                if self.loaded_item != Some(item.id) {
                    // Start at where the timeline says we should be NOW, not
                    // at the (possibly stale) anchor position: alignment at
                    // start is a seek, drift nudging is for afterwards
                    // (decision 7).
                    let start = self.target_pos(&t);
                    match self.port.load(&item, start) {
                        Ok(()) => self.loaded_item = Some(item.id),
                        Err(e) => {
                            tracing::warn!(item = %item.track.video_id, error = %e, "load failed");
                            self.loaded_item = None;
                            let op = Op::Availability {
                                item_id: item.id,
                                can_play: false,
                            };
                            Box::pin(self.on_local(op)).await;
                            return;
                        }
                    }
                }

                let snap = self.port.snapshot();
                if snap.state == PlayerState::Loading {
                    return;
                }

                // Handoff volume (decision 9) plus a fresh sync start: the
                // target of a handoff begins its own alignment.
                if became_playing {
                    self.drift = DriftController::new(self.cfg.sync);
                    let v = handoff_volume(self.remembered_volume, self.cfg.volume_cap);
                    self.apply_volume(v).await;
                }

                let target = self.target_pos(&t);
                if snap.position_ms.abs_diff(target) > self.cfg.jump_resync_ms {
                    let _ = self.port.seek(target);
                }
                if t.playing && snap.state == PlayerState::Paused {
                    let _ = self.port.set_playing(true);
                } else if !t.playing && snap.state == PlayerState::Playing {
                    let _ = self.port.set_playing(false);
                }
            }
        }
    }

    async fn on_tick(&mut self) {
        if !self.joined {
            return;
        }
        self.tick_count += 1;
        let now = self.now_mono();

        if self.me == self.state.authority {
            // The authority anchors from its own player when it renders, at
            // the anchor cadence (default 1 s).
            if self
                .tick_count
                .is_multiple_of(u64::from(self.cfg.anchor_every_ticks.max(1)))
                && let Some(t) = self.state.timeline
                && t.playing
                && !self.state.ended
                && self.loaded_item == Some(t.item_id)
            {
                let snap = self.port.snapshot();
                if matches!(snap.state, PlayerState::Playing | PlayerState::Paused) {
                    let env = OpEnvelope {
                        origin: self.me,
                        origin_seq: self.bump(),
                        seq: self.state.last_seq + 1,
                        op: Op::Anchor {
                            anchor: Anchor {
                                item_id: t.item_id,
                                pos_ms: snap.position_ms,
                                mono_ms: now,
                                playing: t.playing,
                                rate: self.port.rate(),
                            },
                        },
                    };
                    self.commit(env).await;
                    return;
                }
            }
        } else {
            // Clock probes toward the authority: a fast burst when we join
            // or the authority changes, then the configured cadence.
            let interval = if self.probes_sent < 3 {
                150
            } else {
                self.cfg.clock_probe_ms
            };
            if self.last_probe_ms == 0 || now.saturating_sub(self.last_probe_ms) >= interval {
                self.last_probe_ms = now;
                self.probes_sent += 1;
                tracing::debug!(to = %self.state.authority, t0 = now, "clock ping");
                let _ = self
                    .outbound_tx
                    .send(Outbound {
                        to: self.state.authority,
                        msg: Msg::ClockPing { t0: now },
                    })
                    .await;
            }

            // First Playing follower reports position so a Controller
            // authority can anchor.
            if self.state.playing_devices().first() == Some(&self.me)
                && let Some(t) = self.state.timeline
                && t.playing
                && Some(t.item_id) == self.loaded_item
            {
                let snap = self.port.snapshot();
                let _ = self
                    .outbound_tx
                    .send(Outbound {
                        to: self.state.authority,
                        msg: Msg::PosReport {
                            item_id: t.item_id,
                            pos_ms: snap.position_ms,
                            playing: matches!(snap.state, PlayerState::Playing),
                            rate: self.port.rate(),
                        },
                    })
                    .await;
            }

            // Drift correction (decision 7): nudging inside the seek
            // threshold, hard seek beyond.
            if let Some(t) = self.state.timeline
                && t.playing
                && Some(t.item_id) == self.loaded_item
                && self.state.current_item().map(|i| i.id) == Some(t.item_id)
            {
                let snap = self.port.snapshot();
                if matches!(snap.state, PlayerState::Playing) {
                    let offset = self
                        .clocks
                        .get(&self.state.authority)
                        .and_then(|c| c.offset())
                        .unwrap_or(0);
                    let peer_now = (now as i64 + offset).max(0) as u64;
                    let target = if peer_now > t.mono_ms {
                        t.pos_ms + (((peer_now - t.mono_ms) as f64) * t.rate as f64) as u64
                    } else {
                        t.pos_ms
                    };
                    let err = target as i64 - snap.position_ms as i64;
                    let caps = self.port.capabilities();
                    match self.drift.step(err, caps.pitch_preserving_rate) {
                        Action::None => {}
                        Action::Rate(rate) => {
                            let _ = self.port.set_rate(rate);
                        }
                        Action::SeekTo => {
                            let _ = self.port.seek(target);
                        }
                    }
                }
            }
        }
        // Light conductor pass at 1 Hz: catches seeks past the jump
        // threshold, role and transport changes.
        if self
            .tick_count
            .is_multiple_of(u64::from(self.cfg.anchor_every_ticks.max(1)))
        {
            self.reconcile(None).await;
        }
    }
}
