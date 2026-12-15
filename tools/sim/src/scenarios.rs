//! P2 scenarios: Connect handoff, unavailable targets, volume caps,
//! partitions, authority migration, and concurrent queue edits.
//! Each scenario asserts invariants and reports per-check results.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sonocast::model::{Anchor, DeviceId, EnqueueAt, Op, Permission, QueueItem, Track};
use sonocast::port::{PlayerPort, PlayerState};
use sonocast::runtime::{NodeConfig, NodeHandle, spawn_node};
use uuid::Uuid;

use crate::mesh::Mesh;
use crate::player::{SimClock, VirtualPlayer};

pub struct Report {
    pub name: String,
    pub checks: Vec<(&'static str, bool)>,
}

impl Report {
    fn new(name: impl Into<String>) -> Self {
        Report {
            name: name.into(),
            checks: Vec::new(),
        }
    }

    fn check(&mut self, name: &'static str, ok: bool) {
        self.checks.push((name, ok));
    }

    pub fn ok(&self) -> bool {
        self.checks.iter().all(|(_, ok)| *ok)
    }
}

pub async fn run(name: &str) -> Vec<Report> {
    if name == "all" {
        let mut all = Vec::new();
        for s in [
            "connect-handoff",
            "handoff-unavailable",
            "volume-cap",
            "partition-rejoin",
            "host-leave",
            "queue-conflict",
        ] {
            if let Some(r) = run_one(s).await {
                all.push(r);
            }
        }
        return all;
    }
    match run_one(name).await {
        Some(r) => vec![r],
        None => {
            let mut r = Report::new(name.to_string());
            r.check("unknown scenario name", false);
            vec![r]
        }
    }
}

async fn run_one(name: &str) -> Option<Report> {
    match name {
        "connect-handoff" => Some(connect_handoff().await),
        "handoff-unavailable" => Some(handoff_unavailable().await),
        "volume-cap" => Some(volume_cap().await),
        "partition-rejoin" => Some(partition_rejoin().await),
        "host-leave" => Some(host_leave().await),
        "queue-conflict" => Some(queue_conflict().await),
        _ => None,
    }
}

fn did(n: u8) -> DeviceId {
    let mut id = [0u8; 32];
    id[0] = n;
    DeviceId(id)
}

fn track(video: &str) -> Track {
    Track::ytm(video, format!("Title {video}"), "Artist", 180_000)
}

fn item(video: &str, by: DeviceId) -> QueueItem {
    QueueItem {
        id: Uuid::now_v7(),
        track: track(video),
        added_by: by,
    }
}

async fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if pred() {
            return true;
        }
        if Instant::now() >= deadline {
            return pred();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct Device {
    handle: NodeHandle,
    player: Arc<VirtualPlayer>,
}

async fn spawn(
    mesh: &Mesh,
    clock: &SimClock,
    n: u8,
    name: &str,
    cfg: NodeConfig,
    volume: f32,
    load_delay_ms: u64,
) -> Device {
    let player = Arc::new(VirtualPlayer::new(clock.clone(), volume, load_delay_ms));
    let mut handle = spawn_node(did(n), name, player.clone(), None, cfg);
    mesh.attach(did(n), &mut handle);
    Device { handle, player }
}

fn hash_of(h: &NodeHandle) -> u64 {
    h.state().hash()
}

/// Connect handoff: queue and timeline survive an output switch.
async fn connect_handoff() -> Report {
    let mut r = Report::new("connect-handoff");
    let clock = SimClock::new();
    let mesh = Mesh::new(0);
    let cfg = NodeConfig::default();
    let host = spawn(&mesh, &clock, 1, "host", cfg.clone(), 0.7, 0).await;
    let b = spawn(&mesh, &clock, 2, "b", cfg.clone(), 0.2, 0).await;
    let c = spawn(&mesh, &clock, 3, "c", cfg, 0.3, 0).await;

    host.handle
        .send_local(Op::AddMember {
            id: did(2),
            name: "b".into(),
            permission: Permission::FullControl,
        })
        .await;
    b.handle.join(did(1)).await;
    c.handle.join(did(1)).await;
    host.handle
        .send_local(Op::AddMember {
            id: did(3),
            name: "c".into(),
            permission: Permission::FullControl,
        })
        .await;

    let t1 = item("track1", did(1));
    let t2 = item("track2", did(1));
    host.handle
        .send_local(Op::Enqueue {
            item: t1.clone(),
            at: EnqueueAt::End,
        })
        .await;
    host.handle
        .send_local(Op::Enqueue {
            item: t2.clone(),
            at: EnqueueAt::End,
        })
        .await;
    host.handle.send_local(Op::Play).await;

    let playing = wait_until(Duration::from_secs(5), || {
        host.player.snapshot().state == PlayerState::Playing
    })
    .await;
    r.check("host renders after play", playing);

    // C (a controller) hands playback to B at the current host position.
    let pos = host.player.snapshot().position_ms;
    let switch_at = Instant::now();
    c.handle
        .send_local(Op::Handoff {
            to: did(2),
            anchor: Anchor {
                item_id: t1.id,
                pos_ms: pos,
                mono_ms: 0,
                playing: true,
                rate: 1.0,
            },
        })
        .await;

    let switched = wait_until(Duration::from_secs(5), || {
        host.player.snapshot().state == PlayerState::Paused
            && b.player.snapshot().state == PlayerState::Playing
    })
    .await;
    r.check("handoff pauses host, starts b", switched);

    // B continues from the handoff position (host froze there), within a
    // generous window that tolerates scheduling and the next anchor tick.
    let elapsed = switch_at.elapsed().as_millis() as u64;
    let b_pos = b.player.snapshot().position_ms;
    r.check(
        "b continues near the handoff position",
        b_pos >= pos && b_pos <= pos + elapsed + 1_000,
    );

    let converged = wait_until(Duration::from_secs(5), || {
        hash_of(&host.handle) == hash_of(&b.handle) && hash_of(&b.handle) == hash_of(&c.handle)
    })
    .await;
    r.check("replicas converge to one hash", converged);

    let state = host.handle.state();
    r.check("queue preserved (2 items)", state.queue.len() == 2);
    r.check(
        "b is the only playing device",
        state.playing_devices() == vec![did(2)],
    );
    r
}

/// Handoff to a device that cannot play the track: it goes silent and
/// reports availability; the rest of the session is unaffected (decision 11).
async fn handoff_unavailable() -> Report {
    let mut r = Report::new("handoff-unavailable");
    let clock = SimClock::new();
    let mesh = Mesh::new(0);
    let cfg = NodeConfig::default();
    let host = spawn(&mesh, &clock, 1, "host", cfg.clone(), 0.5, 0).await;
    let b = spawn(&mesh, &clock, 2, "b", cfg.clone(), 0.5, 0).await;
    let c = spawn(&mesh, &clock, 3, "c", cfg, 0.5, 0).await;

    host.handle
        .send_local(Op::AddMember {
            id: did(2),
            name: "b".into(),
            permission: Permission::FullControl,
        })
        .await;
    b.handle.join(did(1)).await;
    c.handle.join(did(1)).await;
    host.handle
        .send_local(Op::AddMember {
            id: did(3),
            name: "c".into(),
            permission: Permission::FullControl,
        })
        .await;

    let t1 = item("locked-track", did(1));
    b.player.fail_for("locked-track");
    host.handle
        .send_local(Op::Enqueue {
            item: t1.clone(),
            at: EnqueueAt::End,
        })
        .await;
    host.handle.send_local(Op::Play).await;
    let _ = wait_until(Duration::from_secs(5), || {
        host.player.snapshot().state == PlayerState::Playing
    })
    .await;

    c.handle
        .send_local(Op::Handoff {
            to: did(2),
            anchor: Anchor {
                item_id: t1.id,
                pos_ms: 0,
                mono_ms: 0,
                playing: true,
                rate: 1.0,
            },
        })
        .await;

    let reported = wait_until(Duration::from_secs(5), || {
        host.handle
            .state()
            .unavailable
            .get(&did(2))
            .map(|s| s.contains(&t1.id))
            .unwrap_or(false)
    })
    .await;
    r.check("b reports the track unavailable", reported);

    let silent = wait_until(Duration::from_secs(5), || {
        b.player.snapshot().state == PlayerState::Idle
    })
    .await;
    r.check("b stays silent", silent);

    let converged = wait_until(Duration::from_secs(5), || {
        hash_of(&host.handle) == hash_of(&b.handle) && hash_of(&b.handle) == hash_of(&c.handle)
    })
    .await;
    r.check("replicas converge", converged);
    r
}

/// Handoff volume cap (decision 9): b resumes at its remembered level,
/// never at the source's level, and never above the cap.
async fn volume_cap() -> Report {
    let mut r = Report::new("volume-cap");
    let clock = SimClock::new();
    let mesh = Mesh::new(0);
    let cfg = NodeConfig::default();
    let host = spawn(&mesh, &clock, 1, "host", cfg.clone(), 0.9, 0).await;
    let b = spawn(&mesh, &clock, 2, "b", cfg.clone(), 0.9, 0).await;
    let c = spawn(&mesh, &clock, 3, "c", cfg, 0.5, 0).await;

    host.handle
        .send_local(Op::AddMember {
            id: did(2),
            name: "b".into(),
            permission: Permission::FullControl,
        })
        .await;
    b.handle.join(did(1)).await;
    c.handle.join(did(1)).await;
    host.handle
        .send_local(Op::AddMember {
            id: did(3),
            name: "c".into(),
            permission: Permission::FullControl,
        })
        .await;

    let t1 = item("loud", did(1));
    host.handle
        .send_local(Op::Enqueue {
            item: t1.clone(),
            at: EnqueueAt::End,
        })
        .await;
    host.handle.send_local(Op::Play).await;
    let _ = wait_until(Duration::from_secs(5), || {
        host.player.snapshot().state == PlayerState::Playing
    })
    .await;

    c.handle
        .send_local(Op::Handoff {
            to: did(2),
            anchor: Anchor {
                item_id: t1.id,
                pos_ms: 0,
                mono_ms: 0,
                playing: true,
                rate: 1.0,
            },
        })
        .await;

    let settled = wait_until(Duration::from_secs(5), || {
        b.player.snapshot().state == PlayerState::Playing
    })
    .await;
    r.check("handoff completes", settled);

    let v = b.player.volume_value();
    r.check("b resumes capped (<= 0.5)", v <= 0.51);
    r.check("b volume not zero", v > 0.05);
    r
}

/// Partition and rejoin: an isolated replica resyncs from a snapshot.
async fn partition_rejoin() -> Report {
    let mut r = Report::new("partition-rejoin");
    let clock = SimClock::new();
    let mesh = Mesh::new(0);
    let cfg = NodeConfig::default();
    let host = spawn(&mesh, &clock, 1, "host", cfg.clone(), 0.5, 0).await;
    let b = spawn(&mesh, &clock, 2, "b", cfg.clone(), 0.5, 0).await;
    let c = spawn(&mesh, &clock, 3, "c", cfg, 0.5, 0).await;

    host.handle
        .send_local(Op::AddMember {
            id: did(2),
            name: "b".into(),
            permission: Permission::FullControl,
        })
        .await;
    b.handle.join(did(1)).await;
    c.handle.join(did(1)).await;
    host.handle
        .send_local(Op::AddMember {
            id: did(3),
            name: "c".into(),
            permission: Permission::FullControl,
        })
        .await;

    mesh.sever(did(1), did(3));
    let t1 = item("offline", did(1));
    host.handle
        .send_local(Op::Enqueue {
            item: t1.clone(),
            at: EnqueueAt::End,
        })
        .await;

    let b_caught_up = wait_until(Duration::from_secs(5), || {
        hash_of(&host.handle) == hash_of(&b.handle) && host.handle.state().queue.len() == 1
    })
    .await;
    r.check("b applied the queue edit", b_caught_up);

    mesh.heal(did(1), did(3));
    c.handle.join(did(1)).await;
    let converged = wait_until(Duration::from_secs(5), || {
        hash_of(&host.handle) == hash_of(&c.handle) && c.handle.state().queue.len() == 1
    })
    .await;
    r.check("c resyncs from snapshot after heal", converged);
    r
}

/// Authority migration: the host hands authority to the oldest member and
/// leaves; the session keeps running.
async fn host_leave() -> Report {
    let mut r = Report::new("host-leave");
    let clock = SimClock::new();
    let mesh = Mesh::new(0);
    let cfg = NodeConfig::default();
    let host = spawn(&mesh, &clock, 1, "host", cfg.clone(), 0.5, 0).await;
    let b = spawn(&mesh, &clock, 2, "b", cfg.clone(), 0.5, 0).await;
    let c = spawn(&mesh, &clock, 3, "c", cfg, 0.5, 0).await;

    host.handle
        .send_local(Op::AddMember {
            id: did(2),
            name: "b".into(),
            permission: Permission::FullControl,
        })
        .await;
    b.handle.join(did(1)).await;
    c.handle.join(did(1)).await;
    host.handle
        .send_local(Op::AddMember {
            id: did(3),
            name: "c".into(),
            permission: Permission::FullControl,
        })
        .await;

    host.handle
        .send_local(Op::SetAuthority { device: did(2) })
        .await;
    let migrated = wait_until(Duration::from_secs(5), || {
        b.handle.state().authority == did(2) && c.handle.state().authority == did(2)
    })
    .await;
    if !migrated {
        let ab = b.handle.state().authority;
        let ac = c.handle.state().authority;
        let prefix = |d: DeviceId| d.to_b64().chars().take(6).collect::<String>();
        eprintln!(
            "debug: b.auth={} c.auth={} b.seq={} c.seq={} host.seq={} b.members={}",
            prefix(ab),
            prefix(ac),
            b.handle.state().last_seq,
            c.handle.state().last_seq,
            host.handle.state().last_seq,
            b.handle.state().members.len(),
        );
    }
    r.check("authority migrates to b", migrated);

    host.handle.shutdown().await;
    b.handle
        .send_local(Op::Enqueue {
            item: item("after-leave", did(2)),
            at: EnqueueAt::End,
        })
        .await;
    let converged = wait_until(Duration::from_secs(5), || {
        hash_of(&b.handle) == hash_of(&c.handle) && c.handle.state().queue.len() == 1
    })
    .await;
    r.check("session continues under new authority", converged);
    r
}

/// Two controllers enqueue at the same moment: the authority serializes,
/// both land, replicas converge (decision 13).
async fn queue_conflict() -> Report {
    let mut r = Report::new("queue-conflict");
    let clock = SimClock::new();
    let mesh = Mesh::new(0);
    let cfg = NodeConfig::default();
    let host = spawn(&mesh, &clock, 1, "host", cfg.clone(), 0.5, 0).await;
    let b = spawn(&mesh, &clock, 2, "b", cfg.clone(), 0.5, 0).await;
    let c = spawn(&mesh, &clock, 3, "c", cfg, 0.5, 0).await;

    host.handle
        .send_local(Op::AddMember {
            id: did(2),
            name: "b".into(),
            permission: Permission::FullControl,
        })
        .await;
    b.handle.join(did(1)).await;
    c.handle.join(did(1)).await;
    host.handle
        .send_local(Op::AddMember {
            id: did(3),
            name: "c".into(),
            permission: Permission::FullControl,
        })
        .await;
    let _ = wait_until(Duration::from_secs(5), || {
        host.handle.state().members.len() == 3 && c.handle.state().members.len() == 3
    })
    .await;

    let eb = b.handle.send_local(Op::Enqueue {
        item: item("from-b", did(2)),
        at: EnqueueAt::End,
    });
    let ec = c.handle.send_local(Op::Enqueue {
        item: item("from-c", did(3)),
        at: EnqueueAt::End,
    });
    tokio::join!(eb, ec);

    let converged = wait_until(Duration::from_secs(5), || {
        let s = host.handle.state();
        s.queue.len() == 2
            && hash_of(&host.handle) == hash_of(&b.handle)
            && hash_of(&b.handle) == hash_of(&c.handle)
    })
    .await;
    r.check("both concurrent edits land, replicas converge", converged);

    let vids: Vec<String> = host
        .handle
        .state()
        .queue
        .iter()
        .map(|i| i.track.video_id.clone())
        .collect();
    r.check(
        "both tracks present",
        vids.contains(&"from-b".to_string()) && vids.contains(&"from-c".to_string()),
    );
    r
}
