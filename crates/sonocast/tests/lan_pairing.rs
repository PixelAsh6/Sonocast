//! P4 integration: invite pairing and session ops over real loopback TCP.

#![cfg(feature = "lan")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use sonocast::identity::Identity;
use sonocast::link::lan::{LanConfig, LanHandle, bridge, start as lan_start};
use sonocast::model::{DeviceId, EnqueueAt, Op, QueueItem, Track};
use sonocast::pair::Invite;
use sonocast::port::{
    Capabilities, PlayerPort, PlayerSnapshot, PlayerState, PortError, VolumeOutcome,
};
use sonocast::runtime::{NodeConfig, NodeHandle, spawn_node};
use uuid::Uuid;

/// A player that does nothing: the test only checks session state.
struct NullPlayer;

impl PlayerPort for NullPlayer {
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    fn load(&self, _item: &QueueItem, _start_ms: u64) -> Result<(), PortError> {
        Ok(())
    }
    fn set_playing(&self, _playing: bool) -> Result<(), PortError> {
        Ok(())
    }
    fn seek(&self, _pos_ms: u64) -> Result<(), PortError> {
        Ok(())
    }
    fn set_rate(&self, _rate: f32) -> Result<(), PortError> {
        Ok(())
    }
    fn snapshot(&self) -> PlayerSnapshot {
        PlayerSnapshot {
            state: PlayerState::Idle,
            position_ms: 0,
            position_mono_ms: 0,
            duration_ms: None,
            buffering: false,
        }
    }
    fn volume(&self) -> f32 {
        0.5
    }
    fn set_volume(&self, level: f32) -> VolumeOutcome {
        VolumeOutcome::Set(level)
    }
}

async fn setup(name: &str) -> (DeviceId, NodeHandle, LanHandle) {
    let identity = Arc::new(Identity::generate(name).unwrap());
    let me = identity.device_id();
    let node = spawn_node(me, name, Arc::new(NullPlayer), None, NodeConfig::default());
    let lan = lan_start(
        identity,
        LanConfig {
            allow_loopback: true,
            ..Default::default()
        },
    )
    .unwrap();
    bridge(node.clone(), lan.clone());
    (me, node, lan)
}

fn invite_for(host: DeviceId, lan: &LanHandle) -> (Invite, String) {
    let token = sonocast::identity::new_invite_token();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let invite = Invite {
        token: *token,
        inviter: host,
        name_b64: Invite::with_name("host"),
        expires_unix_ms: now + 60_000,
        lan: vec![format!("127.0.0.1:{}", lan.port())],
        relay_room: None,
    };
    let uri = invite.to_uri();
    lan.add_invite(invite.clone());
    (invite, uri)
}

async fn wait_for(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    pred()
}

#[tokio::test(flavor = "multi_thread")]
async fn pairing_then_session_ops_converge() {
    let (host_id, host_node, host_lan) = setup("host").await;
    let (_joiner_id, joiner_node, joiner_lan) = setup("joiner").await;

    let (_invite, uri) = invite_for(host_id, &host_lan);
    let joined = joiner_lan.join_by_invite(&uri, "joiner").await;
    assert_eq!(joined.unwrap(), host_id, "pairing pins the inviter");

    // The joiner asks for the session; the host's bridge has already added
    // it as a member (auto-grant in the library bridge).
    joiner_node.join(host_id).await;

    let both_members = wait_for(Duration::from_secs(5), || {
        joiner_node.state().members.len() == 2
    })
    .await;
    assert!(both_members, "joiner became a member");

    // A queue edit crosses the real link and converges.
    let item = QueueItem {
        id: Uuid::now_v7(),
        track: Track::ytm("loop-track", "Loop", "Test", 30_000),
        added_by: joiner_node.me(),
    };
    joiner_node
        .send_local(Op::Enqueue {
            item,
            at: EnqueueAt::End,
        })
        .await;
    let converged = wait_for(Duration::from_secs(5), || {
        host_node.state().hash() == joiner_node.state().hash() && host_node.state().queue.len() == 1
    })
    .await;
    assert!(converged, "queue edit crossed the link and converged");
    assert_eq!(joiner_node.state().authority, host_id);

    host_lan.shutdown().await;
    joiner_lan.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tampered_token_is_rejected() {
    let (host_id, _host_node, host_lan) = setup("host2").await;
    let (_joiner_id, _joiner_node, joiner_lan) = setup("joiner2").await;

    let (_invite, uri) = invite_for(host_id, &host_lan);
    // Flip a character inside the token parameter.
    let tampered = uri.replacen("t=", "t=AAAA", 1);
    let result = joiner_lan.join_by_invite(&tampered, "joiner").await;
    assert!(result.is_err(), "tampered token must fail");

    host_lan.shutdown().await;
    joiner_lan.shutdown().await;
}
