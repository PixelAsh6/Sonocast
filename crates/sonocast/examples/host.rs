//! Example Sonocast host: a headless player that pairs over the LAN.
//!
//! Host a pairing:     cargo run -p sonocast --example host -- --name desk --invite
//! Join from another machine (paste the printed URI):
//!                     cargo run -p sonocast --example host -- --name phone --join "sonocast://invite/v1?..."
//!
//! Playback is a silent stub for now; real audio arrives with the sink work
//! (P5). The example exists to prove pairing, links, and session flow
//! outside the simulator.

use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use sonocast::identity::Identity;
use sonocast::link::lan::{self, LanConfig};
use sonocast::model::QueueItem;
use sonocast::port::{
    Capabilities, PlayerPort, PlayerSnapshot, PlayerState, PortError, VolumeOutcome,
};
use sonocast::runtime::{NodeConfig, spawn_node};

#[derive(Parser)]
#[command(name = "sonocast-host", about = "Example Sonocast host (headless)")]
struct Args {
    /// Device name shown to peers.
    #[arg(long, default_value = "host")]
    name: String,
    /// Print a pairing invite and wait for a joiner.
    #[arg(long)]
    invite: bool,
    /// Join a session by pasting an invite URI.
    #[arg(long)]
    join: Option<String>,
}

/// Silent player stub (P5 replaces it with real sink control).
struct SilentPlayer;

impl PlayerPort for SilentPlayer {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            pitch_preserving_rate: true,
            max_rate_delta: 0.02,
            sample_accurate_seek: true,
        }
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
        VolumeOutcome::Set(level.clamp(0.0, 1.0))
    }
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let args = Args::parse();
    let dir = std::env::temp_dir().join(format!("sonocast-host-{}", args.name));
    let identity = Arc::new(Identity::load_or_create(&dir, args.name.clone()).expect("identity"));
    let me = identity.device_id();

    let node = spawn_node(
        me,
        args.name.clone(),
        Arc::new(SilentPlayer),
        None,
        NodeConfig::default(),
    );
    let lan = match lan::start(identity, LanConfig::default()) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("lan transport failed: {e}");
            return std::process::ExitCode::FAILURE;
        }
    };
    sonocast::link::lan::bridge(node.clone(), lan.clone());

    if args.invite {
        let token = sonocast::identity::new_invite_token();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let invite = sonocast::pair::Invite {
            token: *token,
            inviter: me,
            name_b64: sonocast::pair::Invite::with_name(&args.name),
            expires_unix_ms: now + sonocast::pair::INVITE_TTL_MS,
            lan: sonocast::link::lan::lan_hints(lan.port()),
            relay_room: None,
        };
        lan.add_invite(invite.clone());
        println!("pairing invite (valid 5 min):");
        println!("{}", invite.to_uri());
        println!("short code: {}", invite.code());
    } else if let Some(uri) = &args.join {
        match lan.join_by_invite(uri, &args.name).await {
            Ok(host) => {
                println!("paired with {host}");
                node.join(host).await;
            }
            Err(e) => {
                eprintln!("pairing failed: {e}");
                return std::process::ExitCode::FAILURE;
            }
        }
    }

    // Print session state as it changes until Ctrl+C.
    let mut state = node.subscribe();
    println!("device {me} up; state follows");
    loop {
        let _ = state.changed().await;
        let s = state.borrow().clone();
        println!(
            "authority={} members={} queue={} index={:?} timeline={}",
            s.authority.to_b64().chars().take(6).collect::<String>(),
            s.members.len(),
            s.queue.len(),
            s.index,
            s.timeline.is_some(),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
