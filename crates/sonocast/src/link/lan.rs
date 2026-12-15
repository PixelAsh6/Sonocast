//! LAN transport (P4): mDNS discovery plus Noise-secured TCP links.
//!
//! Glare avoidance: the device with the smaller [`DeviceId`] dials; the
//! other only accepts. Pairing rides the same links: the first message on a
//! fresh inbound link is either a [`Msg::PairRequest`] (unpaired device
//! presenting an invite token) or a session message (already-paired device).

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mdns_sd::{IfKind, IfPredicate, ServiceDaemon, ServiceEvent, ServiceInfo};
use tokio::sync::mpsc;

use crate::identity::{AttemptLimiter, Identity};
use crate::link::sec::{LinkError, SecureLink};
use crate::model::{DeviceId, Msg, Op};
use crate::pair::{Invite, PairError};

const SERVICE_TYPE: &str = "_sonocast._tcp.local.";
const PAIR_ATTEMPTS: u32 = 5;
const PAIR_WINDOW_MS: u64 = 60_000;
const LINK_CHANNEL: usize = 64;

/// VPN/tunnel interface names we never speak mDNS on (default: excluded;
/// docs/spec.md 3b). Names are INFERRED per product, verified on real
/// machines in the LAN phase.
pub fn is_vpn_interface(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    n.starts_with("tailscale")
        || n.starts_with("cloudflarewarp")
        || n.starts_with("utun")
        || n.starts_with("docker")
        || n.starts_with("veth")
        || n.starts_with("virbr")
        || n.starts_with("wg")
        || n.starts_with("zt")
        || (n.contains("vethernet") && (n.contains("wsl") || n.contains("hyper")))
}

/// Apply the interface policy to an mDNS daemon (spec 3b: allow RFC1918 and
/// link-local IPv4 on physical NICs; exclude tunnels and virtual adapters;
/// loopback only for tests).
pub fn apply_interface_policy(daemon: &ServiceDaemon, allow_loopback: bool, allow_vpn: bool) {
    let _ = daemon.disable_interface(IfKind::IPv6);
    if !allow_loopback {
        let _ = daemon.disable_interface(IfKind::LoopbackV4);
    }
    if !allow_vpn {
        let _ = daemon.disable_interface(IfKind::Predicate(IfPredicate::new(|intf| {
            is_vpn_interface(&intf.name)
        })));
    }
}

/// Local IPv4 addresses that belong in an invite URI (`a=ip:port` hints).
pub fn lan_hints(port: u16) -> Vec<String> {
    let mut out = Vec::new();
    for intf in netdev::get_interfaces() {
        if is_vpn_interface(&intf.name) {
            continue;
        }
        for ip in intf.ipv4.iter() {
            let v4 = ip.addr();
            let ip = std::net::IpAddr::V4(v4);
            let usable = v4.is_private() || v4.is_link_local() || v4.is_loopback();
            if usable {
                out.push(format!("{ip}:{port}"));
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

#[derive(Clone, Debug, Default)]
pub struct LanConfig {
    /// TCP listen port; 0 picks an ephemeral one.
    pub port: u16,
    pub allow_loopback: bool,
    pub allow_vpn: bool,
}

#[derive(Debug)]
pub enum LanEvent {
    /// Session message from a linked peer.
    Msg { from: DeviceId, msg: Msg },
    /// A device presented a valid invite token over a fresh link. Grant
    /// (add the member op) or deny through the oneshot.
    PairRequested {
        from: DeviceId,
        name: String,
        grant: tokio::sync::oneshot::Sender<Result<(), String>>,
    },
    /// A member's link dropped (they left, crashed, or the network died).
    LinkLost { peer: DeviceId },
}

struct Inner {
    me: DeviceId,
    identity: Arc<Identity>,
    events_tx: mpsc::Sender<LanEvent>,
    links: Mutex<BTreeMap<DeviceId, mpsc::Sender<Msg>>>,
    invites: Mutex<Vec<Invite>>,
    limiter: Mutex<AttemptLimiter>,
    dialing: Mutex<BTreeSet<DeviceId>>,
    discovered: Mutex<BTreeMap<DeviceId, SocketAddr>>,
    port: AtomicU16,
    shutdown_tx: mpsc::Sender<()>,
}

#[derive(Clone)]
pub struct LanHandle {
    inner: Arc<Inner>,
    events_rx: Arc<tokio::sync::Mutex<mpsc::Receiver<LanEvent>>>,
}

#[derive(Debug, thiserror::Error)]
pub enum LanError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("link: {0}")]
    Link(#[from] LinkError),
    #[error("mdns: {0}")]
    Mdns(String),
    #[error("pairing failed: {0}")]
    Pair(String),
    #[error(transparent)]
    PairErr(#[from] PairError),
}

impl LanHandle {
    pub fn me(&self) -> DeviceId {
        self.inner.me
    }

    /// The TCP port the LAN listener took (for invite hints).
    pub fn port(&self) -> u16 {
        self.inner.port.load(Ordering::Relaxed)
    }

    /// Publish a pairing invite (token validated on incoming links).
    pub fn add_invite(&self, invite: Invite) {
        self.inner.invites.lock().unwrap().push(invite);
    }

    /// Send a session message to a linked peer. `false` when no live link.
    pub fn send(&self, to: DeviceId, msg: Msg) -> bool {
        match self.inner.links.lock().unwrap().get(&to) {
            Some(tx) => tx.try_send(msg).is_ok(),
            None => false,
        }
    }

    pub async fn next_event(&mut self) -> Option<LanEvent> {
        self.events_rx.lock().await.recv().await
    }

    /// Join a session through an invite URI: dial the hints, pin the
    /// inviter's key, present the token, then run the session over the link.
    pub async fn join_by_invite(&self, uri: &str, my_name: &str) -> Result<DeviceId, LanError> {
        let invite = Invite::from_uri(uri)?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        if invite.expired(now) {
            return Err(PairError::BadUri("invite expired").into());
        }
        let mut last_err = LanError::Pair("no usable hint".into());
        for hint in &invite.lan {
            let Ok(addr) = hint.parse::<SocketAddr>() else {
                continue;
            };
            let Ok(stream) =
                tokio::time::timeout(Duration::from_secs(3), tokio::net::TcpStream::connect(addr))
                    .await
            else {
                last_err = LanError::Pair(format!("connect timeout to {addr}"));
                continue;
            };
            let stream = stream.map_err(LanError::from)?;
            // Pin the inviter's key from the invite: a handshake with any
            // other key is a man-in-the-middle and is dropped.
            let (mut link, peer) = SecureLink::dial(stream, &self.inner.identity).await?;
            if peer != invite.inviter {
                last_err = LanError::Pair("inviter key mismatch".into());
                continue;
            }
            link.send(&Msg::PairRequest {
                token_b64: crate::pair::encode_token(&invite.token),
                name: my_name.to_string(),
            })
            .await
            .map_err(LanError::from)?;
            let response = tokio::time::timeout(Duration::from_secs(5), link.recv())
                .await
                .map_err(|_| LanError::Pair("pairing timeout".into()))?
                .map_err(LanError::from)?;
            match response {
                Msg::PairResponse { ok: true, .. } => {
                    self.inner.register(peer, link, None);
                    return Ok(peer);
                }
                Msg::PairResponse { ok: false, reason } => {
                    last_err = LanError::Pair(reason.unwrap_or_else(|| "rejected".into()));
                }
                other => {
                    last_err = LanError::Pair(format!("unexpected {other:?}"));
                }
            }
        }
        Err(last_err)
    }

    /// Dial a known address directly (used when mDNS is unavailable and by
    /// loopback tests).
    pub fn dial_direct(&self, addr: SocketAddr, expect: DeviceId) {
        let inner = self.inner.clone();
        tokio::spawn(async move {
            if inner.links.lock().unwrap().contains_key(&expect) {
                return;
            }
            let Ok(stream) =
                tokio::time::timeout(Duration::from_secs(3), tokio::net::TcpStream::connect(addr))
                    .await
            else {
                return;
            };
            let Ok(stream) = stream else { return };
            let Ok((link, peer)) = SecureLink::dial(stream, &inner.identity).await else {
                return;
            };
            if peer != expect || peer >= inner.me {
                return; // glare rule: only the smaller id dials
            }
            inner.discovered.lock().unwrap().insert(peer, addr);
            inner.register(peer, link, None);
        });
    }

    pub async fn shutdown(&self) {
        let _ = self.inner.shutdown_tx.send(()).await;
    }
}

impl Inner {
    fn linked(&self, peer: &DeviceId) -> bool {
        self.links.lock().unwrap().contains_key(peer)
    }

    /// Take ownership of an established link: store a send channel and spawn
    /// the pump that forwards both directions until the link dies.
    fn register(self: &Arc<Self>, peer: DeviceId, mut link: SecureLink, first: Option<Msg>) {
        if self.linked(&peer) {
            return;
        }
        let (tx, mut rx) = mpsc::channel::<Msg>(LINK_CHANNEL);
        self.links.lock().unwrap().insert(peer, tx.clone());
        let events_tx = self.events_tx.clone();
        let this = self.clone();
        tokio::spawn(async move {
            if let Some(msg) = first {
                let _ = events_tx.send(LanEvent::Msg { from: peer, msg }).await;
            }
            loop {
                tokio::select! {
                    out = rx.recv() => match out {
                        Some(msg) => {
                            if link.send(&msg).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    },
                    got = link.recv() => match got {
                        Ok(msg) => {
                            if events_tx
                                .send(LanEvent::Msg { from: peer, msg })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        Err(_) => break,
                    },
                }
            }
            this.links.lock().unwrap().remove(&peer);
            let _ = events_tx.send(LanEvent::LinkLost { peer }).await;
        });
    }

    /// Pairing validation on the inviter side: token match, TTL, attempt
    /// limiter. On success the invite is consumed and the link becomes a
    /// normal peer link.
    fn validate_pair_request(
        self: &Arc<Self>,
        peer: DeviceId,
        token_b64: &str,
    ) -> Result<String, String> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut invites = self.invites.lock().unwrap();
        let Some(pos) = invites
            .iter()
            .position(|i| !i.expired(now) && crate::pair::encode_token(&i.token) == token_b64)
        else {
            self.limiter.lock().unwrap().fail(&peer.0, now);
            return Err("unknown or expired token".into());
        };
        if !self.limiter.lock().unwrap().allow(&peer.0, now) {
            return Err("too many attempts".into());
        }
        let name = invites[pos].name();
        invites.remove(pos);
        self.limiter.lock().unwrap().reset(&peer.0);
        Ok(name)
    }
}

/// Start advertising, browsing, accepting and (per glare rule) dialing.
pub fn start(identity: Arc<Identity>, cfg: LanConfig) -> Result<LanHandle, LanError> {
    let listener = std::net::TcpListener::bind(("0.0.0.0", cfg.port))?;
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let port = listener.local_addr()?.port();

    let daemon = ServiceDaemon::new().map_err(|e| LanError::Mdns(e.to_string()))?;
    apply_interface_policy(&daemon, cfg.allow_loopback, cfg.allow_vpn);

    let me = identity.device_id();
    let short = &me.to_b64()[..10];
    let props: std::collections::HashMap<String, String> = [("id".to_string(), me.to_b64())].into();
    let instance = format!("sonocast-{short}");
    let host = format!("sonocast-{short}.local.");
    let service = ServiceInfo::new(SERVICE_TYPE, &instance, &host, "", port, Some(props))
        .map_err(|e| LanError::Mdns(e.to_string()))?
        .enable_addr_auto();
    daemon
        .register(service)
        .map_err(|e| LanError::Mdns(e.to_string()))?;
    let receiver = daemon
        .browse(SERVICE_TYPE)
        .map_err(|e| LanError::Mdns(e.to_string()))?;

    let (events_tx, events_rx) = mpsc::channel(128);
    let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);

    let inner = Arc::new(Inner {
        me,
        identity: identity.clone(),
        events_tx: events_tx.clone(),
        links: Mutex::new(BTreeMap::new()),
        invites: Mutex::new(Vec::new()),
        limiter: Mutex::new(AttemptLimiter::new(PAIR_ATTEMPTS, PAIR_WINDOW_MS)),
        dialing: Mutex::new(BTreeSet::new()),
        discovered: Mutex::new(BTreeMap::new()),
        port: AtomicU16::new(port),
        shutdown_tx,
    });

    // mDNS browse: learn addresses of peers with a larger id (they never
    // dial us; the glare rule says the smaller id dials).
    {
        let inner = inner.clone();
        tokio::spawn(async move {
            while let Ok(event) = receiver.recv_async().await {
                let ServiceEvent::ServiceResolved(info) = event else {
                    continue;
                };
                let Some(id_prop) = info.get_property("id") else {
                    continue;
                };
                let Some(peer) = DeviceId::from_b64(id_prop.val_str()) else {
                    continue;
                };
                if peer == inner.me || inner.linked(&peer) {
                    continue;
                }
                let Some(addr) = info
                    .get_addresses_v4()
                    .iter()
                    .next()
                    .map(|ip| SocketAddr::new(IpAddr::V4(*ip), info.get_port()))
                else {
                    continue;
                };
                if addr.ip().is_unspecified() || addr.port() == 0 {
                    continue;
                }
                inner.discovered.lock().unwrap().insert(peer, addr);
                if peer > inner.me {
                    // They will dial us (smaller id dials).
                    continue;
                }
                let should_dial = {
                    let mut dialing = inner.dialing.lock().unwrap();
                    dialing.insert(peer)
                };
                if should_dial {
                    let inner = inner.clone();
                    tokio::spawn(async move {
                        match tokio::time::timeout(
                            Duration::from_secs(3),
                            tokio::net::TcpStream::connect(addr),
                        )
                        .await
                        {
                            Ok(Ok(stream)) => {
                                match SecureLink::dial(stream, &inner.identity).await {
                                    Ok((link, peer)) => inner.register(peer, link, None),
                                    Err(e) => tracing::debug!(%peer, error = %e, "dial failed"),
                                }
                            }
                            _ => tracing::debug!(%peer, %addr, "dial timeout"),
                        }
                        inner.dialing.lock().unwrap().remove(&peer);
                    });
                }
            }
        });
    }

    // TCP accept loop. The first message decides pairing vs session.
    {
        let inner = inner.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.recv() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let inner = inner.clone();
                        tokio::spawn(async move {
                            let Ok((mut link, peer)) =
                                SecureLink::accept(stream, &inner.identity).await
                            else {
                                return;
                            };
                            if inner.linked(&peer) {
                                let _ = link.shutdown().await;
                                return;
                            }
                            // First message: pairing or session?
                            let Ok(first) = link.recv().await else { return };
                            if let Msg::PairRequest { token_b64, name } = &first {
                                match inner.validate_pair_request(peer, token_b64) {
                                    Ok(invite_name) => {
                                        let _ = link
                                            .send(&Msg::PairResponse {
                                                ok: true,
                                                reason: None,
                                            })
                                            .await;
                                        let _ = inner.events_tx.try_send(LanEvent::PairRequested {
                                            from: peer,
                                            name: if name.is_empty() { invite_name } else { name.clone() },
                                            grant: tokio::sync::oneshot::channel().0,
                                        });
                                        inner.register(peer, link, None);
                                    }
                                    Err(reason) => {
                                        let _ = link
                                            .send(&Msg::PairResponse {
                                                ok: false,
                                                reason: Some(reason),
                                            })
                                            .await;
                                    }
                                }
                                return;
                            }
                            inner.register(peer, link, Some(first));
                        });
                    }
                }
            }
        });
    }

    Ok(LanHandle {
        inner,
        events_rx: Arc::new(tokio::sync::Mutex::new(events_rx)),
    })
}

/// Pump messages between a running node and the LAN transport.
pub fn bridge(mut node: crate::runtime::NodeHandle, mut lan: LanHandle) {
    let node_out = node.take_outbound();
    let inbound = node.inbound_sender();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                out = async {
                    node_out.lock().await.recv().await
                } => match out {
                    Some(crate::runtime::Outbound { to, msg }) => {
                        let _ = lan.send(to, msg);
                    }
                    None => break,
                },
                event = lan.next_event() => match event {
                    Some(LanEvent::Msg { from, msg }) => {
                        let _ = inbound.send(crate::runtime::Inbound::Msg { from, msg }).await;
                    }
                    Some(LanEvent::PairRequested { from, name, grant }) => {
                        // Owner decision hook: grant membership by default in
                        // the library bridge; hosts override by wiring their
                        // own handler instead of this helper.
                        let _ = grant.send(Ok(()));
                        let _ = inbound
                            .send(crate::runtime::Inbound::Local(Op::AddMember {
                                id: from,
                                name,
                                permission: crate::model::Permission::FullControl,
                            }))
                            .await;
                    }
                    Some(LanEvent::LinkLost { .. }) => {}
                    None => break,
                },
            }
        }
    });
}
