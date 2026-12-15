//! Device identity, cluster roster, invite tokens, and the pairing attempt
//! limiter.
//!
//! The identity is one X25519 static key (the Noise static key doubles as the
//! `DeviceId`). Secrets are zeroized on drop (Rule 26) and never logged.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use hkdf::Hkdf;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::{Zeroize, Zeroizing};

use crate::model::{DeviceId, Permission};

/// The single handshake suite used everywhere (decision B).
pub const NOISE_PARAMS: &str = "Noise_XX_25519_ChaChaPoly_BLAKE2s";

#[derive(Debug, thiserror::Error)]
pub enum IdentityError {
    #[error("crypto: {0}")]
    Crypto(String),
    #[error("identity file: {0}")]
    BadFile(&'static str),
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// This device's long-term identity.
#[derive(Clone)]
pub struct Identity {
    private: Zeroizing<Vec<u8>>,
    public: [u8; 32],
    pub name: String,
}

impl Identity {
    pub fn generate(name: impl Into<String>) -> Result<Self, IdentityError> {
        let params = NOISE_PARAMS
            .parse::<snow::params::NoiseParams>()
            .map_err(|e| IdentityError::Crypto(e.to_string()))?;
        let kp = snow::Builder::new(params)
            .generate_keypair()
            .map_err(|e| IdentityError::Crypto(e.to_string()))?;
        let public = kp
            .public
            .as_slice()
            .try_into()
            .map_err(|_| IdentityError::BadFile("bad public key length"))?;
        Ok(Identity {
            private: Zeroizing::new(kp.private),
            public,
            name: name.into(),
        })
    }

    /// Reload from persisted parts. `public` is stored alongside `private`
    /// so no scalar multiplication is needed at load time.
    pub fn from_parts(name: impl Into<String>, private: &[u8; 32], public: &[u8; 32]) -> Self {
        Identity {
            private: Zeroizing::new(private.to_vec()),
            public: *public,
            name: name.into(),
        }
    }

    pub fn device_id(&self) -> DeviceId {
        DeviceId(self.public)
    }

    /// Secret material for handshake builders. Borrow-scoped; the zeroized
    /// owner stays with the identity.
    pub fn private_bytes(&self) -> &[u8] {
        &self.private
    }

    /// Load `identity.json` from `dir`, creating a fresh identity when
    /// absent. The file holds secret material: 0600 on Unix.
    pub fn load_or_create(dir: &Path, name: impl Into<String>) -> Result<Self, IdentityError> {
        let path = Self::file_path(dir);
        if path.exists() {
            return Self::load(&path);
        }
        fs::create_dir_all(dir)?;
        let me = Self::generate(name)?;
        let file = IdentityFile {
            name: me.name.clone(),
            private_b64: B64.encode(me.private.as_slice()),
            public_b64: B64.encode(me.public),
            created_unix_ms: unix_ms(),
        };
        fs::write(
            &path,
            serde_json::to_vec_pretty(&file).map_err(|_| IdentityError::BadFile("serialize"))?,
        )?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        }
        Ok(me)
    }

    fn load(path: &PathBuf) -> Result<Self, IdentityError> {
        let raw = fs::read(path)?;
        let file: IdentityFile =
            serde_json::from_slice(&raw).map_err(|_| IdentityError::BadFile("parse"))?;
        let mut private = [0u8; 32];
        let mut public = [0u8; 32];
        let priv_bytes = B64
            .decode(&file.private_b64)
            .map_err(|_| IdentityError::BadFile("private b64"))?;
        let pub_bytes = B64
            .decode(&file.public_b64)
            .map_err(|_| IdentityError::BadFile("public b64"))?;
        if priv_bytes.len() != 32 || pub_bytes.len() != 32 {
            return Err(IdentityError::BadFile("key length"));
        }
        private.copy_from_slice(&priv_bytes);
        public.copy_from_slice(&pub_bytes);
        let name = file.name.clone();
        drop(file);
        let mut dropped = raw;
        dropped.zeroize();
        Ok(Self::from_parts(name, &private, &public))
    }

    fn file_path(dir: &Path) -> PathBuf {
        dir.join("identity.json")
    }
}

#[derive(Serialize, Deserialize)]
struct IdentityFile {
    name: String,
    private_b64: String,
    public_b64: String,
    created_unix_ms: u64,
}

/// A member of the permanent device cluster (decision 14: full trust).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMember {
    pub id: DeviceId,
    pub name: String,
    pub permission: Permission,
    pub joined_unix_ms: u64,
}

/// The permanent cluster: roster plus the secrets that name the relay room.
/// Links themselves are Noise-authenticated pairwise; the cluster key never
/// encrypts traffic.
pub struct Cluster {
    pub id: [u8; 16],
    key: Zeroizing<[u8; 32]>,
    pub members: Vec<ClusterMember>,
}

#[derive(Serialize, Deserialize)]
struct ClusterFile {
    id_b64: String,
    key_b64: String,
    members: Vec<ClusterMember>,
}

impl Cluster {
    pub fn new_random() -> Result<Self, IdentityError> {
        let mut id = [0u8; 16];
        let mut key = [0u8; 32];
        getrandom::fill(&mut id).map_err(|e| IdentityError::Crypto(e.to_string()))?;
        getrandom::fill(&mut key).map_err(|e| IdentityError::Crypto(e.to_string()))?;
        Ok(Cluster {
            id,
            key: Zeroizing::new(key),
            members: Vec::new(),
        })
    }

    pub fn load_or_create(dir: &Path) -> Result<Self, IdentityError> {
        let path = dir.join("cluster.json");
        if path.exists() {
            let raw = fs::read(&path)?;
            let file: ClusterFile = serde_json::from_slice(&raw)
                .map_err(|_| IdentityError::BadFile("parse cluster"))?;
            let id_raw = B64
                .decode(&file.id_b64)
                .map_err(|_| IdentityError::BadFile("cluster id"))?;
            let key_raw = B64
                .decode(&file.key_b64)
                .map_err(|_| IdentityError::BadFile("cluster key"))?;
            if id_raw.len() != 16 || key_raw.len() != 32 {
                return Err(IdentityError::BadFile("cluster key length"));
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&id_raw);
            let mut key = [0u8; 32];
            key.copy_from_slice(&key_raw);
            return Ok(Cluster {
                id,
                key: Zeroizing::new(key),
                members: file.members,
            });
        }
        let cluster = Self::new_random()?;
        fs::create_dir_all(dir)?;
        fs::write(
            &path,
            serde_json::to_vec_pretty(&ClusterFile {
                id_b64: B64.encode(cluster.id),
                key_b64: B64.encode(cluster.key.as_slice()),
                members: cluster.members.clone(),
            })
            .map_err(|_| IdentityError::BadFile("serialize cluster"))?,
        )?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        }
        Ok(cluster)
    }

    /// Relay room name derived from the cluster key. Only members can derive
    /// it, so the room is unfindable from the outside.
    pub fn relay_room_name(&self) -> String {
        let hk = Hkdf::<Sha256>::new(None, self.key.as_slice());
        let mut out = [0u8; 16];
        hk.expand(b"sonocast/relay-room/v1", &mut out)
            .expect("32-byte key, 16-byte okm");
        B64.encode(out)
    }

    pub fn add_member(&mut self, member: ClusterMember) {
        self.members.retain(|m| m.id != member.id);
        self.members.push(member);
    }

    /// "Forget device" (decision H): evict and rotate both secrets so the
    /// evicted device can no longer derive the relay room. Returns true when
    /// the device was present.
    pub fn forget(&mut self, id: DeviceId) -> bool {
        let before = self.members.len();
        self.members.retain(|m| m.id != id);
        if self.members.len() == before {
            return false;
        }
        getrandom::fill(&mut self.id).expect("os rng");
        let mut fresh = [0u8; 32];
        getrandom::fill(&mut fresh).expect("os rng");
        self.key = Zeroizing::new(fresh);
        true
    }
}

/// Fresh one-time invite token (decision 12).
pub fn new_invite_token() -> Zeroizing<[u8; 20]> {
    let mut token = [0u8; 20];
    getrandom::fill(&mut token).expect("os rng");
    Zeroizing::new(token)
}

/// The 6-digit short auth code shown on both screens in PIN mode
/// (decision 12). Derived from the token; the token itself is never
/// disclosed in PIN mode.
pub fn invite_code(token: &[u8]) -> String {
    let d = Sha256::digest(token);
    let n = u32::from_be_bytes([d[0], d[1], d[2], d[3]]) % 1_000_000;
    format!("{n:06}")
}

/// Bounds wrong-code guessing (used for PIN pairing in P4).
#[derive(Debug)]
pub struct AttemptLimiter {
    max: u32,
    window_ms: u64,
    entries: BTreeMap<Vec<u8>, (u32, u64)>,
}

impl AttemptLimiter {
    pub fn new(max: u32, window_ms: u64) -> Self {
        AttemptLimiter {
            max,
            window_ms,
            entries: BTreeMap::new(),
        }
    }

    /// Whether `key` may still attempt now.
    pub fn allow(&mut self, key: &[u8], now_unix_ms: u64) -> bool {
        self.purge(now_unix_ms);
        self.entries
            .get(key)
            .map(|(count, _)| *count < self.max)
            .unwrap_or(true)
    }

    pub fn fail(&mut self, key: &[u8], now_unix_ms: u64) {
        self.purge(now_unix_ms);
        let entry = self.entries.entry(key.to_vec()).or_insert((0, now_unix_ms));
        entry.0 += 1;
    }

    pub fn reset(&mut self, key: &[u8]) {
        self.entries.remove(key);
    }

    fn purge(&mut self, now_unix_ms: u64) {
        self.entries
            .retain(|_, (_, start)| now_unix_ms.saturating_sub(*start) < self.window_ms);
    }
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::DeviceId;

    fn temp_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("sonocast-test-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn identity_survives_reload() {
        let dir = temp_dir("identity");
        let a = Identity::load_or_create(&dir, "desk").unwrap();
        let b = Identity::load_or_create(&dir, "desk-ignored-on-reload").unwrap();
        assert_eq!(a.device_id(), b.device_id());
        assert_eq!(b.name, "desk", "stored name wins on reload");
        let mut probe = a.private.as_slice().to_vec();
        assert!(!probe.is_empty());
        probe.zeroize();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn invite_code_shape_and_stability() {
        let t = new_invite_token();
        let c1 = invite_code(t.as_slice());
        let c2 = invite_code(t.as_slice());
        assert_eq!(c1, c2);
        assert_eq!(c1.len(), 6);
        assert!(c1.chars().all(|c| c.is_ascii_digit()));
        let other = new_invite_token();
        // Collisions are possible in principle; six digits across fresh
        // tokens means a mismatch is overwhelmingly likely.
        assert!(
            invite_code(other.as_slice()) != c1 || invite_code(new_invite_token().as_slice()) != c1
        );
    }

    #[test]
    fn relay_room_name_stable_and_secret_dependent() {
        let mut a = Cluster::new_random().unwrap();
        let n1 = a.relay_room_name();
        assert_eq!(a.relay_room_name(), n1, "stable per key");
        let b = Cluster::new_random().unwrap();
        assert_ne!(b.relay_room_name(), n1, "different keys, different rooms");
        let victim = DeviceId([9u8; 32]);
        a.add_member(ClusterMember {
            id: victim,
            name: "gone".into(),
            permission: Permission::FullControl,
            joined_unix_ms: 0,
        });
        assert!(a.forget(victim));
        assert_ne!(a.relay_room_name(), n1, "rotation moves the room");
        assert!(!a.forget(victim), "second forget is a no-op");
    }

    #[test]
    fn attempt_limiter_bounds_and_expires() {
        let mut lim = AttemptLimiter::new(3, 1_000);
        let key = b"pair-token";
        assert!(lim.allow(key, 0));
        lim.fail(key, 0);
        lim.fail(key, 10);
        assert!(lim.allow(key, 20), "2 of 3 used");
        lim.fail(key, 30);
        assert!(!lim.allow(key, 40), "window exhausted");
        assert!(lim.allow(key, 1_500), "window expired, fresh attempts");
        lim.reset(key);
        assert!(lim.allow(key, 2_000));
    }
}
