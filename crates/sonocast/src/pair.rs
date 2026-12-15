//! Invite URI, QR payload, and expiry (decision 12).
//!
//! The URI carries the one-time token plus the inviter's pinned Noise key.
//! PIN mode never carries the token: the joiner proves knowledge of the
//! 6-digit code over an already Noise-authenticated link (P4).

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use qrcode::QrCode;
use qrcode::render::svg;
use qrcode::types::QrError;
use thiserror::Error;

use crate::identity::invite_code;
use crate::model::DeviceId;

/// Wire form of an invite token (base64url, unpadded).
pub fn encode_token(token: &[u8]) -> String {
    B64.encode(token)
}

/// Decode a wire-form token; `None` on bad base64 or wrong length.
pub fn decode_token(token_b64: &str) -> Option<[u8; 20]> {
    let raw = B64.decode(token_b64).ok()?;
    if raw.len() != 20 {
        return None;
    }
    let mut t = [0u8; 20];
    t.copy_from_slice(&raw);
    Some(t)
}

pub const SCHEME: &str = "sonocast";
pub const INVITE_KIND: &str = "invite/v1";

/// Default invite lifetime.
pub const INVITE_TTL_MS: u64 = 5 * 60_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Invite {
    pub token: [u8; 20],
    pub inviter: DeviceId,
    /// base64url of the inviter's display name.
    pub name_b64: String,
    pub expires_unix_ms: u64,
    /// Direct LAN hints, each "ip:port".
    pub lan: Vec<String>,
    /// Relay inbox id when this invite is meant to work remotely.
    pub relay_room: Option<String>,
}

#[derive(Debug, Error)]
pub enum PairError {
    #[error("not a sonocast invite: {0}")]
    BadUri(&'static str),
    #[error("qr encode failed: {0}")]
    Qr(#[from] QrError),
}

impl Invite {
    pub fn to_uri(&self) -> String {
        let mut uri = format!(
            "{SCHEME}://{INVITE_KIND}?t={}&k={}&n={}&e={}",
            B64.encode(self.token),
            self.inviter.to_b64(),
            self.name_b64,
            self.expires_unix_ms,
        );
        for a in &self.lan {
            uri.push_str(&format!("&a={a}"));
        }
        if let Some(r) = &self.relay_room {
            uri.push_str(&format!("&r={r}"));
        }
        uri
    }

    pub fn from_uri(uri: &str) -> Result<Self, PairError> {
        let rest = uri
            .strip_prefix(&format!("{SCHEME}://{INVITE_KIND}?"))
            .ok_or(PairError::BadUri("wrong scheme or kind"))?;
        let mut token = None;
        let mut inviter = None;
        let mut name_b64 = None;
        let mut expires = None;
        let mut lan = Vec::new();
        let mut relay_room = None;
        for pair in rest.split('&') {
            let Some((key, value)) = pair.split_once('=') else {
                continue;
            };
            match key {
                "t" => {
                    let raw = B64.decode(value).map_err(|_| PairError::BadUri("token"))?;
                    if raw.len() != 20 {
                        return Err(PairError::BadUri("token length"));
                    }
                    let mut t = [0u8; 20];
                    t.copy_from_slice(&raw);
                    token = Some(t);
                }
                "k" => {
                    inviter =
                        Some(DeviceId::from_b64(value).ok_or(PairError::BadUri("inviter key"))?)
                }
                "n" => name_b64 = Some(value.to_string()),
                "e" => {
                    expires = Some(
                        value
                            .parse::<u64>()
                            .map_err(|_| PairError::BadUri("expiry"))?,
                    )
                }
                "a" => lan.push(value.to_string()),
                "r" => relay_room = Some(value.to_string()),
                _ => {}
            }
        }
        Ok(Invite {
            token: token.ok_or(PairError::BadUri("missing token"))?,
            inviter: inviter.ok_or(PairError::BadUri("missing inviter key"))?,
            name_b64: name_b64.ok_or(PairError::BadUri("missing name"))?,
            expires_unix_ms: expires.ok_or(PairError::BadUri("missing expiry"))?,
            lan,
            relay_room,
        })
    }

    pub fn name(&self) -> String {
        B64.decode(&self.name_b64)
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
            .unwrap_or_default()
    }

    pub fn with_name(name: impl AsRef<str>) -> String {
        B64.encode(name.as_ref().as_bytes())
    }

    /// The 6-digit code both screens show in PIN mode.
    pub fn code(&self) -> String {
        invite_code(&self.token)
    }

    pub fn expired(&self, now_unix_ms: u64) -> bool {
        now_unix_ms >= self.expires_unix_ms
    }

    /// Dark-module matrix for GUI hosts to paint directly (a grid of squares,
    /// no image codec involved).
    pub fn qr_matrix(&self) -> Result<Vec<Vec<bool>>, PairError> {
        let code = QrCode::new(self.to_uri().as_bytes())?;
        let width = code.width();
        Ok(code
            .to_colors()
            .chunks(width)
            .map(|row| row.iter().map(|c| *c == qrcode::Color::Dark).collect())
            .collect())
    }

    /// Standalone SVG for hosts without a painter.
    pub fn qr_svg(&self) -> Result<String, PairError> {
        let code = QrCode::new(self.to_uri().as_bytes())?;
        Ok(code.render::<svg::Color>().build())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Invite {
        let mut token = [0u8; 20];
        token[0] = 42;
        Invite {
            token,
            inviter: DeviceId([7u8; 32]),
            name_b64: Invite::with_name("desk"),
            expires_unix_ms: 1_800_000_000_000,
            lan: vec!["192.168.1.10:48120".into(), "10.0.0.2:48120".into()],
            relay_room: Some("room-b64".into()),
        }
    }

    #[test]
    fn uri_round_trip() {
        let invite = sample();
        let uri = invite.to_uri();
        assert!(uri.starts_with("sonocast://invite/v1?"));
        let parsed = Invite::from_uri(&uri).unwrap();
        assert_eq!(parsed, invite);
        assert_eq!(parsed.name(), "desk");
        assert_eq!(parsed.code(), invite.code());
    }

    #[test]
    fn rejects_wrong_scheme_and_tampered_token() {
        assert!(Invite::from_uri("https://example.com/x").is_err());
        assert!(Invite::from_uri("sonocast://invite/v1?t=AAAA&k=x").is_err());
        let uri = sample().to_uri();
        let tampered = uri.replacen("t=", "t=AAAA", 1); // length no longer 20 bytes
        assert!(Invite::from_uri(&tampered).is_err());
    }

    #[test]
    fn expiry_check() {
        let invite = sample();
        assert!(!invite.expired(invite.expires_unix_ms - 1));
        assert!(invite.expired(invite.expires_unix_ms));
    }

    #[test]
    fn qr_matrix_is_square_and_dark() {
        let invite = sample();
        let m = invite.qr_matrix().unwrap();
        assert!(!m.is_empty());
        let w = m.len();
        assert!(m.iter().all(|row| row.len() == w));
        assert!(m.iter().flatten().any(|dark| *dark));
        assert!(invite.qr_svg().unwrap().contains("<svg"));
    }
}
