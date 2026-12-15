//! Sonocast core library.
//!
//! Cross-platform playback control, device handoff ("Connect"), and
//! synchronized group listening ("Jam") for music players.
//!
//! Module map (P1 core landed; later phases add sync and transports):
//! - [`model`]: wire and state types.
//! - [`session`]: host-authoritative op log (decision 13).
//! - [`identity`]: device keys, cluster roster, invite tokens.
//! - [`pair`]: invite URI, QR payload, short auth code.
//! - [`port`]: traits the host app implements (decision A).
//! - `sync` (P3), `link` with `lan` (P4) and `relay` (P6), `sinks` (P5).

pub mod identity;
pub mod link;
pub mod model;
pub mod pair;
pub mod port;
pub mod runtime;
pub mod session;
pub mod sync;

pub use model::{
    Anchor, DeviceId, EnqueueAt, Msg, Op, OpEnvelope, Permission, QueueItem, Repeat, Role, Track,
};
pub use session::{ApplyError, SessionState};

/// Crate version, from Cargo.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    #[test]
    fn version_is_set() {
        assert!(!super::VERSION.is_empty());
    }
}
