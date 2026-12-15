//! Transports that carry [`crate::model::Msg`] frames between devices.
//!
//! - [`sec`]: Noise XX over length-prefixed TCP (the one secure-channel
//!   implementation every transport reuses).
//! - [`lan`]: mDNS discovery + TCP on the local network.
//! - `relay` (P6): WebSocket through the Cloudflare Durable Object.

pub mod sec;

#[cfg(feature = "lan")]
pub mod lan;
