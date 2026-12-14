//! Sonocast core library.
//!
//! Cross-platform playback control, device handoff ("Connect"), and
//! synchronized group listening ("Jam") for music players.
//!
//! Module plan (lands phase by phase, see docs/spec.md for the approved plan):
//! `model` (P1), `session` (P1), `identity` (P1), `pair` (P1), `port` (P1),
//! `sync` (P3), `link` with `lan` (P4) and `relay` (P6), `sinks` (P5).

/// Crate version, from Cargo.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    #[test]
    fn version_is_set() {
        assert!(!super::VERSION.is_empty());
    }
}
