//! Sonocast relay: a Cloudflare Worker with one Durable Object class (`Room`)
//! that routes end-to-end encrypted frames between room members.
//!
//! The relay is zero-knowledge: it sees ciphertext plus pseudonymous device
//! handles and never holds keys. Filled in during P6 (`workers-rs`).

/// Placeholder until the Worker lands; keeps the crate linkable.
pub fn placeholder() -> &'static str {
    "sonocast-relay: worker lands in P6"
}

#[cfg(test)]
mod tests {
    #[test]
    fn builds() {
        assert!(super::placeholder().contains("P6"));
    }
}
