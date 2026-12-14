//! UniFFI facade for the Sonocast core.
//!
//! Filled in during the bindings phase (P7): exported objects
//! (`Sonocast`, `Session`), foreign traits (`PlayerPort`, `PlatformHooks`),
//! and the `uniffi-bindgen` binary that emits Kotlin and Swift sources.

/// Placeholder until the facade lands; keeps the crate linkable.
pub fn placeholder() -> &'static str {
    "sonocast-uniffi: facade lands in P7"
}

#[cfg(test)]
mod tests {
    #[test]
    fn builds() {
        assert!(super::placeholder().contains("P7"));
    }
}
