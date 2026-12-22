//! Full-jitter backoff, shared by every retry loop in the crate.

use std::time::Duration;

/// A uniformly random wait in `[0, ceiling_ms)`.
///
/// Full jitter — uniform over the whole interval rather than `base ± something`
/// — because it is the variant that decorrelates: writers that collided once
/// pick independently from the same interval and separate on the first retry.
/// Without entropy it waits the full ceiling, a weaker retry rather than a wrong
/// one.
pub(crate) fn full_jitter(ceiling_ms: u64) -> Duration {
    let mut bytes = [0u8; 8];
    let ms = if getrandom::fill(&mut bytes).is_ok() {
        u64::from_le_bytes(bytes) % ceiling_ms.max(1)
    } else {
        ceiling_ms
    };
    Duration::from_millis(ms)
}
