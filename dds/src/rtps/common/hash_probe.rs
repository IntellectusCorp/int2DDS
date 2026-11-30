//! Test-only hasher that records what a `Hash` impl feeds it.

use std::hash::{Hash, Hasher};

/// Records every `write` call and the bytes written, in native byte order.
#[derive(Default)]
pub(crate) struct WriteProbe {
    pub(crate) writes: usize,
    pub(crate) bytes: Vec<u8>,
}

impl Hasher for WriteProbe {
    fn finish(&self) -> u64 {
        0
    }

    fn write(&mut self, bytes: &[u8]) {
        self.writes += 1;
        self.bytes.extend_from_slice(bytes);
    }
}

/// Hashes `value` into a fresh probe.
pub(crate) fn probe<T: Hash>(value: &T) -> WriteProbe {
    let mut probe = WriteProbe::default();
    value.hash(&mut probe);
    probe
}

/// Hashes `value` with the standard library's hasher.
pub(crate) fn std_hash<T: Hash>(value: &T) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}
