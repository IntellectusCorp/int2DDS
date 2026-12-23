//! LIFO pool for recycling `CacheChange` buffers.
//!
//! Held per-history, asymmetric by layer: writer pool lives in DCPS
//! (`DataWriterHistoryCache`), reader pool lives in RTPS (`ReaderHistoryCache`).
//! Placement follows acquire + last-Arc-drop site; data flow direction differs
//! between write and receive paths.

use std::sync::Arc;

use super::cache_change::CacheChange;

// Upper bound on pooled idle changes. Histories may ask for far more (KEEP_LAST with a large
// depth, or KEEP_ALL with unlimited resource limits reporting max_samples as i32::MAX), so both
// the writer and reader histories clamp their requested cap to this.
pub(crate) const MAX_POOL_CAP: usize = 1024;

const MAX_POOLED_PAYLOAD_CAPACITY: usize = 64 * 1024;

#[derive(Debug)]
pub(crate) struct CacheChangePool {
    idle_changes: Vec<CacheChange>,
    cap: usize, // upper bound on retained changes;
}

impl CacheChangePool {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self { idle_changes: Vec::new(), cap: usize::MAX }
    }

    pub(crate) fn with_capacity(capacity: usize) -> Self {
        let mut idle_changes = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            idle_changes.push(CacheChange::empty());
        }
        Self { idle_changes, cap: capacity }
    }

    // Raise the retention ceiling. Already-held idle changes are kept;
    // the new cap only bounds future releases. cap 0 retains nothing.
    pub(crate) fn set_cap(&mut self, cap: usize) {
        self.cap = cap;
    }

    /// Acquire a CacheChange from the pool. If empty, creates a new one.
    /// The returned change's data_value retains its previous capacity, up to
    /// `MAX_POOLED_PAYLOAD_CAPACITY`.
    pub(crate) fn acquire(&mut self) -> CacheChange {
        self.idle_changes.pop().unwrap_or_else(CacheChange::empty)
    }

    /// Return a CacheChange to the pool for reuse.
    /// Drops the change when the pool is already at capacity.
    pub(crate) fn release(&mut self, mut change: CacheChange) {
        if self.idle_changes.len() < self.cap {
            change.trim_for_pool(MAX_POOLED_PAYLOAD_CAPACITY);
            self.idle_changes.push(change);
        }
    }

    // current pooled buffer count
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.idle_changes.len()
    }

    // Unwrap the Arc if this is the last reference, then return the inner
    // CacheChange to the pool. Any remaining clone (DCPS instance map, etc.)
    // makes try_unwrap fail, in which case we drop normally.
    pub(crate) fn try_release(&mut self, evicted: Arc<CacheChange>) {
        if let Ok(change) = Arc::try_unwrap(evicted) {
            self.release(change);
        }
    }
}

/// Pool of unique `Arc<CacheChange>` (strong 1, weak 0). Hands out the pointer
/// so the Arc block is reused instead of malloc'd per sample.
#[derive(Debug)]
pub(crate) struct ArcChangePool {
    idle_changes: Vec<Arc<CacheChange>>,
    cap: usize, // upper bound on retained changes;
}

impl ArcChangePool {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self { idle_changes: Vec::new(), cap: usize::MAX }
    }

    pub(crate) fn with_capacity(capacity: usize) -> Self {
        let mut idle_changes = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            idle_changes.push(Arc::new(CacheChange::empty()));
        }
        Self { idle_changes, cap: capacity }
    }

    pub(crate) fn set_cap(&mut self, cap: usize) {
        self.cap = cap;
    }

    pub(crate) fn acquire(&mut self) -> Arc<CacheChange> {
        self.idle_changes.pop().unwrap_or_else(|| Arc::new(CacheChange::empty()))
    }

    pub(crate) fn try_release(&mut self, mut evicted: Arc<CacheChange>) {
        if self.idle_changes.len() < self.cap && Arc::get_mut(&mut evicted).is_some() {
            self.idle_changes.push(evicted);
        }
    }
}

/// Mutable access to a change just taken from `ArcChangePool::acquire`, without the
/// `Arc::get_mut` uniqueness check (one atomic CAS).
///
/// # Safety
/// `change` must come straight from `ArcChangePool::acquire` and must not have been
/// cloned or downgraded since (strong 1, weak 0).
pub(crate) unsafe fn acquired_mut(change: &mut Arc<CacheChange>) -> &mut CacheChange {
    debug_assert!(Arc::strong_count(change) == 1 && Arc::weak_count(change) == 0);
    // SAFETY: the caller guarantees no other Arc or Weak points at this change, and
    // `Arc::as_ptr` keeps write provenance (std alloc/src/sync.rs `as_ptr`).
    unsafe { &mut *(Arc::as_ptr(change) as *mut CacheChange) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_beyond_cap_drops_excess() {
        // with_capacity(2) sets cap to 2 and pre-fills 2 changes
        let mut pool = CacheChangePool::with_capacity(2);
        assert_eq!(pool.len(), 2);

        // drain the pool, then release more than cap; len must stay <= cap
        let _a = pool.acquire();
        let _b = pool.acquire();
        assert_eq!(pool.len(), 0);

        pool.release(CacheChange::empty());
        pool.release(CacheChange::empty());
        pool.release(CacheChange::empty());
        assert_eq!(pool.len(), 2);
    }

    #[test]
    fn arc_pool_reacquire_returns_same_arc_block() {
        let mut pool = ArcChangePool::new();
        pool.set_cap(1);

        let change = pool.acquire();
        let ptr = Arc::as_ptr(&change);
        pool.try_release(change);

        // The block released last comes back instead of a fresh allocation.
        assert_eq!(Arc::as_ptr(&pool.acquire()), ptr);
    }

    #[test]
    fn arc_pool_release_beyond_cap_drops_excess() {
        let mut pool = ArcChangePool::new();
        pool.set_cap(2);

        let changes: Vec<_> = (0..3).map(|_| pool.acquire()).collect();
        for change in changes {
            pool.try_release(change);
        }

        assert_eq!(pool.idle_changes.len(), 2);
    }

    #[test]
    fn arc_pool_keeps_nothing_still_shared() {
        let mut pool = ArcChangePool::new();
        pool.set_cap(1);

        // Another holder (e.g. the DCPS instance map) still has the change.
        let change = pool.acquire();
        let other_holder = Arc::clone(&change);
        pool.try_release(change);
        assert_eq!(pool.idle_changes.len(), 0);

        // A weak reference also blocks reuse.
        let change = pool.acquire();
        let weak = Arc::downgrade(&change);
        pool.try_release(change);
        assert_eq!(pool.idle_changes.len(), 0);

        drop((other_holder, weak));
    }
}
