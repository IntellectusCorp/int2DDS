//! Opt-in counters for how often and how long `write()` waits on the writer's history locks.
//!
//! Built only with the `lock-stats` feature. Without it, [`lock_write_path`] is a plain
//! `Mutex::lock` and nothing is counted.

#[cfg(not(feature = "lock-stats"))]
use std::sync::{LockResult, Mutex, MutexGuard};

/// The two locks a write takes on its way to the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteLock {
    /// The DataWriter's history (`datawriter_cache`).
    DataWriterCache,
    /// The RTPS writer's history (`writer_cache`).
    WriterCache,
}

/// Locks `mutex` for the write path, counting the wait when another thread holds it.
#[cfg(not(feature = "lock-stats"))]
#[inline(always)]
pub(crate) fn lock_write_path<T>(
    mutex: &Mutex<T>,
    _which: WriteLock,
) -> LockResult<MutexGuard<'_, T>> {
    mutex.lock()
}

#[cfg(feature = "lock-stats")]
pub use counting::*;

#[cfg(feature = "lock-stats")]
mod counting {
    use super::WriteLock;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{LockResult, Mutex, MutexGuard, TryLockError};
    use std::time::Instant;

    static DW_CACHE_WAITS: AtomicU64 = AtomicU64::new(0);
    static DW_CACHE_WAIT_NS: AtomicU64 = AtomicU64::new(0);
    static WRITER_CACHE_WAITS: AtomicU64 = AtomicU64::new(0);
    static WRITER_CACHE_WAIT_NS: AtomicU64 = AtomicU64::new(0);

    /// Totals since process start.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct LockStatsSnapshot {
        pub dw_cache_waits: u64,
        pub dw_cache_wait_ns: u64,
        pub writer_cache_waits: u64,
        pub writer_cache_wait_ns: u64,
    }

    pub fn snapshot() -> LockStatsSnapshot {
        LockStatsSnapshot {
            dw_cache_waits: DW_CACHE_WAITS.load(Ordering::Relaxed),
            dw_cache_wait_ns: DW_CACHE_WAIT_NS.load(Ordering::Relaxed),
            writer_cache_waits: WRITER_CACHE_WAITS.load(Ordering::Relaxed),
            writer_cache_wait_ns: WRITER_CACHE_WAIT_NS.load(Ordering::Relaxed),
        }
    }

    pub fn record_wait(which: WriteLock, ns: u64) {
        let (waits, wait_ns) = match which {
            WriteLock::DataWriterCache => (&DW_CACHE_WAITS, &DW_CACHE_WAIT_NS),
            WriteLock::WriterCache => (&WRITER_CACHE_WAITS, &WRITER_CACHE_WAIT_NS),
        };
        waits.fetch_add(1, Ordering::Relaxed);
        wait_ns.fetch_add(ns, Ordering::Relaxed);
    }

    pub(crate) fn lock_write_path<T>(
        mutex: &Mutex<T>,
        which: WriteLock,
    ) -> LockResult<MutexGuard<'_, T>> {
        match mutex.try_lock() {
            Ok(guard) => Ok(guard),
            Err(TryLockError::Poisoned(e)) => Err(e),
            Err(TryLockError::WouldBlock) => {
                let start = Instant::now();
                let guard = mutex.lock();
                record_wait(which, start.elapsed().as_nanos() as u64);
                guard
            }
        }
    }
}
