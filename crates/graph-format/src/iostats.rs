// SPDX-License-Identifier: Apache-2.0
//! Per-query accounting of where reads were served from: the in-memory block cache,
//! the local disk cache, or the remote object store ("cold storage").
//!
//! The caches keep process-wide counters, and a before/after delta of those charges a
//! query with whatever ran beside it. Here the work is counted against the [`IoTally`]
//! the running thread has entered, so each query sees only its own reads.
//!
//! A thread enters a tally with [`enter`] and leaves it when the [`IoScope`] drops. Work
//! handed to a pool has to take the tally along: [`current`] on the calling thread, then
//! [`enter`] on each worker. Where no tally is entered, every recorder is a no-op.
//!
//! Counts collect in the thread's own slot and reach the shared tally when the scope
//! ends, so a block-cache hit costs a thread-local add and no shared write.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Reads served by one storage tier. `nanos` is time spent waiting, summed over the
/// threads that waited, so a parallel query can report more than its wall time.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TierReads {
    pub reads: u64,
    pub bytes: u64,
    pub nanos: u64,
}

impl TierReads {
    fn add(&mut self, reads: u64, bytes: u64, elapsed: Duration) {
        self.reads += reads;
        self.bytes += bytes;
        self.nanos += elapsed.as_nanos().min(u64::MAX as u128) as u64;
    }

    /// Time spent, in milliseconds.
    pub fn millis(&self) -> f64 {
        self.nanos as f64 / 1e6
    }
}

/// What one tally has counted.
///
/// The tiers count different things and need not add up. Memory counts *blocks asked
/// for*; disk and cold count *reads*, including those that bypass the block cache
/// (full-text postings, for one), and one read may cover several blocks. With the plain
/// filesystem backend neither disk nor cold is counted: there is no cache in front of
/// the files and nothing behind them.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct IoCounts {
    pub block_hits: u64,
    pub block_misses: u64,
    pub block_evictions: u64,
    pub disk: TierReads,
    pub cold: TierReads,
}

#[derive(Debug, Default)]
struct AtomicTier {
    reads: AtomicU64,
    bytes: AtomicU64,
    nanos: AtomicU64,
}

impl AtomicTier {
    fn add(&self, t: &TierReads) {
        self.reads.fetch_add(t.reads, Ordering::Relaxed);
        self.bytes.fetch_add(t.bytes, Ordering::Relaxed);
        self.nanos.fetch_add(t.nanos, Ordering::Relaxed);
    }

    fn load(&self) -> TierReads {
        TierReads {
            reads: self.reads.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            nanos: self.nanos.load(Ordering::Relaxed),
        }
    }
}

/// The totals of one query, shared by every thread working on it.
#[derive(Debug, Default)]
pub struct IoTally {
    block_hits: AtomicU64,
    block_misses: AtomicU64,
    block_evictions: AtomicU64,
    disk: AtomicTier,
    cold: AtomicTier,
}

impl IoTally {
    fn add(&self, c: &IoCounts) {
        self.block_hits.fetch_add(c.block_hits, Ordering::Relaxed);
        self.block_misses
            .fetch_add(c.block_misses, Ordering::Relaxed);
        self.block_evictions
            .fetch_add(c.block_evictions, Ordering::Relaxed);
        self.disk.add(&c.disk);
        self.cold.add(&c.cold);
    }

    /// The totals so far: every scope that has ended, plus what the calling thread has
    /// counted in a scope it still holds.
    pub fn counts(self: &Arc<Self>) -> IoCounts {
        ACTIVE.with(|a| {
            if let Some(active) = a.borrow_mut().as_mut() {
                if Arc::ptr_eq(&active.tally, self) {
                    active.flush();
                }
            }
        });
        IoCounts {
            block_hits: self.block_hits.load(Ordering::Relaxed),
            block_misses: self.block_misses.load(Ordering::Relaxed),
            block_evictions: self.block_evictions.load(Ordering::Relaxed),
            disk: self.disk.load(),
            cold: self.cold.load(),
        }
    }
}

struct Active {
    tally: Arc<IoTally>,
    local: IoCounts,
}

impl Active {
    fn flush(&mut self) {
        self.tally.add(&std::mem::take(&mut self.local));
    }
}

thread_local! {
    static ACTIVE: RefCell<Option<Active>> = const { RefCell::new(None) };
}

/// Counts this thread's reads against a tally until dropped, then restores whatever was
/// entered before. Tied to its thread (`!Send`).
#[must_use = "counting stops when the scope is dropped"]
pub struct IoScope {
    prev: Option<Active>,
    _not_send: PhantomData<*const ()>,
}

/// Count this thread's reads against `tally` until the returned scope drops.
pub fn enter(tally: Arc<IoTally>) -> IoScope {
    let next = Active {
        tally,
        local: IoCounts::default(),
    };
    IoScope {
        prev: ACTIVE.with(|a| a.borrow_mut().replace(next)),
        _not_send: PhantomData,
    }
}

impl Drop for IoScope {
    fn drop(&mut self) {
        let ended = ACTIVE.with(|a| std::mem::replace(&mut *a.borrow_mut(), self.prev.take()));
        if let Some(mut active) = ended {
            active.flush();
        }
    }
}

/// The tally this thread has entered, to carry onto a worker thread.
pub fn current() -> Option<Arc<IoTally>> {
    ACTIVE.with(|a| a.borrow().as_ref().map(|active| active.tally.clone()))
}

#[inline]
fn record(f: impl FnOnce(&mut IoCounts)) {
    ACTIVE.with(|a| {
        if let Some(active) = a.borrow_mut().as_mut() {
            f(&mut active.local);
        }
    });
}

#[inline]
pub(crate) fn block_hit() {
    record(|c| c.block_hits += 1);
}

#[inline]
pub(crate) fn block_miss() {
    record(|c| c.block_misses += 1);
}

pub(crate) fn block_evicted(n: u64) {
    record(|c| c.block_evictions += n);
}

/// A read answered by the local disk cache.
#[cfg_attr(not(any(feature = "s3", feature = "gcs")), allow(dead_code))]
pub(crate) fn disk_read(bytes: u64, elapsed: Duration) {
    record(|c| c.disk.add(1, bytes, elapsed));
}

/// `reads` reads fetched from the remote store in one call.
pub(crate) fn cold_reads(reads: u64, bytes: u64, elapsed: Duration) {
    record(|c| c.cold.add(reads, bytes, elapsed));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_is_counted_outside_a_scope() {
        block_hit();
        assert!(current().is_none());
        let t = Arc::new(IoTally::default());
        drop(enter(t.clone()));
        block_hit();
        assert_eq!(t.counts(), IoCounts::default());
    }

    #[test]
    fn a_scope_counts_every_tier_and_is_readable_while_open() {
        let t = Arc::new(IoTally::default());
        let scope = enter(t.clone());
        block_hit();
        block_miss();
        block_evicted(2);
        disk_read(10, Duration::from_nanos(5));
        cold_reads(3, 300, Duration::from_nanos(7));
        let want = IoCounts {
            block_hits: 1,
            block_misses: 1,
            block_evictions: 2,
            disk: TierReads {
                reads: 1,
                bytes: 10,
                nanos: 5,
            },
            cold: TierReads {
                reads: 3,
                bytes: 300,
                nanos: 7,
            },
        };
        assert_eq!(t.counts(), want, "readable before the scope ends");
        drop(scope);
        assert_eq!(t.counts(), want, "and not counted twice after");
    }

    #[test]
    fn a_nested_scope_keeps_its_own_counts_and_restores_the_outer_one() {
        let (outer, inner) = (Arc::new(IoTally::default()), Arc::new(IoTally::default()));
        let _o = enter(outer.clone());
        block_hit();
        {
            let _i = enter(inner.clone());
            block_hit();
            block_hit();
        }
        block_hit();
        assert_eq!(outer.counts().block_hits, 2);
        assert_eq!(inner.counts().block_hits, 2);
    }

    /// The fault this replaces: two queries at once each saw the other's reads.
    #[test]
    fn concurrent_tallies_do_not_see_each_other() {
        let barrier = std::sync::Barrier::new(2);
        let counted: Vec<u64> = std::thread::scope(|s| {
            let handles: Vec<_> = [1_000u64, 7_000]
                .into_iter()
                .map(|n| {
                    let barrier = &barrier;
                    s.spawn(move || {
                        let t = Arc::new(IoTally::default());
                        let _scope = enter(t.clone());
                        barrier.wait();
                        (0..n).for_each(|_| block_hit());
                        barrier.wait();
                        t.counts().block_hits
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(counted, [1_000, 7_000]);
    }

    #[test]
    fn workers_that_carry_the_tally_add_to_it() {
        let t = Arc::new(IoTally::default());
        let _scope = enter(t.clone());
        let carried = current().unwrap();
        std::thread::scope(|s| {
            for _ in 0..4 {
                let carried = carried.clone();
                s.spawn(move || {
                    let _w = enter(carried);
                    block_miss();
                });
            }
        });
        assert_eq!(t.counts().block_misses, 4);
    }
}
