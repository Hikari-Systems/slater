// SPDX-License-Identifier: Apache-2.0
//! Taking a cache's lock after a thread has panicked while holding it.
//!
//! Every query goes through these caches, so `.unwrap()` on a poisoned lock would turn one
//! panic into a failure of every later query, until a restart. Their bookkeeping spans several
//! fields (a map, an eviction order, a byte count), so a panic can leave it half-changed, and
//! the guard is not simply handed over: [`Repair::repair`] first puts the state back in order.
//! That is always possible, because a cache may forget what it holds.

#[cfg(any(feature = "s3", feature = "gcs"))]
use std::sync::{Mutex, MutexGuard};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

/// State that can be made consistent again wherever a panic stopped a change to it.
pub(crate) trait Repair {
    fn repair(&mut self);
}

/// Only the disk cache has a `Mutex`.
#[cfg(any(feature = "s3", feature = "gcs"))]
pub(crate) fn lock<T: Repair>(l: &Mutex<T>) -> MutexGuard<'_, T> {
    l.lock().unwrap_or_else(|poisoned| {
        let mut guard = poisoned.into_inner();
        guard.repair();
        l.clear_poison();
        guard
    })
}

pub(crate) fn write<T: Repair>(l: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    l.write().unwrap_or_else(|poisoned| {
        let mut guard = poisoned.into_inner();
        guard.repair();
        l.clear_poison();
        guard
    })
}

/// The repair needs the write lock, so a poisoned read lock is given back first.
pub(crate) fn read<T: Repair>(l: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    loop {
        match l.read() {
            Ok(guard) => return guard,
            Err(poisoned) => drop(poisoned),
        }
        drop(write(l));
    }
}

/// Panic in another frame while `hold` has the lock, as a bug in a critical section would.
#[cfg(test)]
pub(crate) fn poison(hold: impl FnOnce()) {
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(hold));
    assert!(
        panicked.is_err(),
        "nothing panicked, so nothing is poisoned"
    );
}
