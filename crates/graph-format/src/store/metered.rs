// SPDX-License-Identifier: Apache-2.0
//! Counts the positional reads that reach a remote store, as the cold-storage tier of
//! [`crate::iostats`]. Wrapped directly around the S3 or GCS store, *below* the disk
//! cache, so a read the disk cache answers never gets here.

use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;

use super::{FileIntegrity, ObjectStore, RandomReadAt};
use crate::iostats;

/// An [`ObjectStore`] whose positional reads are counted as cold reads. Everything else
/// (listing, verification, whole-object reads at open) goes straight through uncounted.
pub struct MeteredObjectStore {
    inner: Arc<dyn ObjectStore>,
}

impl MeteredObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self { inner }
    }
}

impl ObjectStore for MeteredObjectStore {
    fn open(&self, key: &str) -> Result<Arc<dyn RandomReadAt>> {
        Ok(Arc::new(MeteredObject {
            inner: self.inner.open(key)?,
        }))
    }

    fn read_all(&self, key: &str) -> Result<Vec<u8>> {
        self.inner.read_all(key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix)
    }

    fn exists(&self, key: &str) -> Result<bool> {
        self.inner.exists(key)
    }

    fn verify_file(&self, key: &str, expected: &FileIntegrity) -> Result<()> {
        self.inner.verify_file(key, expected)
    }

    fn put(&self, key: &str, bytes: &[u8], sha256_b64: Option<&str>) -> Result<()> {
        self.inner.put(key, bytes, sha256_b64)
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(key)
    }

    fn is_local_fs(&self) -> bool {
        self.inner.is_local_fs()
    }
}

struct MeteredObject {
    inner: Arc<dyn RandomReadAt>,
}

impl RandomReadAt for MeteredObject {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if buf.is_empty() {
            return self.inner.read_exact_at(buf, offset);
        }
        let start = Instant::now();
        let read = self.inner.read_exact_at(buf, offset);
        // A failed read is counted too: the query waited for it all the same.
        iostats::cold_reads(1, buf.len() as u64, start.elapsed());
        read
    }

    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn read_ranges(&self, ranges: &[(u64, u64)]) -> Result<Vec<Vec<u8>>> {
        if ranges.is_empty() {
            return self.inner.read_ranges(ranges);
        }
        let start = Instant::now();
        let read = self.inner.read_ranges(ranges);
        let bytes = ranges.iter().map(|&(_, len)| len).sum();
        iostats::cold_reads(ranges.len() as u64, bytes, start.elapsed());
        read
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::mem::MemObjectStore;

    #[test]
    fn positional_reads_are_counted_and_unchanged() {
        let mem = MemObjectStore::new();
        mem.put("k", b"0123456789", None).unwrap();
        let store = MeteredObjectStore::new(Arc::new(mem));
        let tally = Arc::new(iostats::IoTally::default());
        let _scope = iostats::enter(tally.clone());

        let obj = store.open("k").unwrap();
        let mut buf = [0u8; 4];
        obj.read_exact_at(&mut buf, 2).unwrap();
        assert_eq!(&buf, b"2345");
        assert_eq!(
            obj.read_ranges(&[(0, 1), (7, 3)]).unwrap(),
            [b"0".to_vec(), b"789".to_vec()]
        );
        store.read_all("k").unwrap();

        let c = tally.counts();
        assert_eq!((c.cold.reads, c.cold.bytes), (3, 8));
        assert_eq!(c.disk, iostats::TierReads::default());
    }
}
