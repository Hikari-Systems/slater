// SPDX-License-Identifier: Apache-2.0
//! Optional local-SSD second cache tier for the S3 backend (enabled by the `s3`
//! cargo feature, opt-in at runtime via `diskCacheBytes > 0`).
//!
//! The S3 backend serves every cold block as an HTTP `Range` GET (~10–50 ms
//! RTT). The in-memory `BlockCache` is small (bounded-RSS is the headline
//! guarantee), so on any working set larger than RAM the same blocks are
//! re-fetched from S3 on every spill. This cache sits *below* the readers and
//! *below* decrypt/decompress as a [`RandomReadAt`] decorator: a block evicted
//! from RAM is served from local disk (~0.1 ms) instead of S3, and survives the
//! in-memory eviction.
//!
//! ## What it stores (and what it deliberately does not do)
//!
//! It is an **inclusive read-through of the *sealed* S3 bytes**, keyed by
//! `(object_key, offset, len)` — exactly the bytes `read_exact_at` returns from
//! S3, which are already compressed and (for encrypted generations) already
//! AEAD-sealed. The cache layer is therefore **key-free**: it never decrypts and
//! never re-encrypts, so at-rest status is preserved for free (an encrypted
//! generation lands on disk still sealed, a plaintext one lands plaintext — both
//! match S3). Decrypt/decompress happen *above* this layer, unchanged; the cache
//! only swaps the fetch source (slow S3 GET → fast local read).
//!
//! A victim cache (write-on-RAM-eviction) was rejected: the RAM `BlockCache`
//! holds decompressed *plaintext*, so spilling it would force a re-encrypt on
//! every eviction to keep the at-rest claim. Storing the sealed bytes avoids that
//! entirely. The cost is bounded duplication (a hot block is in both RAM and
//! disk), capped by the *RAM* budget and a rounding error against a disk cache
//! that is meant to be ≫ RAM.
//!
//! ## Concurrency model
//!
//! Reads serve off the query thread: a hit reads the cache file off-lock, a miss
//! returns the S3 bytes immediately and then **write-behind** enqueues them to a
//! bounded channel. A single background writer thread owns *all* disk mutations
//! (writes, LRU eviction, self-heal deletes), so the query thread never blocks on
//! disk I/O and the channel sheds under pressure (a dropped write just re-fetches
//! later) rather than stalling queries.
//!
//! The queue is bounded in **bytes**, not messages ([`write_behind_budget`]). The
//! producer is a concurrent read-ahead batch and the consumer is one thread doing
//! an fsync per block, so the queue sits at its bound for the whole of any cold
//! scan — which makes that bound a permanent RSS term, and a message count is not
//! a statement about memory. This tier's whole RAM cost is therefore the LRU index
//! plus this queue, both of which count against the configured ceiling.
//!
//! ## Self-heal
//!
//! Each cache file carries a CRC-32 of its payload, verified on every read; a
//! mismatch (bit-rot, torn write) evicts the entry and returns a miss → S3
//! refetch. Corruption is never served. This is key-free and covers both
//! encrypted and plaintext generations; it is integrity-only, not a security MAC
//! (the sealed bytes already carry their own AEAD above this layer).

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use byteorder::{LittleEndian, ReadBytesExt};

use super::{ObjectStore, RandomReadAt};
use crate::iostats;
use crate::locks::{self, Repair};

/// Cache-file magic (`S`later `D`isk `C`ache, format v1).
const MAGIC: &[u8; 4] = b"SDC1";
const VERSION: u8 = 1;

/// Secondary bound on the write-behind channel, in **messages**. The real bound
/// is the byte budget (see [`write_behind_budget`] and [`DiskCache::put_async`]);
/// this only backstops the message kinds the byte budget does not charge —
/// `Delete`/`Flush` carry no payload, so a self-heal delete storm would otherwise
/// queue unbounded. It is deliberately far looser than the byte budget, which at
/// any realistic block size admits tens of writes, not a thousand.
const WRITE_QUEUE_DEPTH: usize = 1024;

/// RAM budget for the write-behind queue: the cap on **bytes** of block payload
/// queued but not yet written. Derived, never a standalone default —
/// `block_cache_bytes / 8`, floored by `disk_cache_bytes`.
///
/// Why anchor to the *block cache*: the queue is a staging copy of the very
/// blocks that pool budgets, it is the only other RAM this tier holds, and it is
/// already counted in the documented RSS envelope — so the queue scales with the
/// operator's declared appetite for block RAM instead of being a second number
/// they must discover. At the 64 MiB default that is 8 MiB: ~12% on top of an
/// already-accounted pool, a rounding error against the envelope, against the
/// ~256 MB (1024 × 256 KiB) a count-bounded queue could hold.
///
/// Why also floor by the *disk* budget: queueing more bytes than the disk tier
/// can hold is pointless work — those blocks would evict each other on landing.
/// Binds only when `diskCacheBytes` is set very small.
///
/// This bounds payload bytes, not total queue footprint: the writer additionally
/// holds one dequeued payload plus its `encode` copy, and each message carries its
/// key and name. Those are a per-message constant against a 256 KiB payload, not a
/// term worth modelling.
pub fn write_behind_budget(block_cache_bytes: u64, disk_cache_bytes: u64) -> u64 {
    (block_cache_bytes / 8).min(disk_cache_bytes)
}

/// Shortest gap between two warnings about failing cache writes. A cold scan queues
/// hundreds of writes a second, and all of them fail for the same reason.
const WRITE_WARN_INTERVAL: Duration = Duration::from_secs(300);

/// Process-wide outcome of the write-behind queue.
#[derive(Default)]
struct WriteCounters {
    written: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
}

/// A snapshot of the cache's state, for metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskCacheStats {
    /// Bytes of cache files on disk, and the configured limit.
    pub bytes: u64,
    pub budget_bytes: u64,
    /// Blocks written, blocks that could not be written, and blocks dropped because the
    /// write-behind queue was full.
    pub written: u64,
    pub failed: u64,
    pub dropped: u64,
}

/// A block payload queued for the writer, charged against the queue's byte budget
/// for exactly as long as it is alive.
///
/// The charge is released in `Drop`, never by an explicit decrement at the point
/// of use. That is what makes the accounting self-reconciling on *every* path the
/// payload can leave the queue by: the writer wrote it, `try_send` bounced it back
/// to the producer, the writer panicked holding it, or the receiver was dropped at
/// shutdown with messages still queued. A leaked charge is not a leaked byte — it
/// would permanently shrink the admission window, and enough of them would wedge
/// the queue shut for the life of the process.
struct QueuedPayload {
    bytes: Vec<u8>,
    queued_bytes: Arc<AtomicU64>,
}

impl Drop for QueuedPayload {
    fn drop(&mut self) {
        self.queued_bytes
            .fetch_sub(self.bytes.len() as u64, Ordering::AcqRel);
    }
}

/// A request to the background writer thread.
enum Req {
    /// Write `payload` (the sealed S3 bytes for `key`@`offset`) into the cache.
    Write {
        name: String,
        key: String,
        offset: u64,
        payload: QueuedPayload,
    },
    /// Delete a cache file whose entry the reader already removed from the index
    /// after a CRC/parse failure (self-heal).
    Delete { name: String },
    /// Drain the queue up to this point and acknowledge (test hook).
    Flush(SyncSender<()>),
    /// Stop the writer (sent on [`DiskCache`] drop, after which the thread is
    /// joined). The writer processes everything queued ahead of it first.
    Shutdown,
}

/// In-memory LRU index over the on-disk cache. Tracks, per cache-file name, its
/// on-disk byte footprint and a recency tick; eviction pops the lowest tick.
///
/// The name is `blake3(key‖offset‖len)` hex — derivable from the lookup key — so
/// the index keys *are* the file names and a lookup never touches disk. On open
/// the index is seeded from the cache directory (see [`adopt_existing`]): the
/// index must account for *everything* on disk, or the budget bounds nothing.
#[derive(Default)]
struct Lru {
    tick: u64,
    total_bytes: u64,
    /// name → (on-disk size, recency tick). What the other fields are rebuilt from after a
    /// panic (see [`Repair`]), so a change that keeps a name never takes it out of here.
    entries: HashMap<String, (u64, u64)>,
    /// recency tick → name (ordered, so the front is the coldest entry).
    order: BTreeMap<u64, String>,
}

/// Rebuilt from `entries`, never emptied: the files are still on disk, and a file the index
/// doesn't know is one nothing will ever evict.
impl Repair for Lru {
    fn repair(&mut self) {
        self.total_bytes = self.entries.values().map(|(size, _)| size).sum();
        self.order = self
            .entries
            .iter()
            .map(|(name, (_, tick))| (*tick, name.clone()))
            .collect();
    }
}

impl Lru {
    fn next_tick(&mut self) -> u64 {
        self.tick += 1;
        self.tick
    }

    /// Bump `name` to most-recently-used. Returns its size if present.
    fn touch(&mut self, name: &str) -> Option<u64> {
        let (size, old_tick) = *self.entries.get(name)?;
        self.order.remove(&old_tick);
        let t = self.next_tick();
        self.order.insert(t, name.to_string());
        self.entries.insert(name.to_string(), (size, t));
        Some(size)
    }

    /// Insert (or replace) `name` with `size`, accounting the byte delta.
    fn insert(&mut self, name: &str, size: u64) {
        let t = self.next_tick();
        if let Some((old_size, old_tick)) = self.entries.insert(name.to_string(), (size, t)) {
            self.order.remove(&old_tick);
            self.total_bytes -= old_size;
        }
        self.order.insert(t, name.to_string());
        self.total_bytes += size;
    }

    /// Remove `name` if present, returning its size.
    fn remove(&mut self, name: &str) -> Option<u64> {
        let (size, tick) = self.entries.remove(name)?;
        self.order.remove(&tick);
        self.total_bytes -= size;
        Some(size)
    }

    /// Pop the coldest entry (lowest tick). Returns its name.
    fn pop_coldest(&mut self) -> Option<String> {
        let (_, name) = self.order.pop_first()?;
        if let Some((size, _)) = self.entries.remove(&name) {
            self.total_bytes -= size;
        }
        Some(name)
    }
}

/// A local-disk read-through cache of sealed object bytes, shared (`Arc`) by the
/// [`CachingObjectStore`] and every [`CachingRandomReadAt`] it opens.
pub struct DiskCache {
    dir: PathBuf,
    index: Arc<Mutex<Lru>>,
    writer_tx: SyncSender<Req>,
    writer: Mutex<Option<JoinHandle<()>>>,
    /// Bytes of block payload currently queued for the writer, and the cap they
    /// are admitted against. See [`DiskCache::put_async`].
    queued_bytes: Arc<AtomicU64>,
    queue_budget_bytes: u64,
    budget_bytes: u64,
    writes: Arc<WriteCounters>,
}

impl DiskCache {
    /// Open (creating `dir` if needed) a disk cache bounded to `budget_bytes` on
    /// disk and `queue_budget_bytes` in RAM, and spawn its background writer
    /// thread.
    ///
    /// `dir` must be a **real writable volume — never tmpfs**, which is RAM and
    /// would defeat the bounded-RSS guarantee.
    ///
    /// `queue_budget_bytes` caps the write-behind queue — the one unbounded RAM
    /// cost this tier used to have. Callers derive it with [`write_behind_budget`]
    /// rather than picking a number; it is a parameter, not an internal default,
    /// so that a caller cannot acquire the queue's RAM without naming its budget.
    ///
    /// Cache files already present in `dir` (e.g. from a previous run) are
    /// **adopted** into the index by [`adopt_existing`] before the writer starts:
    /// they stay warm across a restart, count against `budget_bytes`, and are
    /// evictable. They cannot be left unindexed — nothing else would ever reclaim
    /// them, since a new generation mints new file names (see [`cache_name`]) and
    /// the writer only unlinks names the index gave it.
    ///
    /// A directory this process cannot write to is **not** an error: every read still
    /// works, from the object store. It is logged as a warning, because nothing else
    /// shows it except a cache that never fills.
    pub fn open(
        dir: impl AsRef<Path>,
        budget_bytes: u64,
        queue_budget_bytes: u64,
    ) -> Result<Arc<Self>> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)
            .with_context(|| format!("create disk-cache dir {}", dir.display()))?;
        if let Err(error) = probe_writable(&dir) {
            tracing::warn!(
                dir = %dir.display(),
                %error,
                "the disk cache directory is not writable: nothing will be cached on disk, and \
                 every read that misses memory will go to the object store"
            );
        }
        // Seed the index *before* spawning the writer, so adoption cannot race a
        // Write/Delete (the channel does not exist yet).
        let index = Arc::new(Mutex::new(adopt_existing(&dir, budget_bytes)));
        let queued_bytes = Arc::new(AtomicU64::new(0));
        let writes = Arc::new(WriteCounters::default());
        let (writer_tx, writer_rx) = sync_channel::<Req>(WRITE_QUEUE_DEPTH);
        let writer = {
            let dir = dir.clone();
            let index = index.clone();
            let writes = writes.clone();
            std::thread::Builder::new()
                .name("slater-diskcache-writer".into())
                .spawn(move || writer_loop(dir, budget_bytes, index, writes, writer_rx))
                .context("spawn disk-cache writer thread")?
        };
        Ok(Arc::new(Self {
            dir,
            index,
            writer_tx,
            writer: Mutex::new(Some(writer)),
            queued_bytes,
            queue_budget_bytes,
            budget_bytes,
            writes,
        }))
    }

    /// The cache's size and write outcomes since it was opened.
    pub fn stats(&self) -> DiskCacheStats {
        DiskCacheStats {
            bytes: locks::lock(&self.index).total_bytes,
            budget_bytes: self.budget_bytes,
            written: self.writes.written.load(Ordering::Relaxed),
            failed: self.writes.failed.load(Ordering::Relaxed),
            dropped: self.writes.dropped.load(Ordering::Relaxed),
        }
    }

    /// Look up `(key, offset, len)`. On a hit, bumps recency, reads + verifies the
    /// cache file off-lock, and returns the sealed bytes; on a CRC/parse failure,
    /// evicts the entry and returns `None` (→ caller refetches from S3). A miss
    /// (not in the index) returns `None` without touching disk.
    pub fn get(&self, key: &str, offset: u64, len: u64) -> Option<Vec<u8>> {
        let name = cache_name(key, offset, len);
        // Touch under the lock; read the file off-lock.
        {
            let mut idx = locks::lock(&self.index);
            idx.touch(&name)?;
        }
        let path = self.file_path(&name);
        match fs::read(&path)
            .ok()
            .and_then(|raw| decode(&raw, key, offset, len))
        {
            Some(payload) => Some(payload),
            None => {
                // Corrupt, truncated, or vanished file (e.g. evicted between the
                // touch and the read). Drop the index entry and ask the writer to
                // delete the file; report a miss so the caller refetches.
                locks::lock(&self.index).remove(&name);
                let _ = self.writer_tx.try_send(Req::Delete { name });
                None
            }
        }
    }

    /// Enqueue `bytes` to be written into the cache for `(key, offset)`. Never
    /// blocks: the write is **shed** (dropped — the block re-fetches on its next
    /// miss) if it does not fit the queue's byte budget, or if the channel is full.
    /// A key too long for the file header is also silently skipped (object keys are
    /// short generation paths in practice).
    ///
    /// Admission is byte-based, because message count says nothing about memory:
    /// the producer is a concurrent read-ahead batch (see
    /// [`CachingRandomReadAt::read_ranges`]) and the consumer is one thread doing
    /// an fsync per block, so on any cold scan the queue sits *at* whatever bound
    /// it has. A count bound of 1024 therefore parks 1024 × up-to-256 KiB ≈ 256 MB
    /// of payload — an order of magnitude over the whole documented RSS envelope,
    /// charged against no budget at all.
    ///
    /// The check-and-charge is a single CAS (`fetch_update`), so concurrent
    /// producers cannot both observe room and both take it. A payload larger than
    /// the entire budget is admitted when the queue is *empty*, so an
    /// over-sized block is never permanently shut out — that keeps the bound at
    /// `budget + one payload` without inventing a minimum-size floor.
    pub fn put_async(&self, key: &str, offset: u64, bytes: &[u8]) {
        if key.len() > u16::MAX as usize {
            return;
        }
        let len = bytes.len() as u64;
        if self
            .queued_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |q| {
                (q == 0 || q + len <= self.queue_budget_bytes).then_some(q + len)
            })
            .is_err()
        {
            self.writes.dropped.fetch_add(1, Ordering::Relaxed);
            return; // Shed: over budget. The cache is advisory; a miss refetches.
        }
        // The charge is now live and owned by the payload — every path out of
        // here, including a `try_send` that bounces the message straight back,
        // drops it and releases the charge.
        let payload = QueuedPayload {
            bytes: bytes.to_vec(),
            queued_bytes: self.queued_bytes.clone(),
        };
        let name = cache_name(key, offset, len);
        let sent = self.writer_tx.try_send(Req::Write {
            name,
            key: key.to_string(),
            offset,
            payload,
        });
        if sent.is_err() {
            self.writes.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Bytes of block payload currently queued for the writer (test/observability
    /// hook for the budget above).
    pub fn queued_bytes(&self) -> u64 {
        self.queued_bytes.load(Ordering::Acquire)
    }

    /// Drain the write-behind queue up to this call and wait for the writer to
    /// reach it — so a test can assert a prior `put_async` has landed on disk.
    pub fn flush(&self) {
        let (tx, rx) = sync_channel(1);
        if self.writer_tx.send(Req::Flush(tx)).is_ok() {
            let _ = rx.recv();
        }
    }

    fn file_path(&self, name: &str) -> PathBuf {
        file_path_in(&self.dir, name)
    }
}

impl Drop for DiskCache {
    fn drop(&mut self) {
        // Ask the writer to finish what's queued and stop, then join it so no
        // disk I/O outlives the cache.
        let _ = self.writer_tx.send(Req::Shutdown);
        // Only ever taken from, in one step, so there is nothing to repair; and a panic in a
        // drop that runs during another one would abort the process.
        let writer = self
            .writer
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(h) = writer.take() {
            let _ = h.join();
        }
    }
}

/// Two-hex-char shard dir + flat file name (`<dir>/ab/abcd…`), keeping any single
/// directory small without a deep tree.
fn file_path_in(dir: &Path, name: &str) -> PathBuf {
    dir.join(&name[..2]).join(name)
}

/// Is `s` a shard directory name (two lowercase hex chars)?
fn is_shard_name(s: &str) -> bool {
    s.len() == 2 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Is `s` a cache-file name — i.e. the exact shape [`cache_name`] mints (64
/// lowercase hex chars of blake3)? Deliberately strict: anything else in the
/// directory is not ours to touch.
fn is_cache_name(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Is `s` a `<cache_name>.tmp<seq>` scratch file from [`write_file`]? Such a file
/// is an interrupted write (we crashed between create and rename); it is
/// unambiguously ours and can never be adopted, so the scan unlinks it.
fn is_tmp_name(s: &str) -> bool {
    match s.split_once(".tmp") {
        Some((stem, seq)) => {
            is_cache_name(stem) && !seq.is_empty() && seq.bytes().all(|b| b.is_ascii_digit())
        }
        None => false,
    }
}

/// Seed an [`Lru`] from the cache files already in `dir`, then trim it to
/// `budget_bytes`.
///
/// Adoption (rather than purging the directory) is the whole point: a restart
/// keeps its warm cache, which is what the tier exists for. But adoption is also
/// what makes the budget *real* — an unindexed file is one the LRU can never
/// evict, because file names embed the generation UUID, so a new generation never
/// overwrites the old names and every restart would otherwise strand another
/// `budget_bytes` worth of files until the volume filled (ENOSPC, after which
/// `write_file` fails silently).
///
/// Recency: `Lru::tick` is a counter, not a clock, so adopted files are inserted
/// in mtime order — oldest first. They therefore sort among themselves by age,
/// and anything *this* run writes is hotter than everything adopted. That bias is
/// intended: this run's writes are known-live, while adopted files may belong to
/// a dead generation and should be the first to go.
///
/// Adoption is by name and size only — no header parse, which would cost a read
/// per file for no correctness gain. A corrupt, torn, or truncated adopted file
/// is caught by [`decode`] on its first read and self-heals to a miss, exactly as
/// a file this run wrote would.
///
/// Best-effort by construction: an unreadable directory or entry is skipped
/// rather than failing `open`, since the cache is an optimisation and taking the
/// whole store down over it would be worse. Be precise about the cost, though — a
/// skipped entry is an *unindexed* one, i.e. the very bug this function exists to
/// fix, reappearing for that shard. A persistent EIO/EACCES on the cache volume
/// can still strand files; but a cache volume erroring on `read_dir` is already a
/// fault the operator has to fix.
///
/// Cost: linear, ~2.6 µs/file measured warm — 121 ms for 40k files (≈ a 10 GiB
/// cache at the 256 KiB default block size), 1.06 s for 400k (≈ 100 GiB), times a
/// cold-page-cache multiplier. This is on the startup path, so it is a real
/// budget; at the documented deployment size it is noise next to the S3
/// round-trips the adopted files save. A far larger cache would justify
/// parallelising the walk — 256 independent shards make that trivial if it is
/// ever needed.
fn adopt_existing(dir: &Path, budget_bytes: u64) -> Lru {
    // (mtime, name, size), sorted so insertion order is oldest-first. The mtime
    // is only a sort key: a coarse or skewed filesystem clock costs eviction
    // precision, never correctness, and the tuple ties break on name for a
    // deterministic order.
    let mut found: Vec<(u64, String, u64)> = Vec::new();
    let Ok(shards) = fs::read_dir(dir) else {
        return Lru::default();
    };
    for shard in shards.flatten() {
        // Only descend into our own shard dirs; a foreign file or directory at
        // the top level is left strictly alone.
        let shard_name = shard.file_name();
        let Some(shard_name) = shard_name.to_str() else {
            continue;
        };
        if !is_shard_name(shard_name) {
            continue;
        }
        let Ok(files) = fs::read_dir(shard.path()) else {
            continue;
        };
        for f in files.flatten() {
            // `file_type` reads the dirent (no follow), so a symlink is neither
            // adopted nor unlinked — we only ever manage regular files we wrote.
            let Ok(ft) = f.file_type() else { continue };
            if !ft.is_file() {
                continue;
            }
            let name = f.file_name();
            let Some(name) = name.to_str() else { continue };
            if is_tmp_name(name) {
                let _ = fs::remove_file(f.path());
                continue;
            }
            // A cache file must sit in the shard its own name selects, or
            // `file_path_in` would never look for it there again.
            if !is_cache_name(name) || &name[..2] != shard_name {
                continue;
            }
            let Ok(md) = f.metadata() else { continue };
            found.push((mtime_key(&md), name.to_string(), md.len()));
        }
    }
    found.sort_unstable();

    let mut lru = Lru::default();
    for (_, name, size) in found {
        lru.insert(&name, size);
    }
    // Trim here, not on the next write: the directory can already be over budget
    // (an operator shrank `diskCacheBytes`, or a previous run predates this
    // accounting), and a cache that only comes under budget once traffic arrives
    // is one that can ENOSPC before it does.
    while lru.total_bytes > budget_bytes {
        let Some(victim) = lru.pop_coldest() else {
            break;
        };
        let _ = fs::remove_file(file_path_in(dir, &victim));
    }
    lru
}

/// Sort key for adoption recency: mtime as nanos since the epoch. Files whose
/// mtime is unavailable or pre-epoch sort oldest (evicted first) — an unusable
/// timestamp is not a reason to treat a file as hot.
fn mtime_key(md: &fs::Metadata) -> u64 {
    md.modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Cache-file name: `blake3(key‖offset_le‖len_le)` hex. Stable per block (block
/// reads are always at a fixed `(offset, comp_len)`), and the key embeds the
/// generation UUID so a generation swap orphans old entries — which is exactly
/// why [`adopt_existing`] must index them on open: nothing else can reclaim them.
fn cache_name(key: &str, offset: u64, len: u64) -> String {
    let mut h = blake3::Hasher::new();
    h.update(key.as_bytes());
    h.update(&offset.to_le_bytes());
    h.update(&len.to_le_bytes());
    h.finalize().to_hex().to_string()
}

/// Encode a cache file: a self-describing header (so a future restart can rebuild
/// the index by scanning headers) + a CRC of the payload + the sealed bytes.
///
/// ```text
/// magic(4) ‖ version(1) ‖ key_len(u16) ‖ key ‖ offset(u64) ‖ len(u32)
///          ‖ crc32(u32 of payload) ‖ payload
/// ```
fn encode(key: &str, offset: u64, payload: &[u8]) -> Vec<u8> {
    let crc = crc32fast::hash(payload);
    let mut v = Vec::with_capacity(23 + key.len() + payload.len());
    v.extend_from_slice(MAGIC);
    v.push(VERSION);
    v.extend_from_slice(&(key.len() as u16).to_le_bytes());
    v.extend_from_slice(key.as_bytes());
    v.extend_from_slice(&offset.to_le_bytes());
    v.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    v.extend_from_slice(&crc.to_le_bytes());
    v.extend_from_slice(payload);
    v
}

/// Parse + verify a cache file against the lookup it should answer. Returns the
/// payload only if the header is well-formed, the recorded `(key, offset, len)`
/// match the request (guards a blake3 name collision), and the CRC checks out.
/// Any deviation returns `None` → the caller treats it as a miss.
fn decode(raw: &[u8], want_key: &str, want_offset: u64, want_len: u64) -> Option<Vec<u8>> {
    let mut r = raw;
    let mut magic = [0u8; 4];
    r.read_exact(&mut magic).ok()?;
    if &magic != MAGIC || r.read_u8().ok()? != VERSION {
        return None;
    }
    let key_len = r.read_u16::<LittleEndian>().ok()? as usize;
    if r.len() < key_len {
        return None;
    }
    let (key_bytes, rest) = r.split_at(key_len);
    r = rest;
    if key_bytes != want_key.as_bytes() {
        return None;
    }
    let offset = r.read_u64::<LittleEndian>().ok()?;
    let len = r.read_u32::<LittleEndian>().ok()? as u64;
    let crc = r.read_u32::<LittleEndian>().ok()?;
    if offset != want_offset || len != want_len || r.len() as u64 != len {
        return None;
    }
    if crc32fast::hash(r) != crc {
        return None;
    }
    Some(r.to_vec())
}

/// The background writer: the sole owner of disk mutation. Drains the channel,
/// writing each block (temp file → fsync → atomic rename → index insert) and then
/// trimming the LRU tail back under budget. Also services self-heal deletes and
/// flush acks. Exits on `Shutdown` or a closed channel.
fn writer_loop(
    dir: PathBuf,
    budget_bytes: u64,
    index: Arc<Mutex<Lru>>,
    writes: Arc<WriteCounters>,
    rx: Receiver<Req>,
) {
    let mut tmp_seq: u64 = 0;
    let mut warner = WriteWarner::default();
    while let Ok(req) = rx.recv() {
        match req {
            Req::Write {
                name,
                key,
                offset,
                payload,
            } => {
                let encoded = encode(&key, offset, &payload.bytes);
                tmp_seq += 1;
                match write_file(&dir, &name, &encoded, tmp_seq) {
                    Ok(()) => {
                        writes.written.fetch_add(1, Ordering::Relaxed);
                        let mut idx = locks::lock(&index);
                        idx.insert(&name, encoded.len() as u64);
                        // Trim the coldest entries until we're back under budget.
                        while idx.total_bytes > budget_bytes {
                            let Some(victim) = idx.pop_coldest() else {
                                break;
                            };
                            // Delete off the index lock would be cleaner, but the
                            // writer is single-threaded so holding it briefly over
                            // an unlink is fine and keeps eviction atomic with the
                            // accounting.
                            let _ = fs::remove_file(file_path_in(&dir, &victim));
                        }
                    }
                    Err(error) => {
                        // A failed write just means a future miss refetches; the
                        // index was never told about it, so nothing to undo. But a
                        // cache that cannot be written is one that never helps, so
                        // it is counted and reported.
                        writes.failed.fetch_add(1, Ordering::Relaxed);
                        if let Some(failures) = warner.failure(Instant::now()) {
                            tracing::warn!(
                                dir = %dir.display(),
                                error = %format!("{error:#}"),
                                failures,
                                "disk cache write failed: blocks are not being cached on disk"
                            );
                        }
                    }
                }
            }
            Req::Delete { name } => {
                let _ = fs::remove_file(file_path_in(&dir, &name));
            }
            Req::Flush(ack) => {
                let _ = ack.send(());
            }
            Req::Shutdown => break,
        }
    }
}

/// Spaces out the warnings about failing writes ([`WRITE_WARN_INTERVAL`]).
#[derive(Default)]
struct WriteWarner {
    last: Option<Instant>,
    unreported: u64,
}

impl WriteWarner {
    /// Note a failure at `now`. `Some(n)` when it is time to warn, with the number of
    /// failures since the last warning, this one included.
    fn failure(&mut self, now: Instant) -> Option<u64> {
        self.unreported += 1;
        let due = self
            .last
            .is_none_or(|last| now.saturating_duration_since(last) >= WRITE_WARN_INTERVAL);
        due.then(|| {
            self.last = Some(now);
            std::mem::take(&mut self.unreported)
        })
    }
}

/// Create and remove a file in `dir`, to find out at startup whether blocks can be
/// cached there. `create_dir_all` succeeds on an existing directory owned by another
/// user, so it does not tell.
fn probe_writable(dir: &Path) -> std::io::Result<()> {
    let probe = dir.join(format!(".slater-write-test-{}", std::process::id()));
    fs::write(&probe, b"ok")?;
    fs::remove_file(&probe)
}

/// Write `bytes` to the cache file for `name` atomically: a uniquely-named temp
/// file in the same shard dir, fsync'd, then renamed into place (so a torn write
/// never leaves a half-file under the real name; concurrent identical writes are
/// idempotent under the rename).
fn write_file(dir: &Path, name: &str, bytes: &[u8], seq: u64) -> Result<()> {
    let shard = dir.join(&name[..2]);
    fs::create_dir_all(&shard)?;
    let final_path = shard.join(name);
    let tmp_path = shard.join(format!("{name}.tmp{seq}"));
    let written = (|| {
        let mut f = fs::File::create(&tmp_path)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        fs::rename(&tmp_path, &final_path)
    })();
    if let Err(e) = written {
        // A full disk must not also fill up with half-written temp files.
        let _ = fs::remove_file(&tmp_path);
        return Err(e.into());
    }
    Ok(())
}

/// An [`ObjectStore`] decorator that serves positional reads through a
/// [`DiskCache`] in front of `inner` (the S3 store). All cold-path operations
/// (`read_all`, `list`, `exists`, `put`, `verify_file`) delegate straight to
/// `inner` — only the hot positional read path is cached.
pub struct CachingObjectStore {
    inner: Arc<dyn ObjectStore>,
    cache: Arc<DiskCache>,
}

impl CachingObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>, cache: Arc<DiskCache>) -> Self {
        Self { inner, cache }
    }
}

impl ObjectStore for CachingObjectStore {
    fn open(&self, key: &str) -> Result<Arc<dyn RandomReadAt>> {
        let inner = self.inner.open(key)?;
        Ok(Arc::new(CachingRandomReadAt {
            key: key.to_string(),
            inner,
            cache: self.cache.clone(),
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

    fn verify_file(&self, key: &str, expected: &super::FileIntegrity) -> Result<()> {
        self.inner.verify_file(key, expected)
    }

    fn put(&self, key: &str, bytes: &[u8], sha256_b64: Option<&str>) -> Result<()> {
        self.inner.put(key, bytes, sha256_b64)
    }

    fn delete(&self, key: &str) -> Result<()> {
        // Delete from the backing store. Any blocks of `key` still resident in the disk cache
        // are harmless — a GC'd object is unreferenced, so no reader requests them again, and
        // they age out of the LRU on their own.
        self.inner.delete(key)
    }
}

/// One open object, reading through the [`DiskCache`]. Holds the object key (so
/// cache entries are keyed per object) and the inner S3 handle.
struct CachingRandomReadAt {
    key: String,
    inner: Arc<dyn RandomReadAt>,
    cache: Arc<DiskCache>,
}

impl CachingRandomReadAt {
    /// Read from the disk cache, counted as a disk read when it answers.
    fn cached(&self, offset: u64, len: u64) -> Option<Vec<u8>> {
        let start = Instant::now();
        let bytes = self.cache.get(&self.key, offset, len)?;
        iostats::disk_read(len, start.elapsed());
        Some(bytes)
    }
}

impl RandomReadAt for CachingRandomReadAt {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let len = buf.len() as u64;
        if let Some(bytes) = self.cached(offset, len) {
            buf.copy_from_slice(&bytes);
            return Ok(());
        }
        // Miss: fetch from S3, serve the caller, then write-behind to disk.
        self.inner.read_exact_at(buf, offset)?;
        self.cache.put_async(&self.key, offset, buf);
        Ok(())
    }

    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn read_ranges(&self, ranges: &[(u64, u64)]) -> Result<Vec<Vec<u8>>> {
        // Per-range cache lookup; the misses go to the inner store in one
        // (concurrent) batch, are written behind, and everything is reassembled
        // in request order.
        let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(ranges.len());
        let mut miss_idx = Vec::new();
        let mut miss_ranges = Vec::new();
        for (i, &(offset, len)) in ranges.iter().enumerate() {
            match self.cached(offset, len) {
                Some(bytes) => out.push(Some(bytes)),
                None => {
                    out.push(None);
                    miss_idx.push(i);
                    miss_ranges.push((offset, len));
                }
            }
        }
        if !miss_ranges.is_empty() {
            let fetched = self.inner.read_ranges(&miss_ranges)?;
            if fetched.len() != miss_idx.len() {
                bail!(
                    "{}: asked the store for {} ranges, got {}",
                    self.key,
                    miss_idx.len(),
                    fetched.len()
                );
            }
            for (i, bytes) in miss_idx.into_iter().zip(fetched) {
                let (offset, _) = ranges[i];
                self.cache.put_async(&self.key, offset, &bytes);
                out[i] = Some(bytes);
            }
        }
        Ok(out.into_iter().flatten().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::mem::MemObjectStore;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Write-behind budget for tests that are not about the budget: comfortably
    /// above anything they queue (they `put_async` + `flush` a block at a time),
    /// so shedding never perturbs what they actually assert.
    const TEST_QUEUE_BUDGET: u64 = 64 << 20;

    /// After a panic halfway through an eviction, reads, writes and self-heal still work, and the
    /// index still accounts for every file: one it lost would never be deleted.
    #[test]
    fn a_poisoned_index_is_rebuilt_and_keeps_serving() {
        let dir = tempdir::Guard::new();
        let block = |i: u64| vec![i as u8; 100];
        let one = encode("k", 0, &block(0)).len() as u64;
        let cache = DiskCache::open(dir.path(), one * 3, TEST_QUEUE_BUDGET).unwrap();
        let put = |i| {
            cache.put_async("k", i, &block(i));
            cache.flush();
        };
        let poison = || {
            locks::poison(|| {
                let mut index = cache.index.lock().unwrap();
                index.order.pop_first();
                index.total_bytes -= one;
                panic!("deliberate fault in a critical section");
            });
            assert!(cache.index.is_poisoned());
        };
        (0..3).for_each(put);

        poison();
        assert_eq!(cache.get("k", 0, 100), Some(block(0)), "still a hit");
        poison();
        assert_eq!(cache.stats().bytes, one * 3);
        poison();
        put(3); // on the writer thread
        assert_eq!(
            cache.stats().bytes,
            one * 3,
            "over budget, so one was evicted"
        );
        assert_eq!(
            cache.get("k", 1, 100),
            None,
            "the coldest one, since 0 was read"
        );
        assert_eq!(cache.get("k", 3, 100), Some(block(3)));

        // A file that vanished is dropped from the index.
        fs::remove_file(cache.file_path(&cache_name("k", 2, 100))).unwrap();
        assert_eq!(cache.get("k", 2, 100), None);
        assert_eq!(cache.stats().bytes, one * 2);
    }

    /// Park the writer thread indefinitely, and return the handle that unparks it
    /// on drop.
    ///
    /// No production hook needed: the writer answers `Req::Flush(ack)` with
    /// `ack.send(())`, so an ack channel of capacity **0** (a rendezvous) blocks it
    /// until someone receives — and nobody does. Channel FIFO is what makes this
    /// airtight rather than timing-dependent: the `Flush` is queued before any
    /// `Write` under test, so the writer provably cannot consume a `Write` while
    /// parked here. No sleeps, no polling.
    #[must_use]
    fn park_writer(cache: &DiskCache) -> Receiver<()> {
        let (ack, unpark) = sync_channel::<()>(0);
        cache.writer_tx.send(Req::Flush(ack)).unwrap();
        unpark
    }

    /// Build a cache in a fresh temp dir; returns (cache, dir-guard).
    fn temp_cache(budget: u64) -> (Arc<DiskCache>, tempdir::Guard) {
        let dir = tempdir::Guard::new();
        let cache = DiskCache::open(dir.path(), budget, TEST_QUEUE_BUDGET).unwrap();
        (cache, dir)
    }

    /// Total bytes of every file under `dir` — the cache's real on-disk
    /// footprint, which is what `diskCacheBytes` is supposed to bound. Measured
    /// from the filesystem, deliberately not from the LRU's own accounting (the
    /// bug under test is precisely the two disagreeing).
    fn dir_bytes(dir: &Path) -> u64 {
        let mut total = 0;
        let Ok(rd) = std::fs::read_dir(dir) else {
            return 0;
        };
        for e in rd.flatten() {
            let md = e.metadata().unwrap();
            if md.is_dir() {
                total += dir_bytes(&e.path());
            } else {
                total += md.len();
            }
        }
        total
    }

    #[test]
    fn put_then_get_round_trips() {
        let (cache, _g) = temp_cache(1 << 20);
        let key = "g/u/topology.csr.blk";
        let bytes = (0..4096u32).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        assert!(cache.get(key, 0, bytes.len() as u64).is_none(), "cold miss");
        cache.put_async(key, 0, &bytes);
        cache.flush();
        assert_eq!(
            cache.get(key, 0, bytes.len() as u64).as_deref(),
            Some(&bytes[..])
        );
        // A different (offset, len) for the same object is a distinct, absent key.
        assert!(cache.get(key, 4096, 16).is_none());
    }

    #[test]
    fn miss_on_unknown_key() {
        let (cache, _g) = temp_cache(1 << 20);
        assert!(cache.get("nope", 0, 10).is_none());
    }

    #[test]
    fn budget_evicts_coldest() {
        // Budget holds ~2 blocks; writing a third evicts the least-recently-used.
        let block = 4096usize;
        let entry = block + 23 + "g/u/f.blk".len(); // payload + header footprint
        let (cache, _g) = temp_cache((entry * 2) as u64 + 8);
        let key = "g/u/f.blk";
        let mk = |b: u8| vec![b; block];
        for (i, b) in [10u8, 20, 30].iter().enumerate() {
            cache.put_async(key, (i * block) as u64, &mk(*b));
            cache.flush();
        }
        // Offset 0 (oldest) was evicted; the two newest survive.
        assert!(cache.get(key, 0, block as u64).is_none(), "coldest evicted");
        assert_eq!(cache.get(key, block as u64, block as u64), Some(mk(20)));
        assert_eq!(
            cache.get(key, (2 * block) as u64, block as u64),
            Some(mk(30))
        );
    }

    #[test]
    fn recency_protects_hot_block() {
        let block = 4096usize;
        let entry = block + 23 + "g/u/f.blk".len();
        let (cache, _g) = temp_cache((entry * 2) as u64 + 8);
        let key = "g/u/f.blk";
        let mk = |b: u8| vec![b; block];
        cache.put_async(key, 0, &mk(10));
        cache.flush();
        cache.put_async(key, block as u64, &mk(20));
        cache.flush();
        // Touch offset 0 so it becomes most-recently-used, then insert a third.
        assert_eq!(cache.get(key, 0, block as u64), Some(mk(10)));
        cache.put_async(key, (2 * block) as u64, &mk(30));
        cache.flush();
        // Offset 0 survived (it was hot); offset `block` (now coldest) was evicted.
        assert_eq!(cache.get(key, 0, block as u64), Some(mk(10)));
        assert!(cache.get(key, block as u64, block as u64).is_none());
    }

    #[test]
    fn corrupt_file_self_heals_to_miss() {
        let (cache, dir) = temp_cache(1 << 20);
        let key = "g/u/f.blk";
        let bytes = vec![7u8; 256];
        cache.put_async(key, 0, &bytes);
        cache.flush();
        // Flip a payload byte on disk under the cache's feet.
        let name = cache_name(key, 0, bytes.len() as u64);
        let path = file_path_in(dir.path(), &name);
        let mut raw = std::fs::read(&path).unwrap();
        *raw.last_mut().unwrap() ^= 0xFF;
        std::fs::write(&path, &raw).unwrap();
        // The CRC mismatch is detected: a miss, and the entry is evicted+deleted.
        assert!(
            cache.get(key, 0, bytes.len() as u64).is_none(),
            "corruption → miss"
        );
        cache.flush(); // let the self-heal Delete drain
        assert!(!path.exists(), "corrupt file deleted");
        assert!(
            cache.get(key, 0, bytes.len() as u64).is_none(),
            "still a miss"
        );
    }

    /// The HIK-124 regression: a restart onto a *new generation* must not double
    /// the on-disk footprint.
    ///
    /// The different keys between the runs are the whole point. Block keys embed
    /// the generation uuid, so run 2 mints names run 1 never wrote, and nothing
    /// run 1 left behind is ever renamed over. A version of this test that reused
    /// one key would pass against the broken code.
    #[test]
    fn restart_on_new_generation_stays_within_budget() {
        let block = 4096usize;
        let (gen1, gen2) = ("g/aaaa/f.blk", "g/bbbb/f.blk"); // equal length → equal entry size
        let entry = block + 23 + gen1.len();
        let budget = (entry * 4) as u64;
        let dir = tempdir::Guard::new();

        // Run 1 warms the cache to its budget, then the process exits.
        {
            let cache = DiskCache::open(dir.path(), budget, TEST_QUEUE_BUDGET).unwrap();
            for i in 0..4 {
                cache.put_async(gen1, (i * block) as u64, &vec![1u8; block]);
                cache.flush();
            }
        }
        let after_run1 = dir_bytes(dir.path());
        assert!(after_run1 > 0, "run 1 warmed the cache");
        assert!(
            after_run1 <= budget,
            "run 1 within budget: {after_run1} > {budget}"
        );

        // Run 2: same volume, new generation. Run 1's files must be adopted and
        // evicted to make room, not stranded alongside run 2's.
        {
            let cache = DiskCache::open(dir.path(), budget, TEST_QUEUE_BUDGET).unwrap();
            for i in 0..4 {
                cache.put_async(gen2, (i * block) as u64, &vec![2u8; block]);
                cache.flush();
            }
        }
        let after_run2 = dir_bytes(dir.path());
        assert!(
            after_run2 <= budget,
            "restart onto a new generation stayed within budget: {after_run2} > {budget}"
        );
    }

    /// Adoption, not purging: the tier's whole point is that a restart keeps its
    /// warm cache, so a block written by the previous run still serves.
    #[test]
    fn restart_serves_entries_from_the_previous_run() {
        let dir = tempdir::Guard::new();
        let key = "g/u/f.blk";
        let bytes = vec![9u8; 1024];
        {
            let cache = DiskCache::open(dir.path(), 1 << 20, TEST_QUEUE_BUDGET).unwrap();
            cache.put_async(key, 0, &bytes);
            cache.flush();
        }
        let cache = DiskCache::open(dir.path(), 1 << 20, TEST_QUEUE_BUDGET).unwrap();
        assert_eq!(
            cache.get(key, 0, bytes.len() as u64).as_deref(),
            Some(&bytes[..]),
            "previous run's block served after restart"
        );
    }

    /// The cache dir is a real volume an operator may have pointed at something
    /// else. Adoption must never touch what it did not write — even under a
    /// budget of 0, which trims every entry the cache does own.
    #[test]
    fn adoption_leaves_foreign_files_alone() {
        let dir = tempdir::Guard::new();
        let loose = dir.path().join("notes.txt");
        std::fs::write(&loose, b"important").unwrap();
        // A directory that is not a two-hex-char shard.
        let other = dir.path().join("zz");
        std::fs::create_dir_all(&other).unwrap();
        std::fs::write(other.join("thing.bin"), b"payload").unwrap();
        // A non-cache-shaped file *inside* a well-formed shard dir.
        let shard = dir.path().join("ab");
        std::fs::create_dir_all(&shard).unwrap();
        std::fs::write(shard.join("README"), b"hello").unwrap();

        drop(DiskCache::open(dir.path(), 0, TEST_QUEUE_BUDGET).unwrap());

        assert_eq!(std::fs::read(&loose).unwrap(), b"important");
        assert_eq!(std::fs::read(other.join("thing.bin")).unwrap(), b"payload");
        assert_eq!(std::fs::read(shard.join("README")).unwrap(), b"hello");
    }

    /// A crash between `write_file`'s create and its rename orphans a
    /// `<name>.tmp<seq>` file. It can never be adopted (it is not a cache name),
    /// so if the scan did not reclaim it, it would leak for the volume's life.
    #[test]
    fn adoption_removes_orphaned_temp_files() {
        let dir = tempdir::Guard::new();
        let name = cache_name("g/u/f.blk", 0, 10);
        let shard = dir.path().join(&name[..2]);
        std::fs::create_dir_all(&shard).unwrap();
        let tmp = shard.join(format!("{name}.tmp7"));
        std::fs::write(&tmp, b"half-written").unwrap();

        drop(DiskCache::open(dir.path(), 1 << 20, TEST_QUEUE_BUDGET).unwrap());

        assert!(!tmp.exists(), "orphaned temp file reclaimed on open");
    }

    /// A dir that is *already* over budget on open (the operator shrank
    /// `diskCacheBytes`, or the run that wrote it predates this accounting) must
    /// be trimmed at open. Waiting for the next write to trigger the trim is a
    /// cache that can ENOSPC before any traffic arrives.
    #[test]
    fn adoption_trims_a_dir_that_is_already_over_budget() {
        let block = 4096usize;
        let key = "g/u/f.blk";
        let entry = block + 23 + key.len();
        let dir = tempdir::Guard::new();
        {
            let cache = DiskCache::open(dir.path(), (entry * 4) as u64, TEST_QUEUE_BUDGET).unwrap();
            for i in 0..4 {
                cache.put_async(key, (i * block) as u64, &vec![3u8; block]);
                cache.flush();
            }
        }
        let smaller = (entry * 2) as u64;
        assert!(
            dir_bytes(dir.path()) > smaller,
            "starts over the new budget"
        );

        let cache = DiskCache::open(dir.path(), smaller, TEST_QUEUE_BUDGET).unwrap();
        let after = dir_bytes(dir.path());
        assert!(
            after <= smaller,
            "trimmed to the new budget on open: {after} > {smaller}"
        );
        drop(cache);
    }

    /// An [`ObjectStore`] that counts positional reads reaching the inner store,
    /// so a test can prove the disk tier absorbs the second read.
    struct CountingStore {
        inner: MemObjectStore,
        reads: Arc<AtomicUsize>,
    }
    struct CountingObj {
        inner: Arc<dyn RandomReadAt>,
        reads: Arc<AtomicUsize>,
    }
    impl RandomReadAt for CountingObj {
        fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.inner.read_exact_at(buf, offset)
        }
        fn len(&self) -> u64 {
            self.inner.len()
        }
    }
    impl ObjectStore for CountingStore {
        fn open(&self, key: &str) -> Result<Arc<dyn RandomReadAt>> {
            Ok(Arc::new(CountingObj {
                inner: self.inner.open(key)?,
                reads: self.reads.clone(),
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
    }

    #[test]
    fn a_cold_read_then_a_disk_read_are_counted_in_their_own_tiers() {
        let dir = tempdir::Guard::new();
        let cache = DiskCache::open(dir.path(), 1 << 20, TEST_QUEUE_BUDGET).unwrap();
        let mem = MemObjectStore::new();
        mem.put("k", &[7u8; 1000], None).unwrap();
        let store = CachingObjectStore::new(
            Arc::new(crate::store::metered::MeteredObjectStore::new(Arc::new(
                mem,
            ))),
            cache.clone(),
        );
        let obj = store.open("k").unwrap();
        let read = || {
            let tally = Arc::new(iostats::IoTally::default());
            let _scope = iostats::enter(tally.clone());
            let mut buf = [0u8; 100];
            obj.read_exact_at(&mut buf, 0).unwrap();
            obj.read_ranges(&[(100, 50), (200, 50)]).unwrap();
            let c = tally.counts();
            ((c.cold.reads, c.cold.bytes), (c.disk.reads, c.disk.bytes))
        };

        assert_eq!(read(), ((3, 200), (0, 0)), "nothing cached yet");
        cache.flush();
        assert_eq!(read(), ((0, 0), (3, 200)), "all from disk");

        let stats = cache.stats();
        assert_eq!((stats.written, stats.failed, stats.dropped), (3, 0, 0));
        assert_eq!(stats.budget_bytes, 1 << 20);
        assert!(stats.bytes > 200, "file sizes, headers included");
    }

    /// What an unwritable directory does: reads keep working, and the failures are
    /// counted. (Shard names are taken by plain files, because permission bits would not
    /// stop a test running as root.)
    #[test]
    fn failed_writes_are_counted_and_reads_still_work() {
        let dir = tempdir::Guard::new();
        for shard in 0..=255u8 {
            std::fs::write(dir.path().join(format!("{shard:02x}")), b"").unwrap();
        }
        let cache = DiskCache::open(dir.path(), 1 << 20, TEST_QUEUE_BUDGET).unwrap();
        cache.put_async("k", 0, b"block");
        cache.flush();
        assert_eq!(cache.get("k", 0, 5), None);
        let stats = cache.stats();
        assert_eq!((stats.written, stats.failed, stats.bytes), (0, 1, 0));
    }

    #[test]
    fn the_startup_probe_tells_a_usable_directory_from_an_unusable_one() {
        let dir = tempdir::Guard::new();
        probe_writable(dir.path()).unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        let not_a_dir = dir.path().join("file");
        std::fs::write(&not_a_dir, b"").unwrap();
        assert!(probe_writable(&not_a_dir).is_err());
    }

    #[test]
    fn write_warnings_are_spaced_and_report_what_they_skipped() {
        let t0 = Instant::now();
        let mut w = WriteWarner::default();
        assert_eq!(w.failure(t0), Some(1), "the first failure warns at once");
        assert_eq!(w.failure(t0), None);
        assert_eq!(w.failure(t0 + WRITE_WARN_INTERVAL / 2), None);
        assert_eq!(w.failure(t0 + WRITE_WARN_INTERVAL), Some(3));
    }

    #[test]
    fn second_read_served_from_disk_not_inner() {
        let dir = tempdir::Guard::new();
        let cache = DiskCache::open(dir.path(), 1 << 20, TEST_QUEUE_BUDGET).unwrap();
        let reads = Arc::new(AtomicUsize::new(0));
        let mem = MemObjectStore::new();
        let key = "g/u/topology.csr.blk";
        let data: Vec<u8> = (0..2000u32).map(|i| (i % 251) as u8).collect();
        mem.put(key, &data, None).unwrap();
        let store = CachingObjectStore::new(
            Arc::new(CountingStore {
                inner: mem,
                reads: reads.clone(),
            }),
            cache.clone(),
        );

        let obj = store.open(key).unwrap();
        let mut buf = vec![0u8; 500];
        obj.read_exact_at(&mut buf, 100).unwrap();
        assert_eq!(buf, data[100..600]);
        assert_eq!(reads.load(Ordering::SeqCst), 1, "first read hits S3");
        cache.flush();

        // A second open + identical read is served from disk — the inner store is
        // not touched again.
        let obj2 = store.open(key).unwrap();
        let mut buf2 = vec![0u8; 500];
        obj2.read_exact_at(&mut buf2, 100).unwrap();
        assert_eq!(buf2, data[100..600]);
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "second read served from disk"
        );
    }

    /// A store that answers with fewer ranges than it was asked for fails the read. It must not panic,
    /// nor return blocks that no longer line up with the request.
    #[test]
    fn too_few_ranges_from_the_store_is_an_error() {
        struct DropsLast;
        impl RandomReadAt for DropsLast {
            fn read_exact_at(&self, _: &mut [u8], _: u64) -> Result<()> {
                Ok(())
            }
            fn len(&self) -> u64 {
                100
            }
            fn read_ranges(&self, ranges: &[(u64, u64)]) -> Result<Vec<Vec<u8>>> {
                Ok(vec![vec![0; 10]; ranges.len() - 1])
            }
        }
        let dir = tempdir::Guard::new();
        let object = CachingRandomReadAt {
            key: "k".into(),
            inner: Arc::new(DropsLast),
            cache: DiskCache::open(dir.path(), 1 << 20, TEST_QUEUE_BUDGET).unwrap(),
        };
        let err = object.read_ranges(&[(0, 10), (10, 10)]).unwrap_err();
        assert_eq!(err.to_string(), "k: asked the store for 2 ranges, got 1");
    }

    #[test]
    fn read_ranges_mixes_hits_and_misses() {
        let dir = tempdir::Guard::new();
        let cache = DiskCache::open(dir.path(), 1 << 20, TEST_QUEUE_BUDGET).unwrap();
        let reads = Arc::new(AtomicUsize::new(0));
        let mem = MemObjectStore::new();
        let key = "g/u/f.blk";
        let data: Vec<u8> = (0..3000u32).map(|i| (i % 251) as u8).collect();
        mem.put(key, &data, None).unwrap();
        let store = CachingObjectStore::new(
            Arc::new(CountingStore {
                inner: mem,
                reads: reads.clone(),
            }),
            cache.clone(),
        );
        let obj = store.open(key).unwrap();

        // Warm one range into the disk tier.
        let warm = obj.read_ranges(&[(0, 100)]).unwrap();
        assert_eq!(warm[0], data[0..100]);
        cache.flush();
        let baseline = reads.load(Ordering::SeqCst);
        assert_eq!(baseline, 1);

        // Now a batch where the first range is a hit and the rest are misses:
        // only the two misses reach the inner store, results stay in order.
        let got = obj
            .read_ranges(&[(0, 100), (500, 50), (2000, 200)])
            .unwrap();
        assert_eq!(got[0], data[0..100]);
        assert_eq!(got[1], data[500..550]);
        assert_eq!(got[2], data[2000..2200]);
        assert_eq!(
            reads.load(Ordering::SeqCst) - baseline,
            2,
            "only the two misses hit the inner store"
        );
    }

    /// The queue's bound is on **bytes**, and holds at *any* payload size.
    ///
    /// Varying the payload size is the entire point of this test, not a
    /// thoroughness flourish: the bug being fixed was a bound on message *count*,
    /// and a count bound satisfies any assertion that only varies how many
    /// messages are queued. Pinning one size would let `WRITE_QUEUE_DEPTH` alone
    /// pass. 4 KiB and 256 KiB (the default sealed block size) differ 64×, so a
    /// count bound cannot satisfy both against one byte cap.
    #[test]
    fn write_behind_queue_is_byte_bounded() {
        const CAP: u64 = 1 << 20;

        for payload_len in [4usize << 10, 256usize << 10] {
            let dir = tempdir::Guard::new();
            // Disk budget deliberately huge: this test bounds RAM, and an
            // eviction-driven disk budget must not be what limits the queue.
            let cache = DiskCache::open(dir.path(), 1 << 30, CAP).unwrap();
            let unpark = park_writer(&cache);

            let bytes = vec![7u8; payload_len];
            // Far more than the cap admits at either size, and — the pre-fix
            // failure mode — under WRITE_QUEUE_DEPTH, so the count bound is not
            // what stops us. Pre-fix these queue 4 MB / 250 MB respectively.
            for i in 0..1000u64 {
                cache.put_async("g/u/f.blk", i * payload_len as u64, &bytes);
                assert!(
                    cache.queued_bytes() <= CAP + payload_len as u64,
                    "queue over budget at {payload_len}B payloads after {i} puts: \
                     {} queued > cap {CAP} + one payload",
                    cache.queued_bytes(),
                );
            }

            // The shed is not a no-op that happens to keep the counter down: the
            // queue really is holding ~a capful, i.e. we admitted until full and
            // then stopped, rather than never admitting at all.
            assert!(
                cache.queued_bytes() > CAP - payload_len as u64,
                "queue should be full, not empty, at {payload_len}B payloads: {} queued",
                cache.queued_bytes(),
            );

            // Unpark *before* the cache drops: `Drop` sends `Shutdown` and joins
            // the writer, which would hang forever against a parked writer.
            drop(unpark);
        }
    }

    /// A payload bigger than the whole budget is still admitted into an empty
    /// queue, so an oversized block is never permanently shut out (which is what
    /// a bare `q + len <= cap` test would do). This is why the bound is
    /// `cap + one payload` and not `cap` — stated here rather than left as a
    /// surprise for whoever tightens the assertion above.
    #[test]
    fn oversized_payload_admitted_when_queue_empty() {
        let dir = tempdir::Guard::new();
        let cache = DiskCache::open(dir.path(), 1 << 30, 1024).unwrap();
        let unpark = park_writer(&cache);

        let big = vec![1u8; 64 << 10];
        cache.put_async("g/u/f.blk", 0, &big);
        assert_eq!(
            cache.queued_bytes(),
            big.len() as u64,
            "an over-cap payload must be admitted into an empty queue"
        );

        // ...but only into an *empty* one: the next put finds it non-empty and
        // over budget, and sheds.
        cache.put_async("g/u/f.blk", 1 << 20, &big);
        assert_eq!(
            cache.queued_bytes(),
            big.len() as u64,
            "a second over-cap payload must shed, not stack"
        );

        drop(unpark);
    }

    /// Concurrent producers cannot both observe room and both take it. The real
    /// producer is a concurrent read-ahead batch, so a read-then-write admission
    /// (rather than the CAS this asserts) would overshoot by up to one payload
    /// per racing thread — unbounded in the thread count, which is exactly the
    /// property the bound exists to deny.
    #[test]
    fn byte_budget_holds_under_concurrent_producers() {
        const CAP: u64 = 256 << 10;
        const PAYLOAD: usize = 32 << 10;

        let dir = tempdir::Guard::new();
        let cache = DiskCache::open(dir.path(), 1 << 30, CAP).unwrap();
        let unpark = park_writer(&cache);

        std::thread::scope(|s| {
            for t in 0..8u64 {
                let cache = &cache;
                s.spawn(move || {
                    let bytes = vec![t as u8; PAYLOAD];
                    for i in 0..100u64 {
                        cache.put_async("g/u/f.blk", t * 1000 + i, &bytes);
                        assert!(
                            cache.queued_bytes() <= CAP + PAYLOAD as u64,
                            "queue over budget under concurrent producers: {} queued",
                            cache.queued_bytes(),
                        );
                    }
                });
            }
        });

        drop(unpark);
    }

    /// The charge reconciles to exactly zero once the writer drains, across a mix
    /// of admitted and shed puts at varied sizes — and the queue still admits
    /// afterwards.
    ///
    /// This is the test for the `Drop`-guard accounting. A charge released by an
    /// explicit decrement instead would leak on the shed path, and a leaked charge
    /// is worse than a leaked byte: it permanently shrinks the admission window,
    /// and enough of them wedge the queue shut for the life of the process —
    /// silently disabling the disk cache rather than crashing. Nothing else here
    /// would notice that, because a wedged queue looks exactly like a working one
    /// that is simply always full.
    #[test]
    fn queue_charge_reconciles_to_zero_after_drain() {
        let dir = tempdir::Guard::new();
        let cache = DiskCache::open(dir.path(), 1 << 30, 1 << 20).unwrap();
        // Mix of admitted and shed puts, varied sizes, then drain.
        for i in 0..500u64 {
            let len = if i % 3 == 0 { 4 << 10 } else { 64 << 10 };
            cache.put_async("g/u/f.blk", i * (1 << 20), &vec![5u8; len]);
        }
        cache.flush();
        assert_eq!(
            cache.queued_bytes(),
            0,
            "every charge must be released once the queue drains"
        );

        // ...and the window really did reopen, rather than the counter merely
        // reading zero on a queue that no longer admits anything.
        cache.put_async("g/u/f.blk", 999 << 20, &vec![5u8; 4 << 10]);
        cache.flush();
        assert_eq!(cache.queued_bytes(), 0, "queue wedged after drain");
        assert!(
            dir_bytes(dir.path()) > 0,
            "the post-drain put must have landed on disk"
        );
    }

    /// When the *count* bound binds before the byte budget, the charge taken by a
    /// put whose `try_send` then bounces must still be released.
    ///
    /// This path is reachable in production, not a contrivance: the byte budget
    /// admits `budget / block_size` messages, so at a small block size it admits
    /// more than `WRITE_QUEUE_DEPTH` (8 MiB of 4 KiB blocks = 2048 > 1024) and the
    /// count bound is what rejects the message — *after* `put_async` has already
    /// charged for it. If that charge were released by an explicit decrement on
    /// the success path rather than by the payload's `Drop`, it would leak on
    /// exactly this path and the counter would run away from reality while the
    /// queue held a constant 1024 messages.
    #[test]
    fn charge_is_released_when_the_count_bound_bounces_a_put() {
        const PAYLOAD: usize = 4 << 10;
        // Deliberately far above what the channel can hold (1024 x 4 KiB = 4 MiB),
        // so the count bound — not the byte budget — is what rejects.
        let budget: u64 = 64 << 20;

        let dir = tempdir::Guard::new();
        let cache = DiskCache::open(dir.path(), 1 << 30, budget).unwrap();
        let unpark = park_writer(&cache);

        let bytes = vec![3u8; PAYLOAD];
        for i in 0..4000u64 {
            cache.put_async("g/u/f.blk", i * PAYLOAD as u64, &bytes);
        }

        // The queue physically cannot hold more than WRITE_QUEUE_DEPTH messages,
        // so the counter must not claim more than that many payloads' worth. A
        // leak on the bounce path would show up here as the counter climbing
        // toward the full 16 MiB of puts offered.
        let ceiling = (WRITE_QUEUE_DEPTH as u64 + 1) * PAYLOAD as u64;
        assert!(
            cache.queued_bytes() <= ceiling,
            "charge leaked on the try_send bounce path: {} queued, but the channel \
             holds at most {WRITE_QUEUE_DEPTH} x {PAYLOAD}B = {ceiling}",
            cache.queued_bytes(),
        );

        drop(unpark);
        cache.flush();
        assert_eq!(cache.queued_bytes(), 0, "charge leaked after drain");
    }

    /// Minimal self-cleaning temp directory (no external dev-dep): a unique dir
    /// under the system temp root, removed on drop. The unique suffix is derived
    /// from a process-wide counter + the thread id (no wall clock / RNG, which the
    /// surrounding crate avoids), so parallel tests don't collide.
    mod tempdir {
        use std::path::{Path, PathBuf};
        use std::sync::atomic::{AtomicU64, Ordering};

        static SEQ: AtomicU64 = AtomicU64::new(0);

        pub struct Guard(PathBuf);
        impl Guard {
            pub fn new() -> Self {
                let seq = SEQ.fetch_add(1, Ordering::SeqCst);
                let tid = format!("{:?}", std::thread::current().id());
                let tid: String = tid.chars().filter(|c| c.is_ascii_alphanumeric()).collect();
                let dir = std::env::temp_dir().join(format!("slater-diskcache-{tid}-{seq}"));
                std::fs::create_dir_all(&dir).unwrap();
                Guard(dir)
            }
            pub fn path(&self) -> &Path {
                &self.0
            }
        }
        impl Drop for Guard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
    }
}
