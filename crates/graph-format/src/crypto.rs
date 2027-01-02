// SPDX-License-Identifier: Apache-2.0
//! Optional at-rest AEAD over individual blocks.
//!
//! Encryption is per **block**, not per file: a block is compressed first, then
//! the compressed bytes are sealed with **XChaCha20-Poly1305**. The reader
//! decrypts a block on a cache miss and then decompresses it, so the block LRU
//! continues to hold *plaintext-decompressed* blocks and the executor / KNN paths
//! are entirely unaware that the bytes on disk were encrypted (D28).
//!
// DESIGN: pure-Rust `chacha20poly1305` (not the C/aws-lc stack) keeps the whole
// crypto path musl-clean and self-contained. XChaCha20's 24-byte nonce is wide
// enough that fresh random nonces never realistically collide, so each block
// gets an independent random nonce stored beside it in the block directory — the
// MANIFEST carries only the KDF salt and parameters, never the key.
//
// DESIGN: the key-management seam. The MANIFEST holds a per-generation random
// salt; the *runtime master key* is supplied out of band (an env var or a mounted
// secret file — `config.encryption{key_env|key_file}`) and is NEVER written into
// the data directory. The per-generation block key is `BLAKE3::derive_key` over
// (master key ‖ salt), so two generations built from the same master key still
// use independent block keys, and losing the salt does not weaken a generation
// whose master key is held elsewhere.

// DESIGN: key material is wrapped in `Zeroizing<_>`, which wipes the buffer with
// volatile writes when it drops (HIK-139). This covers the derived per-generation
// block key, the manifest-MAC subkey, the master key bytes and the hex text they
// were decoded from. `XChaCha20Poly1305` needs no wrapper: it zeroizes its own key
// in `Drop` unconditionally (see the LIMIT note below for what it *cannot* cover).
//
// LIMIT: this is best-effort defence-in-depth against core dumps / swap / cold-boot
// disclosure — it is not a guarantee, and two gaps are structural:
//
//   * A master key supplied through `encryption.keyEnv` (or slater-build's
//     `--key-env`) **cannot be wiped**. The value lives in the process environment
//     block, which the C runtime owns and which is readable from `/proc/self/environ`
//     for the process's whole life; `std::env::var` only hands us a copy, and
//     `remove_var` is `unsafe` and process-global-racy. Wiping the copy we were
//     handed still leaves the original. Use `keyFile` if that matters.
//   * Growth by reallocation leaves untracked copies in freed heap. `hex_decode`
//     already pre-sizes its `Vec` with `with_capacity(s.len() / 2)` so *it* never
//     reallocates, but the `String` read from the key file is built by
//     `fs::read_to_string`, which grows as it reads. `Zeroizing` wipes only the
//     final buffer, never the earlier ones the allocator has already reclaimed.
//   * Wiping reaches only the values we hold. The KDF hashers below are wiped
//     explicitly (blake3's `zeroize` feature) because they retain the master key
//     and the MAC key, but nothing can reach a copy the optimizer spilled to an
//     unnamed stack slot or left in a register.

use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use chacha20poly1305::aead::rand_core::RngCore;
use chacha20poly1305::aead::{Aead, AeadCore, KeyInit, OsRng, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};
use zeroize::{Zeroize, Zeroizing};

/// AEAD identifier written into the MANIFEST `EncryptionHeader`.
pub const AEAD_NAME: &str = "xchacha20poly1305";
/// KDF identifier written into the MANIFEST `EncryptionHeader`.
pub const KDF_NAME: &str = "blake3-derive-key";
/// XChaCha20-Poly1305 nonce width (bytes).
pub const NONCE_LEN: usize = 24;
/// Derived block-key width (bytes).
pub const KEY_LEN: usize = 32;
/// Per-generation KDF salt width (bytes).
pub const SALT_LEN: usize = 32;

/// BLAKE3 derive-key context. Versioned so a future KDF change is unambiguous.
const KDF_CONTEXT: &str = "slater generation block key v1";

/// BLAKE3 derive-key context for the manifest-authentication (MAC) subkey.
/// Distinct from [`KDF_CONTEXT`] so the MAC key and per-block keys are
/// domain-separated — neither can ever collide with the other.
const MAC_KDF_CONTEXT: &str = "slater manifest mac v1";

/// BLAKE3 derive-key context for the **per-file** block subkey (HIK-140). A third
/// domain alongside [`KDF_CONTEXT`] / [`MAC_KDF_CONTEXT`].
const FILE_KDF_CONTEXT: &str = "slater generation file key v1";

/// BLAKE3 derive-key context for the **writable layer's** key — the WAL and the L0 spill
/// segments (HIK-146). A fourth domain alongside the three above.
const DELTA_KDF_CONTEXT: &str = "slater delta key v1";

/// The associated-data scheme this build seals blocks under, recorded in the
/// MANIFEST `EncryptionHeader.aadScheme`. A generation that does not name exactly
/// this scheme is refused (see [`AadSchemeRejected`]) — there is no legacy mode, so
/// an image sealed without AAD binding fails closed rather than opening unbound.
///
/// `file-block-v1` is: a per-file subkey ([`BlockCipher::for_file`]) plus [`BlockAad`]
/// — the block's ordinal within its file, and (for a block file, whose directory is
/// plaintext) the `first_record`/`raw_len`/`rec_count` the reader is about to trust for it.
pub const AAD_SCHEME: &str = "file-block-v1";

/// Generate a fresh per-generation random salt.
pub fn random_salt() -> [u8; SALT_LEN] {
    // `from_fn` rather than a `[0u8; N]` literal: both produce a zeroed buffer the
    // OS RNG immediately overwrites, but the literal form is a constant array that
    // static analysis (CodeQL rust/hard-coded-cryptographic-value) mistakes for a
    // hard-coded salt. There is no such thing as a "hard-coded" value here.
    let mut salt: [u8; SALT_LEN] = core::array::from_fn(|_| 0);
    OsRng.fill_bytes(&mut salt);
    salt
}

/// Derive the 32-byte per-generation block key from the runtime master key and
/// the generation's salt via `BLAKE3::derive_key`.
///
/// The subkey is returned in a [`Zeroizing`] so it is wiped when the caller drops
/// it; deref gives `&[u8; KEY_LEN]` so call sites are otherwise unchanged.
///
/// **`salt` must be exactly [`SALT_LEN`] bytes**, and the type says so. The hash
/// absorbs `master_key ‖ salt` with no length prefix — unlike its siblings
/// [`derive_delta_key`], which prefixes, and [`derive_file_key`], whose leading
/// input is a fixed-width 32-byte key — so with a variable-length salt the pair
/// would be ambiguous: `("ab", "c")` and `("a", "bc")` absorb identical bytes and
/// yield identical keys. Pinning the salt's width makes the split unambiguous
/// (the master key is everything before the last [`SALT_LEN`] bytes) without
/// changing a single derived key, so no image needs rebuilding for it. A
/// length-prefix would have been the other fix and would have invalidated every
/// encrypted image on disk.
pub fn derive_key(master_key: &[u8], salt: &[u8; SALT_LEN]) -> Zeroizing<[u8; KEY_LEN]> {
    let mut h = blake3::Hasher::new_derive_key(KDF_CONTEXT);
    h.update(master_key);
    h.update(salt);
    let mut out = Zeroizing::new([0u8; KEY_LEN]);
    let mut xof = h.finalize_xof();
    xof.fill(&mut *out);
    // The hasher's block buffer still holds the master key verbatim (it is shorter
    // than one 64-byte block), and the XOF reader can regenerate the subkey at will.
    // Wiping only `out` would leave both a frame away, so wipe them too.
    xof.zeroize();
    h.zeroize();
    out
}

/// Derive the 32-byte manifest-MAC key from the runtime master key. Unlike the
/// per-generation block key this is **not** salted: it binds the manifest to the
/// operator's master key only, and the per-generation salt already lives inside
/// the (MAC-covered) encryption header. Salt-free keeps the key reproducible at
/// verify time from the master key alone. Domain-separated from [`derive_key`] by
/// its KDF context.
///
/// Wiped on drop via [`Zeroizing`], exactly like [`derive_key`].
pub fn derive_manifest_mac_key(master_key: &[u8]) -> Zeroizing<[u8; KEY_LEN]> {
    let mut h = blake3::Hasher::new_derive_key(MAC_KDF_CONTEXT);
    h.update(master_key);
    let mut out = Zeroizing::new([0u8; KEY_LEN]);
    let mut xof = h.finalize_xof();
    xof.fill(&mut *out);
    xof.zeroize();
    h.zeroize();
    out
}

/// Derive the 32-byte **writable-layer** key for one graph's delta — the WAL segments and
/// the L0 spill segments (HIK-146).
///
/// # Why there is no salt here
///
/// A generation's block key is salted because a generation owns a MANIFEST to record the
/// salt in, beside the data it seals (the owner rule: one salt per *artifact*, in that
/// artifact's own manifest). The delta has **no manifest**: a WAL segment is created,
/// appended to and fsynced on the write path, and inventing a salt for it would mean a
/// second piece of state to write, fsync, ship and keep in step with the segments — for no
/// gain, since a salt is not secret and buys only cross-generation key separation. So the
/// delta key is derived from the master key alone, domain-separated from
/// [`derive_key`] / [`derive_manifest_mac_key`] / [`derive_file_key`] by its KDF context.
///
/// # Why the graph name *is* in the preimage
///
/// It is identity, not salt state — exactly HIK-140's per-file subkey reasoning one level
/// up. Without it, one master key gives every graph the same delta key, so a WAL segment
/// lifted out of graph `a`'s directory and dropped into graph `b`'s (same segment number)
/// decrypts and replays: `b` silently acquires `a`'s writes. With it, that fails closed at
/// the first frame.
///
/// The master key is operator-supplied and variable-length and the graph name is
/// variable-length, so a bare concatenation would be ambiguous (`master="ab", graph="c"`
/// and `master="a", graph="bc"` would collide). The preimage length-prefixes the master
/// key: `LE64(master.len()) ‖ master ‖ graph`.
///
/// The consequence to know: on a keyed deployment, **renaming a graph orphans its live
/// delta** — the WAL and L0 segments under the old name no longer open, and the graph comes
/// up on its core alone. The core is unaffected (its key is salt-derived, not name-derived).
/// Consolidate before renaming.
///
/// Wiped on drop via [`Zeroizing`], and the hasher/XOF wiped explicitly, like [`derive_key`].
pub fn derive_delta_key(master_key: &[u8], graph: &str) -> Zeroizing<[u8; KEY_LEN]> {
    let mut h = blake3::Hasher::new_derive_key(DELTA_KDF_CONTEXT);
    h.update(&(master_key.len() as u64).to_le_bytes());
    h.update(master_key);
    h.update(graph.as_bytes());
    let mut out = Zeroizing::new([0u8; KEY_LEN]);
    let mut xof = h.finalize_xof();
    xof.fill(&mut *out);
    xof.zeroize();
    h.zeroize();
    out
}

/// The writable layer's cipher for one graph: [`derive_delta_key`] wrapped in a
/// [`BlockCipher`], so the delta's artifacts reuse HIK-140's per-file subkey
/// ([`BlockCipher::for_file`]) and [`BlockAad`] binding unchanged.
pub fn delta_cipher(master_key: &[u8], graph: &str) -> BlockCipher {
    BlockCipher::from_key(&derive_delta_key(master_key, graph))
}

/// Which kind of document a MAC preimage is for — the domain-separation namespace.
///
/// A closed enum rather than a `&str` **deliberately**: the domain is the one part of the
/// preimage that must never be influenced by data. If it were a free string, a future
/// caller could pass a value derived from a document and craft one containing the framing
/// delimiters, shifting the tag/body boundary and colliding two different documents onto
/// one preimage. There is no way to express that here.
///
/// A new variant is a **new** MAC namespace: adding one can never make an existing
/// document verify under the wrong kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MacDomain {
    /// A generation `MANIFEST.json` ([`crate::manifest::Manifest`]).
    Manifest,
    /// A core segment's `SEGMENT.json` ([`crate::segmanifest::SegmentManifest`]).
    SegmentManifest,
    /// A generation-set pointer, `sets/<uuid>.json`
    /// ([`crate::setmanifest::SetManifest`]) — the document that authenticates the
    /// *composition* (which base, which segments), as opposed to the parts (HIK-144).
    SetManifest,
    /// A carried vector-graph artifact's `VECIDX.json`
    /// ([`crate::vecmanifest::VectorIndexManifest`]) — the salt-bearing manifest that
    /// travels with a `.vamana` carried by reference through a consolidation (HIK-145).
    VectorIndexManifest,
}

impl MacDomain {
    /// The stable on-the-wire label. Never contains the framing delimiter (NUL), which is
    /// what makes the tag unambiguous; the compiler guarantees it here because these are
    /// the only two values that exist.
    pub const fn as_str(self) -> &'static str {
        match self {
            MacDomain::Manifest => "slater.manifest",
            MacDomain::SegmentManifest => "slater.segment-manifest",
            MacDomain::SetManifest => "slater.set-manifest",
            MacDomain::VectorIndexManifest => "slater.vector-index-manifest",
        }
    }
}

/// Frame `body` into the MAC preimage for `domain`:
///
/// ```text
/// "<domain>.mac.v<FORMAT_VERSION>" || 0x00 || (body.len() as u64, LE) || body
/// ```
///
/// Three properties, in the order they matter:
///
/// * **Domain separation.** The tag is a *fixed* prefix chosen from a closed set
///   ([`MacDomain`]) — never from the document — so nothing in `body` can shift the
///   boundary or forge another domain's framing. A generation manifest and a segment
///   manifest are separate namespaces and can never cross-verify.
/// * **Version binding.** The version comes from [`crate::FORMAT_VERSION`], never a
///   hand-maintained `"v1"` string, so the MAC scheme cannot silently drift from the
///   on-disk format version. A format bump already forces a rebuild, so re-MACing with it
///   is free.
/// * **Unambiguous concatenation.** The `u64` length prefix means the body's extent is
///   stated, not inferred from "everything after the tag" — so no future field appended
///   *after* the body could be traded against body bytes to produce a second document
///   with the same preimage.
///
/// The `0x00` is the tag/length delimiter; no [`MacDomain`] label contains one.
pub fn mac_preimage(domain: MacDomain, body: &[u8]) -> Vec<u8> {
    let tag = format!("{}.mac.v{}", domain.as_str(), crate::FORMAT_VERSION);
    let mut out = Vec::with_capacity(tag.len() + 1 + 8 + body.len());
    out.extend_from_slice(tag.as_bytes());
    out.push(0);
    out.extend_from_slice(&(body.len() as u64).to_le_bytes());
    out.extend_from_slice(body);
    out
}

/// Compute a keyed-BLAKE3 MAC over `msg` and hex-encode it. The key is the
/// 32-byte subkey from [`derive_manifest_mac_key`].
///
/// Spelled out as a `Hasher` rather than the one-shot `blake3::keyed_hash` so the
/// hasher — which holds the MAC key verbatim in its key words — can be wiped after
/// use; the one-shot's hasher is a local we cannot reach.
pub fn manifest_mac(key: &[u8; KEY_LEN], msg: &[u8]) -> String {
    let mut h = blake3::Hasher::new_keyed(key);
    h.update(msg);
    let mac = hex_encode(h.finalize().as_bytes());
    h.zeroize();
    mac
}

/// A MAC-sealed document: a generation `MANIFEST.json`, a segment's `SEGMENT.json`, or a
/// set manifest. Implementing it is what buys a type the **single** implementation of
/// sealing, verification and the require-a-MAC-when-keyed policy below — HIK-144 exists
/// because that policy had been written out twice (once in the server, not at all on the
/// CLI path) and the two copies disagreed.
///
/// A type supplies only what is genuinely its own: its MAC namespace, the label a refusal
/// names it by, and its canonical body (itself, serialised with `mac` cleared).
pub trait MacSealed {
    /// This document's MAC namespace. Distinct per kind, so two kinds can never
    /// cross-verify under one master key.
    const DOMAIN: MacDomain;
    /// How a refusal names this document to an operator (`"MANIFEST.json"`, …).
    const SUBJECT: &'static str;

    /// The stored MAC, or `None` for an unsealed (plaintext-deployment) document.
    fn stored_mac(&self) -> Option<&str>;
    /// Install a freshly computed MAC.
    fn set_mac(&mut self, mac: Option<String>);
    /// The canonical bytes to MAC: this document serialised with `mac` cleared. The body
    /// only — [`mac_message`] adds the domain/version framing.
    fn mac_body(&self) -> Result<Vec<u8>>;
}

/// The full framed preimage for a sealed document: its body under its own domain tag.
pub fn mac_message<T: MacSealed>(doc: &T) -> Result<Vec<u8>> {
    Ok(mac_preimage(T::DOMAIN, &doc.mac_body()?))
}

/// Compute the keyed-BLAKE3 MAC under the master-key-derived subkey and store it.
/// Call **last**, after every other field is final.
pub fn seal<T: MacSealed>(doc: &mut T, master_key: &[u8]) -> Result<()> {
    let key = derive_manifest_mac_key(master_key);
    let mac = manifest_mac(&key, &mac_message(doc)?);
    doc.set_mac(Some(mac));
    Ok(())
}

/// Recompute the MAC and compare it to the stored one. Errors — typed
/// ([`MacRejected`]) — when absent or when it does not match.
pub fn verify<T: MacSealed>(doc: &T, master_key: &[u8]) -> Result<()> {
    let stored = doc.stored_mac().ok_or(MacRejected::Missing {
        subject: T::SUBJECT,
    })?;
    let key = derive_manifest_mac_key(master_key);
    let computed = manifest_mac(&key, &mac_message(doc)?);
    // Constant-time compare: the MAC is public data and a forgery attempt would have to
    // survive `verify` to matter, but there is no reason to leak the prefix length.
    if !constant_time_eq(computed.as_bytes(), stored.as_bytes()) {
        return Err(MacRejected::Mismatch {
            subject: T::SUBJECT,
        }
        .into());
    }
    Ok(())
}

/// **The** at-rest authentication policy, in one place, for every document kind and every
/// caller (HIK-144).
///
/// * No master key configured — a plaintext deployment. Nothing to verify; the image is
///   guarded by the copy-completeness hash alone (`THREAT_MODEL.md`).
/// * A master key configured — the document **must** carry a MAC and it must verify.
///   Not a policy knob by design: a MAC-less document under a key is either a strip
///   attack or a substituted plaintext image, and there is no legitimate
///   keyed-but-unauthenticated deployment, so there is no flag an attacker (or a
///   mistaken operator) could flip to reopen the downgrade. Plaintext deployments
///   simply configure no key.
pub fn authenticate<T: MacSealed>(doc: &T, master_key: Option<&[u8]>) -> Result<()> {
    match master_key {
        None => Ok(()),
        Some(key) => verify(doc, key),
    }
}

/// A sealed document that did not authenticate. A **type**, not a message: callers branch
/// on `downcast_ref::<MacRejected>()`, never on the text (CONTRIBUTING.md).
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum MacRejected {
    /// No MAC at all, under a configured master key — the strip downgrade.
    #[error(
        "{subject} carries no MAC but a master key is configured — refusing to open an \
         unauthenticated image; rebuild it with the key (or remove the key for an \
         all-plaintext deployment)"
    )]
    Missing { subject: &'static str },
    /// A MAC that does not match the document — a tampered or substituted document, or
    /// the wrong master key.
    #[error("{subject} MAC mismatch — refusing to open a tampered or substituted image")]
    Mismatch { subject: &'static str },
}

/// Byte-string equality whose running time does not depend on *where* the first
/// difference falls (the length is not secret, so an early return on it is fine).
/// Hand-rolled rather than pulling in a dependency: the fold has no data-dependent
/// branch, so there is nothing for a timing side channel to observe about the prefix of
/// a candidate MAC — which is what would otherwise let a forgery be searched byte by byte.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Lower-case hex-encode bytes (for the MANIFEST salt field).
pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

/// Decode a manifest's `saltHex` into a fixed-width [`SALT_LEN`] salt.
///
/// The width is not cosmetic: [`derive_key`] absorbs `master_key ‖ salt` with no
/// length prefix, so a variable-width salt would make the pair ambiguous — see
/// its doc comment. Every sealed document's salt must therefore come through
/// here rather than through bare [`hex_decode`], which cannot enforce it.
///
/// `what` names the document in the error, since a wrong-width salt reaches this
/// from an on-disk manifest an operator has to go and look at.
pub fn hex_decode_salt(s: &str, what: &str) -> Result<[u8; SALT_LEN]> {
    let bytes = hex_decode(s).with_context(|| format!("decode the encryption salt of {what}"))?;
    <[u8; SALT_LEN]>::try_from(bytes.as_slice()).map_err(|_| {
        anyhow!(
            "{what} declares a {}-byte encryption salt, but this build derives keys from a \
             {SALT_LEN}-byte salt; the image is malformed or was written by another tool",
            bytes.len()
        )
    })
}

/// Decode a lower/upper-case hex string into bytes. A clear error (not a panic)
/// on an odd length or a non-hex digit — keys and salts arrive from operators.
///
/// For a manifest salt use [`hex_decode_salt`], which also pins the width
/// [`derive_key`] depends on.
pub fn hex_decode(s: &str) -> Result<Vec<u8>> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        bail!("hex string has an odd number of digits");
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char)
            .to_digit(16)
            .ok_or_else(|| anyhow::anyhow!("invalid hex digit {:?}", pair[0] as char))?;
        let lo = (pair[1] as char)
            .to_digit(16)
            .ok_or_else(|| anyhow::anyhow!("invalid hex digit {:?}", pair[1] as char))?;
        out.push(((hi << 4) | lo) as u8);
    }
    Ok(out)
}

/// Derive a **per-file** block subkey from the per-generation key and the file's
/// store-relative name (HIK-140): `BLAKE3::derive_key(FILE_KDF_CONTEXT, gen_key ‖ name)`.
///
/// The name is fed as its raw bytes with no separator, which is unambiguous here
/// because the generation key is fixed-width (32 bytes) and leads.
///
/// Wiped on drop via [`Zeroizing`], and the hasher/XOF — which retain the generation
/// key verbatim — are wiped explicitly, exactly like [`derive_key`].
fn derive_file_key(gen_key: &[u8; KEY_LEN], name: &str) -> Zeroizing<[u8; KEY_LEN]> {
    let mut h = blake3::Hasher::new_derive_key(FILE_KDF_CONTEXT);
    h.update(gen_key);
    h.update(name.as_bytes());
    let mut out = Zeroizing::new([0u8; KEY_LEN]);
    let mut xof = h.finalize_xof();
    xof.fill(&mut *out);
    xof.zeroize();
    h.zeroize();
    out
}

/// A per-generation block key. It **cannot seal or open anything**: the only thing it
/// does is derive a [`FileCipher`] for one named file (HIK-140). Splitting the types
/// this way is what makes "the writer and the reader bound this block to different
/// files" a compile error at every call site rather than a silent runtime mismatch.
///
/// Cheap to clone-derive from (one BLAKE3 compression), so one `FileCipher` per file is
/// the intended usage.
pub struct BlockCipher {
    /// The per-generation subkey. Held (rather than folded straight into an AEAD) so
    /// [`for_file`](BlockCipher::for_file) can derive from it; wiped on drop.
    key: Zeroizing<[u8; KEY_LEN]>,
}

impl BlockCipher {
    /// Build a cipher from an already-derived 32-byte block key.
    pub fn from_key(key: &[u8; KEY_LEN]) -> Self {
        Self {
            key: Zeroizing::new(*key),
        }
    }

    /// Derive the per-generation key from a runtime master key + salt and build
    /// the cipher.
    pub fn from_master(master_key: &[u8], salt: &[u8; SALT_LEN]) -> Self {
        Self::from_key(&derive_key(master_key, salt))
    }

    /// The cipher for one file of this generation, named by its **store-relative**
    /// name inside the generation/segment directory (`node_props.blk`,
    /// `range/title.isam`, `vector/Doc.embedding.pq`, …). Writer and reader must pass
    /// byte-identical names; a mismatch fails closed at the first block read.
    pub fn for_file(&self, name: &str) -> FileCipher {
        FileCipher {
            aead: XChaCha20Poly1305::new(Key::from_slice(&*derive_file_key(&self.key, name))),
        }
    }

    /// A fresh random nonce for the next block to be sealed.
    pub fn random_nonce() -> [u8; NONCE_LEN] {
        // `generate_nonce` draws straight from the OS RNG and returns the bytes, so
        // there is no zeroed `[0u8; N]` buffer — and thus no constant array literal
        // for static analysis to mistake for a hard-coded nonce.
        XChaCha20Poly1305::generate_nonce(&mut OsRng).into()
    }
}

/// The cipher for one file of one generation — the only thing that can seal or open a
/// block. Every seal additionally binds the block's **ordinal** within that file as
/// associated data, so a sealed block cannot be moved to another offset, another
/// ordinal, or another file and still verify (HIK-140).
///
/// Holds no per-block state, so a single instance is shared (behind an `Arc`) across
/// every reader and writer of that one file.
pub struct FileCipher {
    aead: XChaCha20Poly1305,
}

/// Reserved block ordinal for a container's single out-of-band header block — the ISAM
/// top level. Distinct from every leaf ordinal (a file would need 2^64 blocks to reach
/// it), so a leaf can never be presented as the top level.
pub const HEADER_ORDINAL: u64 = u64::MAX;

/// What a block is sealed *as*: where it sits, and what the container's index claims about
/// it. The file identity is already in the key, so this carries only the per-block part.
///
/// `first_record`/`rec_count`/`raw_len` are here because a block file's directory is
/// **plaintext and outside the AEAD**, and the reader derives its global-record-index →
/// `(block, slot)` mapping from it: `block_start` is the prefix sum of `rec_count`, and
/// `locate` binary-searches that. Binding the ordinal alone does **not** close it — a
/// forged `rec_count` on block *i* does not make the reader open block *i*, it silently
/// redirects the lookup to block *i+1*, which then opens perfectly well at its own row.
/// Binding each block's own *global first record* is what refuses that: the redirected
/// block is asked for at a start it was not sealed at.
///
/// An ISAM index needs none of it: its per-block `raw_len` and location live *inside* the
/// sealed top level, so they are already authenticated, and its blocks carry no global
/// record index. Those use [`BlockAad::position_only`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockAad {
    pub ordinal: u64,
    /// Global index of this block's first record — `block_start[ordinal]`.
    pub first_record: u64,
    pub raw_len: u32,
    pub rec_count: u32,
}

impl BlockAad {
    /// A block-file block: ordinal plus the directory row the reader will trust.
    pub fn block(ordinal: usize, first_record: u64, raw_len: u32, rec_count: u32) -> Self {
        Self {
            ordinal: ordinal as u64,
            first_record,
            raw_len,
            rec_count,
        }
    }

    /// A block whose container authenticates its own index (the ISAM leaf/top levels):
    /// position alone.
    pub fn position_only(ordinal: u64) -> Self {
        Self {
            ordinal,
            first_record: 0,
            raw_len: 0,
            rec_count: 0,
        }
    }

    fn bytes(&self) -> [u8; 24] {
        let mut out = [0u8; 24];
        out[0..8].copy_from_slice(&self.ordinal.to_le_bytes());
        out[8..16].copy_from_slice(&self.first_record.to_le_bytes());
        out[16..20].copy_from_slice(&self.raw_len.to_le_bytes());
        out[20..24].copy_from_slice(&self.rec_count.to_le_bytes());
        out
    }
}

impl FileCipher {
    /// Seal a (compressed) block that lives at `aad.ordinal` in this file. The returned
    /// ciphertext is `plaintext.len()` + the 16-byte Poly1305 tag — the AAD is
    /// authenticated, not stored, so nothing on disk grows.
    pub fn seal(
        &self,
        aad: BlockAad,
        nonce: &[u8; NONCE_LEN],
        plaintext: &[u8],
    ) -> Result<Vec<u8>> {
        let aad = aad.bytes();
        self.aead
            .encrypt(
                XNonce::from_slice(nonce),
                Payload {
                    msg: plaintext,
                    aad: &aad,
                },
            )
            .map_err(|_| anyhow::anyhow!("AEAD encryption failed"))
    }

    /// Open a sealed block claimed to live at `aad.ordinal` in this file, under the index
    /// row `aad` the container is about to trust. Fails with a
    /// typed error — never a panic or garbage — when the key is wrong, the block was
    /// tampered with, or the block was sealed for a different file or ordinal.
    pub fn open(
        &self,
        aad: BlockAad,
        nonce: &[u8; NONCE_LEN],
        ciphertext: &[u8],
    ) -> Result<Vec<u8>> {
        let aad = aad.bytes();
        self.aead
            .decrypt(
                XNonce::from_slice(nonce),
                Payload {
                    msg: ciphertext,
                    aad: &aad,
                },
            )
            .map_err(|_| AeadRejected::TagMismatch.into())
    }
}

/// Seal one standalone payload that is **not** part of a block file — a whole small
/// artifact written in one shot (a WAL frame, a consolidation dump's `meta.json`, a
/// vector-carry sidecar). The nonce is *stored* ahead of the ciphertext, because there is
/// no block directory to hold it:
///
/// ```text
/// nonce(24) ‖ ciphertext(payload ‖ 16-byte tag)
/// ```
///
/// `ordinal` is authenticated, not stored — the payload's position within whatever
/// sequence the caller owns ([`BlockAad::position_only`]), or `0` for an artifact that is a
/// single blob. File identity is already in the [`FileCipher`]'s subkey, so a payload
/// cannot be moved to another artifact, or to another position within one, and still open.
pub fn seal_blob(cipher: &FileCipher, ordinal: u64, payload: &[u8]) -> Result<Vec<u8>> {
    let nonce = BlockCipher::random_nonce();
    let ct = cipher.seal(BlockAad::position_only(ordinal), &nonce, payload)?;
    let mut out = Vec::with_capacity(NONCE_LEN + ct.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&ct);
    Ok(out)
}

/// The inverse of [`seal_blob`]: open a stored payload claimed to sit at `ordinal`. Fails
/// with a typed [`AeadRejected::TagMismatch`] for a wrong key, a tampered payload, or one
/// lifted from another ordinal or another artifact.
pub fn open_blob(cipher: &FileCipher, ordinal: u64, stored: &[u8]) -> Result<Vec<u8>> {
    if stored.len() < NONCE_LEN {
        bail!("sealed payload is shorter than its {NONCE_LEN}-byte nonce");
    }
    let (nonce, ct) = stored.split_at(NONCE_LEN);
    let nonce: [u8; NONCE_LEN] = nonce.try_into().expect("split at NONCE_LEN");
    cipher.open(BlockAad::position_only(ordinal), &nonce, ct)
}

/// An AEAD open that did not verify. A **type**, not a message: the read paths that
/// distinguish "this block is not the block that was sealed here" from "this block
/// decoded but its contents are malformed" branch on `downcast_ref::<AeadRejected>()`,
/// never on the text (CONTRIBUTING.md).
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AeadRejected {
    /// The Poly1305 tag did not verify: a wrong key, a corrupt/tampered block, or a
    /// block that was sealed under a different file or at a different block ordinal.
    #[error(
        "AEAD decryption failed: wrong key, corrupt/tampered block, or a block sealed \
         for a different file or block ordinal"
    )]
    TagMismatch,
    /// A container opened **with** a key turned out to be plaintext.
    ///
    /// A reader decides encrypted-ness from the file's own magic, so without this it
    /// would simply discard the key it was handed and read the file in the clear. Under
    /// a configured key that is never legitimate: a keyed build seals every file it
    /// writes, so an unsealed one in an encrypted image is a substitution. It is the
    /// downgrade that would otherwise let anyone with write access to the data
    /// directory replace a sealed block file with bytes of their own and have the AEAD
    /// never engage — invisible to the manifest MAC, which authenticates the per-file
    /// hashes but does not compare them, and to `verifyIntegrity: false`, which is what
    /// turns that comparison off.
    #[error(
        "{subject} is not sealed, but a master key is configured — a keyed build seals \
         every file, so an unsealed one is a substituted or downgraded image, not a \
         legitimate plaintext file"
    )]
    Unsealed { subject: &'static str },
    /// A sealed artifact opened with **no** key configured — the mirror of
    /// [`Unsealed`](Self::Unsealed).
    ///
    /// For a block file this is caught at open by the magic; for a one-shot artifact
    /// ([`seal_blob`]) the caller checks its own magic and raises this. Typed for the same
    /// reason: an operator who has lost the key needs to be told that, not handed a parse
    /// error from whatever the ciphertext failed to decode as.
    #[error(
        "{subject} is sealed at rest but no master key is configured — supply the key it \
         was written under"
    )]
    KeyRequired { subject: &'static str },
}

/// An encrypted image whose `aadScheme` this build does not implement. A **type**, so
/// the server can tell "rebuild this image" apart from every other open failure.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error(
    "encrypted image declares aadScheme {got:?}, but this build seals blocks under \
     {AAD_SCHEME:?}; the image predates per-file/per-ordinal AEAD binding and must be \
     rebuilt (it cannot be opened safely)"
)]
pub struct AadSchemeRejected {
    pub got: String,
}

/// Bind an optional generation cipher to one named file (HIK-140). The idiom at every
/// reader/writer construction site: `file_cipher(&cipher, "node_props.blk")`.
///
/// `name` must be the file's **store-relative** name inside the generation or segment
/// directory (`node_props.blk`, `range/title.isam`, `vector/Doc.embedding.pq`, …), and
/// must be byte-identical on the writing and the reading side.
pub fn file_cipher(cipher: &Option<Arc<BlockCipher>>, name: &str) -> Option<Arc<FileCipher>> {
    cipher.as_ref().map(|c| Arc::new(c.for_file(name)))
}

/// Refuse an encryption header whose AAD scheme is not the one this build seals under.
pub fn check_aad_scheme(got: &str) -> Result<()> {
    if got == AAD_SCHEME {
        Ok(())
    } else {
        Err(AadSchemeRejected {
            got: got.to_string(),
        }
        .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_roundtrips_and_rejects_garbage() {
        let bytes = [0x00u8, 0x0f, 0xa5, 0xff, 0x10];
        let hex = hex_encode(&bytes);
        assert_eq!(hex, "000fa5ff10");
        assert_eq!(hex_decode(&hex).unwrap(), bytes);
        assert_eq!(hex_decode("  000FA5FF10 ").unwrap(), bytes); // trims + upper-case
        assert!(hex_decode("abc").is_err()); // odd length
        assert!(hex_decode("zz").is_err()); // non-hex
    }

    /// HIK-146: the delta key is domain-separated from every other subkey, bound to the
    /// graph, and its preimage is unambiguous despite two variable-length inputs.
    #[test]
    fn delta_key_is_domain_separated_graph_bound_and_unambiguous() {
        let master = b"super-secret-master-key";
        assert_eq!(
            *derive_delta_key(master, "g"),
            *derive_delta_key(master, "g")
        );
        assert_ne!(
            *derive_delta_key(master, "g"),
            *derive_delta_key(master, "h")
        );
        assert_ne!(
            *derive_delta_key(master, "g"),
            *derive_delta_key(b"other-master", "g")
        );
        // Domain separation from the other three KDF contexts, under the same master key.
        assert_ne!(
            *derive_delta_key(master, ""),
            *derive_manifest_mac_key(master)
        );
        assert_ne!(
            *derive_delta_key(master, ""),
            *derive_key(master, &[0u8; SALT_LEN])
        );
        // Unambiguous concatenation: splitting the same bytes differently between the
        // master key and the graph name must not collide.
        assert_ne!(*derive_delta_key(b"ab", "c"), *derive_delta_key(b"a", "bc"));
    }

    #[test]
    fn derive_key_is_deterministic_and_salt_sensitive() {
        let master = b"super-secret-master-key";
        let salt_a = [1u8; SALT_LEN];
        let salt_b = [2u8; SALT_LEN];
        let k1 = derive_key(master, &salt_a);
        let k2 = derive_key(master, &salt_a);
        let k3 = derive_key(master, &salt_b);
        assert_eq!(k1, k2, "same master + salt derives the same key");
        assert_ne!(k1, k3, "a different salt derives a different key");
        // A different master key also diverges.
        assert_ne!(k1, derive_key(b"other-master-key", &salt_a));
    }

    /// `derive_key` absorbs `master_key ‖ salt` with no length prefix, so the split is
    /// only unambiguous while the salt has a fixed width — `("ab", "c")` and
    /// `("a", "bc")` would otherwise derive the same key, which is the ambiguity
    /// `derive_delta_key` length-prefixes to avoid.
    ///
    /// The type now carries that (`&[u8; SALT_LEN]`), so the collision is
    /// unconstructible in Rust and this pins the remaining gap: the salt arriving as
    /// *hex text* from an on-disk manifest, which nothing checked the width of.
    #[test]
    fn a_salt_of_the_wrong_width_is_refused_at_decode() {
        let good = hex_encode(&[7u8; SALT_LEN]);
        assert_eq!(
            hex_decode_salt(&good, "the fixture").unwrap(),
            [7u8; SALT_LEN]
        );

        for bad in [
            hex_encode(&[7u8; SALT_LEN - 1]),
            hex_encode(&[7u8; SALT_LEN + 1]),
            String::new(),
        ] {
            let err = hex_decode_salt(&bad, "the fixture").expect_err("wrong width must refuse");
            let msg = format!("{err:#}");
            assert!(
                msg.contains("encryption salt") && msg.contains("the fixture"),
                "the refusal must name the document and what is wrong: {msg}"
            );
        }
    }

    /// HIK-142: the preimage framing is a versioned domain tag, a NUL, the body length,
    /// then the body — and the tag's version tracks `FORMAT_VERSION` rather than a
    /// hand-maintained scheme string.
    #[test]
    fn mac_preimage_frames_the_body_unambiguously() {
        let body = b"{\"a\":1}";
        let pre = mac_preimage(MacDomain::Manifest, body);
        let tag = format!("slater.manifest.mac.v{}", crate::FORMAT_VERSION);
        assert!(pre.starts_with(tag.as_bytes()));
        assert_eq!(pre[tag.len()], 0, "NUL delimits the tag");
        let len = u64::from_le_bytes(pre[tag.len() + 1..tag.len() + 9].try_into().unwrap());
        assert_eq!(len as usize, body.len());
        assert_eq!(&pre[tag.len() + 9..], body);

        // The two domains are separate namespaces, so the same body frames differently —
        // a SEGMENT.json can never be replayed as a MANIFEST.json.
        assert_ne!(pre, mac_preimage(MacDomain::SegmentManifest, body));
        assert_ne!(
            MacDomain::Manifest.as_str(),
            MacDomain::SegmentManifest.as_str()
        );
        for d in [MacDomain::Manifest, MacDomain::SegmentManifest] {
            assert!(
                !d.as_str().contains('\0'),
                "a domain label must not hold NUL"
            );
        }
    }

    #[test]
    fn manifest_mac_key_is_deterministic_and_domain_separated() {
        let master = b"super-secret-master-key";
        let k1 = derive_manifest_mac_key(master);
        let k2 = derive_manifest_mac_key(master);
        assert_eq!(k1, k2, "same master derives the same MAC key");
        assert_ne!(
            k1,
            derive_manifest_mac_key(b"other-master-key"),
            "a different master diverges"
        );
        // Domain separation: the MAC key must not equal a block key derived from
        // the same master (the block KDF also folds in a salt, but even an
        // all-zero-salt block key must differ thanks to the distinct context).
        assert_ne!(
            k1,
            derive_key(master, &[0u8; SALT_LEN]),
            "MAC key is domain-separated from the block key"
        );
    }

    #[test]
    fn manifest_mac_is_stable_and_message_sensitive() {
        let key = derive_manifest_mac_key(b"master");
        let mac = manifest_mac(&key, b"the blueprint bytes");
        assert_eq!(mac, manifest_mac(&key, b"the blueprint bytes"));
        assert_ne!(
            mac,
            manifest_mac(&key, b"the blueprint bytez"),
            "one flipped byte changes the MAC"
        );
        // A different key over the same message also diverges.
        assert_ne!(
            mac,
            manifest_mac(&derive_manifest_mac_key(b"other"), b"the blueprint bytes")
        );
    }

    #[test]
    fn encrypt_then_decrypt_roundtrips() {
        let cipher = BlockCipher::from_master(b"master", &random_salt()).for_file("node_props.blk");
        let nonce = BlockCipher::random_nonce();
        let plaintext = b"the quick brown fox compresses well well well".repeat(8);
        let aad = BlockAad::block(7, 21, plaintext.len() as u32, 3);
        let sealed = cipher.seal(aad, &nonce, &plaintext).unwrap();
        assert_eq!(
            sealed.len(),
            plaintext.len() + 16,
            "ciphertext carries a tag, and the AAD adds nothing on disk"
        );
        assert_ne!(sealed, plaintext);
        assert_eq!(cipher.open(aad, &nonce, &sealed).unwrap(), plaintext);
    }

    #[test]
    fn wrong_key_refuses_cleanly() {
        let salt = random_salt();
        let nonce = BlockCipher::random_nonce();
        let sealed = BlockCipher::from_master(b"right", &salt)
            .for_file("node_props.blk")
            .seal(BlockAad::position_only(0), &nonce, b"payload")
            .unwrap();
        let err = BlockCipher::from_master(b"wrong", &salt)
            .for_file("node_props.blk")
            .open(BlockAad::position_only(0), &nonce, &sealed)
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<AeadRejected>(),
            Some(&AeadRejected::TagMismatch)
        );
    }

    #[test]
    fn tampered_ciphertext_refuses_cleanly() {
        let cipher = BlockCipher::from_master(b"master", &random_salt()).for_file("edge_props.blk");
        let nonce = BlockCipher::random_nonce();
        let aad = BlockAad::position_only(0);
        let mut sealed = cipher.seal(aad, &nonce, b"payload bytes here").unwrap();
        sealed[0] ^= 0xff; // flip a bit
        assert!(cipher
            .open(BlockAad::position_only(0), &nonce, &sealed)
            .is_err());
    }

    /// HIK-140: a block is bound to (file, ordinal). Neither may drift.
    #[test]
    fn a_sealed_block_opens_only_at_its_own_file_and_ordinal() {
        let gen = BlockCipher::from_master(b"master", &random_salt());
        let nonce = BlockCipher::random_nonce();
        let msg = b"the block body";
        let aad = BlockAad::block(3, 3, msg.len() as u32, 1);
        let sealed = gen
            .for_file("node_props.blk")
            .seal(aad, &nonce, msg)
            .unwrap();

        // Its own (file, ordinal): opens.
        assert_eq!(
            gen.for_file("node_props.blk")
                .open(aad, &nonce, &sealed)
                .unwrap(),
            msg
        );
        // Same file, another ordinal: refused.
        assert_eq!(
            gen.for_file("node_props.blk")
                .open(BlockAad { ordinal: 4, ..aad }, &nonce, &sealed)
                .unwrap_err()
                .downcast_ref::<AeadRejected>(),
            Some(&AeadRejected::TagMismatch)
        );
        // Same ordinal, another file of the same generation: refused.
        assert_eq!(
            gen.for_file("edge_props.blk")
                .open(aad, &nonce, &sealed)
                .unwrap_err()
                .downcast_ref::<AeadRejected>(),
            Some(&AeadRejected::TagMismatch)
        );
        // The reserved header ordinal is not reachable by a leaf either.
        assert!(gen
            .for_file("node_props.blk")
            .open(
                BlockAad {
                    ordinal: HEADER_ORDINAL,
                    ..aad
                },
                &nonce,
                &sealed
            )
            .is_err());
        // …and neither may the directory row the reader is about to trust drift.
        assert!(gen
            .for_file("node_props.blk")
            .open(
                BlockAad {
                    rec_count: 2,
                    ..aad
                },
                &nonce,
                &sealed
            )
            .is_err());
        assert!(gen
            .for_file("node_props.blk")
            .open(BlockAad { raw_len: 99, ..aad }, &nonce, &sealed)
            .is_err());
        assert!(gen
            .for_file("node_props.blk")
            .open(
                BlockAad {
                    first_record: 2,
                    ..aad
                },
                &nonce,
                &sealed
            )
            .is_err());
    }

    #[test]
    fn file_key_is_deterministic_and_name_sensitive_and_domain_separated() {
        let master = b"super-secret-master-key";
        let salt = [3u8; SALT_LEN];
        let gen_key = derive_key(master, &salt);
        let k1 = derive_file_key(&gen_key, "node_props.blk");
        assert_eq!(k1, derive_file_key(&gen_key, "node_props.blk"));
        assert_ne!(k1, derive_file_key(&gen_key, "edge_props.blk"));
        // One character of the name is enough, including a prefix-only difference:
        // the fixed-width generation key leads, so no name is another's prefix-shift.
        assert_ne!(
            derive_file_key(&gen_key, "range/ab.isam"),
            derive_file_key(&gen_key, "range/a.isam")
        );
        // Domain-separated from the generation key itself and from the MAC key.
        assert_ne!(*k1, *gen_key);
        assert_ne!(*k1, *derive_manifest_mac_key(master));
    }

    #[test]
    fn aad_scheme_is_checked_by_type() {
        assert!(check_aad_scheme(AAD_SCHEME).is_ok());
        let err = check_aad_scheme("none").unwrap_err();
        assert_eq!(
            err.downcast_ref::<AadSchemeRejected>(),
            Some(&AadSchemeRejected {
                got: "none".to_string()
            })
        );
    }
}
