# Hardening

This is the human-readable index to how Slater defends itself. It summarises the
posture and points at the canonical detail in [`THREAT_MODEL.md`](../THREAT_MODEL.md)
(what is in/out of scope, and the trust boundary) and
[`SECURITY_WORKLIST.md`](../SECURITY_WORKLIST.md) (per-item status and history). Where
the two disagree with this file, they win — this page is a map, not the territory.

Slater's shape makes hardening tractable: it is a **read-only** serving engine over an
immutable, content-hashed on-disk generation, behind standard neo4j (Bolt) drivers. No
writes, no query-side mutation, a narrow message surface.

## Memory safety

- **Zero `unsafe`** in the entire workspace — unusual for code doing columnar block
  files, CSR topology, and PQ-quantised vectors. The class of memory-corruption bugs
  that dominates C/C++ database CVEs is absent by construction.

## Pre-authentication wire surface

Everything an unauthenticated peer can reach is the Bolt handshake, the chunk framing,
and the PackStream decode of `HELLO`/`LOGON`. `RUN` — and therefore the Cypher parser —
only runs *after* `LOGON`, so parser panics are post-auth and isolated (see below).

- **Bounded chunk reassembly.** The framer caps both a single reassembled message body
  and the unparsed accumulation buffer, so a peer that streams chunks forever — or
  withholds the terminating `00 00` — is disconnected rather than driving the process to
  OOM.
- **Differential body cap.** The reassembly budget is per-connection and auth-aware: it
  starts tight before `LOGON` (`server.maxPreAuthBytes`, default 64 KiB — `HELLO`/`LOGON`
  are a few hundred bytes) and ratchets up to the generous authenticated cap
  (`server.maxMessageBytes`, default 64 MiB) only on a verified `LOGON`, ratcheting back
  down on `LOGOFF`/re-auth.
- **No forged-length allocation.** PackStream list/map/struct decoders bound their
  pre-allocation by the bytes actually remaining (`n.min(remaining())`), so a 5-byte
  message claiming a ~2.5-billion element count fails fast instead of requesting
  gigabytes. (Regression test: `forged_length_headers_bail_without_huge_allocation`.)
- **Login deadline.** An unauthenticated peer must finish TLS handshake → Bolt handshake
  → `LOGON` within `server.loginTimeoutMs` (default 10 s) or be closed, defeating the
  slow-loris a byte cap alone leaves open. The deadline is armed at `accept()`, so it is a
  single budget over the *whole* pre-auth window: a peer cannot refresh its allowance by
  advancing a stage, and no gap is left between the stages to sit in. `server.idleTimeoutMs`
  adds an optional post-auth idle timeout (off by default — pooled drivers legitimately
  hold idle connections).
- **TLS handshake deadline** (`server.tlsHandshakeTimeoutMs`, default 5 s): a second,
  tighter bound on the handshake alone; whichever of the two lands first wins. It is not
  redundant. A handshake is a 2-RTT machine-to-machine exchange and has no business being
  given a window sized for a driver's `HELLO`/`LOGON` round trips — and `loginTimeoutMs`
  may legitimately be set to `0`, which must not silently un-bound it. A peer stalled
  mid-ClientHello is the worst case there is: it holds a connection slot while sitting
  *behind* every guard that lives after the handshake, so it is the one deadline that has
  to stand on its own.

## Connection-resource controls

Per-connection buffers live *outside* the cache budgets, so without these the headline
bounded-RSS guarantee held only for well-behaved clients. With them it is unconditional.

- **Global cap, applied before `accept()`** (`server.maxConnections`, default 16384):
  the listener reserves a permit before pulling a connection off the queue, so at
  capacity back-pressure lands in the kernel listen backlog (`somaxconn`) and then the OS
  refuses new SYNs — the process never accepts a descriptor it cannot service.
- **Pre-auth budget** (`server.maxPreAuthConnections`, default 4096): a smaller, separate
  cap on connections that have not yet authenticated, so a flood of anonymous sockets
  cannot starve the authenticated readers that have released their pre-auth slot. The slot
  is taken at `accept()` — *before* the TLS handshake, not after it — so a peer stalled
  mid-ClientHello is counted. (When it was taken behind the handshake, anonymous TLS
  sockets were invisible to this cap and could occupy the entire global pool: the headroom
  guarantee existed on the plaintext path and not on the TLS one.)
- **Per-source cap** (`server.maxConnectionsPerIp`, default 1024): keyed on the /32 for
  IPv4 and the /64 for IPv6 (an attacker controls a whole /64), so one source cannot
  monopolise the global pool.

All default **on but generous** — invisible to a legitimate client population, a backstop
under adversarial load. `0` disables any individual limit.

## Authentication cost controls

Password hashing is *meant* to be expensive: argon2id at ~19 MiB of scratch and tens of ms
of CPU per verify, and an unknown principal burns the **same** cost against a dummy hash so
a missing account cannot be identified by timing. An unauthenticated `LOGON` flood is
therefore a CPU/memory flood by construction, and two controls bound it.

- **Verifies run off the reactor, under a cap** (`server.maxConcurrentAuth`, default 4):
  the ACL re-read and the hash are handed to a blocking thread — never a reactor worker,
  which a handful of concurrent `LOGON`s would otherwise wedge, deafening every connection
  the server has. The cap is what keeps that from merely relocating the problem: tokio's
  blocking pool is 512 threads deep with an unbounded queue, so an uncapped flood would
  park gigabytes of argon2 scratch *and* starve query execution of the threads it runs on.
  Waiters park asynchronously (no thread, no reactor worker), bounded by the pre-auth
  connection cap, and their wait is bounded by `server.loginTimeoutMs`. Small is fine — 4
  concurrent verifies sustain ~100 logins/s.
- **Per-connection attempt cap** (`server.maxAuthFailures`, default 3): a socket that
  burns its allowance of failed `LOGON`s is closed, so it cannot keep queueing verifies for
  its whole login window; a stuffer must pay a fresh TCP + Bolt handshake every few
  guesses, and is then bounded by the per-source and pre-auth connection caps. The cap is
  per *connection*, never per account — it cannot be turned around and used to lock a
  victim's user out.

## Panic isolation

Query execution runs on `spawn_blocking`; a panic there surfaces as a `JoinError` and the
blocking-pool thread is reused, while the `accept()` loop is a separate task. A reachable
panic therefore drops a **single connection**, never the server. Combined with the fuzz
harness below, the residual risk from the remaining `unwrap()`/`expect()` sites is bounded.

That holds only if the panic doesn't outlive its query, and a lock it was holding stays
poisoned. So the serving path never unwraps a lock (an Opengrep rule checks it):

| Lock | After a panic |
|---|---|
| A graph's served generation, `USE` selections, client dialects, per-IP connection counts | Used as it is: each change is one step |
| Degree column slots | Used as it is: a slot and the byte counter change together, with nothing between that can fail |
| Block cache, decoded ISAM block cache | The shard is emptied, and its blocks are read again |
| Disk cache index | Rebuilt from its list of files, so none is left on disk unaccounted for |

## Fuzzing & CI

A cargo-fuzz harness (`fuzz/`) carries three targets — the Cypher parser, the PackStream
value decoder, and the Bolt chunk-framing decoder — gated on tagged builds in CI (a crash
blocks the release). It found and closed the pre-auth allocation OOM noted above.

## At-rest & integrity

- **At-rest encryption:** XChaCha20-Poly1305 AEAD over block data.
- **Integrity on open:** BLAKE3 per-block checksums re-verified when a generation opens,
  so a half-copied / corrupt image (e.g. an interrupted NFS copy) is refused, not served.
- **Manifest authentication:** a keyed server unconditionally refuses a MAC-less
  generation (the strip downgrade has no off switch).
- **ACL stamp:** the served generation's `aclBlake3` stamp is enforced on every
  hot-reload; an out-of-band edit to `acl.json` whose digest no longer matches is refused
  and the last-good ACL kept. The legitimate path to change access is to rebuild and
  publish a stamped generation. (`requireAclStamp`, default on.)
- **Key-location tripwire:** the server refuses to start if the at-rest key file resolves
  inside the (attacker-writable) `dataBackend.fs.dir`.

See `THREAT_MODEL.md` "Trust boundary" for what these protections assume.

## Query-level DoS budgets

Even an authenticated reader is bounded per query: `query.maxRows` (row cap),
`query.timeoutMs` (wall-clock deadline), `query.maxIntermediate` (cumulative budget on
**retained** intermediate elements — the memory/OOM guard, and the only budget the
server-wide `query.maxIntermediateGlobal` aggregate tracks), `query.maxScan` (cumulative
budget on **transient** count-pushdown walk work — these retain ~O(1) memory, so it is a
runaway-*work* backstop with `timeoutMs` the real governor, and is memory-safe to set
high), a dedicated `range()` element guard, and bounded (length- and automaton-size-capped)
regex compilation for user-supplied patterns. The retained/transient split is why a
`RETURN count(*)` over a deep multi-hop expansion (memory-flat under count-pushdown) is
governed by `maxScan`, not the tight `maxIntermediate` — see the knee sweep in
`perf/PERF_CURRENT_STATUS.md`.

## Deployment posture (network is the primary control)

Slater is a read replica handle and should not be internet-facing. The first line of
defence is the network, not the binary:

1. **Bind privately** and restrict source ranges at the network layer (security groups /
   NetworkPolicy).
2. **Front it with a connection-limiting L4 proxy** — HAProxy `maxconn` + a per-source
   `stick-table`, or nftables `connlimit` + `hashlimit`. This sits before the file
   descriptor is handed to the process, so it is harder to evade than anything app-level.
3. **Use TLS** (`tls.cert` / `tls.key`) for anything beyond loopback.

The in-binary limits above are defence-in-depth so the guarantees hold even when the proxy
is forgotten — not a substitute for the network controls.
