# Contributing (for Claude purposes only)

## General

This file is intended to tell claude what rules it needs to follow when authoring. 

As much as any human interest is appreciated, I'd really prefer not to accept contributions on this 
repository. My purpose in sharing it at all is simply transparency and openness about how i work, and 
since doing pull request reviews is my least favourite (but necessary) part of the job I won't be 
doing any on a project that is primarily aimed at my enjoyment and acting as an entry on my CV. 

If you like it and want to change it, please feel free to fork and modify (please rename it if you plan to 
share it yourself), but mostly please don't submit pull requests. Thanks in advance for your understanding.

## Error handling — typed errors, never string matching

When code **branches on why an operation failed** — classifying an error to pick a
status code, reword a message, retry, or fall back — match on a **typed error**, never
on the text of an error message.

```rust
// NO — brittle: a message reword silently breaks the classification, and the same
// wording can arise from unrelated causes.
if e.to_string().contains("read-only") { /* … */ }

// YES — structural: define a typed error and downcast (anyhow) or match the enum.
#[derive(Debug, thiserror::Error)]
#[error("Slater is read-only; the '{clause}' clause is not permitted")]
pub struct WriteClauseRejected { pub clause: String }

if e.downcast_ref::<WriteClauseRejected>().is_some() { /* … */ }
```

Message text is for humans and may change freely; behaviour must key off the type. A
typed error also carries structured fields (here, the rejected `clause`) that callers
would otherwise have to re-parse out of a string. `thiserror` is already a dependency;
its `Display` can keep whatever human wording you like without becoming load-bearing.

## Formatting (local pre-commit gate)

Formatting is enforced prettier/eslint-style: a pre-commit hook runs `rustfmt
--check` on the Rust files **you are committing** (not the whole tree), so it never
trips on formatting elsewhere. Enable it once per clone:

```sh
git config core.hooksPath .githooks
```

After that, a commit that touches a `.rs` file which isn't rustfmt-clean is rejected
with the fix command. To format and retry:

```sh
rustfmt --edition 2021 path/to/file.rs   # or: cargo fmt --all
git add -u && git commit
```

Bypass once (not recommended) with `git commit --no-verify`. If `rustfmt` isn't
installed the hook warns and lets the commit through — add it with
`rustup component add rustfmt`.

## Tests gate releases

The `release` workflow (`.github/workflows/release.yml`) runs the full workspace
suite — `cargo test --workspace --locked` — as a `test` job that **every** publishing
job (`docker-build`, `docker-manifest`, `release-binaries`) depends on. A red test
run on a `vX.Y.Z` tag blocks the Docker push and the GitHub binary release for that
tag. Run it locally before tagging:

```sh
cargo test --workspace --locked
```

## Dependency policy

`deny.toml` sets which licences and sources a dependency may come from, and fails on
known advisories and yanked crates. Run it after any change to `Cargo.lock`:

```sh
cargo install cargo-deny --locked   # once
cargo deny check
```

CI checks licences, bans and sources on every push. Advisories run daily
(`.github/workflows/advisories.yml`) and gate releases, but do not run on pushes: a
newly published advisory should block a release, not an unrelated commit. If one cannot
be fixed yet, add it to `ignore` in `deny.toml` with the reason.

## Architecture tests

Each crate with layers has a `tests/architecture.rs` (archunit), part of
`cargo test --workspace`. They hold down who may import whom, which module may use
which crate, and where the process may listen, print, exit or read its environment:

- `graph-format`: encodings at the bottom; a store moves bytes and knows nothing of the
  format; encryption only in `crypto.rs`, decompression only in `codec.rs`.
- `slater-delta`: the log doesn't know the memtable; no async runtime.
- `slater-build`: the parser only builds the model; stages don't call their driver.
- `slater`: the parser and the Bolt codec import no other module; the engine knows neither
  the server nor the ACL; tokio and TLS stay in the server.

If a change trips one, fix the design, not the test. Loosening a rule is a deliberate,
reviewed decision.

## Opengrep rules

`.github/workflows/opengrep.yml` scans every push and pull request, and gates releases. It
covers what the architecture tests can't see: the shape of an expression and where a value
flows.

- The shared rules come from hs-utils' `opengrep/`, at the tag of the version in
  `Cargo.lock`, so bumping hs-utils can bring new ones.
- `.opengrep/rules/decoding.yml`: counts and lengths read from a file or a client are not
  believed before the bytes behind them are there.
- `.opengrep/rules/server.yml`: what one client may cost the others (parsing on the reactor,
  poisoned locks, cache counters that wrap), query parameters kept out of logs and spans,
  errors told apart by type, wrapped messages that lost their backslash. The rules match
  names (`capacity_for`, `parse_off_reactor`, `sub_bytes`), so rename them there too.

With a clone of hs-utils-rs at that tag: `<hs-utils-rs>/opengrep/run.sh test`, then `scan`
(it scans files git knows, so `git add` new ones). For a false positive, put
`// nosemgrep: <rule-id>` on the line or the line above, with the reason.

## Supply chain and coverage

`.github/workflows/guardrails.yml` fetches every crate in `Cargo.lock` through Socket
Firewall, which refuses known malware. The `test` job in `ci.yml` fails when line coverage
drops below `.coverage-floor`. Raise the floor when coverage rises; never lower it to pass.

## Local traces

`SLATER_OTEL=true docker compose --profile traces up -d --build` runs the server with a
collector and Jaeger (<http://127.0.0.1:16686>, query API `/api/traces?service=slater`;
`JAEGER_PORT` changes the port). Spans, metrics and logs also go to `dev/out/*.jsonl`. What a
trace should look like is in `docs/manual/13-deployment.md`.
