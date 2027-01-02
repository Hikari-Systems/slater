// SPDX-License-Identifier: Apache-2.0
//! Bolt message set — request decoding and response construction.
//!
//! Every Bolt message is a PackStream structure: a one-byte signature (tag) and
//! its fields. This module maps the request tags Slater accepts to a typed
//! [`Request`] and builds the response messages ([`success`], [`record`],
//! [`failure`], [`ignored`]) as PackStream structs. Framing (chunking) is the
//! [`super::chunk`] layer; [`to_wire`] composes the two for a ready-to-send
//! message.
//!
//! Slater is **read-only**, so `BEGIN` is accepted but only a read transaction is
//! ever run; write-implying messages have no tags here and any unknown tag is
//! rejected with a `FAILURE` by the connection loop.

use anyhow::{bail, Result};

use super::chunk;
use super::packstream::{self, PsValue};

/// Bolt message signature bytes.
pub mod tag {
    pub const HELLO: u8 = 0x01;
    pub const GOODBYE: u8 = 0x02;
    pub const RESET: u8 = 0x0F;
    pub const RUN: u8 = 0x10;
    pub const BEGIN: u8 = 0x11;
    pub const COMMIT: u8 = 0x12;
    pub const ROLLBACK: u8 = 0x13;
    pub const DISCARD: u8 = 0x2F;
    pub const PULL: u8 = 0x3F;
    pub const LOGON: u8 = 0x6A;
    pub const LOGOFF: u8 = 0x6B;

    pub const SUCCESS: u8 = 0x70;
    pub const RECORD: u8 = 0x71;
    pub const IGNORED: u8 = 0x7E;
    pub const FAILURE: u8 = 0x7F;
}

/// A decoded client request. Map-bearing messages keep their metadata as a
/// `PsValue::Map` so the connection loop can read whichever keys it needs.
#[derive(Debug, Clone, PartialEq)]
pub enum Request {
    /// `HELLO {user_agent, ...}` — connection metadata (auth moved to `LOGON` in 5.x).
    Hello(PsValue),
    /// `LOGON {scheme, principal, credentials}`.
    Logon(PsValue),
    /// `LOGOFF`.
    Logoff,
    /// `RUN query params extra`.
    Run {
        query: String,
        params: PsValue,
        extra: PsValue,
    },
    /// `PULL {n, qid}`.
    Pull(PsValue),
    /// `DISCARD {n, qid}`.
    Discard(PsValue),
    /// `BEGIN {db, mode, ...}` — only read mode is honoured.
    Begin(PsValue),
    /// `COMMIT`.
    Commit,
    /// `ROLLBACK`.
    Rollback,
    /// `RESET`.
    Reset,
    /// `GOODBYE`.
    Goodbye,
}

/// Decode a single request from a **de-chunked** message body.
pub fn decode_request(body: &[u8]) -> Result<Request> {
    let (tag, fields) = match packstream::from_slice(body)? {
        PsValue::Struct { tag, fields } => (tag, fields),
        other => bail!("bolt: expected a message struct, got {other:?}"),
    };

    match tag {
        tag::HELLO => {
            let [auth] = exactly(fields, "HELLO")?;
            Ok(Request::Hello(take_map(auth, "HELLO")?))
        }
        tag::LOGON => {
            let [auth] = exactly(fields, "LOGON")?;
            Ok(Request::Logon(take_map(auth, "LOGON")?))
        }
        tag::LOGOFF => {
            let [] = exactly(fields, "LOGOFF")?;
            Ok(Request::Logoff)
        }
        tag::RUN => {
            let [query, params, extra] = exactly(fields, "RUN")?;
            let extra = take_map(extra, "RUN.extra")?;
            let params = take_map(params, "RUN.params")?;
            let query = match query {
                PsValue::String(s) => s,
                other => bail!("bolt: RUN query must be a string, got {other:?}"),
            };
            Ok(Request::Run {
                query,
                params,
                extra,
            })
        }
        tag::PULL => {
            let [extra] = exactly(fields, "PULL")?;
            Ok(Request::Pull(take_map(extra, "PULL")?))
        }
        tag::DISCARD => {
            let [extra] = exactly(fields, "DISCARD")?;
            Ok(Request::Discard(take_map(extra, "DISCARD")?))
        }
        tag::BEGIN => {
            let [extra] = exactly(fields, "BEGIN")?;
            Ok(Request::Begin(take_map(extra, "BEGIN")?))
        }
        tag::COMMIT => {
            let [] = exactly(fields, "COMMIT")?;
            Ok(Request::Commit)
        }
        tag::ROLLBACK => {
            let [] = exactly(fields, "ROLLBACK")?;
            Ok(Request::Rollback)
        }
        tag::RESET => {
            let [] = exactly(fields, "RESET")?;
            Ok(Request::Reset)
        }
        tag::GOODBYE => {
            let [] = exactly(fields, "GOODBYE")?;
            Ok(Request::Goodbye)
        }
        other => bail!("bolt: unsupported message tag 0x{other:02X}"),
    }
}

/// The fields of a message that carries exactly `N` of them.
fn exactly<const N: usize>(fields: Vec<PsValue>, name: &str) -> Result<[PsValue; N]> {
    let got = fields.len();
    fields
        .try_into()
        .map_err(|_| anyhow::anyhow!("bolt: {name} expects {N} field(s), got {got}"))
}

/// Ensure a field is a `Map`, returning it unchanged.
fn take_map(v: PsValue, ctx: &str) -> Result<PsValue> {
    match v {
        m @ PsValue::Map(_) => Ok(m),
        other => bail!("bolt: {ctx} expected a map, got {other:?}"),
    }
}

// ── Response construction ───────────────────────────────────────────────────

/// `SUCCESS {metadata}`.
pub fn success(metadata: Vec<(String, PsValue)>) -> PsValue {
    PsValue::Struct {
        tag: tag::SUCCESS,
        fields: vec![PsValue::Map(metadata)],
    }
}

/// `RECORD [values]`.
pub fn record(values: Vec<PsValue>) -> PsValue {
    PsValue::Struct {
        tag: tag::RECORD,
        fields: vec![PsValue::List(values)],
    }
}

/// `FAILURE {code, message}`.
pub fn failure(code: &str, message: &str) -> PsValue {
    PsValue::Struct {
        tag: tag::FAILURE,
        fields: vec![PsValue::Map(vec![
            ("code".into(), PsValue::str(code)),
            ("message".into(), PsValue::str(message)),
        ])],
    }
}

/// `FAILURE {code, message, gql_status, status_description}` — the legacy `code` /
/// `message` pair (which existing Bolt drivers depend on) kept verbatim, plus the
/// additive ISO-GQL GQLSTATUS fields a GQL-aware client reads (DECISIONS D41). The
/// `gql_status` is the 5-character GQLSTATUS code and `status_description` its
/// GQL-house-style text. Nothing is removed or renamed, so older drivers are
/// unaffected; GQL-aware ones gain the standard status object.
pub fn failure_gqlstatus(
    code: &str,
    message: &str,
    gql_status: &str,
    status_description: &str,
) -> PsValue {
    PsValue::Struct {
        tag: tag::FAILURE,
        fields: vec![PsValue::Map(vec![
            ("code".into(), PsValue::str(code)),
            ("message".into(), PsValue::str(message)),
            ("gql_status".into(), PsValue::str(gql_status)),
            (
                "status_description".into(),
                PsValue::str(status_description),
            ),
        ])],
    }
}

/// One entry for a SUCCESS's `notifications` list — the Bolt channel for telling a client
/// something about a statement that is not an error.
///
/// The key predates Bolt 4.0, so it needs no version gate across the 5.4 / 4.4 / 4.1 range
/// Slater negotiates, and a driver that does not read it ignores an unknown metadata key.
/// (The GQLSTATUS-shaped `statuses` key is Bolt 5.6+ and therefore unreachable here.)
///
/// `severity` is `WARNING` or `INFORMATION`; `category` is a Neo4j notification category,
/// of which `GENERIC` is the catch-all the drivers accept without mapping.
pub fn notification(
    code: &str,
    title: &str,
    description: &str,
    severity: &str,
) -> (String, PsValue) {
    (
        "notifications".into(),
        PsValue::List(vec![PsValue::Map(vec![
            ("code".into(), PsValue::str(code)),
            ("title".into(), PsValue::str(title)),
            ("description".into(), PsValue::str(description)),
            ("severity".into(), PsValue::str(severity)),
            ("category".into(), PsValue::str("GENERIC")),
        ])]),
    )
}

/// `IGNORED` — sent for messages received while the connection is in FAILED state.
pub fn ignored() -> PsValue {
    PsValue::Struct {
        tag: tag::IGNORED,
        fields: vec![],
    }
}

/// PackStream-encode a message and frame it into chunks, ready to write.
pub fn to_wire(msg: &PsValue) -> Vec<u8> {
    chunk::frame(&packstream::to_vec(msg))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Round a request through encode → frame → de-frame → decode.
    fn through(msg: PsValue) -> Request {
        let wire = to_wire(&msg);
        let (body, consumed) = chunk::decode_complete(&wire).unwrap();
        assert_eq!(consumed, wire.len());
        decode_request(&body).unwrap()
    }

    fn map(pairs: &[(&str, PsValue)]) -> PsValue {
        PsValue::Map(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }

    #[test]
    fn failure_gqlstatus_keeps_legacy_keys_and_adds_status() {
        // The GQLSTATUS failure must still carry the legacy `code`/`message` (older
        // drivers read those) AND the additive `gql_status`/`status_description`.
        let msg = failure_gqlstatus(
            "Neo.ClientError.Statement.SyntaxError",
            "boom",
            "42000",
            "error: syntax error or access rule violation. boom",
        );
        let PsValue::Struct { tag, fields } = msg else {
            panic!("expected a Struct");
        };
        assert_eq!(tag, tag::FAILURE);
        let PsValue::Map(m) = &fields[0] else {
            panic!("expected a Map");
        };
        let get = |k: &str| {
            m.iter()
                .find(|(kk, _)| kk == k)
                .and_then(|(_, v)| v.as_str())
        };
        assert_eq!(get("code"), Some("Neo.ClientError.Statement.SyntaxError"));
        assert_eq!(get("message"), Some("boom"));
        assert_eq!(get("gql_status"), Some("42000"));
        assert_eq!(
            get("status_description"),
            Some("error: syntax error or access rule violation. boom")
        );
    }

    #[test]
    fn decodes_hello_and_logon() {
        let hello = PsValue::Struct {
            tag: tag::HELLO,
            fields: vec![map(&[("user_agent", PsValue::str("neo4j-python/5.0"))])],
        };
        match through(hello) {
            Request::Hello(m) => {
                assert_eq!(
                    m.get("user_agent").and_then(PsValue::as_str),
                    Some("neo4j-python/5.0")
                );
            }
            other => panic!("expected Hello, got {other:?}"),
        }

        let logon = PsValue::Struct {
            tag: tag::LOGON,
            fields: vec![map(&[
                ("scheme", PsValue::str("basic")),
                ("principal", PsValue::str("alice")),
                ("credentials", PsValue::str("s3cret")),
            ])],
        };
        match through(logon) {
            Request::Logon(m) => {
                assert_eq!(m.get("principal").and_then(PsValue::as_str), Some("alice"));
            }
            other => panic!("expected Logon, got {other:?}"),
        }
    }

    #[test]
    fn decodes_run_with_params() {
        let run = PsValue::Struct {
            tag: tag::RUN,
            fields: vec![
                PsValue::str("MATCH (n:Person) RETURN n.name"),
                map(&[("limit", PsValue::Int(10))]),
                map(&[("db", PsValue::str("people"))]),
            ],
        };
        match through(run) {
            Request::Run {
                query,
                params,
                extra,
            } => {
                assert_eq!(query, "MATCH (n:Person) RETURN n.name");
                assert_eq!(params.get("limit").and_then(PsValue::as_int), Some(10));
                assert_eq!(extra.get("db").and_then(PsValue::as_str), Some("people"));
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }

    #[test]
    fn decodes_zero_field_control_messages() {
        for (tag, want) in [
            (tag::COMMIT, Request::Commit),
            (tag::ROLLBACK, Request::Rollback),
            (tag::RESET, Request::Reset),
            (tag::GOODBYE, Request::Goodbye),
            (tag::LOGOFF, Request::Logoff),
        ] {
            let msg = PsValue::Struct {
                tag,
                fields: vec![],
            };
            assert_eq!(through(msg), want);
        }
    }

    #[test]
    fn decodes_pull_and_discard() {
        let pull = PsValue::Struct {
            tag: tag::PULL,
            fields: vec![map(&[("n", PsValue::Int(-1)), ("qid", PsValue::Int(-1))])],
        };
        match through(pull) {
            Request::Pull(m) => assert_eq!(m.get("n").and_then(PsValue::as_int), Some(-1)),
            other => panic!("expected Pull, got {other:?}"),
        }
    }

    #[test]
    fn responses_encode_to_decodable_structs() {
        // SUCCESS with field metadata for a RUN.
        let succ = success(vec![(
            "fields".into(),
            PsValue::List(vec![PsValue::str("n.name")]),
        )]);
        let wire = to_wire(&succ);
        let (body, _) = chunk::decode_complete(&wire).unwrap();
        let decoded = packstream::from_slice(&body).unwrap();
        match decoded {
            PsValue::Struct { tag, fields } => {
                assert_eq!(tag, tag::SUCCESS);
                assert_eq!(fields.len(), 1);
            }
            other => panic!("expected struct, got {other:?}"),
        }

        // RECORD round-trips its value list.
        let rec = record(vec![PsValue::str("Alice"), PsValue::Int(30)]);
        let wire = to_wire(&rec);
        let (body, _) = chunk::decode_complete(&wire).unwrap();
        match packstream::from_slice(&body).unwrap() {
            PsValue::Struct { tag, fields } => {
                assert_eq!(tag, tag::RECORD);
                assert_eq!(
                    fields,
                    vec![PsValue::List(vec![PsValue::str("Alice"), PsValue::Int(30)])]
                );
            }
            other => panic!("expected struct, got {other:?}"),
        }
    }

    #[test]
    fn failure_carries_code_and_message() {
        let f = failure("Neo.ClientError.Statement.SyntaxError", "boom");
        match f {
            PsValue::Struct { tag, ref fields } => {
                assert_eq!(tag, tag::FAILURE);
                let m = &fields[0];
                assert_eq!(
                    m.get("code").and_then(PsValue::as_str),
                    Some("Neo.ClientError.Statement.SyntaxError")
                );
                assert_eq!(m.get("message").and_then(PsValue::as_str), Some("boom"));
            }
            other => panic!("expected struct, got {other:?}"),
        }
    }

    #[test]
    fn rejects_unknown_tag_and_bad_arity() {
        // Unknown tag.
        let bad = to_wire(&PsValue::Struct {
            tag: 0x55,
            fields: vec![],
        });
        let (body, _) = chunk::decode_complete(&bad).unwrap();
        assert!(decode_request(&body).is_err());

        // RUN with the wrong field count.
        let bad_run = to_wire(&PsValue::Struct {
            tag: tag::RUN,
            fields: vec![PsValue::str("RETURN 1")],
        });
        let (body, _) = chunk::decode_complete(&bad_run).unwrap();
        assert!(decode_request(&body).is_err());
    }
}
