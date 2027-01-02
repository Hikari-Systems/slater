// SPDX-License-Identifier: Apache-2.0
//! Architecture guards (archunit) for the server.
//!
//! ```text
//! main.rs ─► server ─► bolt (the wire)
//!               ├────► parser (Cypher text to a syntax tree)
//!               └────► engine: exec, plan, read_view, generation, ... ─► graph-format, slater-delta
//! ```
//!
//! That the server doesn't link the builder is checked in `no_build_pipeline_in_server.rs`.
//!
//! Two kinds of rule: dependency rules on archunit's file graph, and source scans for what
//! that graph can't see (`std` calls). A selector that matches no file fails its rule, so a
//! renamed module shows up here instead of quietly disabling a guard. If a change trips one,
//! fix the design and not the test.
//!
//! archunit loads the whole workspace, so paths start at its root.

use archunit::{assert_passes, pattern, project_files, FileInfo};

/// What ships: no comment lines, and nothing from the first inline test module on.
fn shipped(file: &FileInfo) -> String {
    let c = &file.content;
    let mut cut = c.len();
    let mut from = 0;
    while let Some(i) = c[from..].find("#[cfg(test)]") {
        let at = from + i;
        let rest = c[at + "#[cfg(test)]".len()..].trim_start();
        let decl = rest.lines().next().unwrap_or("");
        // `#[cfg(test)] mod x;` keeps its tests elsewhere, so the file goes on.
        if decl.trim_start_matches("pub ").starts_with("mod ") && decl.trim_end().ends_with('{') {
            cut = at;
            break;
        }
        from = at + 1;
    }
    c[..cut]
        .lines()
        .filter(|l| !l.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn has_none(file: &FileInfo, needles: &[&str]) -> bool {
    let src = shipped(file);
    needles.iter().all(|n| !src.contains(n))
}

/// No file in `$from` imports one in `$to`.
macro_rules! never_imports {
    ($from:expr => $($to:expr),+ $(,)?) => {
        $(assert_passes!(project_files()
            .in_path($from)
            .should_not()
            .depend_on_files()
            .in_path($to));)+
    };
}

/// Only the `$allowed` files use the crate.
macro_rules! crate_only_in {
    ($krate:expr => $allowed:expr) => {
        assert_passes!(project_files()
            .in_path(pattern("crates/slater/src/**").except_all($allowed))
            .should_not()
            .depend_on_external_modules()
            .matching($krate));
    };
}

/// Only the `$allowed` files contain any of the needles.
macro_rules! text_only_in {
    ($needles:expr => $allowed:expr, $why:expr) => {
        assert_passes!(project_files()
            .in_path(pattern("crates/slater/src/**").except_all($allowed))
            .should()
            .adhere_to(|f: &FileInfo| has_none(f, $needles), $why));
    };
}

/// Everything that answers a query, given a syntax tree and an open generation.
const ENGINE: [&str; 19] = [
    "crates/slater/src/algo.rs",
    "crates/slater/src/cache.rs",
    "crates/slater/src/consolidate.rs",
    "crates/slater/src/degree_column.rs",
    "crates/slater/src/delta_writer.rs",
    "crates/slater/src/exec.rs",
    "crates/slater/src/exec/access.rs",
    "crates/slater/src/exec/driver.rs",
    "crates/slater/src/exec/eval.rs",
    "crates/slater/src/exec/knn.rs",
    "crates/slater/src/exec/traverse.rs",
    "crates/slater/src/flush_segment.rs",
    "crates/slater/src/generation.rs",
    "crates/slater/src/merge_segment.rs",
    "crates/slater/src/plan.rs",
    "crates/slater/src/read_view.rs",
    "crates/slater/src/rwindex.rs",
    "crates/slater/src/segstack.rs",
    "crates/slater/src/vector.rs",
];

/// Fixtures and in-crate tests: compiled for tests or the `testkit` feature only.
const TEST_CODE: [&str; 7] = [
    "crates/slater/src/testgen.rs",
    "crates/slater/src/benchkit.rs",
    "crates/slater/src/vecbench.rs",
    "crates/slater/src/parser_conformance_tests.rs",
    "crates/slater/src/**/tests.rs",
    "crates/slater/src/**/tests/**",
    "crates/slater/src/server/builder_tests.rs",
];

fn shipping_except(allowed: &[&'static str]) -> Vec<&'static str> {
    TEST_CODE.iter().chain(allowed).copied().collect()
}

mod layering {
    use super::*;

    /// The parser reads untrusted text before the query is known to be allowed. It gets no way
    /// to touch data.
    #[test]
    fn the_parser_imports_nothing() {
        never_imports!("crates/slater/src/parser.rs" => pattern("crates/slater/src/**").except_all(["crates/slater/src/lib.rs", "crates/slater/src/parser.rs", "crates/slater/src/parser_conformance_tests.rs"]));
    }

    /// So does the wire protocol, and it does so before the client has logged in.
    #[test]
    fn the_wire_protocol_imports_nothing() {
        never_imports!("crates/slater/src/bolt/**" => pattern("crates/slater/src/**")
            .except_all(["crates/slater/src/lib.rs", "crates/slater/src/bolt/**"]));
    }

    /// The engine never learns how a query arrived or who sent it, so access has to be settled
    /// before it is called.
    #[test]
    fn the_engine_does_not_know_the_server() {
        for p in ENGINE {
            never_imports!(p => "crates/slater/src/server.rs", "crates/slater/src/server/**", "crates/slater/src/bolt/**", "crates/slater/src/acl.rs", "crates/slater/src/query.rs");
        }
    }

    /// Access is decided in the server, by one module.
    #[test]
    fn only_the_server_asks_the_acl() {
        never_imports!(pattern("crates/slater/src/**").except_all(shipping_except(
            &["crates/slater/src/acl.rs", "crates/slater/src/main.rs", "crates/slater/src/lib.rs", "crates/slater/src/server.rs", "crates/slater/src/server/**"])) => "crates/slater/src/acl.rs");
    }
}

mod crates {
    use super::*;

    #[test]
    fn password_hashing_only_in_the_acl() {
        crate_only_in!("argon2" => shipping_except(&["crates/slater/src/acl.rs"]));
    }

    #[test]
    fn pest_only_in_the_parser() {
        crate_only_in!("pest" => shipping_except(&["crates/slater/src/parser.rs"]));
    }

    /// Queries run on blocking threads. Async belongs to the server around them.
    #[test]
    fn async_and_tls_only_in_the_server() {
        for c in ["tokio", "rustls", "tokio_rustls"] {
            crate_only_in!(c => shipping_except(&["crates/slater/src/server.rs", "crates/slater/src/server/**", "crates/slater/src/main.rs"]));
        }
    }

    #[test]
    fn opentelemetry_only_in_the_server() {
        crate_only_in!("opentelemetry" => shipping_except(&["crates/slater/src/server.rs", "crates/slater/src/server/**"]));
    }
}

mod process {
    use super::*;

    #[test]
    fn only_the_server_listens() {
        text_only_in!(&["TcpListener::bind", "UdpSocket::bind"] => shipping_except(&["crates/slater/src/server/listen.rs"]),
            "listen only in server/listen.rs");
    }

    /// `slater-build` is the one thing the server starts, under its supervision.
    #[test]
    fn only_the_server_starts_a_process() {
        text_only_in!(&["Command::new("] => shipping_except(&["crates/slater/src/server.rs"]),
            "start the builder through the server's supervisor");
    }

    /// Settings come from the configuration. The rest are command line tools.
    #[test]
    fn the_environment_is_read_in_named_places() {
        text_only_in!(&["env::var", "env::set_var"]
            => shipping_except(&["crates/slater/src/config.rs", "crates/slater/src/health.rs", "crates/slater/src/dump.rs"]),
            "take settings from the configuration");
    }

    /// Query text and data would otherwise reach the container's log. Commands print.
    #[test]
    fn only_commands_print_or_exit() {
        text_only_in!(&["println!(", "eprintln!(", "print!(", "dbg!(", "process::exit("]
            => shipping_except(&["crates/slater/src/main.rs", "crates/slater/src/acl.rs", "crates/slater/src/dump.rs", "crates/slater/src/health.rs", "crates/slater/src/help.rs", "crates/slater/src/query.rs"]),
            "log with tracing and return an error");
    }
}

mod observability {
    use super::*;

    #[test]
    fn telemetry_starts_with_the_process() {
        assert_passes!(project_files()
            .in_file("crates/slater/src/main.rs")
            .should()
            .adhere_to(
                |f: &FileInfo| {
                    let s = shipped(f);
                    s.contains("hs_utils::otel::init(") && s.contains("otel.shutdown()")
                },
                "start telemetry in main and flush it on the way out"
            ));
    }

    /// Each query, write, background merge and builder run is a span.
    #[test]
    fn units_of_work_are_spans() {
        for (file, span) in [
            ("crates/slater/src/server/telemetry.rs", "bolt.run"),
            ("crates/slater/src/server/write.rs", "slater.write"),
            (
                "crates/slater/src/server/consolidate.rs",
                "slater.delta.flush",
            ),
            (
                "crates/slater/src/server/consolidate.rs",
                "slater.delta.compact",
            ),
            (
                "crates/slater/src/server/consolidate.rs",
                "slater.consolidate",
            ),
            ("crates/slater/src/server.rs", "slater.builder"),
        ] {
            assert_passes!(project_files().in_file(file).should().adhere_to(
                move |f: &FileInfo| {
                    let src = shipped(f);
                    let quoted = format!("\"{span}\"");
                    src.lines()
                        .any(|l| l.contains("info_span!(") && l.contains(&quoted))
                },
                "keep the span"
            ));
        }
    }
}

mod test_separation {
    use super::*;

    /// Test modules are compiled only for tests, so fakes and fixtures never ship.
    #[test]
    fn test_modules_are_cfg_test() {
        let rule = project_files()
            .in_path(pattern("crates/slater/src/**").except_all(shipping_except(&[])))
            .should()
            .adhere_to(
                |f: &FileInfo| {
                    let mut gated = false;
                    for l in f.content.lines().map(str::trim) {
                        if l.starts_with("#[cfg(") && l.contains("test") {
                            gated = true;
                        } else if l.starts_with("#[") || l.starts_with("//") || l.is_empty() {
                            // Other attributes and comments may sit between the two.
                        } else {
                            let name = l
                                .trim_start_matches("pub(crate) ")
                                .trim_start_matches("pub ")
                                .strip_prefix("mod ")
                                .map(|r| r.trim_end_matches(['{', ';', ' ']));
                            if !gated && name.is_some_and(|n| n == "tests" || n.ends_with("_tests"))
                            {
                                return false;
                            }
                            gated = false;
                        }
                    }
                    true
                },
                "put #[cfg(test)] on every test module",
            );
        assert_passes!(rule);
    }

    /// The shipped code is the tested code: nothing switches on "am I under test".
    #[test]
    fn production_code_has_no_test_switches() {
        let rule = project_files()
            .in_path(pattern("crates/slater/src/**").except_all(shipping_except(&[])))
            .should()
            .adhere_to(
                |f: &FileInfo| has_none(f, &["cfg!(test)"]),
                "not behave differently under test: inject the difference instead",
            );
        assert_passes!(rule);
    }

    /// A skipped test says why, so it isn't forgotten.
    #[test]
    fn ignored_tests_say_why() {
        let rule = project_files()
            .in_path("crates/slater/src/**")
            .should()
            .adhere_to(
                |f: &FileInfo| !f.content.lines().any(|l| l.trim() == "#[ignore]"),
                "give a reason: #[ignore = \"needs a live database\"]",
            );
        assert_passes!(rule);
    }
}
