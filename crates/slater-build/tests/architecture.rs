// SPDX-License-Identifier: Apache-2.0
//! Architecture guards (archunit) for the offline builder.
//!
//! ```text
//! main.rs ─► build_external ─► merge_build, direct_ingest, cluster ─► parser, buckets ─► model
//! ```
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
            .in_path(pattern("crates/slater-build/src/**").except_all($allowed))
            .should_not()
            .depend_on_external_modules()
            .matching($krate));
    };
}

/// Only the `$allowed` files contain any of the needles.
macro_rules! text_only_in {
    ($needles:expr => $allowed:expr, $why:expr) => {
        assert_passes!(project_files()
            .in_path(pattern("crates/slater-build/src/**").except_all($allowed))
            .should()
            .adhere_to(|f: &FileInfo| has_none(f, $needles), $why));
    };
}

mod layering {
    use super::*;

    /// The dump parser turns untrusted text into the model and does nothing else. (Its tests
    /// also evaluate what they parsed, with `set_eval`.)
    #[test]
    fn the_parser_only_builds_the_model() {
        never_imports!("crates/slater-build/src/parser.rs" => pattern("crates/slater-build/src/**")
            .except_all(["crates/slater-build/src/lib.rs", "crates/slater-build/src/parser.rs", "crates/slater-build/src/model.rs", "crates/slater-build/src/set_eval.rs"]));
    }

    #[test]
    fn the_model_is_a_leaf() {
        never_imports!("crates/slater-build/src/model.rs" => pattern("crates/slater-build/src/**").except_all(["crates/slater-build/src/lib.rs", "crates/slater-build/src/model.rs"]));
    }

    /// The build's stages don't call the driver that orders them. (Clustering and the shared
    /// helpers still share types with it.)
    #[test]
    fn stages_do_not_call_the_driver() {
        for p in [
            "crates/slater-build/src/merge_build.rs",
            "crates/slater-build/src/direct_ingest.rs",
            "crates/slater-build/src/buckets.rs",
            "crates/slater-build/src/overlay.rs",
            "crates/slater-build/src/resolve.rs",
            "crates/slater-build/src/set_eval.rs",
            "crates/slater-build/src/compression.rs",
        ] {
            never_imports!(p => "crates/slater-build/src/build_external.rs");
        }
    }
}

mod crates {
    use super::*;

    #[test]
    fn pest_only_in_the_parser() {
        crate_only_in!("pest" => ["crates/slater-build/src/parser.rs"]);
    }

    #[test]
    fn telemetry_is_set_up_in_one_place() {
        crate_only_in!("hs_utils" => ["crates/slater-build/src/telemetry.rs"]);
        crate_only_in!("opentelemetry" => ["crates/slater-build/src/telemetry.rs", "crates/slater-build/src/main.rs"]);
    }
}

mod process {
    use super::*;

    /// The builder runs offline: it listens on nothing.
    #[test]
    fn no_port_is_bound() {
        text_only_in!(&["TcpListener", "UdpSocket"] => ["crates/slater-build/src/none.rs"], "not listen on a port");
    }

    #[test]
    fn the_environment_is_read_in_named_places() {
        text_only_in!(&["env::var", "env::set_var"] => ["crates/slater-build/src/main.rs", "crates/slater-build/src/telemetry.rs", "crates/slater-build/src/build_external.rs"],
            "take settings from the command line");
    }
}

mod observability {
    use super::*;

    /// A build is one trace, with a span for each phase.
    #[test]
    fn a_build_and_its_phases_are_spans() {
        for (file, span) in [
            ("crates/slater-build/src/telemetry.rs", "slater_build.run"),
            ("crates/slater-build/src/diag.rs", "slater_build.phase"),
        ] {
            assert_passes!(project_files().in_file(file).should().adhere_to(
                move |f: &FileInfo| shipped(f).contains(&format!("info_span!(\"{span}\"")),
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
            .in_path("crates/slater-build/src/**")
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
            .in_path("crates/slater-build/src/**")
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
            .in_path("crates/slater-build/src/**")
            .should()
            .adhere_to(
                |f: &FileInfo| !f.content.lines().any(|l| l.trim() == "#[ignore]"),
                "give a reason: #[ignore = \"needs a live database\"]",
            );
        assert_passes!(rule);
    }
}
