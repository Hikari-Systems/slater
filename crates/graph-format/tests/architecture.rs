// SPDX-License-Identifier: Apache-2.0
//! Architecture guards (archunit) for the on-disk format.
//!
//! ```text
//! manifests, segments, indexes ─► block files, planes, postings ─► crypto, codec, wire, ids
//!                          └────────────► store (bytes only)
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
            .in_path(pattern("crates/graph-format/src/**").except_all($allowed))
            .should_not()
            .depend_on_external_modules()
            .matching($krate));
    };
}

/// Only the `$allowed` files contain any of the needles.
macro_rules! text_only_in {
    ($needles:expr => $allowed:expr, $why:expr) => {
        assert_passes!(project_files()
            .in_path(pattern("crates/graph-format/src/**").except_all($allowed))
            .should()
            .adhere_to(|f: &FileInfo| has_none(f, $needles), $why));
    };
}

const PRIMITIVES: [&str; 7] = [
    "crates/graph-format/src/wire.rs",
    "crates/graph-format/src/ids.rs",
    "crates/graph-format/src/codec.rs",
    "crates/graph-format/src/integrity.rs",
    "crates/graph-format/src/iostats.rs",
    "crates/graph-format/src/locks.rs",
    "crates/graph-format/src/membudget.rs",
];

mod layering {
    use super::*;

    /// Encodings and counters know nothing of the files they end up in.
    #[test]
    fn primitives_are_at_the_bottom() {
        for p in PRIMITIVES {
            never_imports!(p => pattern("crates/graph-format/src/**")
                .except_all(["crates/graph-format/src/lib.rs", "crates/graph-format/src/wire.rs", "crates/graph-format/src/ids.rs", "crates/graph-format/src/store.rs", "crates/graph-format/src/integrity.rs"]));
        }
    }

    /// A store moves named bytes. It must not learn what a generation, a block or a key is, or a
    /// backend could start to treat files differently.
    #[test]
    fn stores_do_not_know_the_format() {
        for p in [
            "crates/graph-format/src/store.rs",
            "crates/graph-format/src/store/**",
        ] {
            never_imports!(p => pattern("crates/graph-format/src/**")
                .except_all(["crates/graph-format/src/lib.rs", "crates/graph-format/src/store.rs", "crates/graph-format/src/store/**", "crates/graph-format/src/integrity.rs", "crates/graph-format/src/iostats.rs", "crates/graph-format/src/locks.rs"]));
        }
    }

    /// One file's layout never depends on the manifest that lists it.
    #[test]
    fn file_layouts_do_not_read_manifests() {
        for p in [
            "crates/graph-format/src/blockfile.rs",
            "crates/graph-format/src/isam.rs",
            "crates/graph-format/src/columns.rs",
            "crates/graph-format/src/topology.rs",
            "crates/graph-format/src/plane.rs",
            "crates/graph-format/src/postings.rs",
            "crates/graph-format/src/degree_ef.rs",
            "crates/graph-format/src/vectors.rs",
            "crates/graph-format/src/segment.rs",
        ] {
            never_imports!(p => "crates/graph-format/src/manifest.rs", "crates/graph-format/src/segmanifest.rs", "crates/graph-format/src/setmanifest.rs", "crates/graph-format/src/vecmanifest.rs");
        }
    }
}

mod crates {
    use super::*;

    /// One file holds every cipher call, so one file is what an audit of them has to read.
    #[test]
    fn encryption_only_in_crypto() {
        crate_only_in!("chacha20poly1305" => ["crates/graph-format/src/crypto.rs"]);
    }

    /// `codec.rs` caps what a block may decompress to. A second caller would have no cap.
    #[test]
    fn decompression_only_in_codec() {
        crate_only_in!("zstd" => ["crates/graph-format/src/codec.rs"]);
    }

    #[test]
    fn cloud_sdks_only_in_their_backend() {
        crate_only_in!("aws_sdk_s3" => ["crates/graph-format/src/store/s3.rs"]);
        crate_only_in!("gcloud_storage" => ["crates/graph-format/src/store/gcs.rs"]);
        crate_only_in!("tokio" => ["crates/graph-format/src/store/**"]);
    }
}

mod process {
    use super::*;

    #[test]
    fn a_library_does_not_print_or_exit() {
        text_only_in!(&["println!(", "eprintln!(", "print!(", "dbg!(", "process::exit("] => ["crates/graph-format/src/none.rs"],
            "return an error or use tracing");
    }

    /// Settings are the callers' to pass in. These are debugging and tuning switches.
    #[test]
    fn the_environment_is_read_in_named_places() {
        text_only_in!(&["env::var", "env::set_var"] => ["crates/graph-format/src/blockfile.rs", "crates/graph-format/src/extsort.rs"],
            "take settings as arguments");
    }
}

mod test_separation {
    use super::*;

    /// Test modules are compiled only for tests, so fakes and fixtures never ship.
    #[test]
    fn test_modules_are_cfg_test() {
        let rule = project_files()
            .in_path("crates/graph-format/src/**")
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
    /// The one exception is a batch size in `fulltext/search.rs`, small under test so that a
    /// small corpus still crosses a batch boundary. The result must not depend on it.
    #[test]
    fn production_code_has_no_test_switches() {
        let rule = project_files()
            .in_path(
                pattern("crates/graph-format/src/**")
                    .except("crates/graph-format/src/fulltext/search.rs"),
            )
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
            .in_path("crates/graph-format/src/**")
            .should()
            .adhere_to(
                |f: &FileInfo| !f.content.lines().any(|l| l.trim() == "#[ignore]"),
                "give a reason: #[ignore = \"needs a live database\"]",
            );
        assert_passes!(rule);
    }
}
