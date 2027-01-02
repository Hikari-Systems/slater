// SPDX-License-Identifier: Apache-2.0
//! Architecture guards (archunit) for the writable delta.
//!
//! ```text
//! l0, l0_offheap (segments on disk) ─► memtable ─► wal ─► seal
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

/// Only the `$allowed` files contain any of the needles.
macro_rules! text_only_in {
    ($needles:expr => $allowed:expr, $why:expr) => {
        assert_passes!(project_files()
            .in_path(pattern("crates/slater-delta/src/**").except_all($allowed))
            .should()
            .adhere_to(|f: &FileInfo| has_none(f, $needles), $why));
    };
}

mod layering {
    use super::*;

    /// Sealing and identity are at the bottom.
    #[test]
    fn sealing_and_identity_are_leaves() {
        for p in [
            "crates/slater-delta/src/seal.rs",
            "crates/slater-delta/src/identity.rs",
        ] {
            never_imports!(p => "crates/slater-delta/src/memtable.rs", "crates/slater-delta/src/wal.rs", "crates/slater-delta/src/l0.rs", "crates/slater-delta/src/l0_offheap.rs");
        }
    }

    /// The log is replayed into a memtable by its caller. Were the log to know the memtable, a
    /// change to the one could alter how the other's old files are read.
    #[test]
    fn the_log_does_not_know_the_memtable() {
        never_imports!("crates/slater-delta/src/wal.rs" => "crates/slater-delta/src/memtable.rs", "crates/slater-delta/src/l0.rs", "crates/slater-delta/src/l0_offheap.rs", "crates/slater-delta/src/interner.rs");
    }

    /// The memtable fills in the data of a segment (`l0_offheap`), and never reads one back.
    #[test]
    fn the_memtable_does_not_read_flushed_segments() {
        never_imports!("crates/slater-delta/src/memtable.rs" => "crates/slater-delta/src/l0.rs");
    }
}

mod process {
    use super::*;

    /// fsync is the durability promise here, and it blocks: callers choose the thread.
    #[test]
    fn no_async_runtime() {
        let manifest = include_str!("../Cargo.toml");
        assert!(
            !manifest.lines().any(|l| l.starts_with("tokio")),
            "callers choose the thread"
        );
    }

    #[test]
    fn a_library_neither_prints_nor_reads_the_environment() {
        text_only_in!(&["println!(", "eprintln!(", "print!(", "dbg!(", "process::exit(", "env::var"]
            => ["crates/slater-delta/src/none.rs"], "return an error, use tracing, or take an argument");
    }
}

mod test_separation {
    use super::*;

    /// Test modules are compiled only for tests, so fakes and fixtures never ship.
    #[test]
    fn test_modules_are_cfg_test() {
        let rule = project_files()
            .in_path("crates/slater-delta/src/**")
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
            .in_path("crates/slater-delta/src/**")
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
            .in_path("crates/slater-delta/src/**")
            .should()
            .adhere_to(
                |f: &FileInfo| !f.content.lines().any(|l| l.trim() == "#[ignore]"),
                "give a reason: #[ignore = \"needs a live database\"]",
            );
        assert_passes!(rule);
    }
}
