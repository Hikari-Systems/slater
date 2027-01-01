// SPDX-License-Identifier: Apache-2.0
//! Running a query against one full-text index: match, score, rank.
//!
//! # The query shape, and why it is this small
//!
//! Graphiti builds its query with `build_falkor_fulltext_query`, which emits exactly one
//! form — `(@group_id:"g1"|"g2") (term1 | term2)` — and runs
//! `sanitize_falkor_fulltext_query` over the user's text first, replacing every character
//! that could spell a phrase, wildcard, negation or range with whitespace. So those
//! constructs cannot reach Slater, and implementing them would be implementing something
//! nothing can ask for. [`FulltextQuery`] is the whole surface.
//!
//! The two halves mean different things, and conflating them would be a ranking bug:
//!
//! - **Filters** (`@field:"value"`) are *required* and score **nothing**. A group id is a
//!   tenancy boundary, not evidence of relevance; letting it contribute would rank every
//!   document in a small group above every document in a large one.
//! - **Terms** are a *disjunction* and are what scores. A document matching two of them
//!   outranks one matching either alone, which is what [`bm25::idf`]'s non-negativity
//!   guarantees.
//!
//! # Memory shape
//!
//! Candidates are accumulated into a map keyed by docid, so the working set is the number
//! of documents matching **any** query term — not the corpus, and not the result limit.
//! For a disjunction of ordinary words that is the honest cost, and it is what block-max
//! WAND would later cut by skipping chunks that cannot beat the running k-th score. The
//! `max_impact` bytes for that are already on disk (see [`super::index`]); nothing reads
//! them yet.
//!
//! Filters are applied *after* accumulation, by streaming each filter group's postings
//! once and keeping the candidates it names. Building the filter's document set up front
//! instead would be O(matching documents) memory for a predicate like `@group_id` that
//! commonly matches nearly everything — the one shape where materialising it is worst.

use std::collections::{HashMap, HashSet};

use anyhow::Result;

use super::bm25::{self, Bm25Params};
use super::index::{FulltextCursor, FulltextReader};

/// One alternative of a filter group: a field, and every term its value analyzed to.
///
/// The terms are **conjunctive** — a document matches only if that field contains all of
/// them. That is how a multi-token value is handled: `@group_id:"550e8400-e29b-…"` is one
/// value, but the analyzer splits it on `-` into several terms, and a filter has to
/// require all of them rather than any.
///
/// It is an **over-approximation** of the exact phrase RediSearch would match, since term
/// order and adjacency are not checked. Two different values with the same token multiset
/// in a different order would both match. That is deliberate and safe here: it can only
/// widen the candidate set, never narrow it, and every graphiti leg re-applies an exact
/// `group_id IN $group_ids` predicate in Cypher on top of this — verified against all four
/// of `node_`/`edge_`/`episode_`/`community_fulltext_search`. Do not treat it as an exact
/// equality predicate on its own.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FilterAlternative {
    pub field: u32,
    /// All required. **Empty means no constraint** — a value that analyzed to nothing (it
    /// was entirely stopwords) cannot be checked, and excluding everything would be the
    /// worse guess when the caller re-filters exactly anyway.
    pub terms: Vec<String>,
}

/// A wildcard over indexed terms: `word*`, `*word` or `*word*`.
///
/// It is matched against **one term at a time**, never across a separator, and its text is
/// already lowercased, like the terms it is compared with. A pattern stands for every term
/// it matches, so a document scores for each of them it contains.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TermPattern {
    /// `word*` — a term starting with this.
    Prefix(String),
    /// `*word` — a term ending with this.
    Suffix(String),
    /// `*word*` — a term containing this.
    Contains(String),
}

impl TermPattern {
    /// Whether the (lowercased) `term` matches.
    pub fn matches(&self, term: &str) -> bool {
        match self {
            TermPattern::Prefix(p) => term.starts_with(p.as_str()),
            TermPattern::Suffix(p) => term.ends_with(p.as_str()),
            TermPattern::Contains(p) => term.contains(p.as_str()),
        }
    }
}

/// A parsed full-text query.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FulltextQuery {
    /// Required, unscored. Outer vector is **AND** across groups, inner is **OR** of
    /// alternatives within a group — the shape `(@group_id:"a"|"b")` has.
    pub filters: Vec<Vec<FilterAlternative>>,
    /// The scored disjunction. Empty means nothing scores, and the query matches nothing:
    /// graphiti already returns `''` (and skips the call) when every word was a stopword,
    /// so an empty term list arriving here is a caller that should have short-circuited.
    pub terms: Vec<String>,
    /// Wildcards, in the same scored disjunction as `terms`: each stands for every indexed
    /// term it matches. A term named in `terms` as well still counts once.
    pub patterns: Vec<TermPattern>,
}

impl FulltextQuery {
    /// Whether nothing in the query scores, in which case it matches nothing.
    pub fn is_unscored(&self) -> bool {
        self.terms.is_empty() && self.patterns.is_empty()
    }
}

/// One result. `score` is BM25 and orders **descending** — see the D-FT1 note in
/// [`super::bm25`], which is the opposite convention to the vector procedure's distance.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Hit {
    pub doc: u64,
    pub score: f64,
}

/// One term's occurrences in one document, waiting for the document's length.
struct Pending {
    doc: u64,
    tf: u32,
    idf: f64,
}

/// Postings scored together. Each batch reads the document file in ascending order, so a
/// block of it is decompressed at most once per batch rather than once per document; the
/// bound is what keeps a very common term from holding its whole posting list twice.
const SCORE_BATCH: usize = if cfg!(test) { 64 } else { 64 * 1024 };

/// Match, score and rank `query` against `reader`.
///
/// `avg_doc_len` comes from the index descriptor rather than the reader so the delta and
/// segment arms can pass a *reconciled* average — every arm must score against the same
/// corpus statistics or a document's rank would depend on which arm found it.
///
/// Returns at most `limit` hits, ordered by descending score and then ascending docid.
/// The docid tie-break is not cosmetic: without it, two documents with identical scores
/// would come back in `HashMap` iteration order, and a repeated query could return
/// different results.
pub fn search(
    reader: &FulltextReader,
    query: &FulltextQuery,
    avg_doc_len: f32,
    params: Bm25Params,
    limit: usize,
) -> Result<Vec<Hit>> {
    search_checked(reader, query, avg_doc_len, params, limit, &|| Ok(()))
}

/// [`search`], calling `check` between units of work so a caller can stop a query that has
/// outlived its deadline. A wildcard needs this: a few characters can stand for a large part
/// of the vocabulary, where a plain term is one dictionary entry.
pub fn search_checked(
    reader: &FulltextReader,
    query: &FulltextQuery,
    avg_doc_len: f32,
    params: Bm25Params,
    limit: usize,
    check: &dyn Fn() -> Result<()>,
) -> Result<Vec<Hit>> {
    if query.is_unscored() || limit == 0 {
        return Ok(Vec::new());
    }
    let n_docs = reader.doc_count();
    if n_docs == 0 {
        return Ok(Vec::new());
    }

    let mut cursor = reader.cursor();
    // Every term that scores, with where its records are. Ascending, so one cursor passes
    // over the term and posting files once. A term the query names scores as often as it is
    // named, and not once more for a wildcard that matches it too.
    let mut expanded = reader.expand_terms(&query.patterns, check)?;
    expanded.retain(|t, _| !query.terms.contains(t));
    let mut terms: Vec<(String, Vec<u64>)> = expanded.into_iter().collect();
    for t in &query.terms {
        // An absent term has no records and contributes nothing; not an error.
        terms.push((t.clone(), reader.meta_ids(t)?));
    }
    terms.sort();

    let mut acc: HashMap<u64, f64> = HashMap::new();
    let mut pending: Vec<Pending> = Vec::new();
    let mut score = |pending: &mut Vec<Pending>, cursor: &mut FulltextCursor<'_>| -> Result<()> {
        check()?;
        // Stable, so a document's terms are summed in one order however they were batched.
        pending.sort_by_key(|p| p.doc);
        for of_doc in pending.chunk_by(|a, b| a.doc == b.doc) {
            let doc = of_doc[0].doc;
            let len = cursor.doc(doc)?.len;
            let total = acc.entry(doc).or_insert(0.0);
            for p in of_doc {
                *total += bm25::term_score(p.idf, p.tf, len, avg_doc_len, params);
            }
        }
        pending.clear();
        Ok(())
    };

    for (_, ids) in &terms {
        check()?;
        let metas = cursor.metas(ids)?;
        let Some(first) = metas.first() else {
            continue;
        };
        // Whole-document df, identical across the term's field records by construction.
        let idf = bm25::idf(n_docs, first.doc_df);

        // Sum the term's frequency across every field of a document before scoring:
        // scoring is whole-document, so a name-and-summary hit is one term occurring
        // twice, not two separate contributions.
        let mut tfs: Vec<(u64, u32)> = Vec::new();
        for m in &metas {
            for c in 0..m.chunk_count {
                let chunk = cursor.chunk(m, c)?;
                tfs.extend(chunk.docs.into_iter().zip(chunk.tfs));
            }
        }
        if metas.len() > 1 {
            tfs.sort_unstable_by_key(|(doc, _)| *doc);
            tfs.dedup_by(|next, kept| {
                let same = next.0 == kept.0;
                if same {
                    kept.1 += next.1;
                }
                same
            });
        }
        for (doc, tf) in tfs {
            pending.push(Pending { doc, tf, idf });
            if pending.len() == SCORE_BATCH {
                score(&mut pending, &mut cursor)?;
            }
        }
    }
    score(&mut pending, &mut cursor)?;

    // Required filters, applied by streaming rather than materialising.
    for group in &query.filters {
        if acc.is_empty() {
            break;
        }
        let mut keep: HashSet<u64> = HashSet::new();
        for alt in group {
            if alt.terms.is_empty() {
                // No constraint (see `FilterAlternative::terms`): this alternative admits
                // every candidate, so the whole group does.
                keep.extend(acc.keys().copied());
                break;
            }
            // Intersect the alternative's terms: every one must be present, in its field.
            // `surviving` starts as "all candidates" and narrows, so the first term does
            // the bulk of the cutting and later terms scan against a shrinking set.
            let mut surviving: Option<HashSet<u64>> = None;
            for term in &alt.terms {
                let mut here: HashSet<u64> = HashSet::new();
                for m in cursor.metas(&reader.meta_ids(term)?)? {
                    if m.field != alt.field {
                        continue;
                    }
                    for c in 0..m.chunk_count {
                        for d in cursor.chunk(&m, c)?.docs {
                            let live = acc.contains_key(&d)
                                && surviving.as_ref().is_none_or(|s| s.contains(&d));
                            if live {
                                here.insert(d);
                            }
                        }
                    }
                }
                let empty = here.is_empty();
                surviving = Some(here);
                if empty {
                    break; // this alternative cannot match; stop reading its postings
                }
            }
            if let Some(s) = surviving {
                keep.extend(s);
            }
        }
        acc.retain(|d, _| keep.contains(d));
    }

    let mut hits: Vec<Hit> = acc
        .into_iter()
        .map(|(doc, score)| Hit { doc, score })
        .collect();
    // Descending score, ascending docid. `total_cmp` rather than `partial_cmp` because a
    // sort comparator must be a total order; the scorer keeps scores finite, and this
    // means a NaN that slipped through would still sort rather than panic.
    hits.sort_by(|a, b| b.score.total_cmp(&a.score).then(a.doc.cmp(&b.doc)));
    hits.truncate(limit);
    Ok(hits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fulltext::index::{write_fulltext_index, DocEntry, FulltextReader, Posting};
    use crate::fulltext::Analyzer;
    use std::path::{Path, PathBuf};

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "slater-ftsearch-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn no_cipher(_: &str) -> Option<std::sync::Arc<crate::crypto::FileCipher>> {
        None
    }

    /// Field 0 is `name`, field 1 is `summary`, field 2 is `group_id` — graphiti's
    /// `Entity` index, in order.
    fn index(dir: &Path, docs: &[(&str, &str, &str)]) -> (FulltextReader, f32) {
        let a = Analyzer::new(&["a".to_string(), "the".to_string(), "is".to_string()]);
        let mut entries = Vec::new();
        let mut postings = Vec::new();
        for (docid, (name, summary, group)) in docs.iter().enumerate() {
            let mut len = 0u32;
            for (field, text) in [name, summary, group].iter().enumerate() {
                let terms = a.terms(text);
                len += terms.len() as u32;
                let mut counts: std::collections::BTreeMap<String, u32> = Default::default();
                for t in terms {
                    *counts.entry(t).or_default() += 1;
                }
                for (term, tf) in counts {
                    postings.push(Posting {
                        term,
                        field: field as u32,
                        doc: docid as u64,
                        tf,
                    });
                }
            }
            entries.push(DocEntry {
                entity: docid as u64 * 10,
                len,
                endpoints: None,
            });
        }
        postings.sort_by(|x, y| {
            (x.term.as_str(), x.field, x.doc).cmp(&(y.term.as_str(), y.field, y.doc))
        });
        let stats = write_fulltext_index(
            dir,
            "node_Entity",
            entries.into_iter().map(Ok),
            postings.into_iter().map(Ok),
            4096,
            3,
            &no_cipher,
        )
        .unwrap();
        (
            FulltextReader::open(dir, "node_Entity", false, &no_cipher).unwrap(),
            stats.avg_doc_len,
        )
    }

    fn q(terms: &[&str]) -> FulltextQuery {
        FulltextQuery {
            filters: Vec::new(),
            terms: terms.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn ranks_by_relevance_and_orders_descending() {
        let dir = tmp("rank");
        let (r, avg) = index(
            &dir,
            &[
                ("Alice", "Alice studies databases and Alice writes", "g1"),
                ("Bob", "Bob mentions Alice once", "g1"),
                ("Carol", "unrelated text entirely", "g1"),
            ],
        );
        let hits = search(&r, &q(&["alice"]), avg, Bm25Params::default(), 10).unwrap();
        assert_eq!(hits.len(), 2, "Carol does not mention Alice");
        assert_eq!(hits[0].doc, 0, "three occurrences beats one");
        assert_eq!(hits[1].doc, 1);
        assert!(
            hits[0].score > hits[1].score,
            "scores must order descending: {hits:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A document matching two of the disjunction's terms beats one matching either
    /// alone — the property `idf`'s non-negativity exists to guarantee.
    #[test]
    fn matching_more_terms_scores_higher() {
        let dir = tmp("more-terms");
        let (r, avg) = index(
            &dir,
            &[
                ("one", "alpha", "g1"),
                ("two", "alpha beta", "g1"),
                ("three", "beta", "g1"),
            ],
        );
        let hits = search(&r, &q(&["alpha", "beta"]), avg, Bm25Params::default(), 10).unwrap();
        assert_eq!(hits[0].doc, 1, "the only document with both: {hits:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The filter half is required and contributes nothing to the score. Both halves of
    /// that matter: `g2` documents are excluded, and the surviving order is the order the
    /// unfiltered query would have given.
    #[test]
    fn a_field_filter_restricts_without_scoring() {
        let dir = tmp("filter");
        let (r, avg) = index(
            &dir,
            &[
                ("Alice", "alpha alpha alpha", "g1"),
                ("Bob", "alpha", "g1"),
                ("Mallory", "alpha alpha alpha alpha", "g2"),
            ],
        );
        let unfiltered = search(&r, &q(&["alpha"]), avg, Bm25Params::default(), 10).unwrap();
        assert_eq!(unfiltered.len(), 3);
        assert_eq!(unfiltered[0].doc, 2, "the g2 document scores highest");

        let filtered = search(
            &r,
            &FulltextQuery {
                filters: vec![vec![FilterAlternative {
                    field: 2,
                    terms: vec!["g1".into()],
                }]],
                terms: vec!["alpha".to_string()],
                ..Default::default()
            },
            avg,
            Bm25Params::default(),
            10,
        )
        .unwrap();
        assert_eq!(
            filtered.iter().map(|h| h.doc).collect::<Vec<_>>(),
            [0, 1],
            "g2 is excluded and the rest keep their relative order"
        );
        // The filter term must not have added weight: a surviving document scores
        // exactly what it scored without the filter.
        for h in &filtered {
            let same = unfiltered.iter().find(|u| u.doc == h.doc).unwrap();
            assert_eq!(
                h.score, same.score,
                "doc {} scored differently once a filter was added",
                h.doc
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Alternatives *within* a filter group are OR; separate groups are AND.
    #[test]
    fn filter_groups_are_and_alternatives_within_one_are_or() {
        let dir = tmp("and-or");
        let (r, avg) = index(
            &dir,
            &[
                ("Alice", "alpha", "g1"),
                ("Bob", "alpha", "g2"),
                ("Carol", "alpha", "g3"),
            ],
        );
        let or = search(
            &r,
            &FulltextQuery {
                filters: vec![vec![
                    FilterAlternative {
                        field: 2,
                        terms: vec!["g1".into()],
                    },
                    FilterAlternative {
                        field: 2,
                        terms: vec!["g3".into()],
                    },
                ]],
                terms: vec!["alpha".into()],
                ..Default::default()
            },
            avg,
            Bm25Params::default(),
            10,
        )
        .unwrap();
        assert_eq!(or.iter().map(|h| h.doc).collect::<Vec<_>>(), [0, 2]);

        // Two groups that cannot both hold: an AND of disjoint filters matches nothing.
        let and = search(
            &r,
            &FulltextQuery {
                filters: vec![
                    vec![FilterAlternative {
                        field: 2,
                        terms: vec!["g1".into()],
                    }],
                    vec![FilterAlternative {
                        field: 2,
                        terms: vec!["g2".into()],
                    }],
                ],
                terms: vec!["alpha".into()],
                ..Default::default()
            },
            avg,
            Bm25Params::default(),
            10,
        )
        .unwrap();
        assert!(and.is_empty(), "{and:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A wildcard finds exactly the documents a scan of their terms finds, for each form,
    /// and scores them as if the query had named the matching terms.
    #[test]
    fn a_wildcard_finds_what_a_scan_of_the_terms_finds() {
        let dir = tmp("wildcards");
        let syl = ["an", "ber", "co", "dan", "el", "fan", "gu", "han"];
        let names: Vec<String> = (0..600usize)
            .map(|i| {
                format!(
                    "{}{} {}{}",
                    syl[i % 8],
                    syl[i / 8 % 8],
                    syl[i / 3 % 8],
                    i % 7
                )
            })
            .collect();
        let docs: Vec<(&str, &str, &str)> = names.iter().map(|n| (n.as_str(), "", "g")).collect();
        let (r, avg) = index(&dir, &docs);
        let a = Analyzer::new(&[]);
        let ask = |terms: &[&str], patterns: &[TermPattern]| {
            let q = FulltextQuery {
                patterns: patterns.to_vec(),
                ..q(terms)
            };
            search(&r, &q, avg, Bm25Params::default(), 10_000).unwrap()
        };
        for text in ["an", "dan", "danel", "n", "3", "zzz", "fanfan"] {
            for p in [
                TermPattern::Prefix(text.into()),
                TermPattern::Suffix(text.into()),
                TermPattern::Contains(text.into()),
            ] {
                let mut terms: Vec<String> = names.iter().flat_map(|n| a.terms(n)).collect();
                terms.retain(|t| p.matches(t));
                terms.sort();
                terms.dedup();
                let named: Vec<&str> = terms.iter().map(String::as_str).collect();
                assert_eq!(
                    ask(&[], std::slice::from_ref(&p)),
                    ask(&named, &[]),
                    "{p:?}"
                );

                // The score is the sum over those terms, however the postings were batched.
                let texts: Vec<Vec<String>> = names.iter().map(|n| a.terms(n)).collect();
                for hit in ask(&[], std::slice::from_ref(&p)) {
                    let own = &texts[hit.doc as usize];
                    let mut want = 0.0;
                    for t in &terms {
                        let tf = own.iter().filter(|o| *o == t).count() as u32;
                        if tf > 0 {
                            let df = texts.iter().filter(|d| d.contains(t)).count() as u64;
                            let idf = bm25::idf(names.len() as u64, df);
                            // One more term than the name has: its group, "g".
                            let len = own.len() as u32 + 1;
                            want += bm25::term_score(idf, tf, len, avg, Bm25Params::default());
                        }
                    }
                    assert!((hit.score - want).abs() < 1e-9, "{p:?} {hit:?} {want}");
                }

                let mut got: Vec<u64> = ask(&[], std::slice::from_ref(&p))
                    .iter()
                    .map(|h| h.doc)
                    .collect();
                got.sort_unstable();
                let want: Vec<u64> = (0..names.len())
                    .filter(|i| a.terms(&names[*i]).iter().any(|t| p.matches(t)))
                    .map(|i| i as u64)
                    .collect();
                assert_eq!(got, want, "{p:?}");
            }
        }
        // A repeated term counts each time.
        let dan = a.terms(&names[3])[0].clone();
        let (once, twice) = (ask(&[&dan], &[]), ask(&[&dan, &dan], &[]));
        assert!(!once.is_empty());
        assert!((twice[0].score - 2.0 * once[0].score).abs() < 1e-9);
        // A term named outright and matched by a wildcard too scores once, not twice.
        assert_eq!(
            ask(&[&dan], &[TermPattern::Prefix(dan.clone())]),
            ask(&[], &[TermPattern::Prefix(dan.clone())])
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The caller's check stops a wildcard query, which is how a deadline reaches it.
    #[test]
    fn a_failing_check_stops_the_search() {
        let dir = tmp("check");
        let (r, avg) = index(&dir, &[("Alice", "alpha", "g1")]);
        let query = FulltextQuery {
            patterns: vec![TermPattern::Contains("l".into())],
            ..Default::default()
        };
        let err = search_checked(&r, &query, avg, Bm25Params::default(), 10, &|| {
            anyhow::bail!("out of time")
        })
        .unwrap_err();
        assert!(err.to_string().contains("out of time"), "{err:#}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Identical scores must come back in a stable, repeatable order, or the same query
    /// answers differently run to run.
    #[test]
    fn ties_break_on_docid_so_results_are_deterministic() {
        let dir = tmp("ties");
        let (r, avg) = index(
            &dir,
            &[
                ("same", "alpha", "g1"),
                ("same", "alpha", "g1"),
                ("same", "alpha", "g1"),
            ],
        );
        let first = search(&r, &q(&["alpha"]), avg, Bm25Params::default(), 10).unwrap();
        assert_eq!(first.iter().map(|h| h.doc).collect::<Vec<_>>(), [0, 1, 2]);
        for _ in 0..16 {
            let again = search(&r, &q(&["alpha"]), avg, Bm25Params::default(), 10).unwrap();
            assert_eq!(
                again.iter().map(|h| h.doc).collect::<Vec<_>>(),
                [0, 1, 2],
                "a repeated query must not reorder ties"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn limit_truncates_the_ranked_list_not_the_candidate_set() {
        let dir = tmp("limit");
        let (r, avg) = index(
            &dir,
            &[
                ("d0", "alpha", "g1"),
                ("d1", "alpha alpha", "g1"),
                ("d2", "alpha alpha alpha", "g1"),
            ],
        );
        let hits = search(&r, &q(&["alpha"]), avg, Bm25Params::default(), 1).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(
            hits[0].doc, 2,
            "the best document survives the limit, not the first found"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Absent terms and empty queries are ordinary answers, not errors — a caller that
    /// searched for a word nobody wrote should get nothing back and no failure.
    #[test]
    fn absent_terms_and_empty_queries_return_nothing() {
        let dir = tmp("absent");
        let (r, avg) = index(&dir, &[("Alice", "alpha", "g1")]);
        let p = Bm25Params::default();
        assert!(search(&r, &q(&["nobodywrotethis"]), avg, p, 10)
            .unwrap()
            .is_empty());
        assert!(search(&r, &q(&[]), avg, p, 10).unwrap().is_empty());
        assert!(search(&r, &q(&["alpha"]), avg, p, 0).unwrap().is_empty());
        // A term that exists plus one that does not still returns the real match.
        assert_eq!(
            search(&r, &q(&["alpha", "nobodywrotethis"]), avg, p, 10)
                .unwrap()
                .len(),
            1
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
