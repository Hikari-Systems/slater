# 09 · Procedures & algorithms

Slater exposes a fixed, whitelisted set of procedures you invoke with `CALL`:
vector search, six graph algorithms, schema introspection, and two `slater.*`
admin procedures. There is no user-defined-procedure mechanism — the list on this
page is the whole surface, and any `CALL` outside it is rejected as read-only.

## Two places procedures run

This distinction matters in practice, so it comes first.

- **Engine procedures** run inside the query engine. They participate in a larger
  query, support `YIELD … WHERE`, and work both over a Bolt connection *and*
  through the in-process `slater query` tool. These are `db.idx.vector.queryNodes`,
  the `algo.*` family, `db.meta.stats`, `db.constraints`, `dbms.procedures`, and
  `dbms.functions`.
- **Server interceptions** are answered by the Bolt server *before* the query
  parser runs, straight from the resident manifest. They only work **over a live
  Bolt connection** — not through `slater query`, whose parser rejects them.
  These are `db.labels`, `db.relationshipTypes`, `db.propertyKeys`, the
  `SHOW INDEXES` / `db.indexes` family, and the server-info commands
  (`SHOW DATABASES`, `SHOW VERSION`, `dbms.components`, and so on).

The practical consequence:

```sh
# Over Bolt: works
CALL db.labels()            # => [{label: 'Person'}, {label: 'Company'}, {label: 'Product'}]

# Through `slater query`: rejected, because db.labels() is a server interception
slater query social 'CALL db.labels()'
# => parse query: Slater is read-only; the 'CALL' clause is not permitted
```

`db.meta.stats` gives you the same counts as an engine procedure, so it works in
both contexts.

## Vector search

```cypher
CALL db.idx.vector.queryNodes('Product', 'embedding', 3, vecf32([0.9, 0.8, 0.1, 0.05]))
YIELD node, score
RETURN node.sku, node.title, score
```

```json
{"columns": ["node.sku", "node.title", "score"],
 "rows": [["CMP-1", "A-0 Compiler", -4.06e-8],
          ["NAV-1", "Orbital Calculator", 0.00224],
          ["BMB-1", "Bombe", 0.524]]}
```

The four arguments are `(label, property, k, queryVector)`; `YIELD node, score` is
mandatory and `score` is the metric distance in **ascending** order (nearest
first). This is the one procedure with its own dedicated `CALL … YIELD` shape, and
it needs a pre-built vector index or it errors. The full treatment — metrics,
index creation, tuning — is in [10 Vector search](10-vector-search.md).

## Graph algorithms (`algo.*`)

Six algorithms, all read-only engine procedures. Each returns one row per node
(except `BFS`, which returns a single row describing the traversal).

```cypher
CALL algo.pageRank('Person', 'KNOWS')
YIELD node, score
RETURN node.name, score ORDER BY score DESC LIMIT 3
```

```json
{"columns": ["node.name", "score"],
 "rows": [["Katherine Johnson", 0.301],
          ["Edsger Dijkstra", 0.259],
          ["Grace Hopper", 0.209]]}
```

| Procedure | Arguments | `YIELD` columns |
|---|---|---|
| `algo.BFS` | `(source: Node, maxLevel: Int, relationshipType: String\|null)` — `maxLevel ≤ 0` = unlimited | `nodes`, `edges` (lists; one row) |
| `algo.WCC` | `([config])` — optional `{nodeLabels, relationshipTypes}` | `node`, `componentId` |
| `algo.pageRank` | `(label: String\|null, relationshipType: String\|null)` | `node`, `score` |
| `algo.HarmonicCentrality` | `([config])` | `node`, `score`, `reachable` |
| `algo.betweenness` | `([config])` — exact Brandes; `samplingSize`/`samplingSeed` accepted but ignored | `node`, `score` |
| `algo.labelPropagation` | `([config])` — optional `maxIterations` (default 10) | `node`, `communityId` |

`componentId` and `communityId` are the smallest internal node id in the group, so
they are stable labels rather than sequential counters. In a config map, an unknown
*key* is an error, but an unknown label/relationship-type *name* is silently
dropped.

There is no `shortestPath` procedure — shortest paths are a query-language
construct instead ([07 Querying](07-querying.md)).

## Introspection

### Engine: `db.meta.stats`

Whole-graph counts, served from the manifest with no scan:

```cypher
CALL db.meta.stats() YIELD nodeCount, relCount, labelCount
RETURN nodeCount, relCount, labelCount
```

```json
{"columns": ["nodeCount", "relCount", "labelCount"], "rows": [[12, 17, 3]]}
```

It also yields `labels` and `relTypes` (name→count maps), `relTypeCount`, and
`propertyKeyCount`.

### Server interceptions (Bolt only)

| Statement | Columns |
|---|---|
| `CALL db.labels()` | `label` |
| `CALL db.relationshipTypes()` | `relationshipType` |
| `CALL db.propertyKeys()` | `propertyKey` |
| `SHOW INDEXES` | `id`, `name`, `state`, `type`, `entityType`, `labelsOrTypes`, `properties`, `indexProvider`, … |
| `CALL db.indexes()` | Neo4j-4.x shape of the same |
| `SHOW DATABASES` / `SHOW VERSION` / `dbms.components()` | server/database metadata |

```json
// SHOW INDEXES on the social graph
[{"name": "node_Person_email", "type": "RANGE", "entityType": "NODE",
  "labelsOrTypes": ["Person"], "properties": ["email"], "indexProvider": "range-1.0"},
 …]
```

Range indexes report provider `range-1.0`; vector indexes appear as
`vector_<label>_<property>` with provider `vector-2.0`; full-text indexes appear as
`fulltext_<name>` with type `FULLTEXT` and provider `fulltext-1.0`, their
`entityType` being `NODE` or `RELATIONSHIP` according to what they index. Slater enforces no
uniqueness/existence constraints, so `SHOW CONSTRAINTS` and `db.constraints()` are
always empty.

The compatibility surface (which client expects which `SHOW` spelling, including
the Memgraph variants like `SHOW STORAGE INFO`) is detailed in
[17 Client compatibility](17-client-compatibility.md).

## `slater.*` procedures

### `slater.consolidate()`

Folds the writable delta into a fresh base generation and returns its UUID:

```cypher
CALL slater.consolidate()
```

```json
{"columns": ["generation"], "rows": [["e448f67b-6bb2-4b23-a66a-1b3ee3a23935"]]}
```

It is an admin operation available only when the writable layer is enabled, and it
spawns the `slater-build` binary — so `delta.builderBin` must resolve to it. See
[11 Writing data](11-writing-data.md).

### `slater.diagnostics()`

A load-test health snapshot (also spelled `SHOW SERVER DIAGNOSTICS`), yielding
`metric`, `value` rows — uptime, RSS, connection occupancy, query counters, and a
latency histogram. It is **gated**: it errors unless `loadTestDiagnostics=true`,
which also prints a startup warning not to enable it on a production replica. See
[13 Deployment](13-deployment.md) and [16 Performance tuning](16-performance-tuning.md).

## Full-text search

`db.idx.fulltext.queryNodes(label, query)` searches a full-text index declared at
build time ([05 Building graphs](05-building-graphs.md)) and yields `node` and
`score`; `db.idx.fulltext.queryRelationships` is the relationship form and yields
`relationship` instead.

```cypher
CALL db.idx.fulltext.queryNodes('Entity', $query)
  YIELD node, score
  RETURN node.name, score ORDER BY score DESC LIMIT 10;
```

Three things to know:

- **`score` is BM25 and orders DESCENDING** — larger is a better match. This is the
  opposite of `db.idx.vector.queryNodes`, whose `score` is a *distance* ordered
  ascending. The two procedures share a namespace and disagree on the convention.
- **There is no `k` argument.** The result set is bounded by `fulltext.maxHits`
  (default 10 000); use `LIMIT` to take fewer.
- **The query language is small on purpose:** `(@field:"value"|"value") (term |
  term)`. The filter half is required and contributes nothing to the score; the
  term half is a disjunction and is what scores. A term may be a wildcard: `word*`,
  `*word` or `*word*` (see [below](#wildcards)). Phrases, other wildcards, negation
  and ranges are **not** supported and are refused with an error rather than silently
  matching nothing. A field filter's value is matched by its terms, not as an exact
  phrase, so treat it as a narrowing filter rather than an equality predicate.

**Writes are visible immediately.** The built index covers the core generation;
everything written since — sealed segments and the write delta — is served by an
overlay scan that analyzes the affected documents' current text at query time, and
those documents are suppressed in the index arm so nothing is scored twice or from a
stale copy. A node created, edited or deleted through the writable layer therefore
searches correctly straight away, with no consolidation needed. This is cheap here
only because text stays an ordinary property; an embedding, which is routed out of
the property record, needs the much larger machinery in
[10 Vector search](10-vector-search.md).

### How text becomes terms

Both the builder and the query path run one analyzer, and they must agree — if they split
text differently nothing errors, the term is simply never found and a search quietly
returns less than it should.

- **Separators** are ASCII whitespace plus
  ``! " # $ % & ' ( ) * + , - . / : ; < = > ? @ [ \ ] ^ ` { | } ~``. Anything else is a
  term character.
- **`_` is not a separator.** `group_id` is one token, not two — which is what makes a
  field filter like `(@group_id:"x")` resolvable at all.
- **Non-ASCII punctuation is not a separator either.** A curly apostrophe or an em dash is
  an ordinary term character, so `don't` written with U+2019 is one token while the same
  word with an ASCII `'` is two. Surprising, and deliberate: the contract is the one
  FalkorDB-dialect clients sanitise their queries against, and diverging would mean a query
  split one way and an index built another.
- **Case is folded at both ends**, so matching is case-insensitive.
- **Stop words** declared on the index are dropped when it is built *and* when a query is
  parsed, so a stop word cannot be searched for at all.
- **There is no stemming.** `running` does not match `runs`. That is a recall limit rather
  than a defect, and the format reserves a field for a stemmer so adding one later is not
  a rebuild of the format.

### Wildcards

A `*` at the start or end of a word in the term half matches inside terms:

```cypher
CALL db.idx.fulltext.queryNodes('Entity', '(*mab* | alpha*)')
  YIELD node, score
  RETURN node.name, score ORDER BY score DESC LIMIT 10;
```

- `word*` is a seek into the sorted term dictionary. `*word` and `*word*` read the whole
  dictionary once, so they cost the size of the vocabulary rather than of the text. All
  three then read the postings of every term they match, so a very short pattern is the
  expensive kind. The query timeout applies throughout.
- The number of terms a wildcard stands for is **not capped**, so nothing is left out
  silently. `fulltext.maxHits` still bounds the rows returned.
- It matches within one term. `*non-small*` is refused, because `-` separates terms; to
  find text containing a phrase, search for its longest word and filter the hits:
  `… YIELD node WHERE toLower(node.name) CONTAINS 'non-small cell'`.
- Stop words do not affect it: `the*` finds `therapy`, though not `the` itself when that
  is a stop word.

### What `score` means

BM25 with the textbook constants — `k1 = 1.2`, `b = 0.75` — matching what other engines
ship. They are not configurable, on purpose: a search that ranked differently here than on
the engine a client was written against would be a compatibility bug rather than an
improvement.

Inverse document frequency is the Lucene form, `ln(1 + (N - df + 0.5) / (df + 0.5))`,
which never goes negative — so a term appearing in most documents contributes very little
but can never *subtract* from a score and push a document that matched two terms below one
that matched a single rare one. Worked example, on an index of three documents:

| Term | `df` | `idf` | score of a one-term document |
|---|---|---|---|
| in every document | 3 | 0.134 | 0.168 |
| in one document | 1 | 0.981 | 1.233 |
| never seen | 0 | 2.079 | 2.614 |

Two consequences for using it:

- **Scores are comparable within one result set, and not between them.** They depend on
  the index's document count and average length, so a score of 2.6 in one query says
  nothing about a 2.6 in another, and a fixed score threshold is not a meaningful filter.
- **The filter half of a query contributes nothing to the score.** `(@group_id:"g")` narrows
  the candidates; only the term half ranks them.

Both arms score with one reconciled `idf`, taken from the built index's statistics,
so a term's weight cannot change depending on which arm found a document. Those
statistics go slightly stale between consolidations: a superseded document still
counts toward the stored `df` and document count, and cannot be subtracted without
its old text. The effect is a uniform downward bias on recently-edited terms,
proportional to the overlay's share of the graph, and it disappears at `CALL
slater.consolidate()`. Ranking is affected; which documents match is not.

Relationship indexes work the same way: an edge created, edited or deleted through
the writable layer searches correctly straight away. (In v0.25.0 an edge index was
served from the core generation alone, so an edge kept its old text — and a deleted
edge kept matching — until a consolidation. Both are fixed in v0.25.1.)

## Not supported

- **User-defined / APOC procedures** — there is no plugin mechanism.

## Next

- Search embeddings in depth: [10 Vector search](10-vector-search.md).
- The query language the algorithms complement: [07 Querying](07-querying.md).
- Client-specific `SHOW` commands: [17 Client compatibility](17-client-compatibility.md).
