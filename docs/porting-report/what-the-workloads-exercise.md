# What the workloads exercise in Solr and OpenSearch

The workloads run a small part of each engine. A good result on them says nothing about the parts below. This holds for OpenSearch with the original workloads as much as for Solr with the ported ones, so it comes mostly from the workloads themselves.

## How it was measured

Code coverage (JaCoCo) on a single node, every test procedure, mostly about 1,000 documents.

| | Solr | OpenSearch |
|---|---|---|
| Version | 10.1.0 | 3.10.0 |
| Workloads | 19 ported | 20 original (`percolator` not run) |
| Test procedures passed | 83 of 87 | 113 of 123 |

In OpenSearch some requests failed inside procedures that passed (159 of 1,206 tasks), for example PPL queries and vector radial search, so its figures are a lower bound.

## Search features that both engines take from Lucene

"run" means the Lucene query or component was used, directly or through another query type.

| Lucene feature | Solr workloads | OpenSearch workloads |
|---|---|---|
| term query | run | run |
| boolean query | run | run |
| phrase query | run | run |
| prefix query | run | run |
| wildcard query | run | run |
| regexp query | run | run |
| fuzzy query | run | run |
| term range query | not run | not run |
| point range query | run | run |
| constant score | run | run |
| dismax query | not run | run |
| boost query | run | run |
| more like this | not run | not run |
| span queries | run | run |
| intervals | run | run |
| vector (kNN) search | run | run |
| block join | run | run |
| highlighting | not run | not run |
| spell checking | not run | not run |
| suggesters | not run | not run |
| rescoring | not run | not run |

The two sets differ in one row. Neither set reaches term range queries, "more like this", highlighting, spell checking, suggestions or rescoring.

## Solr

A part counts when its own work method ran. Classes that only inherit that method are left out.

| Part of Solr | Run | Of |
|---|---|---|
| Query parsers | 14 | 50 |
| Function parsers | 23 | 81 |
| JSON facet aggregations | 11 | 15 |
| Field types | 9 | 29 |
| Streaming expression classes | 27 | 78 |
| Update processors | 17 | 48 |
| Request handlers | 15 | 36 |
| Tokenizers | 1 | 19 |
| Token filters | 3 | 140 |

Not run by any workload:

- **Relevance tools:** `dismax`, `edismax`, complex phrase, boosting, re-ranking, learning to rank.
- **Search features:** highlighting, spell checking, suggestions, "more like this".
- **Joins and grouping:** the query-time `join` and `graph` parsers, `collapse`. Only the block join of nested documents ran.
- **Text analysis:** everything beyond the standard tokenizer, lower-casing, stop words and synonyms.
- **Modules:** 12 of 14, all but `sql` and `language-models`.
- **Cluster behaviour:** distributed search, replication and recovery (one node).

The full lists by name are in [this comment on apache/solr-orbit#131](https://github.com/apache/solr-orbit/issues/131#issuecomment-8199071527).

## OpenSearch

Not run by any workload:

- **Query types** (not requested by name): `fuzzy`, `multi_match`, `more_like_this`, `dis_max`, `constant_score`, `boosting`, `match_phrase_prefix`, `combined_fields`, `has_child`, `has_parent`, `percolate`, `rank_feature`, `distance_feature`, `terms_set`, `span_or`, `span_not`.
- **Aggregations:** all pipeline aggregations, `missing`, `weighted_avg`, `median_absolute_deviation`, `rare_terms`, `scripted_metric`, `geo_bounds`, `geo_centroid`, `reverse_nested`, `parent`, `children`.
- **Search features:** highlighting, suggesters, rescore, collapse.
- **Field types:** `completion`, `search_as_you_type`, `wildcard`, `constant_keyword`, `token_count`, `join`, `percolator`.
- **Text analysis:** no token filter.
- **Modules and plugins:** gRPC, rank evaluation, parent-join, search templates, learning to rank, search relevance, and next to nothing of security, notifications and observability.

## Which workloads carry the coverage

| | Solr | OpenSearch |
|---|---|---|
| Largest single workload | `big5`, 55 % of what the set reaches | `benchmark_logs`, 37 % |
| Most of it | 7 workloads reach 94 % | 9 workloads reach 90 % |
| Add nothing of their own | `so`, `geopointshape`, `treccovid_semantic_search` | `so` |

Percentages here are shares of the methods that the engine's own workload set reaches, not of the engine.

## Does more data change this?

No new part of Solr showed up when the main test procedure of each workload was run again on more data, up to 1,000,000 documents. On `geonames` the set of parts used was almost the same from 1,000 documents to the full 11 million. This was not repeated on OpenSearch.

## Limits

A part counted as used ran at least once. That says nothing about how heavily it was loaded or whether the answer was right. The two engines split their code differently, so the counts of one are not comparable with the counts of the other; the Lucene table is the part that compares.

## Related tickets

- [SOLR-10317](https://issues.apache.org/jira/browse/SOLR-10317), "Solr Nightly Benchmarks": the aim of a benchmark for every function of Solr, open since 2017.
- [apache/solr-orbit#99](https://github.com/apache/solr-orbit/issues/99) and [#131](https://github.com/apache/solr-orbit/issues/131): the current work on continuous benchmarks for Solr, with the open question of which workloads give the needed coverage.
- [opensearch-benchmark-workloads#70](https://github.com/opensearch-project/opensearch-benchmark-workloads/issues/70) and [#726](https://github.com/opensearch-project/opensearch-benchmark-workloads/issues/726): missing aggregation coverage and isolated query operations on the OpenSearch side.
- [luceneutil#137](https://github.com/mikemccand/luceneutil/issues/137): missing faceting coverage in Lucene's benchmarks.
