# What to watch when moving a workload to Solr

Both engines are built on Lucene. Where they use the same Lucene component, the answers matched: counts, boolean filters, term and phrase search, numeric and date sorts. The differences come from defaults, approximations, formulas, ties and the shape of requests and answers.

This page lists what a person moving a search workload from OpenSearch to Solr is likely to meet. It was collected while the OpenSearch Benchmark workloads were converted for Solr. Versions: Solr 10.1.0 and OpenSearch 3.10.0. It is about answers, not speed. The causes behind the results of this report are in [differences between the engines](differences.md).

## Check these first

These change a result without an error message.

| What | OpenSearch | Solr | What to do |
|---|---|---|---|
| Search body with no `query` in the JSON Request API | matches every document | matches none | send `"query": "*:*"` |
| `OFFSET` in SQL on a query with `GROUP BY` | applied | dropped, the first page comes back | skip the rows in the client |
| A document with no value in an ascending sort | last | first, unless the field type has `sortMissingLast` | set `sortMissingLast="true"` |
| A list of values in a `terms` filter | a real list | one string, split on a comma | choose a separator that no value contains |
| A multi-word match written `text:a b c` | all words searched in the field | only `a` goes to the field, the rest to the default field | write `text:(a b c)` |
| `prefix`, `wildcard`, `regexp` on a text field in the Lucene syntax | value used as written | value lower-cased first | use `{!prefix}`, or keep patterns lower-case |
| Date histogram with an inclusive upper bound | the document on the bound is counted | the range facet stops before `end` | move `end` one gap further |
| `timeAllowed` inside the `params` of a JSON request body | | ignored, the query runs to the end | pass it as a URL parameter |
| Embedding call fails during indexing | the document fails | the document is stored without a vector | count documents that have the vector |

## Defaults that differ

- **Counting hits.** OpenSearch counts exactly up to 10,000 and then reports a lower bound. Solr counts every hit unless `minExactCount` is given, so by default it does more work.
- **Shards.** Several upstream workloads create 5 shards in OpenSearch. The converted Solr collections have 1 unless `num_shards` is set.
- **Significant terms.** OpenSearch drops terms found in fewer than 3 documents. A Solr terms facet keeps them.
- **Vector search breadth.** OpenSearch searches at least 100 candidates per shard (`ef_search`). Solr searches `k` unless `efSearchScaleFactor` widens it. On 20,000 test vectors with `k` 10, recall was 1.00 against 0.91.
- **Time limit for a search.** OpenSearch has a cluster-wide default timeout setting. In Solr a default `timeAllowed` is set per collection.

## Which number is exact

- **Terms aggregations.** OpenSearch counts per shard and per search slice, so large term lists are estimates until `shard_size` is raised. On 33 million documents one station was counted 473 times instead of 1,096. Solr's facet gave the exact value in every case checked. To compare the engines, raise `shard_size` first.
- **Distinct counts.** OpenSearch `cardinality` is always an estimate. Solr `hll` is exact for a single-valued text field on one collection, and an estimate for numbers and dates. Solr SQL `COUNT(DISTINCT)` is exact.
- **Percentiles.** Both estimate with t-digest, with different implementations. In Solr the answer depends on the order in which values arrive, so it can change between identical requests.
- **Variance and standard deviation.** Solr returns the sample versions. OpenSearch returns the population versions by default.
- **Average of an empty bucket.** `null` in OpenSearch, `0.0` in Solr. A count next to the average tells the two cases apart.
- **Sums of large products.** Solr's `mul()` works in 32-bit floats. `pow()` is exact.
- **Stored numbers.** OpenSearch `scaled_float` and `half_float` round on storage. Solr doubles do not, so sums and sort keys differ slightly.

## Aggregations and grouping

- **Histogram range.** OpenSearch takes the range from the data. Solr needs `start`, `end` and `gap` in the request, and buckets begin where `start` says. Align `start` to the interval or every bucket key shifts.
- **Automatic date interval.** Solr has nothing like `auto_date_histogram`.
- **Time zones.** OpenSearch sets a time zone per aggregation. Solr has one `TZ` per request.
- **Empty buckets.** OpenSearch date histograms include empty buckets between the first and last document. A Solr facet with `mincount: 1` leaves them out.
- **Several group keys.** `composite` and `multi_terms` become nested `terms` facets. For `multi_terms`, every level except the last needs `limit: -1`, or groups are lost.
- **One document per group.** Use Solr result grouping. `{!collapse}` changes the meaning of `numFound`.
- **Top documents per bucket.** Solr has no `top_hits`. The request for it is SOLR-7830, open since 2015.
- **A computed group key** (a length, a regular expression, a `CASE`). OpenSearch evaluates a script. A Solr facet needs a field, computed at indexing time.
- **Ignoring a filter.** `global` and `post_filter` become filter tags and `excludeTags`. A bare metric ignores `domain`; wrap it in a query facet.
- **Sampling.** Solr facets have no `sampler`. The same result takes two requests.

## Queries, sorting and paging

- **Default field.** OpenSearch `query_string` searches all fields. Solr searches the field named in `df`.
- **Dates.** OpenSearch reads a date without a zone as UTC. Solr requires the trailing `Z`.
- **Spelling.** `sort=_score` is `score desc`. `now-1d/d` is `NOW-1DAY/DAY`.
- **Several collections.** Solr accepts a list or an alias, but no `_all` and no wildcard. A field missing in one collection is an error, and the same id in two collections is returned once.
- **`search_after`.** Solr's `cursorMark` has no documented way to start from a given value. It includes the unique key, so documents with equal sort values are not skipped. On a date sort over 20 pages, OpenSearch with a single sort value skipped 287 of 2,187 documents and the Solr cursor skipped none.
- **Ties.** Documents with equal sort values come out in each engine's own order.

## Scoring and scripts

- **Text scores.** On `pmc` the scores of 50 queries were identical. A `match_only_text` field gives every match 1.0 and has no positions; Solr's text field keeps positions and BM25 scores.
- **Scripts.** Solr has no Painless and no script in a request. An expression can be registered in `solrconfig.xml` and called by name.
- **`function_score`.** All `field_value_factor` modifiers and the three decay functions can be written as Solr function queries with the same per-document scores. Solr has no built-in `gauss`, `exp` or `linear` decay.
- **Function queries.** There is no `neg`; write `product(-1,x)`. A negative final value becomes 0 without a message. `log` is base 10 and `ln` is natural.

## Geo

- **Points on a polygon's outline.** Solr counts them, and points up to about 5 cm outside. OpenSearch decides on rounded coordinates, and most outline points fall outside.
- **Lines and shapes.** OpenSearch indexes shapes as triangles. Solr's prefix-tree field stores grid cells, so it can return a few extra documents. `RptWithGeometrySpatialField` checks the real geometry; it needs a JTS jar no newer than 1.18.0 (1.17.1 was tested, 1.19.0 fails).
- **Invalid polygons.** Solr refuses a self-intersecting polygon and the whole bulk request fails. `validationRule="repairBuffer0"` repairs it.
- **Grid cells.** A point on a geohash cell edge goes to the upper cell in OpenSearch and to the lower one in a Solr heatmap. `geotile` cells matched.
- **Distance ranges.** `{!frange}` on `geodist` compares 32-bit floats, so a point within millimetres of a range edge can move to the next bucket.

## Vectors

- **Hybrid queries.** OpenSearch merges lists with a normalised mean by default. Solr 10.1 has reciprocal rank fusion only. `search_after`-style cursors are not supported on a combined query.
- **Quantised vectors.** OpenSearch re-scores by default. Solr 10.1 does not; add `rerank` explicitly.
- **7-bit quantisation in OpenSearch** loses most recall at the default setting. Set `confidence_interval`. Reported as opensearch-project/k-NN#3765.
- **Models.** OpenSearch can run the embedding model inside the cluster. Solr calls an external service.

## Loading and configuration

- **Documents with nested objects.** `/update` reads an object as an atomic update and fails. Use `/update/json/docs`.
- **Documents without an id.** OpenSearch always adds one, so indexing twice gives two copies. Solr needs an update processor, which the `_default` config set has, or an id from the client.
- **Re-using a config set name.** Solr can serve the old schema after a config set is deleted and uploaded again under the same name. Use a new name, and read the live schema to check.
- **Heap.** The default 512 MB heap of the Solr Docker image ran out of memory on a 500,000-document load with statistics requests.

## No counterpart in Solr 10.1

Searchable snapshots, pull ingestion from Kafka, an encoder for learned sparse queries, `top_hits`, `auto_date_histogram`, a gRPC interface. A backup repository is node configuration and cannot be created by a request.

## Metrics a benchmark cannot read from Solr

No source was found for indexing time, indexing or merge throttle time, flush time, segment memory and circuit breaker counts. Translog size, merge counts and the time to open a searcher are available.
