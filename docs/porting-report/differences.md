# Differences between the engines

Where both engines use the same Lucene component, the answers matched in the tests: counts, boolean filters, term and phrase search, numeric and date sorts, and BM25 scores on `pmc`. Differences come from approximations, formulas, ties and shapes of answers. Most rows marked "different" in this report are explained by the engines or by the comparison tool. Two sets are not: `clickbench` query q06 (Solr is off by 1 from the exact count, no cause found) and 70 `noaa` grid cells. Defects of the port that were found along the way were fixed. The causes are grouped below.

## Aggregations

**Distinct counts.** OpenSearch `cardinality` is always a HyperLogLog++ estimate. Solr's `hll` function counts exactly only on one collection and only for a text field that holds one value per document. For numbers and dates it estimates, even on one shard (6,341 against a true 6,381). On 65.8 million `http_logs` documents the true count of client addresses is 565,763. Solr is 0.08 percent low and OpenSearch 0.22 percent high. Solr SQL `COUNT(DISTINCT)` is exact.

**Percentiles.** Both engines estimate percentiles with the t-digest method at the same setting (compression 100). They use two different implementations. Solr builds an `AVLTreeDigest` and OpenSearch a `MergingDigest`. Solr's result depends on the order in which values arrive. That the two implementations cause the differences seen in the benchmark queries is reasoned from the source and shown on 300 orders of values outside the engines. It was not shown inside the engines on these queries. On `http_logs` the same request repeated eight times gave eight different sets of percentiles in Solr, and one set in three OpenSearch runs. The 95th percentile took seven values, from 16,818 to 17,335, against an exact 16,554 (OpenSearch 17,166). One run can land nearer the exact value than OpenSearch, but Solr's answer changes on every run. On `elb_logs` (5,000,000 rows, exact values from DuckDB) the median error at the 99th percentile per backend was 9.5 percent in OpenSearch and 52 percent in Solr (88 groups). At the 95th percentile per status (10 groups) the median error was 1.8 percent in OpenSearch and 2.2 to 3.5 percent in Solr, both at most 14.6 percent.

**Percentile ranks.** OpenSearch returns an estimate. At a value that 6,260 of 10,000,000 documents share, it returns 0.0313 percent, halfway between "below" (0) and "at most" (0.0626). Solr's form returns exact counts.

**Significant terms.** OpenSearch scores with JLH. Solr sorts by `relatedness`, a different quantity. JLH recomputed from Solr's counts reproduces OpenSearch's order. Solr also lists terms with a score of zero or less, which a facet cannot drop (16 of 126 rows in `noaa`).

**Tuples of several fields.** `multi_terms` and `composite` give a flat list with one global limit in OpenSearch. Solr limits each level. Solr applies the limit to each field separately, so it returns 70 groups where OpenSearch returns 10. The 10 groups of OpenSearch are among the 70, with the same counts.

**Approximate terms in OpenSearch.** With concurrent segment search, its `terms` counts can be partial (498 for a station with 1,095 documents). With five shards, the error bound of one geonames count was 72,399.

**Empty buckets.** `avg` of an empty bucket is `0.0` in Solr and `null` in OpenSearch.

## Text scoring and merging

**Scores.** For 50 queries on `pmc` the score sequences of the two engines were identical. This suggests that both use Lucene's BM25 with the same settings and the same text analysis, but the two sources were not compared. In `big5`, OpenSearch maps `message` as `match_only_text`, which gives every match the same score. Solr gives BM25 scores. A top list by score is therefore arbitrary in one engine and ordered in the other.

**Hybrid queries.** OpenSearch merges lists with a normalised mean. Solr 10.1 has reciprocal rank fusion only. The reported totals differ. In one row the union of the sub-queries holds 643 documents, and Solr reports 535, the count of its largest sub-query. In the three-condition rows at full size OpenSearch 3.10.0 reports a total of 10,000, its default cap. Its hybrid total also falls below the true count in other rows: 122 against 1,614, and 3,912 against 1,606,467. The cause is documented from the source: each sub-query keeps a heap of the request size, and documents below its cut are never counted. The dependence on request size was measured: the total reaches 1,614 only when the window holds every match. Solr aggregates the union next to a hybrid query. OpenSearch aggregated a set that depends on the requested size.

## Geo

**Points on an edge.** OpenSearch stores each point with reduced precision, so a point exactly on the outline of a polygon can end up outside it. Solr counts points on the edge and up to 5e-7 degrees outside. This gave 359 against 364 on a test collection with points added on the outline. In `geopointshape` at full size, Solr counts 11 more points in the polygon and 16 more in the box, out of about 12 million.

**Grid cells.** In `noaa`, OpenSearch has 6,824 geohash cells and Solr 6,353. 1,917 cells differ: 1,409 by exactly 7 documents, 438 by exactly 14, and 70 by other amounts. The sum is zero in every week. For six cells that were examined one by one, a point on a cell edge goes to the upper cell in OpenSearch and to the lower one in Solr. The 70 cells that differ by other amounts were not explained.

**Non-point shapes.** For 199,688 linestrings, Solr returns 1 and 2 more documents than OpenSearch. The setting that removes this did not index a large shape in 30 minutes.

## Vectors

**Recall depends on breadth.** At the default, Solr searches as many candidates as `k`, and OpenSearch uses 100 unless the index sets another value. The vectorsearch index sets 256. The Lucene engine applied that setting. In the one test made with faiss it did not: the default recall equalled the recall at 100. OpenSearch honours a per-query `ef_search` in both of its engines, Lucene and faiss, even though its documentation says the Lucene engine ignores it. On 1,000,000 vectors recall at top 100 was 0.7283, 0.8588 and 0.9215 in OpenSearch against 0.7845, 0.9040 and 0.9537 in Solr (100, 256 and 512 candidates, one segment each).

**Quantisation.** OpenSearch 7-bit scalar quantisation gave a recall of 0.1306 at top 100, against 0.8743 for the same engine unquantised. Both numbers come from one run of 10,000 queries on 1,000,000 vectors (2026-12-17). The recall figures above are another run, of 1,000 queries, and give 0.8588 for OpenSearch at 256 candidates. A defect in the k-NN plugin's copy of Lucene's legacy quantiser writer was reported to the project. Solr 10.1 does not re-score quantised vectors by default.

## Paging and sorting

**Ties.** Documents with equal sort values come out in each engine's own order. `search_after` reads the next page from the sort values of the last document seen. In `big5`, over 20 pages of 100 on the full 116,000,000-document corpus (not the 10,000,000 compared elsewhere), OpenSearch skipped 287 of 2,187 documents on a date sort. Solr skipped 0 of 1,959, because its cursor breaks ties by id.

## SQL

Solr SQL silently drops `OFFSET` on an aggregation. Scalar functions such as `CASE` or `REGEXP_REPLACE` fail or are ignored. Two nested `hashJoin` expressions stalled in 4 of 10 runs on a single node at a small scale factor.

## Solr gaps and their status

| Solr gap | What a user sees | Status |
|---|---|---|
| Distinct count is an estimate for numbers and dates | Counts differ from the true value by up to 2.9 percent | documented in the converter |
| Percentile digest depends on arrival order | Different percentiles on every run | not filed |
| SQL drops `OFFSET` on an aggregation | A paged query returns the first page | open upstream since 2016; a partial fix in 9.0 |
| Hybrid hit total is the largest sub-query | `numFound` below the union | fixed in 9.12 and 10.2 |
| No score-normalising combiner | Only reciprocal rank fusion | left out on purpose; needs a plugin jar |
| No cursor next to a hybrid query | HTTP 400 | worked around with a filter on sort values |
| No top documents per bucket | One document per bucket is possible as nested terms | open upstream since 2015 |
| Facet keys must be schema fields | Scripted keys have no facet form | streaming expressions used instead |
| Config set uploaded again under the same name | Collections keep the old schema without an error | reported by others; the converter now avoids a shared name |
| No default re-score for quantised vectors | Lower recall at 1 bit | native re-scoring expected in 10.2 |
| No IVF or trained vector index | `train-*` procedures not ported | discussed upstream |
| No reverse search (percolate) | Percolator workload not ported | open upstream since 2013 |
| No searchable snapshots | Snapshot operations not ported | proposal discarded |
| Spatial field needs a JTS jar on the server class path | Polygon queries fail without it | documentation gap |
