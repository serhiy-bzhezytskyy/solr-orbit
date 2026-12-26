# clickbench

ClickBench is a web-analytics benchmark: counts, sums, distinct counts, group-by queries with sort and limit, URL and search-phrase filters and deep paging over one wide table of page-view events. The workload has the queries in PPL and as OpenSearch search requests (the `dsl-q*` set). Solr runs the first form through SQL and streaming expressions, and the second as JSON requests with facets. The full corpus has 99,997,497 rows (23.7 GB compressed). The comparison used the first 2,000,000 rows. The corpus is licensed for non-commercial use and is no longer hosted by the workload; see the data access page.

## Test procedures

Five test procedures: `clickbench` (PPL form), `dsl-clickbench` (default in Solr), their two `-test` forms, and `streaming-agg-clickbench`. One upstream procedure that repeats the queries for an OpenSearch-only engine is not ported. The SQL forms need Solr started with the `sql` module.

## Result

Data compared: first 2,000,000 of 99,997,497 rows.

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 77 | 57 | 15 | 5 | 4 | 8 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- Distinct counts. Solr SQL `COUNT(DISTINCT UserID)` returns 280,076, the exact value read from the file. OpenSearch returns an estimate (280,349). The `hll` form in Solr gives 271,953 (2.9 percent low), because `hll` is an estimate on numbers.
- Tuple lists. Nine DSL operations return more buckets in Solr than in OpenSearch, because Solr limits every level separately. All OpenSearch buckets are present with equal counts.
- Deep paging. Solr SQL silently drops `OFFSET` on an aggregation, so paged queries return the first page.

## Not tested

- 97,997,497 rows were not loaded; the whole file never finished downloading and needs more than 230 GB of disk.
- Query 20 asks for a user id that is not in the first 2,000,000 rows; both engines return nothing.
- Four queries that need scripted keys have no facet form; they exist as streaming expressions and match values computed from the file.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/clickbench --test-procedure=dsl-clickbench
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
