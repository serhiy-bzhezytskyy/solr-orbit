# noaa_semantic_search

Despite its name this workload uses no model and no vector. It measures hybrid queries over the weather data of `noaa`: two or three plain term or range sub-queries run separately and their ranked lists are merged. It compares hybrid queries alone, next to aggregations, sorting and `search_after` (paging by the sort values of the last document), and against a plain `bool` query. The corpus is the `noaa` file (33,659,481 documents). The table shows the run on 1,000 documents.

## Test procedures

Seven test procedures, among them `hybrid-query-aggs-light` (default), `hybrid-query-aggs-full`, `hybrid-search-sorting` and `search-profiling`. A configuration clash with `noaa` was fixed by giving a shared collection a config set named after its workload.

## Result

Data compared: 1,000 documents (full-size hybrid rows not repeated).

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 17 | 11 | 5 | 1 | 2 | 10 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- Fusion. Solr merges by reciprocal rank fusion, OpenSearch by a normalised mean. Five rows compare the total count only, and the fused order cannot be compared.
- Hit totals. In one row the union of the sub-queries holds 643 documents, and Solr 10.1 reports 535, the count of its largest sub-query. In the three-condition rows at full size OpenSearch 3.10.0 reports a total of 10,000, its default cap. Its hybrid total also falls below the true count in other rows: 122 against 1,614, and 3,912 against 1,606,467. The cause is documented from the source. The dependence on request size was measured.
- Aggregations next to a hybrid query. Solr aggregates the union. OpenSearch aggregated a set that depends on the requested size.
- `search_after`. Solr refuses a cursor with a combined query, so the port uses a filter on the sort values.

## Not tested

- Hybrid operations at full size on the final setup: the full-size collection of that run had no combined-query handler (23 requests answered 404). An earlier full-size pass exists but was not repeated.
- Two operations that OpenSearch itself refuses or answers differently are not ported.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/noaa_semantic_search --test-procedure=hybrid-query-aggs-light
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
