# noaa

Weather measurements: filters on ranges, sorting, terms and date-histogram buckets, `top_hits` (the best documents of each bucket) and `top_metrics`, and geo grids. One document per station and day, from 2014 to 2016, 33,659,481 documents (995 MB compressed). The whole corpus was compared.

## Test procedures

Four test procedures: `append-no-conflicts` (default), its index-only form, `top_metrics` and `aggs`. The three `auto_date_histogram` operations are not ported.

## Result

Data compared: all 33,659,481 documents.

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 39 | 34 | 0 | 5 | 3 | 11 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- Significant terms. Three operations differ, because the two engines use different formulas. 1,570 buckets are equal; the lists of terms differ.
- Geohash grid. 1,917 of 6,824 OpenSearch cells differ (Solr has 6,353 cells): 1,409 by exactly 7 documents, 438 by exactly 14 and 70 by other amounts. The sums are zero in every week. In the six cells that were examined, the documents lie on a cell edge. OpenSearch assigns such a point to the upper cell and Solr to the lower one. The 70 other cells were not explained.
- Geotile grid. All 471 cells are equal. The first verdict was a fault of the comparison tool, which counted a per-week total as an extra bucket. The table above keeps the verdict of that full-size run.
- OpenSearch 3.10.0 refuses `top_metrics` (HTTP 400), so ten operations have no reference answer.

## Not tested

- Ten `top_metrics` operations have no OpenSearch answer. The Solr form was checked against an independent computation over all 5,363,682 matching documents and had no difference.
- One latest-document operation returns documents and no bucket, so the comparison tool read nothing.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/noaa --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
