# nyc_taxis

Yellow taxi trips of New York City in 2015: range filters, date and numeric buckets with sub-metrics, time zones, and sorts. The corpus has 165,346,692 trips (4.8 GB compressed). The comparison used the first 5,000,000. The Solr tree adds one geo query (`trip_query_boolean`) that has no upstream counterpart.

**Earlier work.** The workload was ported by hand in earlier pull requests, and the converter's output is merged with it. The operation `trip_query_boolean` was added by Deepti Bharadwaj. It now lives in `operations/extra.json`, and its circles are written as `Intersects(BUFFER(...)) distErrPct=0`, because `geofilt` on this field type matches more than the circle.

## Test procedures

Six test procedures, among them `append-no-conflicts` (default), a sorted form, `update` and two longevity runs. The searchable snapshot procedure is not ported, because Solr has no counterpart.

## Result

Data compared: first 5,000,000 of 165,346,692 documents.

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 13 | 12 | 1 | 0 | 4 | 0 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- A bucket sum with metrics is within tolerance but not equal: `tip_amount` is a half-precision float in OpenSearch, so its sum is 207,118.225 where the lines sum to 207,118.48. Solr gives 207,118.48.
- The two sorts on `tip_amount` pass the comparison tool within a tolerance. Ascending returns the first 1,000 documents in identical order. Descending returns the same 1,000 documents in another order at 132 positions. OpenSearch sorts by the half-precision rounded value (reasoned from the mapping).
- The extra Solr geo query differs from OpenSearch by 0 to 64 documents on circle edges, within 0.6 m of the radius.

## Not tested

- 160,346,692 documents were not loaded.
- Four operations are not ported: the `auto_date_histogram` forms, because OpenSearch picks the interval from the data.
- Snapshot operations are not ported.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/nyc_taxis --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
