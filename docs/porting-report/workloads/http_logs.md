# http_logs

Search over web server logs of the 1998 World Cup: range and term filters, date histograms, sorting, paging and many aggregations (the `intra-segment` set), plus indexing variants. These are a sorted index, updates, ingest pipelines and reindex. The corpus has 247,249,096 requests in seven files, one collection per file. The comparison loaded the first six files and 1,000 lines of the seventh. The download for this corpus was removed from the OpenSearch Benchmark main branch; see the data access page.

## Test procedures

Eight test procedures, among them `append-no-conflicts` (default), a sorted-index form, an update form and a reindex form. One ingest pipeline form runs the baseline, grok or geoip pipeline. Grok cuts a log line into fields by pattern. Geoip looks up a place for an IP address. The gRPC procedure and the search-pipeline procedure are not ported.

## Result

Data compared: first 65,786,472 of 247,249,096 documents.

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 47 | 37 | 6 | 4 | 0 | 2 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- Distinct counts. Against exact counts from the files (565,763 client addresses, 33,286 sizes), Solr is 0.08 and 0.73 percent low, and OpenSearch is 0.22 percent high and 0.82 percent low. The two engines estimate.
- Percentiles. Solr's answer depends on document order. The same request repeated eight times gave eight different sets of percentiles in Solr; three OpenSearch runs gave the same set.
- Significant terms use different formulas, so the lists differ.
- Matrix statistics are equal when Solr's power sums (sums of values, squares and products) are turned into mean, variance, covariance and correlation.

## Not tested

- The seventh file (181,463,624 documents) did not fit on disk.
- The grok pipeline was checked on 1,000 lines per file built by hand, because the unparsed files answer 403. The geoip pipeline needs a database that is not shipped.
- Two gRPC operations (a binary request protocol that Solr lacks) are skipped, and `scroll` has no fixed request body.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/http_logs --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
