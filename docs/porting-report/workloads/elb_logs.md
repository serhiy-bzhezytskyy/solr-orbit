# elb_logs

Analysis of load balancer access logs. There are 38 analytical queries in PPL. The `t1-*` set covers status codes, latency, clients and scanners. The `t2-*` set holds stress queries with wide group-bys, 90 aggregates, regular expressions and deep paging. The workload has no search requests in JSON, so Solr answers through SQL and streaming expressions. The full corpus has 56,048,585 generated documents. The comparison used the first 5,000,000.

## Test procedures

Three test procedures: `elb_logs` (the 38 queries, needs the `sql` module), `elb_logs-test`, and `append-no-conflicts-index-only`, which is the default in Solr.

## Result

Data compared: first 5,000,000 of 56,048,585 documents.

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 31 | 28 | 0 | 3 | 0 | 7 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- Percentiles. Three queries differ. The likely cause is that the two engines use different t-digest classes. This is reasoned from the source and shown on 300 orders of values outside the engines. It was not shown inside the engines on these queries. Against exact values from DuckDB, the 99th percentile per backend has a median error of 9.5 percent in OpenSearch and 52 percent in Solr. At the 95th percentile the two are about equal.
- Ties at a cut. In `t1-24`, 999 of 1,000 rows are equal. The value at the cut belongs to two documents and each engine took a different one.
- `t2-06`. OpenSearch cancelled its own query after its default limit of 300 seconds. With the limit raised, the answers are equal.

## Not tested

- The remaining 51,048,585 documents were not loaded.
- Two queries ask for a status and a day that the 5,000,000-document slice does not hold; both engines answer empty.
- The percentile columns of `t1-20` and the deep page of `t2-11` could not be paired by the comparison tool.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/elb_logs --test-procedure=append-no-conflicts-index-only
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
