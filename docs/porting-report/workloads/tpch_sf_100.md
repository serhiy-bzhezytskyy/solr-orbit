# tpch_sf_100

TPC-H is a decision-support benchmark: eight tables and 22 analytical queries with joins, grouping, subqueries and sorting. The workload writes the 22 queries in PPL for scale factor 100, about 100 GB of raw data. Solr answers them with streaming expressions (`hashJoin`, `hashRollup`, and others). The corpus is generated; the generated JSON is estimated at 200 to 287 GB (two estimates that were not reconciled).

## Test procedures

Two test procedures: `tpch_sf_100` and `tpch_sf_100-query-only`. Test mode cannot run them: the 1,000-line sample files answer 403, and two tables have fewer than 1,000 rows.

## Result

Data compared: scale factor 1 (6,001,215 lineitem rows) instead of scale factor 100.

Scale factor 100 did not fit on the disk (about 42 GB free). The data was generated at scale factor 1 with the workload's own generator, loaded through the runner, and each answer was compared with DuckDB.

| Check | Data | Result |
|---|---|---|
| 22 queries against DuckDB, row by row and in order | scale factor 1 | 22 of 22 equal |
| Control: DuckDB values times 1.001 | 7 chosen queries | 7 of 7 differ |

## Main differences

- Nothing differs at scale factor 1. An early mismatch in query 18 was a naming fault in the check, not in the answer.
- Solr's `hashJoin` loads the hashed side into memory with no bound. Memory at scale factor 100 was not measured.
- Solr streaming errors arrive with HTTP 200 and an `EXCEPTION` document. The runner reads the body, so a refused request counts as failed.

## Not tested

- Scale factor 100.
- OpenSearch at scale factor 1; DuckDB was the reference.
- Test mode for both procedures.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/tpch_sf_100 --test-procedure=tpch_sf_100
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
