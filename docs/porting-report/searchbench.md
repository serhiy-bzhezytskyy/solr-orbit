# SearchBench

[SearchBench](https://github.com/serenedb/searchbench) is a public benchmark of search engines: 92 queries on OpenTelemetry logs. Apache Solr is not in it. A Solr adapter is proposed in [pull request #46](https://github.com/serenedb/searchbench/pull/46), which is open.

It is separate from the OpenSearch Benchmark workloads in this report.

## Can Solr answer the queries?

All 92 queries can be written for Solr 10.1.0, and all gave the same answer.

| Queries | Kind | Checked against |
|---|---|---|
| 83 | counts, BM25 top 100, group by, recent logs | OpenSearch 3.10.0 |
| 9 | joins on the trace id | a direct count over the source file |

The joins are one Solr request each, with the `{!join method=topLevelDV}` filter and `unique()`. The benchmark's OpenSearch adapter does not run these nine.

## Timing on 10 million rows

One run with the benchmark's own driver, Solr 10.1.0 and then OpenSearch 3.10.1 (the version the benchmark pins), 8 GB heap each, Docker on a laptop with 12 CPUs. Both search segments in parallel. Each figure is the median of the group, taking the better of two warm runs of each query.

| | OpenSearch | Solr |
|---|---|---|
| Index size, GB | 1.6 | 1.2 |
| Count (32 queries), ms | 4.6 | 4.3 |
| BM25 top 100 (21), ms | 12.0 | 7.8 |
| Group by (14), ms | 7.3 | 20.1 |
| Recent logs (16), ms | 14.7 | 10.0 |
| Joins (9), ms | not run | 56 |

The geometric mean over the 83 queries that both run is 1.08 times higher for Solr.

10 million rows cover 18 seconds of logs, so the time filters in the queries keep almost everything. This run says little about them. Index size depends on how far segment merging has got: between runs it was 1.0 to 1.2 GB for Solr and 1.3 to 1.6 GB for OpenSearch.

## 100 million rows

Solr alone, the same setup: the 100 million rows loaded into one core (15 GB of index), and all 92 queries finished, the slowest first run in 2.6 s. The answers were not compared at this size, and OpenSearch was not run.

## Where the differences come from

- **Group by.** OpenSearch builds these counts in parallel over the segments, Solr's JSON facets do not. With parallel search turned off in OpenSearch, three of the group-by queries take 19, 19 and 59 ms there against 26, 25 and 79 ms in Solr.
- **Excluded terms.** The two queries that count matches without a term are 6 and 9 times slower in Solr. Solr 10.1.0 uses Lucene 10.4.0, and OpenSearch 3.10 uses Lucene 10.6.0, which evaluates excluded terms [much faster](https://github.com/apache/lucene/pull/16669).
- **Newest first.** The index is sorted by service and then time, ascending. Sorting by time descending is slower than ascending in both engines: one of these queries takes about 70 ms descending and 20 ms ascending in Solr, against 24 ms and 4 ms in OpenSearch with parallel search turned off. Part of the Solr time goes into checking query limits on every value read, which is tracked in [SOLR-18761](https://issues.apache.org/jira/browse/SOLR-18761). The rest of the difference is not explained.
- **Joins.** Solr's default join method took about 360 ms per query here, `method=topLevelDV` about 50 ms, with the same answers.
