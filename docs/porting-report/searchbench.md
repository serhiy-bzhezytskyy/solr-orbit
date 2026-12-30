# SearchBench

[SearchBench](https://github.com/serenedb/searchbench) is a public benchmark of search engines: 92 queries on OpenTelemetry logs. Apache Solr is not in it. A Solr adapter was written and run locally. It has not been proposed to the benchmark yet.

It is separate from the OpenSearch Benchmark workloads in this report.

## Can Solr answer the queries?

All 92 queries can be written for Solr 10.1.0, and all gave the same answer.

| Queries | Kind | Checked against |
|---|---|---|
| 83 | counts, BM25 top 100, group by, recent logs | OpenSearch 3.10.0 |
| 9 | joins on the trace id | a direct count over the source file |

The joins are one Solr request each, with the `{!join}` filter and `unique()`. The benchmark's OpenSearch adapter does not run these nine.

## Timing on 10 million rows

One run with the benchmark's own driver, Solr 10.1.0 and OpenSearch 3.10.0 one at a time, 8 GB heap each, Docker on a laptop with 12 CPUs. Each figure is the median of the group, taking the better of two warm runs of each query.

| | OpenSearch | Solr |
|---|---|---|
| Index size, GB | 1.31 | 1.12 |
| Count (32 queries), ms | 4.3 | 3.9 |
| BM25 top 100 (21), ms | 10.0 | 8.3 |
| Group by (14), ms | 7.8 | 19.5 |
| Recent logs (16), ms | 11.3 | 15.4 |
| Joins (9), ms | not run | 454 |

The geometric mean over the 83 queries that both run is 1.32 times higher for Solr.

10 million rows cover 18 seconds of logs, so the time filters in the queries keep almost everything. This run says little about them.

## Where the differences come from

- **Group by.** OpenSearch searches the segments of a shard in parallel. With that turned off, three of the group-by queries take about the same time in both: 18, 19 and 65 ms in OpenSearch against 20, 20 and 70 ms in Solr.
- **Excluded terms.** The two queries that count matches without a term are 7 and 11 times slower in Solr. Solr 10.1.0 uses Lucene 10.4.0, and OpenSearch 3.10.0 uses Lucene 10.6.0, which evaluates excluded terms [much faster](https://github.com/apache/lucene/pull/16669).
- **Newest first.** The index is sorted by service and then time, ascending. Sorting by time descending is slower than ascending in both engines. In Solr the difference is larger: one of these queries takes about 115 ms descending and 5 ms ascending, against 19 ms and 3 ms in OpenSearch. Part of the Solr time goes into checking query limits on every value read, which is tracked in [SOLR-18761](https://issues.apache.org/jira/browse/SOLR-18761). The rest of the difference is not explained.
