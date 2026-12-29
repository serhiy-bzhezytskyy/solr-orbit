# ClickBench

[ClickBench](https://github.com/ClickHouse/ClickBench) is a public analytics benchmark: one table of 100 million web analytics rows and 43 queries. Apache Solr was not in it. An entry is proposed in [pull request #4605](https://github.com/ClickHouse/ClickBench/pull/4605), which is open; the benchmark's own run on the full data has not happened yet.

It is a separate piece of work from the OpenSearch Benchmark `clickbench` workload, and it asks a different question: what Solr needs in order to answer the 43 SQL queries.

## How the queries are written

| Form | Queries |
|---|---|
| Solr SQL, the original statement or close to it | 34 |
| JSON requests and streaming expressions | 9 |

The nine are queries that Solr SQL does not run: a group key that is a function, an arithmetic expression or a `CASE`, `MIN` of a text column, `STRLEN`, `REGEXP_REPLACE` and `SUM` of an expression.

On a sample of 1 million rows all 43 answers matched DuckDB. The full 100 million rows were not checked here.

## What to watch in Solr SQL

- A `WHERE` clause is needed for one query that orders groups by a distinct count.
- `OFFSET` on a query with `GROUP BY` is dropped. The entry asks for `LIMIT` plus offset instead.
- `AVG` of an integer column returns an integer unless cast to `DOUBLE`.
- With several group keys and a `LIMIT`, the answer is approximate. Solr keeps only the top values of each key, 1.25 times the limit. On the sample, `GROUP BY RegionID, UserID` missed three of the ten largest groups.
- String length is counted in characters, not bytes.

Running times are not given here. They will come from the benchmark's own machines.
