# Glossary

**Apache Solr Orbit.** A benchmark runner for Apache Solr. It keeps the vocabulary of OpenSearch Benchmark.

**OpenSearch Benchmark (OSB).** The benchmark runner for OpenSearch. Its workloads are the input of this report.

**Workload.** A folder of files that describes a benchmark: the data, the operations and the test procedures.

**Test procedure.** A named schedule of tasks inside a workload, for example "load the data, then run ten searches".

**Operation.** One kind of request in a workload, such as a term search or a date histogram.

**Corpus.** The documents that a workload loads.

**Collection.** A set of documents in Solr. OpenSearch calls it an index.

**Config set.** The schema and settings of a Solr collection, stored as a named folder.

**SolrCloud.** The mode in which Solr runs with ZooKeeper. Solr Orbit requires it.

**Runner.** The part of Solr Orbit that sends the requests and measures them.

**Converter.** The command `solr-orbit convert-workload`. It rewrites an OSB workload into a Solr Orbit workload.

**Test mode.** A run with only 1,000 documents per corpus (read from a sample file, the "1k file"), to check that every task works. It says nothing about speed.

**Comparison tool.** The script that sends the OpenSearch request to OpenSearch and the converted request to Solr, and compares the two answers.

**Control.** A comparison that must fail. Each OpenSearch request is paired with the request of a different operation. If the tool still reports "equal", it cannot tell the two operations apart. Most equal rows failed their control; the rows that did not are *control survivors* (see [how it was tested](how-it-was-tested.md)). A row that compares only a total count fails the control when the paired request has another total, and survives it when the total is the same. For `tpch_sf_100` there is no OpenSearch answer. Its control multiplied the DuckDB values by 1.001 for 7 of the 22 queries.

**Equal.** The two answers agree on everything that was compared. That is the hit count and the bucket keys and counts. It is also metric values to 1e-5 relative. Where a page is returned, it is the sort values or the ids of its documents in the same order. Not every row compares all of these.

Where Solr reports only a lower bound for the total, the totals are not compared. One `big5` row shows 748 against 1,429,169 hits. Equal then rests on the page and the buckets. A hybrid query can report a different total. Solr reported 535, the count of its largest sub-query, against 643 for the union. Such a row is equal only if its buckets and metrics are. Variants: equal in another order (ties), and equal on the whole result when the shipped page differs.

**Equal with a known difference.** Three kinds. Approximate: same buckets, metrics within 3 percent (10 percent for percentiles). Superset: Solr returns every OpenSearch bucket with the same count, and more. Total only: only the hit count was compared.

**Different.** Counts, buckets, metrics, order or documents differ. The workload page gives the cause.

**Not compared.** No comparison was possible. Both engines returned nothing, or the answers could not be paired. Or OpenSearch refused the request, or no fixed request exists (for example paging). In the table on the front page this counts search operations only (84). In the CSV, 6 setup steps that the comparison tool skipped also carry the result `not_compared` (90 rows in all); their `row_kind` is `setup_item`.

**Not ported.** The operation was left out of the Solr workload, with a reason. In the table on the front page this counts search operations only; setup steps that were left out are listed in the CSV with `row_kind` = `setup_item`.

**Checked separately** (CSV value `checked_separately`). A search operation whose answer was checked by a measurement other than the comparison tool: recall against exact nearest neighbours, a slice of the data, or an independent database.

**Not a search** (CSV value `not_a_search`). A setup, loading, merge, delete or settings step. There is no answer to compare.

**Setup item** (CSV column `row_kind`). A row that is a setup step, whatever its result. All other rows are `search_operation`.

**Control survivor** (CSV column `control_survivor`). `yes` for an equal or known-difference row that still agreed when the control paired it with another operation. `no` for such a row that the control refused. Empty for all other rows, and for equal rows where no control was run. For `tpch_sf_100`, `no` marks the 7 queries (q02, q06, q11, q14, q15, q19, q22) whose DuckDB control was refused (values multiplied by 1.001); the other 15 are empty.

**Segment.** A part of a Lucene index. A search runs over all segments.

**Force-merge.** A request that merges the segments of an index, usually into one.

**Shard.** A part of a collection. Solr and OpenSearch can split an index into shards. A replica is a copy of a shard.

**Concurrent segment search.** An OpenSearch setting that searches slices of a shard in parallel. With its default, some bucket counts are partial. It was set to `none` for the full-size runs; the first runs on 1,000 documents did not record it.

**Facet.** A Solr request that groups documents into buckets (groups with a count) and computes values per bucket. OpenSearch calls this an aggregation.

**HLL (HyperLogLog).** A method that estimates a count of distinct values (the cardinality) from a small sketch. OpenSearch uses HyperLogLog++. Solr's `hll` function uses another variant.

**t-digest.** A sketch that estimates percentiles. Both engines use it, with different digest classes.

**JLH.** The formula that OpenSearch uses to score significant terms.

**Relatedness.** The formula that Solr uses to score significant terms. It differs from JLH.

**RRF (reciprocal rank fusion).** A method that merges ranked lists by their ranks. Solr 10.1 has it as the only merging method for hybrid queries.

**Hybrid query.** A query that runs several sub-queries and merges their ranked lists.

**HNSW.** A graph index for approximate nearest-neighbour search. Both engines use Lucene's version.

**Recall.** The share of the true nearest neighbours that a search returns.

**Quantization.** Storing vectors with fewer bits to save space, at some cost in recall.

**PPL.** Piped Processing Language, a query language of the OpenSearch SQL plugin. Solr answers these queries with SQL or streaming expressions.

**Streaming expression.** A Solr feature that combines searches, joins and aggregations in one request.

**DuckDB.** A database used here as an independent reference for exact counts and the TPC-H queries.

**Tie.** Documents with equal scores or equal sort values. Each engine orders them in its own way.

**JTS.** A geometry library that Solr uses for shapes. It must be on Solr's class path.

**gRPC.** A binary request protocol. OpenSearch can take bulk and search requests over it. Solr has no such transport.

**grok.** A pattern language that cuts a log line into named fields. An ingest pipeline can use it.

**geoip.** An ingest step that turns an IP address into a place by looking it up in a database.

**ODbL.** The Open Database License, the licence of the OpenStreetMap data.

**Painless.** The scripting language of OpenSearch. A score or a value can be computed by a Painless script.

**BKD.** The tree index that Lucene uses for numbers, dates and points.

**`search_after`.** A way to read the next page of a sorted result by giving the sort values of the last document seen.

**`inner_hits`.** An OpenSearch option that returns the matching child documents next to each parent.

**`top_hits`.** An OpenSearch aggregation that returns the best documents of each bucket.

**Power sums.** The sums of the values, of their squares and of their products. Mean, variance, covariance and correlation can be computed from them.
