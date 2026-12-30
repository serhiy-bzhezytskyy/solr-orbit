# Porting report: OpenSearch Benchmark workloads on Solr

OpenSearch Benchmark (OSB) ships workloads written for OpenSearch. Solr Orbit runs workloads against Apache Solr. This report describes how 19 OSB workloads, with 87 test procedures, were converted for Solr Orbit and how the result was checked. The checks ask one question: does Solr answer a converted operation the way OpenSearch answers the original, on the same data?

## What was done

1. The converter turned the 19 workloads into Solr Orbit workloads automatically.
2. The converted files were checked against the converter's output, and every test procedure was run once in test mode (1,000 documents each). Of the 87 procedures, 84 passed, 1 failed because of a data limit, and 2 could not run. At least four of the 84 passes ran in a reduced form (see [how it was tested](how-it-was-tested.md)).
3. For each search operation, the Solr answer was compared with the OpenSearch answer on the same documents. Each comparison was also run as a control, which must fail: the OpenSearch request is paired with the Solr request of another operation. Most equal rows failed their control; 35 did not, for stated reasons, and the CSV marks them. Versions: Solr 10.1.0, OpenSearch 3.10.0.

More in [how it was tested](how-it-was-tested.md).

## Result

Each row counts the search operations that were sent to both engines. The data size differs per workload and is shown.

| Workload | Data compared | Compared | Equal | Equal, known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|---|---|
| big5 | 10,000,000 documents | 86 | 75 | 7 | 4 | 10 | 36 |
| clickbench | 2,000,000 rows | 77 | 57 | 15 | 5 | 4 | 8 |
| elb_logs | 5,000,000 documents | 31 | 28 | 0 | 3 | 0 | 7 |
| geonames | all 11,396,503 | 23 | 19 | 0 | 4 | 1 | 4 |
| geopoint | all 60,844,404 | 4 | 2 | 0 | 2 | 0 | 0 |
| geopointshape | all 60,844,404 | 2 | 0 | 0 | 2 | 0 | 0 |
| http_logs | 65,786,472 documents | 47 | 37 | 6 | 4 | 0 | 2 |
| nested | all 11,203,029 | 2 | 2 | 0 | 0 | 0 | 5 |
| noaa | all 33,659,481 | 39 | 34 | 0 | 5 | 3 | 11 |
| noaa_semantic_search | 1,000 documents | 17 | 11 | 5 | 1 | 2 | 10 |
| nyc_taxis | 5,000,000 documents | 13 | 12 | 1 | 0 | 4 | 0 |
| pmc | all 574,199 | 8 | 8 | 0 | 0 | 1 | 1 |

Key: Compared = Equal + Equal, known difference + Different. "Not ported" counts search operations that were left out of the Solr workload. "Not compared" counts search operations for which no comparison was possible. Setup steps are in neither column and are only in the CSV. One example is loading over gRPC (a binary request protocol of OpenSearch that Solr does not have). The [glossary](glossary.md) defines every column. The other seven workloads have no operations of this kind. They were checked in other ways. `tpch_sf_100` matched DuckDB in 22 of 22 queries at scale factor 1. The vector and indexing workloads were checked by recall, overlap and counts. See each workload page. [results-per-operation.csv](results-per-operation.csv) lists every operation with its reason. It has 606 rows, more than the table, because it also lists setup steps (column `row_kind`) and operations that were left out before the comparison. Its 307 `equal` rows are more than the 285 in the table, because they include the 22 `tpch_sf_100` queries, which were compared with DuckDB and not with OpenSearch. The CSV has 90 `not_compared` rows. Of these, 84 are search operations and are the sum of the last column. The other 6 are setup steps. Its result values are `equal`, `equal_known_difference`, `different`, `not_ported`, `not_compared`, `checked_separately` and `not_a_search`. The column `control_survivor` marks equal rows that also passed the control (see the glossary). It is empty for the `tpch_sf_100` rows, except 7 that were tested with a different control.

## What is not covered

- Most workloads were compared on a part of the corpus. The disk was too small for the rest.
- Equal answers on a part do not prove equal answers on the whole.
- Timings, memory, index size, several nodes and replicas.
- Sparse encoding and multimodal search, and OpenSearch features with no Solr counterpart.
- The hosted downloads of four of these workloads (`http_logs`, `clickbench`, `geopoint`, `geoshape`) were removed from the OpenSearch Benchmark main branch on 2026-08-27; see [data access](data-access.md).

## Pages

- [Glossary](glossary.md)
- [How it was tested](how-it-was-tested.md)
- [How the engines were set up](how-the-engines-were-set-up.md)
- [How the engine works](how-the-engine-works.md)
- [Differences between the engines](differences.md)
- [What to watch when moving a workload to Solr](porting-checklist.md)
- [Running the same workloads from OpenSearch Benchmark](running-from-opensearch-benchmark.md)
- [Workloads](workloads/index.md)
- [What the workloads exercise in Solr and OpenSearch](what-the-workloads-exercise.md)
- [Data access](data-access.md)
- [What is next](what-is-next.md)

## Related work

- [ClickBench](clickbench.md): a Solr entry for a public analytics benchmark, outside this conversion.
- [SearchBench](searchbench.md): Solr answers to a public search benchmark on logs, outside this conversion.
