# Running the same workloads from OpenSearch Benchmark

The converted workloads were written for Solr Orbit. They can also be run from OpenSearch Benchmark, with a Solr database engine added to it. This is proposed in [opensearch-benchmark#1149](https://github.com/opensearch-project/opensearch-benchmark/issues/1149) and [pull request #1150](https://github.com/opensearch-project/opensearch-benchmark/pull/1150), which is open and not yet reviewed.

## How it works

There are two ways to run an OpenSearch workload against another database:

- **Translate during the run.** The OpenSearch workload is used unchanged, and the engine rewrites each query while the benchmark runs.
- **Convert in advance.** Each workload gets a Solr version, and the engine sends its requests as written.

The pull request does the second. The queries being measured are in the workload files, where they can be read and corrected. The cost is a second set of workloads to keep in step with the OpenSearch ones, and operations with no Solr version are left out.

## What was checked

All 67 test procedures of 17 workloads passed against Solr 10.1.0 on one node, with about 1,000 documents each. Telemetry, authentication and waiting for merges were checked on two nodes. `vectorsearch` does not run under OpenSearch Benchmark yet, and `tpch_sf_100` was not run.

A metric is reported only where Solr measures the same thing, so indexing time, refresh and thread pool figures are missing.
