# How the engine works

Apache Solr Orbit measures throughput, service time, latency and error rate of Apache Solr. It is a port of OpenSearch Benchmark, which descends from Elastic's Rally. It keeps their vocabulary (workload, test procedure, operation, corpus) and replaces the engine under test.

## Two repositories

The engine repository holds the command line, the runner, the metrics and the converter. The workloads repository holds one folder per workload. Workloads are committed files. When the converter changes what it writes, the workloads must be regenerated and committed; nothing flows to them by itself.

## Modes

Solr must run in SolrCloud mode. A run uses one of four pipelines:

- `benchmark-only` connects to a running Solr (the mode used for all comparisons).
- `from-distribution` downloads a Solr release, starts it and tears it down.
- `docker` starts Solr in a container.
- `from-sources` builds Solr from a source revision.

With `--test-mode`, every corpus is cut to 1,000 documents and iteration counts are lowered. The mode checks that a workload runs. It says nothing about speed.

## The principle: the runtime speaks Solr only

The converter may know OpenSearch Benchmark. The runner, the loader and the shipped workloads speak Solr only. Nothing translates an OpenSearch request while a benchmark runs. Operations carry Solr names: `collection` instead of `index`, `commit` instead of `refresh`, `cursor_pagination` instead of `scroll`.

What the converter cannot translate is left out, with a reason, and never replaced by a looser query. A match-all in place of the real query would measure something else. Each converted workload carries a `CONVERTED.md`. It lists what was left out, what was approximated and what a person still has to port by hand (for example a Python parameter source).

## What the converter does

- Structure: indices become collections, bulk requests become `bulk-index`, `refresh` becomes `commit`, `scroll` becomes cursor paging, `date_histogram` becomes a range facet.
- Mappings become a Solr config set (`schema.xml` and `solrconfig.xml`). Dots in field names become underscores.
- Queries and aggregations become the Solr JSON Request API and JSON Facet API. A request the converter does not know stops the translation of that operation (strict mode).
- PPL becomes Solr SQL, or a streaming expression where SQL cannot say it.
- Ingest pipelines become update processor chains. Reindex and transform jobs become streaming expressions.
- Index sort and fast-indexing settings become separate config sets.

## What it leaves out, and why

- OpenSearch-only features: searchable snapshots, pull ingestion from Kafka, search pipelines, percolation, sparse encoders, trained vector indices, the gRPC transport (a binary request protocol).
- Operations whose Solr form would measure other work, such as a cached twin of a facet when Solr caches no facet result.
- Features without a Solr form, such as an automatic histogram interval chosen from the data.

The table on the [differences page](differences.md) lists the Solr gaps behind these decisions. The [CSV](results-per-operation.csv) gives the reason for every left-out operation.

## What a run does

The runner reads a workload as templates, renders them to JSON and builds a schedule of tasks. Each task has clients, iterations and an optional target throughput. The runner sends the requests, records service time and latency per task and writes a summary. Operation types include `bulk-index`, `search`, `paginated-search`, `commit`, `optimize`, `create-collection`, `delete-collection`, `raw-request` and `streaming-expression`. This report concerns correctness only; timings were out of scope.
