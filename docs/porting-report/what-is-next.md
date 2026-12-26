# What is next

## Open technical items

- **Vector recall.** Recall with 2-bit quantisation at 1,000,000 vectors was not measured, because no collection of that size exists. Solr's recall is higher when the index has 82 segments than when it has one. A likely reason is that each segment returns its own candidates. This was not tested.
- **Hybrid queries at full size.** The full-size collection of the last run had no combined-query handler, so those 23 operations were not repeated. An earlier full-size pass exists.
- **Config sets.** The converter now gives a shared collection a config set named after its workload. A user workload that reuses a config set name with other content still hits the stale configuration in Solr. A new clash between two workloads is not detected by a test.
- **Stronger checks that are not done yet.** Top-100 ids and scores for the function-score operations, bucket-by-bucket equality of the superset results, and two-shard copies of several workloads.
- **Test mode.** At least four of the 84 passes ran in a reduced form. `filter-percentage-sweep` ran without the sweep. The `http_logs` ingest-pipeline procedure ran with the `baseline` pipeline only. The random-vector procedures of `vectorsearch` ran with 400 of the suggested 1,000 documents. `vectorsearch` `search-only` gave a recall of 0.0008 because only part of the data file was loaded. Separately, the `eventdata` minute pivot showed no documents in one test-mode run. The likely cause is a count taken within 3 seconds of the last write: a write became visible 3.04 to 3.05 seconds later in five trials. The time of the count was not logged and the 0 was not reproduced through the runner. Later counts show one row, as in OpenSearch.
- **Runner.** A hung run is not detected by the runner (one `neural_search` run hung for 10 hours 54 minutes on macOS). A batch that Solr refuses with HTTP 503 is not retried.

## Limits that need more resources

- Full-size corpora: `big5` (116,000,000 documents), `http_logs`, `nyc_taxis`, `clickbench` and `geoshape` need far more disk. `tpch_sf_100` at scale factor 100 needs 200 to 287 GB of JSON (two estimates that were not reconciled).
- A second node, for replicas and multi-node behaviour.
- Full real-model runs of `neural_search` and `treccovid_semantic_search`: they need a faster embedding service.
- Sparse encoding, multimodal search, Solr 9 and Solr 11 (not released at the time of the tests).

## To be decided

These items are open; none of them is planned yet.

- Whether the converter should read histogram bounds from the corpus instead of fixed defaults.
- Whether the converter should support a pivot with a time zone other than UTC.
- Whether to repeat the comparison on a later Solr release. Solr 10.2 is expected to fix the hit total of combined queries and to add native re-scoring of quantised vectors; Solr 11 does not exist yet.
- Whether, and which of, the measurements behind the Solr behaviours listed on the [differences page](differences.md) should be reported to the Solr project.
