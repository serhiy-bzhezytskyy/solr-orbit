# vectorsearch

Nearest-neighbour vector search. A data set of vectors is loaded, the segments are merged, and the query vectors run. The workload reports recall and latency. It is the benchmark of the OpenSearch k-NN plugin and, here, of Solr's dense vector search. Both engines use HNSW graphs from Lucene. The data sets are HDF5 files, mostly of Cohere embeddings with 1,000 to 10,550,170 vectors.

## Test procedures

18 test procedures, among them `no-train-test` (default), `search-only`, `corpus-search`, random-vector forms and `combined-engine-test`. Procedures for OpenSearch-only engines, trained indices, vector prefetch, gRPC and Amazon OpenSearch Serverless are not ported.

## Result

Data compared: up to 1,000,000 vectors.

Lists of neighbours cannot be required to match, so recall against the exact nearest neighbours was measured on 1,000,000 vectors and 1,000 queries (top 100).

| Candidates per query | OpenSearch, 1 segment | Solr, 1 segment | Solr, 82 segments |
|---|---|---|---|
| 100 | 0.7283 | 0.7845 | 0.9411 |
| 256 | 0.8588 | 0.9040 | 0.9747 |
| 512 | 0.9215 | 0.9537 | 0.9877 |

## Main differences

- Recall depends on how many candidates are searched. At equal numbers Solr's recall is higher than OpenSearch's on one segment. Solr's default searches only k candidates unless `efSearchScaleFactor` is set.
- On 82 segments Solr's recall is higher still. Each segment returns its own candidates, which is the likely reason; it was not isolated by a run.
- OpenSearch 7-bit scalar quantisation gave a recall of 0.1306 at top 100 on 1,000,000 vectors, against 0.8743 for the same engine unquantised. Both numbers come from one run of 10,000 queries (2026-12-17). The table above is another run of 1,000 queries and gives 0.8588 at 256 candidates. By reading the source, the reported cause is a defect in the k-NN plugin's copy of Lucene's legacy quantiser writer. It computes a smaller default confidence interval (0.9041 against Lucene's 0.9987 for 768 dimensions). An explicit 0.9987 restores most of the recall (0.8702). The defect was reported to the k-NN project.
- 1-bit quantised fields in Solr 10.1 have no default re-scoring. With an explicit re-score the recall at top 100 rises from 0.585 to 0.849. The re-score used 300 candidates against 100 in the plain query; with 500 candidates the recall is 0.9161. Without re-scoring, 300 candidates give 0.6222.

## Not tested

- The 10,000,000-vector data sets (about 29 GB compressed each).
- `combined-engine-test` fails in test mode, because the 2,000-vector slice has no radial-neighbour data. It passes with its two radial tasks left out.
- 2-bit recall at 1,000,000 vectors, and OpenSearch radial search at that size.
- The repeated comparison on the final code used only synthetic clustered vectors, because the earlier real data is no longer on disk.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/vectorsearch --test-procedure=no-train-test
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
