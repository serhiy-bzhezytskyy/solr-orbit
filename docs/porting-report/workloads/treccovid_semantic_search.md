# treccovid_semantic_search

Semantic search over scientific abstracts (TREC-COVID, 129,192 documents, 51 MB compressed). The documents are embedded at index time and a query text is embedded at query time. The workload loads two things at once: embedding throughput while indexing and embedding plus nearest-neighbour search at query time. Solr needs an external embedding service, as in `neural_search`.

## Test procedures

One test procedure, `index-merge-search` (16 tasks), which is also the default.

## Result

Data compared: 1,000 and 10,000 of 129,192 documents.

Vector search cannot be compared list by list, so recall and overlap were measured instead.

| Check | Data | Result |
|---|---|---|
| Document vectors | 1,000 documents | cosine 1.000000 for all |
| Top 10 overlap, same query vectors sent to both engines | 1,000 documents | 1.0000 |
| Top 100 overlap | 1,000 documents | 0.9989 |
| Same first hit | 100 queries | 100 of 100 |
| Control: query i against the answer of query i+1 | 51 queries | overlap 0.0090 |

## Main differences

- Recall at the default width. Solr searches as wide as k (10). OpenSearch searches 100 candidates. At 10,000 documents recall against exact search is about 0.96 in Solr and 0.996 in OpenSearch. At equal width (100) the two are about equal: Solr 0.998, OpenSearch 0.996.
- At 10,000 documents and the default search breadth, 43 of 51 top 10 lists were identical and Solr's recall against the exact answer was about 0.967 (OpenSearch 0.996). The difference comes from the default breadth and disappears at equal breadth (see below). The 1.0000 above uses one set of query vectors for both engines, so it checks the search and not the query embedding.
- The upstream workload reads a parameter name that its operation never sets, so it always asks one fixed query. The port reads the right name.
- A service that cuts text at 384 tokens gives vectors that differ from OpenSearch's (cosine down to 0.608). The service must cut at 128 tokens.

## Not tested

- The full 129,192-document corpus; embedding on a CPU would take an estimated 5.5 hours per engine.
- OpenSearch options `filter`, `min_score` and `max_distance` for the neural query are not carried over.
- The test-mode file was cut locally, because the hosted file answers 403.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/treccovid_semantic_search --test-procedure=index-merge-search
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
