# neural_search

Semantic and hybrid search. The query text is turned into a vector by a model, and the nearest document vectors are returned. A hybrid query merges this list with a BM25 text list. The corpus is Quora question pairs (522,931 documents, 10.7 MB compressed). Documents carry no vector; it is made at index time. Solr cannot run a model itself, so an external embedding service (OpenAI-style API, model all-mpnet-base-v2, 128-token cut) is required.

## Test procedures

Six test procedures are ported: `semantic-search` (default), `hybrid-search` and their load-only and query-only forms. Sparse search (three procedures), multimodal search (three) and the `semantic` field type (four) are not ported.

## Result

Data compared: 1,000 to 5,000 documents of 522,931.

Vector search cannot be compared list by list, so recall and overlap were measured instead.

| Check | Data | Result |
|---|---|---|
| Dense search, recall at 10 against brute force | 2,620 documents, 61 queries | OpenSearch 1.000, Solr 0.995 |
| Document vectors | 1,000 documents | cosine 1.000000 for all |
| Top 10 of semantic search, same query vectors sent to both engines | 1,000 documents | overlap 1.0000 |
| Same first hit | 100 queries | 100 of 100 |
| Query text embedded by Solr, same top 10 in the same order | 60 queries | 60 of 60 |

## Main differences

- Fusion. OpenSearch's default merges lists with a normalised mean. Solr 10.1 has reciprocal rank fusion only, which is used. Scores cannot be compared.
- Ties. Many BM25 documents share a score, so the order of tied documents can differ. In Solr the order depended on which replica answered each sub-query: the collection had two replicas with different segment layouts. With the sub-queries pinned to one replica, the fused list matched a hand-computed fusion for 30 of 30 queries. The cause of the tie order in OpenSearch was not isolated. Ranks and fused values move with the order, so ordered top-10 lists of hybrid queries differ.
- Hit totals. Solr 10.1 reports the largest sub-query count, not the union (3,260 against 3,263 in one run).

## Not tested

- The full corpus; only 1,000 to 5,000 documents were embedded, because embedding on a CPU is slow (an estimated 21 hours per engine for the whole corpus).
- Sparse encoding and multimodal search.
- The test-mode data file was cut locally (first 1,000 lines), because the hosted 1,000-document file answers 403.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/neural_search --test-procedure=semantic-search
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
