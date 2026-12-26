# pmc

Full-text search over long documents: PubMed Central articles (about 40 KB each). The operations are term and phrase search, a monthly date histogram, sorts on a date and on an integer with many missing values, and a paging read. The corpus has 574,199 articles (5.9 GB compressed). The whole corpus was compared.

## Test procedures

Five test procedures: `append-no-conflicts` (default), its index-only form, a sorted form, a form with conflicting updates and `indexing-querying`.

## Result

Data compared: all 574,199 documents.

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 8 | 8 | 0 | 0 | 1 | 1 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- Nothing differs among the eight compared operations. At full size `term` and `phrase` were compared by count only. The other six were compared by their answers.
- Relevance order. For 50 queries (single words and word pairs taken from real documents) the top 100 had identical score sequences. Groups of equal scores that the limit of 100 does not cut hold the same documents. Inside a group of equal scores each engine uses its own order.
- A field-by-field comparison of 3,000 random documents found no difference.

## Not tested

- The cached monthly histogram is not ported: Solr caches no facet result, so the request would be identical.
- `scroll` has no fixed request body; 25 pages of 100 were checked separately. At full size both engines read 2,500 distinct documents; at 1,000 documents both read the same set.
- The update procedure and the whole `indexing-querying` run at full size.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/pmc --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
