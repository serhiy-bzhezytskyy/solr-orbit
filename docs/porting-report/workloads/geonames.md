# geonames

Search, facets, sorting and scoring over structured place records. The operations are term and phrase search, a terms bucket with a sum and sorted paging. Others score by a function of a number and of a distance, written in Painless (the scripting language of OpenSearch) or as a function. The last two ask for 50,000 terms buckets and for significant text. The corpus is the GeoNames dump of 2017-04-27 with 11,396,503 places (265 MB compressed). The whole corpus was compared.

**Earlier work.** The workload was ported by hand in earlier pull requests, and the converter's output is merged with it. Six operations (two Painless scripts, two function scores and two sampled relatedness queries) were added on top. The cached country facet is left out because Solr caches no facet result.

## Test procedures

Five test procedures: `append-no-conflicts` (default), `append-no-conflicts-index-only`, `append-sorted-no-conflicts`, `append-fast-with-conflicts` and `significant-text`. The Kafka pull-ingestion procedure is not ported, because Solr has no such ingestion.

## Result

Data compared: all 11,396,503 documents.

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 23 | 19 | 0 | 4 | 1 | 4 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- Significant text. The two plain significant-text operations differ. OpenSearch scores terms with JLH and Solr uses `relatedness`, a different quantity. Counts also differ (for example 10 against 14 for one term), because the OpenSearch index has five shards. On a one-shard copy the selective operation is equal.
- Work done. OpenSearch analyses the text of every foreground document again (1,093 ms in one run). Solr reads indexed terms (64 ms). Only the answers were compared, not time.
- Sampled variants. The other two rows counted as different are the sampled ones. The comparison tool sends only the second of the two requests of a sampled search, so their verdict does not measure the sample.

## Not tested

- The sample taken by the two sampled significant-text operations. The table counts them as different only because of the comparison tool.
- Four operations whose parameters are built at run time (`scroll`, `large_terms`, `large_filtered_terms`, `large_prohibited_terms`) cannot be sent as a fixed request.
- At 1,000 documents four operations returned nothing; they are compared at full size.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/geonames --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
