# big5

Log analytics on synthetic log lines: text and term search, sorts, ranges, date histograms, terms buckets, distinct counts, percentiles and top documents. The same questions exist in OpenSearch's piped query language (PPL), which Solr answers through SQL or streaming expressions. The full corpus has 116,000,000 documents (about 6 GB compressed). The comparison used the first 10,000,000. They cover one day and one hour, so operations that ask for later dates return nothing on either engine.

## Test procedures

Five test procedures: the default `big5`, a short `test`, the PPL form (shipped as `sql` and `sql-test`) and `intra-segment` (29 searches). Two upstream procedures are not ported: the PPL run with an OpenSearch engine switch and the gRPC run.

## Result

Data compared: first 10,000,000 of 116,000,000 documents.

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 86 | 75 | 7 | 4 | 10 | 36 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- Distinct counts. OpenSearch gives an estimate (180,250) and Solr SQL an exact count (181,864) for the distinct event ids. The bucket form (`hll`) agrees within 3 percent.
- Significant terms. The two engines score terms with different formulas, so the lists differ. Solr also lists terms with a score of zero or less (70 buckets against 30).
- Tuples of several fields (`multi_terms`, `composite`). Solr limits every level separately, so it returns more buckets (70 against 10). Every OpenSearch bucket is present with the same count.
- Field collapsing. The first group, the match count (904,724) and the group count (10) are equal. Later groups tie on score, so each engine picks different ones.

## Not tested

- The full 116,000,000-document corpus was not compared; the disk was too small.
- Eight operations ask for dates or names that the 10,000,000-document slice does not contain; both engines answer empty.
- 24 PPL operations return more than 10,000 rows, which the comparison tool cannot pair.
- Ten operations are not ported, mostly features that exist only in OpenSearch (skipping shards by date range, an automatic histogram interval, the gRPC transport). Reasons are in the CSV.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/big5 --test-procedure=big5
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
