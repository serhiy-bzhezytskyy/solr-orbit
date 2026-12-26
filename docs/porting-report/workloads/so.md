# so

An indexing benchmark for text-heavy documents: Stack Overflow posts with a free-text title and body, keyword ids and an array of tags. It has one operation, the bulk load, and no queries. The corpus has 36,062,278 posts (9.6 GB compressed).

## Test procedures

One test procedure, `append-no-conflicts`.

## Result

Data compared: 1,000 and 2,000,000 of 36,062,278 documents.

The workload has no search operation. Requests were written for the check and run on both engines.

| Check | Data | Result |
|---|---|---|
| Document count | 1,000 documents | 1,000 = 1,000 |
| Non-empty values per field | 1,000 documents | equal in 9 of 9 fields |
| Counts of requests (words, phrases, dates, tags, users) | 2,000,000 documents | 50 of 50 equal |
| Further checks | 2,000,000 documents | 25 of 25 equal |
| Control with shifted requests | 2,000,000 documents | 48 of 50 differ, as they must |

## Main differences

- The control is weak for two rows. The two that stayed equal are the same query after lower-casing. The 25 further checks have no control.
- Nothing differed. One early difference came from a mistake in a Solr request (a phrase written where OpenSearch used OR of the words), which was corrected.

## Not tested

- 34,062,278 documents were not loaded.
- Sums of numbers: every value in the corpus is a string.
- Search speed, which is outside the scope of the report.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/so --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
