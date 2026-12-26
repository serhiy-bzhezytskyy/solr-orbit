# eventdata

An indexing benchmark for Apache access logs. 20,000,000 generated entries (about 790 MB compressed) are bulk loaded; there are no search operations. A second procedure, `transform`, rolls the data up into summary indices with OpenSearch transform jobs. Solr has no such background job. The port replaces each pivot by one streaming expression that reads, groups and writes a summary collection. It has three pivots: by terms, by minute and by map tile (the tile pivot has no upstream counterpart).

## Test procedures

Two test procedures: `append-no-conflicts` (default) and `transform`.

## Result

Data compared: 1,000 and 5,000,000 documents.

This workload has no search operations in the comparison. The pivots were checked directly against OpenSearch aggregations over the same documents.

| Check | Data | Result |
|---|---|---|
| Terms pivot | 1,000 documents | 406 groups, 5,684 values, none differ |
| Map tile pivot | 1,000 documents | 462 groups, 3,696 values, none differ |
| Minute pivot | 1,000 documents plus 160 added events | 141 groups, 1,128 values, none differ |
| Document count after loading | 5,000,000 documents | equal in both engines |

## Main differences

- Distinct client counts differ by up to 2.9 percent per group at 5,000,000 documents, because OpenSearch estimates and Solr counts exactly.
- One map tile is named differently for 31 documents of a single point that lies 6.5e-9 degrees from a tile edge. OpenSearch stores coordinates rounded to a grid and Solr keeps full precision.
- OpenSearch's own transform plugin cannot run the filter, distinct count and tile columns (HTTP 400), so search aggregations served as the reference for them.

## Not tested

- 15,000,000 of the 20,000,000 documents were not loaded.
- Run time of the pivots is not comparable: OpenSearch runs a managed job, Solr runs one expression.
- In one test-mode run the minute pivot showed no documents when counted, while the comparison found it equal. Likely explanation: the 1,000 test-mode documents fall into one minute, so the pivot has one row, written last. In five trials a document written this way became visible 3.04 to 3.05 seconds later (the soft-commit interval is 3 seconds), and at once after a hard commit. That the count fell inside this window is reasoned: the time of the count was not logged, and the 0 was not reproduced through the runner. A count taken after a commit gives 1.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/eventdata --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
