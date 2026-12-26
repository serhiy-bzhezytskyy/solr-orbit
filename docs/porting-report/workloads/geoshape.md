# geoshape

Geo queries over lines and polygons of OpenStreetMap, in three collections: linestrings, multilinestrings and polygons. Two searches (a polygon and a bounding box) run over the three collections at once. The three corpora hold 20,532,036, 532,036 and 39,459,211 shapes. The download for them was removed from the OpenSearch Benchmark main branch; see the data access page.

## Test procedures

One test procedure, `append-no-conflicts`. Test mode took 2,685 seconds with a client timeout of 3,600 seconds, because Solr indexes polygons slowly (about 0.4 s per polygon).

## Result

Data compared: a slice of 4,267 polygons.

The comparison tool could not pair this workload, so the answers were compared by document id.

| Check | Data | Result |
|---|---|---|
| Polygon search, ids | 1,000 documents per collection | 1,336 = 1,336 |
| Bounding box search, ids | 1,000 documents per collection | 1,367 = 1,367 |
| Polygon search, ids | slice of 4,267 polygons | 592 of 592 |
| Bounding box search, ids | slice of 4,267 polygons | 684 of 684 |

## Main differences

- Linestrings. Solr returns one extra document for the polygon search and two for the box search (sample of 199,688 linestrings). The field type indexes a long shape with a coarse grid. The setting that removes the difference did not index in 30 minutes.
- Invalid polygons. OpenSearch accepts all 9,973 polygons of a sample. Solr refuses 6 unless they are repaired.
- Indexing time. A slow polygon is a cost of indexing, not of querying.

## Not tested

- The full corpora (60.5 million shapes) were not loaded; indexing at the measured rate would take too long.
- A newer JTS library fails queries on the better field type, so that type was not tested.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/geoshape --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
