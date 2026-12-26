# geopointshape

The same 60,844,404 OpenStreetMap points as `geopoint`, each written as a shape (WKT `POINT`). Two searches ask which points lie in a six-corner polygon and in a box. The whole corpus was loaded in both engines.

## Test procedures

Three test procedures: `append-no-conflicts` (default), `append-no-conflicts-index-only` and `append-fast-with-conflicts`.

## Result

Data compared: all 60,844,404 points (1,000 points in the small run).

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 2 | 0 | 0 | 2 | 0 | 0 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- At full size the polygon search finds 11,541,601 points in OpenSearch and 11,541,612 in Solr (11 more). The box search finds 12,416,671 and 12,416,687 (16 more).
- Every OpenSearch point is also found by Solr. The extra Solr points lie on or just outside the query edge. The likely cause is that Solr counts a point in the finest grid cell that touches the edge; this was measured on the `geopoint` field type.
- On 1,000 points both searches are equal, because no point lies near an edge.

## Not tested

- Polygon edge cases beyond the two shipped queries.
- At 1,000 points only totals were compared; the set of points was compared in a separate check.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/geopointshape --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
