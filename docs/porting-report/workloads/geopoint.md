# geopoint

Geo queries over 60,844,404 OpenStreetMap points: points inside a polygon, inside a bounding box, within a distance, and a count per ring of distances. The whole corpus was loaded in both engines (about 505 MB compressed). The download for this corpus was removed from the OpenSearch Benchmark main branch; see the data access page.

## Test procedures

Three test procedures: `append-no-conflicts` (default), `append-no-conflicts-index-only` and `append-fast-with-conflicts`. Solr needs the JTS library on its class path for the shape field.

## Result

Data compared: all 60,844,404 points.

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 4 | 2 | 0 | 2 | 0 | 0 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

Two operations are equal (bounding box, distance). Two differ with a known cause (polygon, distance ring).

## Main differences

- Polygon. On the 1,000-point test collection, with points added on the outline, OpenSearch finds 359 and Solr 364. The five extra points lie exactly on the polygon outline. OpenSearch stores each point with reduced precision, so an outline point can fall outside. Solr counts points on the edge and up to 5e-7 degrees outside.
- Polygon at full size. OpenSearch counts 11,541,601 points and Solr 11,541,612, 11 more. All 11 lie on the west edge of the polygon: one exactly on it and ten a few centimetres outside it. A test on the corpus points around that edge reproduced the 11 with the shipped Solr field. A finer cell size in that field removed ten of them. The cell size of the Solr field is therefore the cause of ten; the point exactly on the edge is counted by Solr and not by OpenSearch.
- Distance ring. One point in 1,000,105 falls in another ring, because Solr compares a distance cast to a 32-bit float.
- Bounding box and distance. Both give equal counts.

## Not tested

- Behaviour on several shards or nodes.
- The OpenStreetMap extraction recipe for the corpus is not recorded, so a user without the old hosted file cannot rebuild it exactly.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/geopoint --test-procedure=append-no-conflicts
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
