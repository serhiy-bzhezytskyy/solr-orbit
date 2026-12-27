# How it was tested

Every check asks one question. Does each converted operation answer on Solr as the original answers on OpenSearch, on the same input? The input is the same documents in both engines. The OpenSearch request is the upstream request. The Solr request is the converted operation, sent as written.

## Three kinds of check

**1. The converted files.** The converter's output for each of the 19 workloads was compared, file by file, with the shipped workloads. Only a known list of hand-written files differs. This shows that the shipped workloads can be reproduced from the upstream ones. It does not show that anything runs. Therefore every test procedure was also run in test mode (1,000 documents each): 87 procedures, 85 runnable, 84 passed, 1 failed on a data limit, 2 could not run. At least four of the 84 passes ran in a reduced form. `filter-percentage-sweep` ran without the sweep (load, merge and refresh only). The `http_logs` ingest-pipeline procedure ran with the `baseline` pipeline only. The random-vector procedures of `vectorsearch` ran with 400 of the suggested 1,000 documents. `vectorsearch` `search-only` has a recall of 0.0008 because only part of the data file was loaded. A fifth result looked odd: the `eventdata` minute pivot showed no documents in one test-mode run. The likely cause is a count taken within 3 seconds of the last write (a write became visible 3.04 to 3.05 seconds later in five trials). The time of the count was not logged and the 0 was not reproduced through the runner. Later counts show one row, equal to OpenSearch's.

**2. Small data.** Each search operation was sent to both engines on about 1,000 documents per collection, plus synthetic documents for operations that the sample does not reach. This gave 466 comparisons.

**3. Large data.** The same comparison on millions of documents (see the table on the [front page](index.md) for the size per workload). This is where estimates, ties, bucket limits and paging show up.

Some workloads have no search operation, or have vectors that cannot be compared list by list. For these, other checks were used. They are recall against exact nearest neighbours, counts, and an independent database (DuckDB).

## Rules that kept the comparison honest

**A control must fail.** Each OpenSearch request is also paired with the Solr request of a different operation. A sound comparison then stops reporting "equal". The control was run for every comparison, but not every equal row failed it.

- On 1,000 documents a stricter control gave each equal row the requests of up to 12 other operations. 356 of 361 agreeing operations were refused at least one. The other 5 are hybrid rows that compare only a total count. Another hybrid request has the same union count, so they cannot be refused.
- At full size each request was paired with the next operation's request only. 29 rows still agreed: 28 equal rows and 1 row with a known difference. They are 7 in `big5` (6 equal and 1 superset, `composite-terms`), 3 in `clickbench`, 8 in `noaa`, 4 in `http_logs` (of 51 comparator rows) and 7 in `geonames`. In `big5` the count of equal or superset rows was 14 before the sort-key fix described below. Seven sort rows now fail the control.
- For these rows the paired operation asks the same question on that data. It is a count-only page with equal totals, a sibling form of the same request, or an aggregate that is one number on the whole set. For the seven `geonames` scoring rows only the hit count was compared. In `noaa_semantic_search`, on 1,000 documents, one equal row and the 5 total-only rows also passed. That makes 35 rows in all.
- These rows prove less: for them the comparison does not tell the operation from its neighbour. They are marked `control_survivor = yes` in the CSV. Other evidence exists for several of them (for example a comparison of 100 of 100 documents in order for `big5` rows, and per-document score checks for `geonames`).

**Empty against empty does not count.** If both engines return no hit, no bucket and no non-zero metric, nothing was compared. Such rows are reported separately. At 1,000 documents 22 operations were empty; 20 of them returned results on the full data.

**Same versions on both sides.** Solr 10.1.0 (Lucene 10.4.0) and OpenSearch 3.10.0 (Lucene 10.6.0), both single nodes. The heap sizes differ between the two engines and between the small and the full-size stand; see [how the engines were set up](how-the-engines-were-set-up.md). The Lucene versions differ. For geo distance, the distance was recomputed in Java on the two Lucene jars, outside the engines, and the two output files were byte-identical. This was not an engine run.

**One OpenSearch setting must be `none`.** OpenSearch can search parts of one shard in parallel (`search.concurrent_segment_search.mode`). With its default setting, each part keeps only its best candidates before the parts are merged, so some bucket counts come out too small. A `terms` aggregation returned a count of 498 for a station that has 1,095 documents. OpenSearch's own count and Solr both said 1,095. Another request counted 51 where the count was 52. With the setting `none`, the counts are right, which fits this explanation. The full-size runs of `big5`, `clickbench`, `elb_logs`, `geonames`, `nyc_taxis`, `noaa` and `pmc` used `none`; the first `http_logs` run used the default and was repeated with `none`, with the same verdicts. The first runs on 1,000 documents did not record the setting; the repeat used `none`.

## Mistakes in the comparison tool

Several results looked right or wrong for a reason other than the real one.

**An exact count that was not exact.** The distinct counts 565,303 and 33,044 for `http_logs` agreed with Solr. They had been taken from Solr's own bucket count, which Solr computes with the same estimate, so Solr was compared with itself. Counting the corpus files with DuckDB gave 565,763 and 33,286.

**A comparison that could not fail.** Seven `big5` sort rows stayed "equal" under the control. The tool compared sort keys with a relative tolerance of 1e-3. Epoch-millisecond timestamps are about 1.7e12, so keys 19 days apart passed. The comparison is now exact for integer and date keys. All real results stayed equal. The first version of the fix was too strict: it made every integer exact, and distinct counts inside the 3 percent band became "different". Only sort keys are exact now.

**Identical ids across files.** In `http_logs` the first repeat showed 35 false differences. One search over the seven collections returned 7,040 documents where OpenSearch returned 7,090. The seven files repeat each other's document ids, and the loader used them as Solr ids, so 50 documents overwrote others. The loader now prefixes each id with the index name.

**A total counted as a bucket.** The `noaa` geotile grid was reported as different, although all 471 cells were equal. The tool counted a per-week total of Solr as an extra bucket. A cell-by-cell check showed the truth, and the tool was corrected.
