# Workloads

One page per converted workload. Each page says what the workload tests, what was compared, what differs and why, and what was not tested.

| Workload | Test procedures | Data compared |
|---|---|---|
| [big5](big5.md) | 5 | first 10,000,000 of 116,000,000 documents |
| [clickbench](clickbench.md) | 5 | first 2,000,000 of 99,997,497 rows |
| [elb_logs](elb_logs.md) | 3 | first 5,000,000 of 56,048,585 documents |
| [eventdata](eventdata.md) | 2 | 1,000 and 5,000,000 documents |
| [geonames](geonames.md) | 5 | all 11,396,503 documents |
| [geopoint](geopoint.md) | 3 | all 60,844,404 points |
| [geopointshape](geopointshape.md) | 3 | all 60,844,404 points (1,000 points in the small run) |
| [geoshape](geoshape.md) | 1 | a slice of 4,267 polygons |
| [http_logs](http_logs.md) | 8 | first 65,786,472 of 247,249,096 documents |
| [nested](nested.md) | 2 | all 11,203,029 questions (18,218,667 answers) |
| [neural_search](neural_search.md) | 6 | 1,000 to 5,000 documents of 522,931 |
| [noaa](noaa.md) | 4 | all 33,659,481 documents |
| [noaa_semantic_search](noaa_semantic_search.md) | 7 | 1,000 documents (full-size hybrid rows not repeated) |
| [nyc_taxis](nyc_taxis.md) | 6 | first 5,000,000 of 165,346,692 documents |
| [pmc](pmc.md) | 5 | all 574,199 documents |
| [so](so.md) | 1 | 1,000 and 2,000,000 of 36,062,278 documents |
| [tpch_sf_100](tpch_sf_100.md) | 2 | scale factor 1 (6,001,215 lineitem rows) instead of scale factor 100 |
| [treccovid_semantic_search](treccovid_semantic_search.md) | 1 | 1,000 and 10,000 of 129,192 documents |
| [vectorsearch](vectorsearch.md) | 18 | up to 1,000,000 vectors |

Together the 19 workloads have 87 test procedures.
