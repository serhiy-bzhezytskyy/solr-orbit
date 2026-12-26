# Data access

Running a converted workload needs its corpus. For several workloads the corpus can no longer be fetched from the place the original workload names. This page says what changed, what it means today, and how test mode copes.

## What OpenSearch Benchmark removed

On 2026-08-27 the OpenSearch Benchmark workloads repository removed the hosted download address of five workloads: `http_logs`, `percolator`, `clickbench`, `geopoint` and `geoshape`. Each README now says: "Corpus not currently available for download. The hosted data corpus for this workload has been removed pending a data-license review."

The commit gives the reason: the data carries licences that are under review for compatibility with Apache-2.0. For `http_logs`, `percolator` and `clickbench` they are non-commercial licences.

| Workload | Data and licence |
|---|---|
| `http_logs` | 1998 World Cup web logs, non-commercial licence |
| `percolator` | AOL query data, non-commercial research use only (not converted) |
| `clickbench` | web analytics data, CC BY-NC-SA |
| `geopoint`, `geoshape` | OpenStreetMap, ODbL-1.0 (Open Database License) |

The workloads still run against a locally ingested corpus. The base address is optional in the corpus model.

## What this means for the converted workloads

- The converted `clickbench`, `geopoint`, `geoshape` and `http_logs` have no download address. Their READMEs say so. For `clickbench` and `geopoint` the user obtains the data and places it in the local data directory of Solr Orbit, then runs with `--offline`.
- Without an address and without a local file, the loader stops with: "Cannot download data because no base URL is provided."
- Test mode needs the 1,000-document sample file as well. For `geopoint` it is the first 1,000 lines of the corpus, so a user must build it from the full file.
- On 2026-12-25 the earlier hosted addresses still answered, with the declared file sizes, for `http_logs` (the parsed files), `percolator`, `clickbench`, `geopoint` and `geoshape`. There is no promise that they stay.
- The converted workloads ship no data, only JSON, config sets and procedures under Apache-2.0. Data licences bind whoever downloads the data. Whether the licence review changes anything for converted workloads is not known.

## The 1,000-document files that answer 403

Test mode asks for a `-1k` twin of each corpus file. These sample files answer 403 today:

| Workload | Files |
|---|---|
| `neural_search` | both corpora |
| `treccovid_semantic_search` | the corpus |
| `tpch_sf_100` | all eight tables |
| `http_logs` | the unparsed files used by the grok procedure |
| `big5`, `geonames`, `nyc_taxis` | the `.zst` forms only; the `.bz2` forms answer |
| `vectorsearch` | the data file of the radial data set `cohere-100k-radial` |

## How test mode copes

With `--test-mode`, the loader replaces each corpus file name by its `-1k` twin and downloads it from the same address. If the server answers 404, the run stops with "This workload does not support test mode". A file that is already in the local data directory is used without a download.

Where no sample is hosted, a local cut of the first 1,000 lines of the full file was made: for `neural_search` (Quora corpus), `treccovid_semantic_search`, and the three `geoshape` corpora. In offline mode the loader needs three files: the downloaded archive, the unpacked data file, and an index file (`.offset`) that was written after the data file.

`tpch_sf_100` cannot run in test mode, even with local files: the tables `nation` and `region` have 25 and 5 rows, and the loader expects 1,000.

## Workloads that need more than a download

| Workload | Also needed |
|---|---|
| `neural_search`, `treccovid_semantic_search` | an embedding service (OpenAI-style API, model all-mpnet-base-v2, 768 dimensions, text cut at 128 tokens) and Solr with the `language-models` module |
| `vectorsearch` | an HDF5 reader (`h5py`, `numpy`) and the choice of a data set |
| `http_logs` | a GeoIP database for the geoip procedure; the unparsed files for the grok procedure |
| `geopoint`, `geopointshape`, `geoshape` | the JTS library on Solr's server class path |
| `clickbench`, `elb_logs`, `tpch_sf_100` | Solr started with the `sql` module |
| `tpch_sf_100` | a generator run: the workload's script writes the data |

## Practical limits seen during the runs

- Loading a whole corpus through a Docker Desktop published port lost the tails of bulk requests in 5 of 6 loads of `pmc`, while the runner reported success. Always compare the document count with the corpus count after a large load.
- The declared sizes of the two largest `big5` variants do not match what the server returns, so those variants cannot be downloaded through the size check. The default and the 60 percent variants match.
- The full ClickBench file never finished downloading from its source in one attempt. The comparison used the first 2,000,000 rows.
