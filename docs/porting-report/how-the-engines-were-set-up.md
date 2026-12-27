# How the engines were set up

The comparison needs the same questions asked of two engines that are set up in a way a reader can repeat. This page lists the setup that was used, as read from the running containers on 2026-12-27. The engines were started by hand in Docker; there is no script that does it. Nobody tuned either engine for the workloads.

## The engines

| | Solr | OpenSearch |
|---|---|---|
| image | `solr:10.1.0` | `opensearchproject/opensearch:3.10.0` |
| mode | SolrCloud, one node, embedded ZooKeeper (started with `solr start -c -f`) | one node (`discovery.type=single-node`) |
| security | none | security plugin disabled (`DISABLE_SECURITY_PLUGIN=true`) |
| modules | `sql` on the main stands; `language-models` on the vector stand; `geoip` on the geoip stand | the image's own plugins (k-NN, neural search, ML) |
| Lucene inside | 10.4.0 | 10.6.0 |
| Docker limits | none on memory or CPU; Docker had 12 CPUs and 23.4 GiB for all containers | the same |

## Heap (read back from the running JVMs, 2026-12-27)

| stand | Solr | OpenSearch |
|---|---|---|
| small (about 1,000 documents per workload) | 2 GiB | 1 GiB |
| full-size data | 6 GiB | 8 GiB (container stopped at the time of writing) |

⚠️ The heaps are not equal, and an earlier statement that both engines ran with a 1 GiB heap (checked on 2026-11-21) does not match what the containers show today. It is not recorded whether the heap was different during each comparison run. The answers of the comparison do not depend on timing, but a few can depend on memory (large joins, bucket limits), so the heap is a variable to read with the results. A repeat run should set one heap on both sides.

## Layout of the data

- Solr: one shard and one replica per collection. The configuration set comes with the workload (`schema.xml`, `solrconfig.xml`), so field types and analysers are set by the workload.
- OpenSearch: one primary shard and no replica for the small stand; the full-size geonames run used five shards. The mappings come from the original workloads.

## Settings changed for the comparison

- OpenSearch: `search.concurrent_segment_search.mode: none` during comparisons. With its default, parts of one shard are searched in parallel and each part keeps only its best candidates, which changes some counts and aggregations. The setting was removed afterwards.
- OpenSearch: the machine-learning plugin settings that let a model be registered from a local file or a URL, and the memory thresholds raised for the vector workloads. These persist on the small stand.
- Solr: none beyond the container's environment (heap and module).

## What is not recorded

- Operating system and Java build inside the containers beyond the image tags.
- A script that recreates the stands. Starting them again means choosing the same image, heap, modules and the settings above by hand.

A reader who repeats the comparison should set equal heaps, keep the OpenSearch setting above, load each workload's own configuration set into Solr, and keep the data identical on both sides.
