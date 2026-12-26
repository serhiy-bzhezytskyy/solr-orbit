# nested

Search over parent and child documents. Stack Overflow questions hold their answers as nested children. The operations are a term query on the question and a nested range query on the answers. Others return the matching answers (`inner_hits`, the matching child documents), sort questions by the date of their latest answer, and build a date histogram over the answers. The corpus has 11,203,029 questions and 18,218,667 answers (695 MB compressed).

## Test procedures

Two test procedures: `nested-search-test-procedure` (default) and `index-only`.

## Result

Data compared: all 11,203,029 questions (18,218,667 answers).

| Operations compared | Equal | Equal with a known difference | Different | Not ported | Not compared |
|---|---|---|---|---|---|
| 2 | 2 | 0 | 0 | 0 | 5 |

Every operation is listed with its reason in [results-per-operation.csv](../results-per-operation.csv). "Not compared" counts operations that returned nothing on both sides, could not be paired, or have no fixed request.

## Main differences

- Sort by latest answer date. OpenSearch 3.10.0 returned a wrong first question for the tag `java`; its own `max` aggregation names another question with a later answer. In a test on 2,000,000 questions, 8 of 35 tags were right with the points index on the date field and 35 of 35 without it. Computed from the corpus file, Solr's top 20 was right for 35 of 35 tags, and OpenSearch's for 0 of 32 (three more tags answered HTTP 500). From reading the OpenSearch source, the cause is an optimisation of numeric sorts. It is not switched off for a nested sort. A run with a patched OpenSearch was not made. The result is wrong in OpenSearch, not in the port.
- Match-all and the nested date histogram are equal.

## Not tested

- Five operations take their parameters from a Python parameter source, so no fixed request can be sent. The sort defect above was shown by a separate experiment, not by the comparison tool.
- Not measured: children beyond what the workload requests, nested inside nested, a nested query inside `must_not` or `should`, several shards, and a nested sort on a number.

## How to run

```
solr-orbit run --pipeline=benchmark-only --workload-path=<path>/nested --test-procedure=nested-search-test-procedure
```

Add `--test-mode` to load 1,000 documents only. See [data access](../data-access.md) for where the data comes from.
