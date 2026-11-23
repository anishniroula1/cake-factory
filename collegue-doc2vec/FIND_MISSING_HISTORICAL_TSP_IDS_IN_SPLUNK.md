# Find Missing Historical Doc2Vec Documents in Splunk

This runbook finds historical `tsp_id` values that started Doc2Vec processing
but did not produce a successful document-completion log. It can be used to
prepare documents for manual reprocessing.

Replace `<SPLUNK_INDEX>` and the service filter with the values used in the
target environment. Select a time range covering the entire historical run and
some time after it ended.

## Find all documents that might be missing

This query returns documents that started but did not finish, failed, had no
sentence records, lost their sentence records during processing, or completed
with zero indexed sentences.

```spl
index=<SPLUNK_INDEX> service="doc2vec_completed.opensearch"
(
    "Processing historical document"
    OR "Historical document indexing completed"
    OR "Historical document failed and was skipped"
    OR "No sentences_vector records are available for this document"
    OR "The document sentences disappeared before they could be loaded"
)
| rex field=_raw "tsp_id[=:]\s*(?<tsp_id>\d+)"
| rex field=_raw "Historical document indexing completed\. Source count:\s*(?<source_count>\d+)\. Indexed count:\s*(?<indexed_count>\d+)"
| where isnotnull(tsp_id)
| eval started=if(match(_raw, "Processing historical document \d+ of \d+"), 1, 0)
| eval completed=if(match(_raw, "Historical document indexing completed"), 1, 0)
| eval failed=if(match(_raw, "Historical document failed and was skipped"), 1, 0)
| eval no_sentences=if(match(_raw, "No sentences_vector records are available"), 1, 0)
| eval disappeared=if(match(_raw, "document sentences disappeared"), 1, 0)
| eval source_count=tonumber(source_count)
| eval indexed_count=tonumber(indexed_count)
| stats
    max(started) AS started
    max(completed) AS completed
    max(failed) AS failed
    max(no_sentences) AS no_sentences
    max(disappeared) AS disappeared
    max(source_count) AS source_count
    max(indexed_count) AS indexed_count
    earliest(_time) AS first_seen
    latest(_time) AS last_seen
    BY tsp_id
| fillnull value=-1 source_count indexed_count
| where started=1 AND (completed=0 OR indexed_count=0)
| eval reason=case(
    no_sentences=1, "No sentences_vector records",
    disappeared=1, "Sentences disappeared while processing",
    failed=1, "Historical processing failed",
    completed=1 AND indexed_count=0, "Completed but indexed zero sentences",
    true(), "Started but no completion log"
)
| convert ctime(first_seen) ctime(last_seen)
| sort 0 tsp_id
| table tsp_id reason source_count indexed_count first_seen last_seen
```

### Example output

| tsp_id | reason | source_count | indexed_count |
|---:|---|---:|---:|
| 1040 | Historical processing failed | -1 | -1 |
| 1041 | Started but no completion log | -1 | -1 |
| 1042 | Completed but indexed zero sentences | 25 | 0 |

## Get only documents ready to resend

This query excludes documents that have no `sentences_vector` records because
resending those documents will produce the same result until their database
records exist.

```spl
index=<SPLUNK_INDEX> service="doc2vec_completed.opensearch"
(
    "Processing historical document"
    OR "Historical document indexing completed"
    OR "Historical document failed and was skipped"
    OR "No sentences_vector records are available for this document"
)
| rex field=_raw "tsp_id[=:]\s*(?<tsp_id>\d+)"
| rex field=_raw "Historical document indexing completed\. Source count:\s*(?<source_count>\d+)\. Indexed count:\s*(?<indexed_count>\d+)"
| where isnotnull(tsp_id)
| eval started=if(match(_raw, "Processing historical document \d+ of \d+"), 1, 0)
| eval completed=if(match(_raw, "Historical document indexing completed"), 1, 0)
| eval no_sentences=if(match(_raw, "No sentences_vector records are available"), 1, 0)
| eval indexed_count=tonumber(indexed_count)
| stats
    max(started) AS started
    max(completed) AS completed
    max(no_sentences) AS no_sentences
    max(indexed_count) AS indexed_count
    BY tsp_id
| fillnull value=-1 indexed_count
| where started=1
    AND no_sentences=0
    AND (completed=0 OR indexed_count=0)
| sort 0 tsp_id
| table tsp_id
```

Export this result as CSV to obtain the unique `tsp_id` values for the resend
process.

## Read the explicit manual-reprocessing list

The historical handler logs a JSON list when one or more documents fail in an
SQS batch. This query expands those lists into one row per `tsp_id`.

```spl
index=<SPLUNK_INDEX> service="doc2vec_completed.opensearch"
"Failed historical tsp_id(s) requiring manual reprocessing"
| rex max_match=0 field=_raw "\"(?<tsp_id>\d+)\""
| mvexpand tsp_id
| dedup tsp_id
| sort 0 tsp_id
| table tsp_id
```

## Compare sentences_vector records with indexed occurrences

Each successfully completed historical document writes this log:

```text
Historical document indexing completed. Source count: 120. Indexed count: 120.
```

`Source count` is the number of document sentences found in
`tsp.sentences_vector`. `Indexed count` is the number processed after the
sentence-occurrence writes succeeded.

### Find documents whose sentence counts differ

```spl
index=<SPLUNK_INDEX> service="doc2vec_completed.opensearch"
"Historical document indexing completed. Source count:"
| rex field=_raw "tsp_id[=:]\s*(?<tsp_id>\d+)"
| rex field=_raw "Source count:\s*(?<sentences_vector_count>\d+)\.\s*Indexed count:\s*(?<occurrence_indexed_count>\d+)"
| where isnotnull(tsp_id)
| eval sentences_vector_count=tonumber(sentences_vector_count)
| eval occurrence_indexed_count=tonumber(occurrence_indexed_count)
| stats
    latest(sentences_vector_count) AS sentences_vector_count
    latest(occurrence_indexed_count) AS occurrence_indexed_count
    latest(_time) AS completed_at
    BY tsp_id
| eval missing_sentence_count=sentences_vector_count-occurrence_indexed_count
| where missing_sentence_count!=0
| convert ctime(completed_at)
| sort 0 -missing_sentence_count
| table tsp_id sentences_vector_count occurrence_indexed_count missing_sentence_count completed_at
```

### Return only mismatched tsp_id values for resending

```spl
index=<SPLUNK_INDEX> service="doc2vec_completed.opensearch"
"Historical document indexing completed. Source count:"
| rex field=_raw "tsp_id[=:]\s*(?<tsp_id>\d+)"
| rex field=_raw "Source count:\s*(?<sentences_vector_count>\d+)\.\s*Indexed count:\s*(?<occurrence_indexed_count>\d+)"
| where isnotnull(tsp_id)
| stats
    latest(sentences_vector_count) AS sentences_vector_count
    latest(occurrence_indexed_count) AS occurrence_indexed_count
    BY tsp_id
| where tonumber(sentences_vector_count)!=tonumber(occurrence_indexed_count)
| sort 0 tsp_id
| table tsp_id
```

### Calculate totals for every completed document

The first `stats` keeps only the latest completed attempt for each `tsp_id`.
This prevents a successful retry from being counted twice.

```spl
index=<SPLUNK_INDEX> service="doc2vec_completed.opensearch"
"Historical document indexing completed. Source count:"
| rex field=_raw "tsp_id[=:]\s*(?<tsp_id>\d+)"
| rex field=_raw "Source count:\s*(?<sentences_vector_count>\d+)\.\s*Indexed count:\s*(?<occurrence_indexed_count>\d+)"
| where isnotnull(tsp_id)
| stats
    latest(sentences_vector_count) AS sentences_vector_count
    latest(occurrence_indexed_count) AS occurrence_indexed_count
    BY tsp_id
| stats
    count AS completed_tsp_id_count
    sum(sentences_vector_count) AS total_sentences_vector_records
    sum(occurrence_indexed_count) AS total_occurrences_indexed
| eval difference=total_sentences_vector_records-total_occurrences_indexed
```

### Example total output

| completed_tsp_id_count | total_sentences_vector_records | total_occurrences_indexed | difference |
|---:|---:|---:|---:|
| 6534000 | 98500000 | 98450000 | 50000 |

These queries cover only documents that reached the completion log. Run them
with the earlier started-but-not-completed query to find documents that stopped
before their source and indexed counts were logged.

## Important checks

1. Use the complete historical-ingestion time range. Include extra time after
   the run so late completions are not incorrectly reported as missing.
2. A later successful retry removes a `tsp_id` from the first two queries
   because they group every event by `tsp_id` and keep the successful state.
3. Do not immediately resend rows marked `No sentences_vector records`. The
   source database records must be fixed first.
4. Confirm that the OpenSearch number is a distinct `tspId` count from the
   sentence-occurrence index. The catalog count represents unique sentence
   keys, not source documents, so it cannot be compared directly with the
   number of input documents.
5. Splunk can identify missing completion logs, but it cannot prove the current
   contents of OpenSearch. For a definitive comparison, compare the source
   `tsp_id` list with distinct `tspId` values from the occurrence index.
