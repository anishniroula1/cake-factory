# Hybrid BM25 and Titan sentence search

## Goal

The catalog already contains sentence text and 512-dimension Titan vectors in
a Faiss IVF SQ16 index. Pure vector similarity is good at meaning, but a small
name change can move a sentence below the desired cosine threshold. For
example, Word2Vec may score two nearly identical sentences at 96 percent while
Titan scores them at 73 percent.

This POC adds BM25 word matching to the existing Titan vector search. It does
not rebuild the catalog, change the IVF model, or write new OpenSearch data.

The OpenSearch domain must support hybrid queries and search pipelines. The
catalog mapping must keep `sentenceContent` as a searchable text field and
`sentenceContentVector` as the existing k-NN vector field.

## Search flow

The main sentence-key, application-ID, and TSP-ID searches use this flow:

1. Read eligible source occurrences from `sentence_occurrences`.
2. Select the Asylee or Refugee catalog from `analysisGroup`.
3. Load each source sentence's text and Titan vector from that catalog.
4. Run the existing radial vector search. The requested threshold remains the
   k-NN `min_score`, and IVF `nprobes` is included when enabled.
5. Run one hybrid query containing BM25 and the same radial vector query.
6. The search pipeline normalizes the BM25 and vector result scores separately
   and combines them using configurable weights.
7. Merge hybrid candidates into the vector results by `sentenceKey`.
8. Expand the matching keys through `sentence_occurrences` to return the target
   global ID, TSP ID, application ID, and section information.

The vector result set is kept as the baseline so this POC cannot lose a match
that the existing threshold search already finds. Hybrid search may add a
strong word match whose Titan cosine percentage is below the vector threshold.

The service batches source sentences with `_msearch`. For this API, the
pipeline name is included in every individual search body:

```json
{"index": "sentence_semantic_catalog_asylee"}
{
  "search_pipeline": "sentence-hybrid-search-pipeline",
  "query": {"hybrid": {"queries": []}}
}
```

Do not send `search_pipeline` as an `_msearch` URL parameter. Some OpenSearch
versions reject that form with `unrecognized parameter: [search_pipeline]`.

## How the scores work

With `threshold=90`, the vector branch sends:

```json
{
  "knn": {
    "sentenceContentVector": {
      "vector": [0.01, 0.02],
      "min_score": 0.95,
      "method_parameters": {"nprobes": 128}
    }
  }
}
```

OpenSearch's cosine score is `(1 + cosine_similarity) / 2`, so 90 percent
cosine similarity becomes an OpenSearch vector score of `0.95`.

The hybrid pipeline then normalizes the BM25 and vector scores and combines
them. The default weights are:

```text
BM25:         0.40
Titan vector: 0.60
```

These values have different meanings in the API response:

- `matchPercentage` is the raw cosine percentage calculated from the source
  and target Titan vectors.
- `cosineDistance` is `1 - cosine_similarity`; smaller is closer.
- `openSearchScore` is the raw OpenSearch cosine score.
- `hybridScore` is the normalized BM25/vector ranking score.
- `hybridRank` is the result position in that source sentence's hybrid query.
- `matchSource` is `exact`, `vector`, `vector_and_hybrid`, or
  `bm25_or_hybrid`.

`hybridScore` is not a percentage and should not be converted into cosine
similarity. It is useful only for ranking the results returned for the same
source sentence.

The BM25 `minimum_should_match=70%` setting means at least 70 percent of the
analyzed query terms must match. It is a word-query rule, not the final
similarity threshold.

## Create the pipeline

Configure `.env` first:

```env
OPENSEARCH_HYBRID_SEARCH_PIPELINE=sentence-hybrid-search-pipeline
OPENSEARCH_HYBRID_CANDIDATE_SIZE=1000
OPENSEARCH_HYBRID_BM25_MINIMUM_SHOULD_MATCH=70%
```

Preview the request without changing OpenSearch:

```bash
uv run python manage_hybrid_search_pipeline.py create --dry-run
```

Create the pipeline:

```bash
uv run python manage_hybrid_search_pipeline.py create
```

`create` and `update` both use OpenSearch `PUT`, so they are safe to run again
with the same pipeline name.

## Inspect, update, or delete the pipeline

```bash
uv run python manage_hybrid_search_pipeline.py get

uv run python manage_hybrid_search_pipeline.py update \
  --bm25-weight 0.5 \
  --vector-weight 0.5

uv run python manage_hybrid_search_pipeline.py delete
```

The weights must be nonnegative and add up to `1.0`. Deleting the configured
pipeline while the API is running will make hybrid searches fail until the
pipeline is created again or the configuration is changed.

The equivalent Make commands are:

```bash
make pipeline-create
make pipeline-update
make pipeline-get
make pipeline-delete
```

## Endpoints using hybrid search

Sentence key:

```text
GET /applications/{applicationId}/sentences/semantic-search
    ?sentenceKey=<key>&analysisGroup=Asylee&threshold=90
```

Application:

```text
GET /applications/{applicationId}/sentences/application-matches
    ?analysisGroup=Asylee&threshold=90
```

TSP document:

```text
GET /documents/{tspId}/sentences/document-matches
    ?analysisGroup=Asylee&threshold=90
```

The complete summary and CSV endpoints use the same shared matching service.
Asylee requests search only the Asylee catalog, and Refugee requests search
only the Refugee catalog.

Both CSV exports include `hybrid_score`, `hybrid_rank`, and `match_source` in
addition to the Titan `match_percentage`, distance, and OpenSearch cosine
score. An empty hybrid score means the relationship came from the complete
vector baseline but was outside the bounded hybrid candidate result.

## Suggested test

Use a known pair in which only a person's name changes:

```text
Source:  John Smith stated that he left his home after the threat.
Target:  Maria Lopez stated that she left her home after the threat.
```

Record these values for each weight combination:

1. Titan `matchPercentage`.
2. `hybridScore` and `hybridRank`.
3. Whether the candidate was returned as `bm25_or_hybrid`.
4. Whether unrelated sentences were also added.
5. Request time for sentence-key, TSP-ID, and application-ID searches.

Start with the default 40/60 weights. Test 50/50 only if the known name-change
examples are still missed. Increasing BM25 too far can overvalue sentences
that share common words but have different meaning.

## OpenSearch references

- [Hybrid search](https://docs.opensearch.org/latest/vector-search/ai-search/hybrid-search/index/)
- [Score normalization processor](https://docs.opensearch.org/latest/search-plugins/search-pipelines/normalization-processor/)
- [Hybrid query](https://docs.opensearch.org/3.9/query-dsl/compound/hybrid/)
