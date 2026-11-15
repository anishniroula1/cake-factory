# Semantic sentence search

This is a read-only FastAPI service for searching sentence data that already
exists in Amazon OpenSearch. It never creates, updates, refreshes, or deletes an
OpenSearch document or index.

The service reads three aliases:

- `sentence_occurrences` contains every sentence occurrence and its document
  and application identifiers.
- `sentence_semantic_catalog_asylee` contains unique Asylee sentence vectors.
- `sentence_semantic_catalog_refugee` contains unique Refugee sentence vectors.

The physical indexes, aliases, mappings, Titan embeddings, and IVF model are
managed outside this application.

## Matching rules

Every sentence search uses the same eligibility rules. A source or target
sentence is excluded when:

- `isNonMatcher` is true.
- `isTracer` is true.
- `isFormLanguage` is true.
- `wordCount` is 4 or lower.

These eligibility fields exist in the catalogs, not in
`sentence_occurrences`. The service reads occurrence IDs and sentence keys,
checks those keys in the catalog selected by `analysisGroup`, and joins the
catalog sentence text and word count into the response. Occurrence queries use
only fields defined by the occurrence mapping.

New catalog rows do not contain classification flags until Sentence Similarity
checks them. A missing flag is treated like the initial false value. Once a
flag is explicitly saved as true, the sentence is excluded from every search.

Matching also stays inside the requested `analysisGroup` and excludes
occurrences owned by the source application.

## Hybrid BM25 and vector matching

The primary sentence-key, application, and TSP-document searches combine two
signals from the selected sentence catalog:

- BM25 measures how closely the sentence words match.
- Titan vector similarity measures semantic meaning through the existing
  Faiss IVF SQ16 vector field.

The existing vector threshold is still sent as the k-NN `min_score`. Hybrid
search can additionally recover a sentence with nearly identical wording when
a changed name lowers its Titan cosine similarity. The response keeps
`matchPercentage` and `hybridScore` separate because the normalized hybrid
score is not a cosine percentage.

The paginated sentence-key endpoint keeps its existing vector-only composite
pagination. The non-paginated sentence-key endpoint and the complete
application, document, summary, and CSV flows use the hybrid matching path.

See [HYBRID_SEARCH_PIPELINE.md](HYBRID_SEARCH_PIPELINE.md) for the complete
flow, score behavior, pipeline commands, and tuning guidance.

## Search by sentence key

```text
GET /applications/{applicationId}/sentences/semantic-search
    ?sentenceKey=<64-character SHA-256 key>
    &analysisGroup=Asylee
    &threshold=90
```

This returns all eligible exact and semantic matches for one saved sentence
key. Exact matches use the same key. Similar matches use the catalog vector and
the requested cosine threshold.

The paginated version pages unique catalog keys before expanding them into
occurrences:

```text
GET /applications/{applicationId}/sentences/semantic-search-paginated
    ?sentenceKey=<64-character SHA-256 key>
    &analysisGroup=Asylee
    &threshold=90
    &pageSize=100
    &nextToken=<token>
```

## Search by application ID

The summary endpoint processes one source-sentence page and reports how many
matches were found for those sentences:

```text
GET /applications/{applicationId}/sentences/semantic-summary
    ?analysisGroup=Asylee
    &threshold=90
    &pageSize=100
    &nextToken=<token>
```

The complete summary endpoint walks every source page:

```text
GET /applications/{applicationId}/sentences/semantic-summary-all
    ?analysisGroup=Asylee
    &threshold=90
```

The application comparison endpoint ranks every other application by its
matching sentence pairs. It returns the complete result without a public page
token:

```text
GET /applications/{applicationId}/sentences/application-matches
    ?analysisGroup=Asylee
    &threshold=90
```

## Search by TSP ID

This endpoint uses only eligible sentences from one TSP document and ranks the
other TSP documents that match them:

```text
GET /documents/{tspId}/sentences/document-matches
    ?analysisGroup=Asylee
    &threshold=90
```

The document endpoint excludes only the source `tspId`. Another document from
the same application can therefore appear as a target. Results are grouped and
ranked by target `tspId`, and each document also includes its `applicationId`
for context. The application endpoint continues to exclude the complete source
application and group targets by application.

Both endpoints use internal OpenSearch pages and continue reading until every
matching target and sentence pair has been returned.

Applications or documents are ranked by total matching sentence-pair count.
Inside every result, `matches` contains one item per source sentence. Each
source item has a `targets` list ordered by `matchPercentage` from highest to
lowest, then by target global ID. Source groups with the strongest target are
shown first. The sentence-key search endpoints and CSV exports use the same
highest-percentage-first ordering rule.

```json
{
  "source": {"globalId": 20, "sentenceContent": "Source sentence"},
  "targetCount": 2,
  "exactTargetCount": 1,
  "similarTargetCount": 1,
  "targets": [
    {
      "target": {"globalId": 50, "sentenceContent": "Exact sentence"},
      "matchType": "exact",
      "matchPercentage": 100.0
    },
    {
      "target": {"globalId": 60, "sentenceContent": "Similar sentence"},
      "matchType": "similar",
      "matchPercentage": 74.0,
      "hybridScore": 0.4038
    }
  ]
}
```

## Download every match as CSV

These endpoints generate complete CSV downloads without public pagination:

```text
GET /documents/{tspId}/sentences/matches.csv
    ?analysisGroup=Asylee
    &threshold=90

GET /applications/{applicationId}/sentences/matches.csv
    ?analysisGroup=Asylee
    &threshold=90
```

The downloaded files are named `tsp_id-<value>.csv` and
`application_id-<value>.csv`. Each file contains every eligible source-target
sentence pair found at the requested threshold. Source and target sentences
must both pass the non-matcher, tracer, form-language, and five-word rules.

The application export excludes every target occurrence owned by the source
application. The TSP export excludes only the source `tspId`, so another
document in the same application can still appear when it matches. Both
exports read every internal catalog and occurrence page.

Each CSV row follows the same flat source-versus-target layout used by the SQL
comparison report. It contains source and target application ID, TSP ID,
global ID, local sentence ID, and sentence text. The remaining columns contain
distance, match percentage, raw OpenSearch score, `exact` or `similar` match
type, analysis group, and requested threshold. Hybrid exports also include
`hybrid_score`, `hybrid_rank`, and `match_source` so the BM25/vector ranking is
visible without replacing the Titan cosine percentage.

Rows are ordered by `match_percentage` from highest to lowest. Ties use the
lowest distance first, followed by source and target global ID. A temporary
SQLite file performs this sort on disk so a large complete export does not
need to hold every CSV row in memory.

The service writes the export to a temporary server-side file while processing
all internal OpenSearch pages. The temporary file is deleted after the download
finishes.

## Read-only system endpoints

```text
GET /health
GET /stats
GET /index-documents?index=sentence_occurrences&count=10
GET /index-documents?index=sentence_semantic_catalog_asylee&count=10
GET /index-documents?index=sentence_semantic_catalog_refugee&count=10
```

The catalog preview includes the decoded embedding list. These endpoints do not
modify OpenSearch.

## Configuration

Copy `.env.example` to `.env`.

Search configuration uses only:

```text
OPENSEARCH_IVF_NPROBES_ENABLED=false
OPENSEARCH_IVF_NPROBES=128
OPENSEARCH_OCCURRENCE_ALIAS=sentence_occurrences
OPENSEARCH_ASYLEE_CATALOG_ALIAS=sentence_semantic_catalog_asylee
OPENSEARCH_REFUGEE_CATALOG_ALIAS=sentence_semantic_catalog_refugee
OPENSEARCH_HYBRID_SEARCH_PIPELINE=sentence-hybrid-search-pipeline
OPENSEARCH_HYBRID_CANDIDATE_SIZE=1000
OPENSEARCH_HYBRID_BM25_MINIMUM_SHOULD_MATCH=70%
```

Every endpoint uses the catalog belonging to its `analysisGroup`. Asylee
requests use `OPENSEARCH_ASYLEE_CATALOG_ALIAS`, while Refugee requests use
`OPENSEARCH_REFUGEE_CATALOG_ALIAS`.

Set `OPENSEARCH_IVF_NPROBES_ENABLED=true` only for a catalog that supports IVF
`nprobes`. When it is false, the application does not send
`method_parameters.nprobes` in any vector query. The numeric nprobes value is
ignored while the flag is false.

Create the configured search pipeline before calling a hybrid endpoint:

```bash
make pipeline-create
```

The default pipeline gives BM25 40 percent of the combined score and the Titan
vector query 60 percent. Use `manage_hybrid_search_pipeline.py update` to test
other weights without rebuilding an index.

The OpenSearch client still requires its connection values:

```text
AWS_REGION=us-east-1
OPENSEARCH_HOST=search-your-domain.us-east-1.es.amazonaws.com
IAM_ACCESS_ROLE=
```

Local AWS credentials may use the standard AWS variables
`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`.
When the application runs with a pod or instance role, those values can remain
empty.

Port 443, AWS service `es`, vector dimension 512, and the default 90 percent
threshold are code constants because they do not vary for this application.

## Run

Install dependencies and run the tests:

```bash
make test
```

Run locally:

```bash
make local
```

Swagger is available at:

```text
http://localhost:8008/docs
```
