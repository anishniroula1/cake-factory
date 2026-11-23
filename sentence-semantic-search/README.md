# Semantic sentence search

This FastAPI service searches sentence data that already exists in Amazon
OpenSearch. It does not create indexes. The two-sentence comparison endpoint
can generate temporary Titan embeddings for a direct comparison; it does not
save them. When an older catalog document is missing its production word count
or tracer classification, the service completes those fields before running
the requested search.

The service reads three aliases:

- `sentence_occurrences` contains every sentence occurrence and its document
  and application identifiers.
- `sentence_semantic_catalog_asylee` contains unique Asylee sentence vectors.
- `sentence_semantic_catalog_refugee` contains unique Refugee sentence vectors.
- `tracer_form_language_catalog` contains the reference vectors used to
  classify older catalog sentences with missing flags.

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

Before filtering, the service checks every source key loaded from the
occurrence index. If `wordCount` is missing, it applies the same Unicode word,
number, punctuation, and repeated-word rules used by production Doc2Vec. If
any classification flag is missing, it searches the 100 closest tracer
references and applies the production 70 percent classification threshold.
The completed metadata is saved with `refresh=wait_for`, then the filtered
search continues.

Only sentences with `wordCount > 4` and false values for `isNonMatcher`,
`isTracer`, and `isFormLanguage` are searched. Missing boolean fields in a
filtered target document behave like false, matching OpenSearch `must_not`
filter behavior.

Matching also stays inside the requested `analysisGroup` and excludes
occurrences owned by the source application.

## Titan vector, BM25, and scikit-learn matching

The primary sentence-key, application, TSP-document, and CSV searches use two
independent candidate searches against the selected sentence catalog:

- Titan vector similarity measures semantic meaning through the existing
  Faiss IVF SQ16 vector field.
- BM25 finds sentences with strong word overlap.

The Titan vector search keeps the requested `threshold` as its radial k-NN
`min_score` and reads every composite result page. BM25 separately requires 80
percent of the source terms and keeps
only results scoring at least 80 percent of the highest BM25 score returned for
that source sentence. BM25 uses `search_after`, so the configured 1,000
candidate size is a per-request page size rather than a result limit. No
OpenSearch search pipeline combines these scores.

Each retained BM25 sentence is compared with the source sentence using a
512-feature scikit-learn `HashingVectorizer` containing binary words and
adjacent-word pairs, followed by cosine similarity.
A BM25-only sentence is added only when this cosine percentage meets the
requested `sklearnThreshold`. If Titan and BM25 both find the same sentence
key, the higher accepted Titan or scikit-learn cosine percentage becomes
`matchPercentage`. The response keeps the component scores and both requested
thresholds so the selected result can be explained.

The paginated sentence-key endpoint keeps its existing vector-only composite
pagination. See
[BM25_SKLEARN_SENTENCE_SEARCH.md](BM25_SKLEARN_SENTENCE_SEARCH.md) for the
complete scoring and merge behavior.

## Compare two sentences directly

```text
POST /sentences/compare-similarity
Content-Type: application/json

{
  "sentenceA": "John submitted the form for approval.",
  "sentenceB": "David submitted the form for approval."
}
```

The endpoint calls the deployed OpenSearch Titan model once for each sentence.
It calculates cosine similarity from the two returned embeddings and separately
calculates lexical cosine with a 512-feature scikit-learn `HashingVectorizer`
using binary words and adjacent word pairs. The vectors are used in memory and
are not returned or saved.

```json
{
  "titan": {
    "cosineSimilarityScore": 0.73,
    "cosineSimilarityPercentage": 73.0,
    "cosineDistance": 0.27
  },
  "sklearn": {
    "cosineSimilarityScore": 0.96,
    "cosineSimilarityPercentage": 96.0,
    "cosineDistance": 0.04
  },
  "titanEmbeddingDimension": 512
}
```

## Search by sentence key

```text
GET /applications/{applicationId}/sentences/semantic-search
    ?sentenceKey=<64-character SHA-256 key>
    &analysisGroup=Asylee
    &threshold=90
    &sklearnThreshold=60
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
    &sklearnThreshold=60
    &pageSize=100
    &nextToken=<token>
```

The complete summary endpoint walks every source page:

```text
GET /applications/{applicationId}/sentences/semantic-summary-all
    ?analysisGroup=Asylee
    &threshold=90
    &sklearnThreshold=60
```

The application comparison endpoint ranks every other application by its
matching sentence pairs. It returns the complete result without a public page
token:

```text
GET /applications/{applicationId}/sentences/application-matches
    ?analysisGroup=Asylee
    &threshold=90
    &sklearnThreshold=60
```

## Search by TSP ID

This endpoint uses only eligible sentences from one TSP document and ranks the
other TSP documents that match them:

```text
GET /documents/{tspId}/sentences/document-matches
    ?analysisGroup=Asylee
    &threshold=90
    &sklearnThreshold=60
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
      "matchPercentage": 92.0,
      "openSearchScore": 0.87,
      "titanCosineSimilarityScore": 0.74,
      "titanCosineSimilarityPercentage": 74.0,
      "sklearnCosineSimilarityScore": 0.92,
      "sklearnCosineSimilarityPercentage": 92.0,
      "bm25MaximumScore": 44.0,
      "bm25HitScore": 38.0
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
    &sklearnThreshold=60

GET /applications/{applicationId}/sentences/matches.csv
    ?analysisGroup=Asylee
    &threshold=90
    &sklearnThreshold=60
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
distance, match percentage, actual OpenSearch hit score, `exact` or `similar`
match type, analysis group, `requested_threshold` for Titan, and
`requested_sklearn_threshold` for scikit-learn. The export also includes Titan
and scikit-learn cosine similarity as both decimal scores and percentages, the
highest BM25 score for the source sentence, and the BM25 score for the
individual hit.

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
OPENSEARCH_SEMANTIC_MODEL_ID=
OPENSEARCH_OCCURRENCE_ALIAS=sentence_occurrences
OPENSEARCH_ASYLEE_CATALOG_ALIAS=sentence_semantic_catalog_asylee
OPENSEARCH_REFUGEE_CATALOG_ALIAS=sentence_semantic_catalog_refugee
OPENSEARCH_TRACER_ALIAS=tracer_form_language_catalog
OPENSEARCH_BM25_CANDIDATE_SIZE=1000
OPENSEARCH_BM25_THRESHOLD_PERCENTAGE=80
```

Every endpoint uses the catalog belonging to its `analysisGroup`. Asylee
requests use `OPENSEARCH_ASYLEE_CATALOG_ALIAS`, while Refugee requests use
`OPENSEARCH_REFUGEE_CATALOG_ALIAS`.

The OpenSearch role needs read access to the occurrence, catalog, and tracer
aliases. It also needs update access to the Asylee and Refugee catalog aliases
so missing production metadata can be completed before a search.

Set `OPENSEARCH_IVF_NPROBES_ENABLED=true` only for a catalog that supports IVF
`nprobes`. When it is false, the application does not send
`method_parameters.nprobes` in any vector query. The numeric nprobes value is
ignored while the flag is false.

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

Port 443, AWS service `es`, and vector dimension 512 are code constants. Search
requests that combine Titan and BM25 must provide `threshold` for Titan and
`sklearnThreshold` for scikit-learn. The paginated sentence-key endpoint is
vector-only, so it requires only `threshold`.
`OPENSEARCH_SEMANTIC_MODEL_ID` is required only by the direct two-sentence
comparison endpoint. It must contain the deployed OpenSearch ML model ID, not
the Bedrock foundation-model name.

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
