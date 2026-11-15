# Test hybrid sentence search with Postman

This request sends a sentence and its 512-value Titan vector directly to the
OpenSearch hybrid search API. The response shows the real hybrid score produced
by the configured search pipeline.

The application endpoints normally start with a saved `sentenceKey`, `tspId`,
or `applicationId`. This direct request is better for testing one sentence and
vector because it does not require a saved source document.

## Before testing

Confirm that the hybrid pipeline exists:

```text
GET https://OPENSEARCH_HOST/_search/pipeline/sentence-hybrid-search-pipeline
```

The default pipeline uses these weights:

```text
BM25 text score:     0.40
Titan vector score:  0.60
```

Choose the catalog that matches the sentence's analysis group:

```text
Asylee:  sentence_semantic_catalog_asylee
Refugee: sentence_semantic_catalog_refugee
```

## Postman configuration

Create these Postman environment variables:

| Variable | Example |
|---|---|
| `opensearch_host` | `search-example.us-east-1.es.amazonaws.com` |
| `catalog_alias` | `sentence_semantic_catalog_asylee` |
| `hybrid_pipeline` | `sentence-hybrid-search-pipeline` |
| `sentence_content` | `John left his home after receiving repeated threats.` |
| `sentence_vector` | `[0.0123,-0.0456,...512 total values...]` |

Save `sentence_vector` as a JSON array without surrounding quotation marks.
The vector must contain exactly 512 numbers.

Create a Postman request with these values:

```text
Method: POST
URL: https://{{opensearch_host}}/{{catalog_alias}}/_search?search_pipeline={{hybrid_pipeline}}
```

Add this header:

```text
Content-Type: application/json
```

For an AWS OpenSearch domain, select **AWS Signature** under Postman
Authorization and provide:

```text
AccessKey:     current AWS access key
SecretKey:     current AWS secret key
Session Token: current AWS session token, when temporary credentials are used
AWS Region:    us-east-1
Service Name:  es
```

Temporary AWS credentials must include the session token. An invalid or expired
token returns HTTP `403`.

## Hybrid request body

Select **Body**, then **raw**, then **JSON**, and paste this request:

```json
{
  "size": 1000,
  "track_total_hits": true,
  "_source": [
    "sentenceKey",
    "sentenceContent",
    "wordCount",
    "isNonMatcher",
    "isTracer",
    "isFormLanguage"
  ],
  "query": {
    "hybrid": {
      "queries": [
        {
          "bool": {
            "filter": [
              {
                "bool": {
                  "must_not": [
                    {"term": {"isNonMatcher": true}},
                    {"term": {"isTracer": true}},
                    {"term": {"isFormLanguage": true}}
                  ]
                }
              },
              {"range": {"wordCount": {"gt": 4}}}
            ],
            "must": [
              {
                "match": {
                  "sentenceContent": {
                    "query": "{{sentence_content}}",
                    "minimum_should_match": "70%"
                  }
                }
              }
            ]
          }
        },
        {
          "bool": {
            "filter": [
              {
                "bool": {
                  "must_not": [
                    {"term": {"isNonMatcher": true}},
                    {"term": {"isTracer": true}},
                    {"term": {"isFormLanguage": true}}
                  ]
                }
              },
              {"range": {"wordCount": {"gt": 4}}}
            ],
            "must": [
              {
                "knn": {
                  "sentenceContentVector": {
                    "vector": {{sentence_vector}},
                    "min_score": 0.85,
                    "method_parameters": {
                      "nprobes": 128
                    }
                  }
                }
              }
            ]
          }
        }
      ]
    }
  }
}
```

The example uses a 70 percent Titan threshold. OpenSearch converts cosine
similarity into its vector score with this formula:

```text
OpenSearch min_score = (1 + cosine threshold) / 2
70%  -> (1 + 0.70) / 2 = 0.85
76%  -> (1 + 0.76) / 2 = 0.88
90%  -> (1 + 0.90) / 2 = 0.95
```

Change `nprobes` to the value used by the environment. Remove
`method_parameters` when IVF nprobes are disabled.

## Example response

OpenSearch returns the normalized hybrid score in each hit's `_score`:

```json
{
  "took": 18,
  "timed_out": false,
  "hits": {
    "total": {
      "value": 2,
      "relation": "eq"
    },
    "max_score": 0.4038,
    "hits": [
      {
        "_index": "sentence_semantic_catalog_asylee_v1",
        "_id": "TARGET_SENTENCE_KEY",
        "_score": 0.4038,
        "_source": {
          "sentenceKey": "TARGET_SENTENCE_KEY",
          "sentenceContent": "Maria left her home after receiving repeated threats.",
          "wordCount": 8,
          "isNonMatcher": false,
          "isTracer": false,
          "isFormLanguage": false
        }
      }
    ]
  }
}
```

Read the response as follows:

- `hits.hits[*]._score` is the OpenSearch hybrid ranking score.
- `_score=0.4038` is not 40.38 percent similarity.
- Hits are ordered from the largest hybrid score to the smallest.
- The score is relative to the BM25 and vector candidates in this request.
- `_source.sentenceContent` shows which saved catalog sentence was matched.
- `_source.sentenceKey` can be used to find its occurrence records.

## Check the raw Titan vector score separately

The hybrid response does not expose an absolute similarity percentage. To see
the raw OpenSearch vector score, send this second request without the search
pipeline:

```text
POST https://{{opensearch_host}}/{{catalog_alias}}/_search
```

```json
{
  "size": 1000,
  "track_total_hits": true,
  "_source": ["sentenceKey", "sentenceContent", "wordCount"],
  "query": {
    "bool": {
      "filter": [
        {
          "bool": {
            "must_not": [
              {"term": {"isNonMatcher": true}},
              {"term": {"isTracer": true}},
              {"term": {"isFormLanguage": true}}
            ]
          }
        },
        {"range": {"wordCount": {"gt": 4}}}
      ],
      "must": [
        {
          "knn": {
            "sentenceContentVector": {
              "vector": {{sentence_vector}},
              "min_score": 0.85,
              "method_parameters": {
                "nprobes": 128
              }
            }
          }
        }
      ]
    }
  }
}
```

Convert each vector hit's raw `_score` into Titan cosine percentage:

```text
Titan percentage = ((OpenSearch _score × 2) - 1) × 100
```

Example:

```text
Raw vector _score = 0.865
Titan percentage  = ((0.865 × 2) - 1) × 100
                  = 73%
```

Comparing the two requests provides both values without calculating a new
matching score outside OpenSearch:

```text
Hybrid request _score = OpenSearch BM25/vector ranking score
Vector request _score = OpenSearch cosine score used for Titan percentage
```

## Common errors

### HTTP 400: search pipeline not found

Create the pipeline or change `hybrid_pipeline` to the deployed pipeline name.

### HTTP 400: vector dimension mismatch

Confirm that `sentence_vector` contains exactly 512 numeric values.

### HTTP 403: invalid security token

Refresh the AWS credentials in Postman, including the session token.

### No results

Check the following:

1. The selected catalog matches the analysis group.
2. The sentence contains enough matching terms to satisfy `70%`.
3. The vector meets the selected `min_score`.
4. Candidate documents have `wordCount` greater than four.
5. Candidate documents are not explicitly marked as non-matcher, tracer, or
   form language.
