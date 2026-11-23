# BM25 and scikit-learn sentence matching

## Purpose

Titan vector search remains the semantic-search baseline. A separate BM25
search recovers sentences with nearly identical wording that may receive a
lower Titan score when a name, noun, or other entity changes. No OpenSearch
score-combination search pipeline is used.

## Processing flow

For each eligible source sentence:

1. Load its saved Titan vector and sentence content from the catalog selected
   by `analysisGroup`.
2. Run the existing radial Titan vector search with the requested API
   `threshold`.
3. Run a separate BM25 search against `sentenceContent`.
4. BM25 requires 80 percent of the source terms by default.
5. Read the highest BM25 score and calculate a dynamic cutoff:

   ```text
   BM25 cutoff = highest BM25 score × 0.80
   ```

6. Keep only BM25 results at or above that cutoff.
7. Convert the source and retained target sentences into 512 hash features
   containing binary words and adjacent-word pairs. Calculate scikit-learn
   cosine similarity and require the requested `sklearnThreshold` percentage.
8. Merge results by `sentenceKey`.

BM25 results are read with `search_after`. The configured candidate size is
the number read on one page, and the service continues until it reaches the end
or encounters scores below the dynamic cutoff. Titan vector results use the
existing composite cursor and also continue through every result page.

## Merge rules

An existing Titan vector match is always preserved. When BM25 also finds that
sentence, the service reports both component scores and uses the higher cosine
percentage as the final `matchPercentage`.

A BM25-only candidate is added only when its scikit-learn cosine percentage
meets `sklearnThreshold`. For example, `threshold=90` and
`sklearnThreshold=60` require 90 percent Titan similarity or 60 percent
scikit-learn similarity. A high raw BM25 score alone is not sufficient.

The final score follows these rules:

| Titan result | Scikit-learn result | Final result |
|---|---|---|
| Meets `threshold` | Not found or lower than Titan | Use the Titan percentage. |
| Does not meet `threshold` | Meets `sklearnThreshold` | Use the scikit-learn percentage. |
| Meets `threshold` | Meets `sklearnThreshold` and is higher than Titan | Use the scikit-learn percentage. |
| Meets `threshold` | Meets `sklearnThreshold` but is lower than Titan | Use the Titan percentage. |
| No qualifying result | Does not meet `sklearnThreshold` | Do not return the sentence. |
| Same sentence key | Not applicable | Return an exact 100 percent match. |

Scikit-learn is evaluated only for candidates found by BM25. BM25 requires the
configured term overlap and its hit score must pass the internal cutoff based
on the highest BM25 score for that source sentence.

### Example: Titan does not return the sentence

```text
Titan threshold:                90%
Scikit-learn threshold:         60%
Titan vector match:             none
Highest BM25 score:             10.0
Candidate BM25 hit score:       9.0
Scikit-learn cosine percentage: 72.00%
Final match percentage:         72.00%
```

The result shows that the sentence came through the lexical path without using
an internal source label:

```json
{
  "matchPercentage": 72.0,
  "cosineDistance": 0.28,
  "openSearchScore": null,
  "titanCosineSimilarityScore": null,
  "titanCosineSimilarityPercentage": null,
  "sklearnCosineSimilarityScore": 0.72,
  "sklearnCosineSimilarityPercentage": 72.0,
  "bm25MaximumScore": 10.0,
  "bm25HitScore": 9.0,
  "matchType": "similar"
}
```

### Example: both searches return the sentence

```text
Titan threshold:                80%
Scikit-learn threshold:         60%
Titan vector percentage:        85%
Scikit-learn cosine percentage: 92%
Final match percentage:         92%
```

Both component percentages remain in the response, so the selected final
percentage can be understood without `matchSource` or `selectedScoreSource`:

```json
{
  "matchPercentage": 92.0,
  "titanCosineSimilarityScore": 0.85,
  "titanCosineSimilarityPercentage": 85.0,
  "sklearnCosineSimilarityScore": 0.92,
  "sklearnCosineSimilarityPercentage": 92.0
}
```

If Titan is 94 percent and scikit-learn is 86 percent, the final percentage is
94 percent instead.

Example:

```text
Titan threshold:                90%
Scikit-learn threshold:         60%
Titan vector percentage:        74%
BM25 score:                     38
Highest BM25 score:             44
Dynamic BM25 cutoff:            35.2
Scikit-learn cosine percentage: 92%
Final match percentage:         92%
```

## Score meanings

- `matchPercentage` is the higher accepted cosine percentage used for final
  ranking.
- `openSearchScore` is the raw decimal score returned by Titan/OpenSearch. It
  is empty for a BM25-only result.
- `titanCosineSimilarityScore` converts the OpenSearch score into decimal
  cosine similarity from `0.0` through `1.0`.
- `titanCosineSimilarityPercentage` converts the raw Titan/OpenSearch score
  into the corresponding cosine similarity percentage.
- `sklearnCosineSimilarityScore` is the raw scikit-learn cosine value from
  `0.0` through `1.0`.
- `sklearnCosineSimilarityPercentage` is lexical cosine similarity calculated
  from the source and target sentence words, shown from `0` through `100`.
- `bm25MaximumScore` is the highest BM25 score found for the source sentence.
- `bm25HitScore` is the BM25 score of that individual target sentence. BM25
  scores are relevance values, not percentages.

The dynamic BM25 cutoff is still applied internally, but it is not returned as
a result field. BM25 rank and internal match-source labels are also omitted
because the component scores show the result more directly.

## Configuration

```text
OPENSEARCH_BM25_CANDIDATE_SIZE=1000
OPENSEARCH_BM25_THRESHOLD_PERCENTAGE=80
```

`OPENSEARCH_BM25_CANDIDATE_SIZE` is a page size, not a maximum number of
matches.

The same percentage is formatted as `80%` for BM25 term matching and divided
by 100 for the dynamic score calculation. This internal BM25 setting is
separate from both request thresholds.

scikit-learn's `cosine_similarity` returns a numeric similarity; it does not
apply an acceptance threshold by itself. The service converts that value to a
percentage and compares it with `sklearnThreshold`. Titan results continue to
use `threshold`.

## API and CSV coverage

The non-paginated sentence-key search, application search, TSP-document search,
application summaries, and both CSV endpoints use this shared matching flow.
CSV rows expose all component scores and remain sorted by final
`match_percentage` from highest to lowest.

## Shared matching rules

The Sentence Semantic and Sentence Similarity flows use the same main rules:

1. Titan radial vector search as the semantic-search path.
2. BM25 as the lexical candidate search.
3. Scikit-learn cosine as a direct percentage, without the OpenSearch `_score`
   conversion formula.
4. Independent Titan and scikit-learn thresholds.
5. The higher accepted Titan or scikit-learn percentage as the final score.
6. All result pages rather than stopping at the first 1,000 candidates.
7. The five-word and tracer-classification eligibility rules.

## References

- [scikit-learn HashingVectorizer](https://scikit-learn.org/stable/modules/generated/sklearn.feature_extraction.text.HashingVectorizer.html)
- [scikit-learn cosine_similarity](https://scikit-learn.org/stable/modules/generated/sklearn.metrics.pairwise.cosine_similarity.html)
