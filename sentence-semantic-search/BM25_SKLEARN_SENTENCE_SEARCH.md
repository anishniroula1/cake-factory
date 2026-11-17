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
   threshold.
3. Run a separate BM25 search against `sentenceContent`.
4. BM25 requires 80 percent of the source terms by default.
5. Read the highest BM25 score and calculate a dynamic cutoff:

   ```text
   BM25 cutoff = highest BM25 score × 0.80
   ```

6. Keep only BM25 results at or above that cutoff.
7. Convert the source and retained target sentences into binary word and
   adjacent-word-pair vectors with scikit-learn. Calculate cosine similarity
   and convert it to a percentage.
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
meets the requested API threshold. This means `threshold=90` still requires a
90 percent cosine result; a high raw BM25 score alone is not sufficient.

Example:

```text
Requested threshold:            90%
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
- `vectorMatchPercentage` is the Titan cosine percentage when the vector
  search found the sentence.
- `sklearnCosineSimilarityPercentage` is lexical cosine similarity calculated
  from the source and target sentence words.
- `openSearchScoreThreshold` is the raw OpenSearch score required by the
  requested percentage. For example, a requested 90 percent threshold uses
  an OpenSearch score threshold of 0.95.
- `openSearchScore` is the raw Titan/OpenSearch cosine score. It is empty for a
  BM25-only result.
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
by 100 for the dynamic score calculation. The API `threshold` remains the
final cosine percentage required for a match.

scikit-learn's `cosine_similarity` returns a numeric similarity; it does not
apply an acceptance threshold by itself. The service converts that value to a
percentage and compares it with the API `threshold`.

## API and CSV coverage

The non-paginated sentence-key search, application search, TSP-document search,
application summaries, and both CSV endpoints use this shared matching flow.
CSV rows expose all component scores and remain sorted by final
`match_percentage` from highest to lowest.

## References

- [scikit-learn CountVectorizer](https://scikit-learn.org/stable/modules/generated/sklearn.feature_extraction.text.CountVectorizer.html)
- [scikit-learn cosine_similarity](https://scikit-learn.org/stable/modules/generated/sklearn.metrics.pairwise.cosine_similarity.html)
