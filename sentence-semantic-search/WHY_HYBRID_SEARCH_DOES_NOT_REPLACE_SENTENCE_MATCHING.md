# Why hybrid search does not replace production sentence matching

## Summary

Hybrid search is useful for ranking search results, but it does not produce an
absolute sentence-similarity percentage. Its score depends on the other
documents returned for the same query, so it cannot safely replace the cosine
threshold and distance used to create sentence relationships.

Hybrid and RRF search are also directional. Searching sentence A against
sentence B can produce a different result from searching B against A. This is
not a safe foundation for a relationship that must mean the same thing in both
directions.

For production sentence matching, Titan cosine similarity should remain the
authoritative rule. Hybrid or RRF search is appropriate when the goal is to
rank the most useful search results rather than create permanent,
bidirectional relationships.

## The three scores are not comparable

The same source and target sentences can produce values such as:

```text
Word2Vec cosine similarity:       0.96
Titan cosine similarity:          0.73
OpenSearch vector _score:         0.865
OpenSearch hybrid ranking score:  0.4038
```

These numbers come from different models and formulas.

### Titan cosine similarity

Titan cosine similarity is an absolute comparison between two Titan vectors:

```text
Titan cosine similarity = 0.73
Titan match percentage  = 73%
Cosine distance         = 1 - 0.73 = 0.27
```

Cosine similarity is symmetric:

```text
cosine(A, B) = cosine(B, A)
```

This makes it suitable for a bidirectional relationship.

### OpenSearch vector score

OpenSearch transforms cosine similarity into a positive `_score`:

```text
OpenSearch vector score = (1 + cosine similarity) / 2
                        = (1 + 0.73) / 2
                        = 0.865
```

The value `0.865` should not be described as an 86.5% sentence match. It is
the OpenSearch representation of 73% cosine similarity.

The original cosine value can be recovered:

```text
cosine similarity = (2 × OpenSearch vector score) - 1
                  = (2 × 0.865) - 1
                  = 0.73
```

### Hybrid score

The current hybrid pipeline normalizes the BM25 and vector result lists and
combines them using these weights:

```text
BM25 text ranking:     0.40
Titan vector ranking:  0.60
```

A hybrid score near `0.4038` can mean that a candidate ranked very strongly
in BM25 but weakly in the normalized vector result list:

```text
BM25 contribution:   1.0000 × 0.40 = 0.4000
Vector contribution: 0.0063 × 0.60 = 0.0038
Hybrid score:                         0.4038
```

This is not 40.38% similarity. Min-max normalization depends on the smallest
and largest scores returned for that particular query. The same sentence pair
can therefore receive a different hybrid score when the surrounding result
set changes.

## Why RRF does not solve the similarity problem

Reciprocal Rank Fusion, or RRF, combines the positions of documents in the
BM25 and vector result lists. It does not use their original scores.

For example:

```text
Sentence A: BM25 rank 1, vector rank 10
Sentence B: BM25 rank 3, vector rank 2
```

RRF can place sentence B first because it performs well in both result lists.
That makes RRF useful for ranking, but its final score is not a similarity
percentage and cannot be converted into cosine distance.

RRF also does not provide a stable threshold. An RRF cutoff depends on the
rank constant, the number of query branches, and the result positions. It does
not mean that two sentences are a specific percentage similar.

## How hybrid matching can lose true bidirectional behavior

BM25 word coverage is calculated from the current query sentence. Reversing
the source and target can change the result.

Consider these sentences:

```text
Sentence A contains 10 analyzed words.
Sentence B contains 20 analyzed words.
The sentences share 7 words.
```

When A is the query:

```text
7 matching words out of 10 = 70%
A → B passes a 70% word rule.
```

When B is the query:

```text
7 matching words out of 20 = 35%
B → A fails the same word rule.
```

Hybrid ranking and RRF have the same directional issue because the BM25 list,
vector result positions, competing candidates, and top-result cutoff can all
change when the query direction changes.

The PostgreSQL function can write both A → B and B → A after one direction is
found. That guarantees two stored rows, but it does not make the original
hybrid matching decision mathematically symmetric. A later refresh from the
opposite direction may not rediscover the same relationship.

Titan cosine similarity avoids this problem because the underlying similarity
and distance are the same in both directions. The SQL function can then store
the symmetric result safely.

## Why the current hybrid POC performs more searches

The current POC preserves the complete vector result set and then adds hybrid
candidates:

```text
1. Run the vector search using the requested cosine threshold.
2. Run the hybrid BM25 and vector search.
3. Merge both result sets by sentenceKey.
4. Expand the matching keys into occurrence records.
```

The two searches are needed because the hybrid `_score` cannot be converted
back into the original vector similarity, threshold, or distance.

This roughly doubles the number of main search operations. Depending on result
size, pagination, vector retrieval, BM25 expansion, and occurrence lookups,
the total OpenSearch work can approach two to two-and-a-half times the
vector-only flow. The exact multiplier must be measured in the target cluster;
it is not guaranteed to be exactly 2.5 for every document.

One hybrid query could return target vectors and allow the application to
calculate cosine similarity afterward. That reduces OpenSearch calls, but it
adds score calculation outside OpenSearch, which is not the selected design.

## Why the old Word2Vec result can be 96%

The old Doc2Vec service did not embed the complete original sentence as one
contextual unit. Its Word2Vec flow performed these steps:

1. Convert the sentence to ASCII.
2. Replace non-letter characters with spaces.
3. Remove words that were too short.
4. Check the remaining unique words against the saved Word2Vec vocabulary.
5. Reject the sentence when too few unique words remained or no more than 70%
   of its unique words existed in the vocabulary.
6. Average the Word2Vec vectors of the recognized words into one sentence
   vector.

Names or uncommon words may not exist in the Word2Vec vocabulary. When that
happens, those words do not contribute to the averaged sentence vector.

For example:

```text
John left his home after receiving repeated threats.
Maria left her home after receiving repeated threats.
```

If `John` and `Maria` are missing from the model vocabulary, the old model can
effectively compare mostly the shared words:

```text
left home after receiving repeated threats
```

The averaged Word2Vec vectors can therefore remain extremely close and
produce a raw cosine similarity such as `0.96`.

That `0.96` means the two averaged Word2Vec vectors had 96% cosine similarity.
It does not mean:

- 96% of the original sentence text matched;
- the configured threshold was 96%; or
- Titan should also return 96%.

## How the old sentence threshold actually worked

The old sentence-similarity configuration used a threshold of `0.7610`, not
`0.96`.

The old process was:

```text
1. Normalize the saved sentence vectors.
2. Use FAISS range search to retrieve candidates at the configured threshold.
3. Read the raw cosine similarity for each candidate.
4. Apply an additional penalty based on the source and target word counts.
5. Keep the relationship only when the adjusted similarity remained at or
   above 0.7610.
6. Save distance as 1 - raw cosine similarity.
```

For example, a raw Word2Vec cosine similarity of `0.96` could be reduced by
the word-count adjustment:

```text
Raw Word2Vec cosine similarity: 0.960
Adjusted similarity:            0.945
Configured acceptance threshold: 0.761
Result: accepted
Saved raw distance:              0.040
```

The old `70%` vocabulary rule was also not the sentence-match threshold. It
only decided whether enough unique sentence words existed in the Word2Vec
vocabulary to create an embedding. The implementation rejected exactly 70%
because it used `percentage <= 70`.

## Why Word2Vec 96% and Titan 73% can both be correct

Word2Vec and Titan create sentence vectors differently:

- The old Word2Vec flow averaged vectors for recognized individual words.
- Out-of-vocabulary names and uncommon words could be ignored.
- Titan creates a contextual embedding for the complete input sentence.
- A name or contextual change can affect Titan differently from an average of
  recognized word vectors.
- The models were trained with different data, objectives, dimensions, and
  token handling.

The numerical values should therefore not be compared as if they came from
the same ruler. A Word2Vec value of 96% does not prove that Titan's 73% result
is wrong.

The production threshold for Titan should be selected using labeled sentence
pairs and Product Owner judgment, not by copying the old Word2Vec score.

## When hybrid or RRF search is appropriate

Hybrid search is a good choice when:

- a person is searching interactively and wants the most useful results first;
- the response needs a top 10 or top 100 ranking;
- keyword overlap and semantic meaning are both valuable;
- candidate discovery is more important than an absolute percentage;
- the result does not need to create a permanent symmetric relationship;
- there is no requirement to save a cosine distance; or
- BM25 and vector scores use different scales and RRF can combine their ranks.

Examples include search screens, investigation tools, document discovery,
recommendations, and analyst review queues.

Hybrid search is not a good direct replacement when:

- every accepted relationship must meet one stable numeric threshold;
- the same distance must be saved in both directions;
- A → B must always mean the same thing as B → A;
- all matches above the threshold must be returned, not only the top-ranked
  candidates; or
- downstream case-level counts depend on deterministic sentence
  relationships.

## Recommended production rule

Use Titan vector similarity as the authoritative sentence relationship:

```text
Titan cosine search
    → apply the PO-approved cosine threshold
    → calculate the symmetric cosine distance
    → store A → B and B → A through the PostgreSQL function
```

Use hybrid or RRF search separately where ranking and discovery are the actual
requirements. Do not use the hybrid or RRF score as a cosine percentage,
distance, or production sentence-match threshold.
