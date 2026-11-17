from sklearn.feature_extraction.text import CountVectorizer
from sklearn.metrics.pairwise import cosine_similarity


class SentenceTextSimilarity:
    """Calculate lexical cosine similarity with scikit-learn word vectors."""

    def cosine_percentages(
        self,
        source_sentence: str,
        target_sentences: list[str],
    ) -> list[float]:
        """Compare one source sentence with many target sentences.

        Input: source_sentence="The applicant submitted the form" and one or
        more BM25 target sentences.
        Output: one cosine percentage per target in the same order.

        Binary word vectors count whether each word is present, not how many
        times it is repeated. Single words measure overlap, while adjacent word
        pairs preserve some sentence structure. The Titan vector score remains
        available as a separate semantic signal.
        """

        if not target_sentences:
            return []

        vectorizer = CountVectorizer(
            binary=True,
            lowercase=True,
            ngram_range=(1, 2),
            token_pattern=r"(?u)\b\w+\b",
        )
        try:
            sentence_vectors = vectorizer.fit_transform(
                [source_sentence, *target_sentences]
            )
        except ValueError as error:
            if "empty vocabulary" not in str(error).lower():
                raise
            return [0.0] * len(target_sentences)

        scores = cosine_similarity(
            sentence_vectors[0:1],
            sentence_vectors[1:],
        )[0]
        return [
            round(max(0.0, min(1.0, float(score))) * 100.0, 2)
            for score in scores
        ]
