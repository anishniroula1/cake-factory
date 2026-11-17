from sklearn.feature_extraction.text import HashingVectorizer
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

        The 512 hash features count whether each word is present, not how many
        times it is repeated. Single words measure overlap, while adjacent word
        pairs preserve some sentence structure. The Titan vector score remains
        available as a separate semantic signal.
        """

        if not target_sentences:
            return []

        vectorizer = HashingVectorizer(
            n_features=512,
            binary=True,
            lowercase=True,
            ngram_range=(1, 2),
            token_pattern=r"(?u)\b\w+\b",
            alternate_sign=False,
            norm=None,
        )
        sentence_vectors = vectorizer.transform(
            [source_sentence, *target_sentences]
        )

        scores = cosine_similarity(
            sentence_vectors[0:1],
            sentence_vectors[1:],
        )[0]
        return [
            round(max(0.0, min(1.0, float(score))) * 100.0, 2)
            for score in scores
        ]
