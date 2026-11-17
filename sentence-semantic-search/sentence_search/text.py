import re
import unicodedata
from itertools import groupby

# This is the same word rule used by the production Doc2Vec flow. Unicode
# letters count as words, while standalone numbers and punctuation do not.
WORD_PATTERN = re.compile(r"[^\W\d_]+(?:[-'’][^\W\d_]+)*", re.UNICODE)
EXCESSIVE_REPEAT_MINIMUM = 3


def sentence_word_count(value: str) -> int:
    """Count meaningful words using the Doc2Vec production rule.

    Three or more identical consecutive words count once. Two repeated words
    remain two words, and the same word used later in a sentence is counted
    again.

    Input: ``"Yes yes yes yes yes"``
    Output: ``1``

    Input: ``"The man said the man escaped"``
    Output: ``6``

    Input: ``"Yes, no, 36, and 2024"``
    Output: ``3``
    """

    normalized = unicodedata.normalize("NFKC", value)
    words = [word.casefold() for word in WORD_PATTERN.findall(normalized)]
    adjusted_count = 0

    for _, repeated_words in groupby(words):
        repeated_count = sum(1 for _ in repeated_words)
        adjusted_count += (
            1 if repeated_count >= EXCESSIVE_REPEAT_MINIMUM else repeated_count
        )

    return adjusted_count
