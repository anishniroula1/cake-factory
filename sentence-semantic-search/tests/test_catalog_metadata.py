import base64
import struct

from sentence_search.config import config
from sentence_search.opensearch_store import OpenSearchStore
from sentence_search.text import sentence_word_count


class MissingMetadataClient:
    def __init__(self):
        self.tracer_request = None
        self.bulk_request = None

    def search(self, **request):
        vector = base64.b64encode(
            struct.pack("<512f", *([0.25] * 512))
        ).decode("ascii")
        return {
            "hits": {
                "hits": [
                    {
                        "_id": "key-1",
                        "_source": {
                            "sentenceKey": "key-1",
                            "sentenceContent": (
                                "The applicant submitted a complete written statement"
                            ),
                        },
                        "fields": {
                            "sentenceKey": ["key-1"],
                            "sentenceContentVector": [vector],
                        },
                    }
                ]
            }
        }

    def msearch(self, **request):
        self.tracer_request = request
        return {"responses": [{"hits": {"hits": []}}]}

    def bulk(self, **request):
        self.bulk_request = request
        return {"errors": False, "items": []}


def test_missing_catalog_metadata_is_completed_before_eligibility_check():
    client = MissingMetadataClient()
    records = OpenSearchStore(config, client).catalog_records(
        ["key-1"],
        "Asylee",
    )

    assert records["key-1"]["wordCount"] == 7
    assert records["key-1"]["isNonMatcher"] is False
    assert records["key-1"]["isTracer"] is False
    assert records["key-1"]["isFormLanguage"] is False
    assert client.tracer_request["body"][0] == {"index": config.tracer_alias}
    assert client.bulk_request["params"] == {"refresh": "wait_for"}


def test_word_count_matches_doc2vec_production_rule():
    assert sentence_word_count("Yes yes yes yes yes") == 1
    assert sentence_word_count("The man said the man escaped") == 6
    assert sentence_word_count("Yes, no, 36, and 2024") == 3
