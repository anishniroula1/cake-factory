from sentence_search.main import app


def test_api_does_not_create_opensearch_indexes():
    paths = app.openapi()["paths"]

    assert "/admin/init" not in paths
    assert "/admin/seed" not in paths
    assert "/admin/storage" not in paths
    write_operations = {
        (path, method)
        for path, path_details in paths.items()
        for method in {"post", "put", "patch", "delete"}
        if method in path_details
    }
    assert write_operations == {("/sentences/compare-similarity", "post")}


def test_sentence_pair_comparison_accepts_two_sentences():
    operation = app.openapi()["paths"]["/sentences/compare-similarity"]["post"]
    schema = operation["requestBody"]["content"]["application/json"]["schema"]

    assert schema["$ref"].endswith("/SentencePairRequest")


def test_sentence_key_search_swagger_has_no_public_pagination():
    operation = app.openapi()["paths"][
        "/applications/{applicationId}/sentences/semantic-search"
    ]["get"]
    parameters = {item["name"] for item in operation["parameters"]}

    assert parameters == {
        "applicationId",
        "sentenceKey",
        "analysisGroup",
        "threshold",
        "sklearnThreshold",
    }
    threshold = next(
        item for item in operation["parameters"] if item["name"] == "threshold"
    )
    assert threshold["required"] is True
    assert "default" not in threshold["schema"]
    assert threshold["schema"]["minimum"] == 1
    sklearn_threshold = next(
        item
        for item in operation["parameters"]
        if item["name"] == "sklearnThreshold"
    )
    assert sklearn_threshold["required"] is True


def test_semantic_summary_swagger_accepts_any_threshold_percentage():
    operation = app.openapi()["paths"][
        "/applications/{applicationId}/sentences/semantic-summary"
    ]["get"]
    parameters = {item["name"]: item for item in operation["parameters"]}

    assert parameters["threshold"]["required"] is True
    assert "default" not in parameters["threshold"]["schema"]
    assert parameters["threshold"]["schema"]["minimum"] == 1
    assert parameters["threshold"]["schema"]["maximum"] == 100
    assert parameters["sklearnThreshold"]["required"] is True
    assert parameters["pageSize"]["schema"]["maximum"] == 100


def test_all_summary_has_no_page_inputs():
    operation = app.openapi()["paths"][
        "/applications/{applicationId}/sentences/semantic-summary-all"
    ]["get"]
    parameters = {item["name"] for item in operation["parameters"]}

    assert parameters == {
        "applicationId",
        "analysisGroup",
        "threshold",
        "sklearnThreshold",
    }


def test_paginated_sentence_search_has_page_inputs():
    operation = app.openapi()["paths"][
        "/applications/{applicationId}/sentences/semantic-search-paginated"
    ]["get"]
    parameters = {item["name"] for item in operation["parameters"]}

    assert parameters == {
        "applicationId",
        "sentenceKey",
        "analysisGroup",
        "threshold",
        "pageSize",
        "nextToken",
    }


def test_application_matches_has_no_public_pagination():
    operation = app.openapi()["paths"][
        "/applications/{applicationId}/sentences/application-matches"
    ]["get"]
    parameters = {item["name"] for item in operation["parameters"]}

    assert parameters == {
        "applicationId",
        "analysisGroup",
        "threshold",
        "sklearnThreshold",
    }


def test_document_matches_has_no_public_pagination():
    operation = app.openapi()["paths"][
        "/documents/{tspId}/sentences/document-matches"
    ]["get"]
    parameters = {item["name"] for item in operation["parameters"]}

    assert parameters == {
        "tspId",
        "analysisGroup",
        "threshold",
        "sklearnThreshold",
    }
    assert (
        "/documents/{tspId}/sentences/application-matches"
        not in app.openapi()["paths"]
    )


def test_csv_download_endpoints_take_analysis_group_and_threshold():
    paths = app.openapi()["paths"]
    expected = {
        "/documents/{tspId}/sentences/matches.csv": "tspId",
        "/applications/{applicationId}/sentences/matches.csv": "applicationId",
    }

    for path, identifier in expected.items():
        parameters = {
            item["name"]: item for item in paths[path]["get"]["parameters"]
        }
        assert set(parameters) == {
            identifier,
            "analysisGroup",
            "threshold",
            "sklearnThreshold",
        }
        assert parameters["threshold"]["required"] is True
        assert parameters["sklearnThreshold"]["required"] is True
        assert "default" not in parameters["threshold"]["schema"]
