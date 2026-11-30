from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from dependencies import get_advertisement_repository
from repositories.advertisements import AdvertisementRepository


@pytest.mark.parametrize("item_id", [None, "", "abc", "true", "1.5", "0", "-1", str(2**63)])
def test_invalid_item_id_returns_400(
    app: FastAPI, client: TestClient, item_id: str | None
) -> None:
    repository = AsyncMock(spec=AdvertisementRepository)
    app.dependency_overrides[get_advertisement_repository] = lambda: repository
    params = {} if item_id is None else {"item_id": item_id}

    response = client.get("/simple_predict", params=params)

    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["query", "item_id"]
    repository.get_prediction_data.assert_not_awaited()


def test_postgres_failure_returns_500(app: FastAPI, client: TestClient) -> None:
    repository = AsyncMock(spec=AdvertisementRepository)
    repository.get_prediction_data.side_effect = ConnectionError("private failure details")
    app.dependency_overrides[get_advertisement_repository] = lambda: repository

    response = client.get("/simple_predict", params={"item_id": 1})

    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


def test_simple_predict_openapi(client: TestClient) -> None:
    operation = client.get("/openapi.json").json()["paths"]["/simple_predict"]["get"]
    parameter, = operation["parameters"]
    assert (parameter["name"], parameter["in"], parameter["required"]) == ("item_id", "query", True)
    responses = operation["responses"]
    assert responses["200"]["content"]["application/json"]["schema"]["type"] == "boolean"
    assert {"200", "400", "404", "500"} <= set(responses)
    assert "422" not in responses
