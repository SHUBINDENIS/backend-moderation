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
    repository.get_cached_prediction.assert_not_awaited()
    repository.get_prediction_data.assert_not_awaited()


def test_postgres_failure_returns_500(app: FastAPI, client: TestClient) -> None:
    repository = AsyncMock(spec=AdvertisementRepository)
    repository.get_cached_prediction.return_value = None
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


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": 0},
        {"item_id": -5},
        {"item_id": 2**63},
        {"item_id": True},
        {"item_id": "1"},
        {"item_id": 1.5},
        {"item_id": None},
        {"item_id": 1, "extra": "x"},
    ],
)
def test_close_rejects_invalid_body(app: FastAPI, client: TestClient, body: dict) -> None:
    repository = AsyncMock(spec=AdvertisementRepository)
    app.dependency_overrides[get_advertisement_repository] = lambda: repository

    response = client.post("/close", json=body)

    assert response.status_code == 400
    repository.close.assert_not_awaited()


def test_close_unknown_advertisement_returns_404(app: FastAPI, client: TestClient) -> None:
    repository = AsyncMock(spec=AdvertisementRepository)
    repository.close.return_value = None
    app.dependency_overrides[get_advertisement_repository] = lambda: repository

    response = client.post("/close", json={"item_id": 42})

    assert response.status_code == 404
    assert response.json() == {"detail": "Advertisement not found"}
    repository.close.assert_awaited_once_with(42)


def test_close_marks_closed_and_clears_in_memory_prediction(
    app: FastAPI, client: TestClient
) -> None:
    repository = AsyncMock(spec=AdvertisementRepository)
    repository.close.return_value = [10, 11]
    app.dependency_overrides[get_advertisement_repository] = lambda: repository
    app.state.prediction_repository.save(42, True)

    response = client.post("/close", json={"item_id": 42})

    assert response.status_code == 200
    assert response.json() == {"item_id": 42, "is_closed": True, "deleted_tasks": 2}
    repository.close.assert_awaited_once_with(42)
    assert app.state.prediction_repository.get(42) is None


def test_close_openapi(client: TestClient) -> None:
    operation = client.get("/openapi.json").json()["paths"]["/close"]["post"]
    responses = operation["responses"]
    assert {"200", "400", "404", "500"} <= set(responses)
    assert "422" not in responses
