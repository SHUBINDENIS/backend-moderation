from unittest.mock import Mock

import pytest

from config import DEFAULT_MODEL_DELAY_MAX_SECONDS, DEFAULT_MODEL_DELAY_MIN_SECONDS
from repositories.predictions import PredictionRepository
from schemas import PredictionRequest
from services import moderation as moderation_module
from services.moderation import ModerationService


@pytest.mark.parametrize(
    ("verified", "images_qty", "expected"),
    [(False, 0, True), (False, 1, False), (True, 0, False), (True, 1, False)],
)
def test_service_decision_and_storage(
    payload: dict, verified: bool, images_qty: int, expected: bool
) -> None:
    repository = Mock(spec=PredictionRepository)
    service = ModerationService(repository)
    payload.update(is_verified_seller=verified, images_qty=images_qty)
    request = PredictionRequest(**payload)
    assert service.predict(request) is expected
    repository.save.assert_called_once_with(100, expected)


def test_service_propagates_storage_failure(payload: dict) -> None:
    repository = Mock(spec=PredictionRepository)
    repository.save.side_effect = RuntimeError("Storage unavailable")
    with pytest.raises(RuntimeError, match="Storage unavailable"):
        ModerationService(repository).predict(PredictionRequest(**payload))


def test_service_simulates_random_model_delay(
    payload: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    uniform = Mock(return_value=1.25)
    sleep = Mock()
    monkeypatch.setattr(moderation_module.random, "uniform", uniform)
    monkeypatch.setattr(moderation_module.time, "sleep", sleep)

    repository = Mock(spec=PredictionRepository)
    service = ModerationService(repository)
    assert service.predict(PredictionRequest(**payload)) is True

    uniform.assert_called_once_with(
        DEFAULT_MODEL_DELAY_MIN_SECONDS,
        DEFAULT_MODEL_DELAY_MAX_SECONDS,
    )
    sleep.assert_called_once_with(1.25)
    assert 0.1 <= sleep.call_args.args[0] <= 6.0
