from unittest.mock import Mock

import pytest

from schemas.prediction import PredictRequest

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize(
    ("is_verified_seller", "images_qty", "has_violations"),
    [
        (True, 0, False),
        (True, 3, False),
        (False, 0, True),
        (False, 3, False),
    ],
)
async def test_prediction_service(
    service, advertisement, is_verified_seller, images_qty, has_violations
):
    advertisement.update(is_verified_seller=is_verified_seller, images_qty=images_qty)
    request = PredictRequest(**advertisement)

    assert await service.predict(request) is has_violations


async def test_prediction_is_recalculated_for_same_item(
    service, advertisement, cache_mock, model_sleep
):
    request = PredictRequest(**advertisement)
    assert await service.predict(request) is True
    cache_mock.get.return_value = cache_mock.set.await_args.args[1]
    assert await service.predict(request) is True
    model_sleep.assert_awaited_once()

    advertisement["images_qty"] = 1

    assert await service.predict(PredictRequest(**advertisement)) is False
    assert model_sleep.await_count == 2


async def test_prediction_delay(service, advertisement, model_sleep, monkeypatch):
    uniform = Mock(return_value=1.5)
    monkeypatch.setattr("services.prediction.uniform", uniform)
    await service.predict(PredictRequest(**advertisement))

    uniform.assert_called_once_with(0.1, 6)
    model_sleep.assert_awaited_once_with(1.5)
