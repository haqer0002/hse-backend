import asyncio
import os
from asyncio import sleep
from random import random, uniform

from observability import metrics
from repositories.predictions import PredictionRepository
from schemas.prediction import PredictRequest

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "32"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
model_slots = asyncio.Semaphore(MODEL_MAX_CONCURRENCY) if MODEL_MAX_CONCURRENCY else None


class ModelError(Exception):
    pass


class ModelTimeout(Exception):
    pass


class ModelBusy(Exception):
    pass


async def has_violations(advertisement: PredictRequest) -> bool:
    with metrics.model_duration.time(), metrics.model_in_flight.track_inprogress():
        try:
            async with asyncio.timeout(MODEL_TIMEOUT_S):
                await sleep(uniform(MODEL_DELAY_MIN_S, MODEL_DELAY_MAX_S))
                if random() < MODEL_FAILURE_RATE:
                    raise ModelError("Model failed")
                violation = not (
                    advertisement.is_verified_seller or advertisement.images_qty > 0
                )
        except TimeoutError as error:
            metrics.model_predictions.labels("timeout").inc()
            raise ModelTimeout("Model timeout") from error
        except ModelError:
            metrics.model_predictions.labels("error").inc()
            raise
        metrics.model_predictions.labels("violation" if violation else "ok").inc()
        return violation


async def predict_sync(advertisement: PredictRequest) -> bool:
    if model_slots is None:
        return await has_violations(advertisement)
    try:
        async with asyncio.timeout(MODEL_QUEUE_TIMEOUT_S):
            await model_slots.acquire()
    except TimeoutError as error:
        metrics.model_rejected.inc()
        raise ModelBusy from error
    try:
        return await has_violations(advertisement)
    finally:
        model_slots.release()


class PredictionService:
    def __init__(self, repository: PredictionRepository) -> None:
        self._repository = repository

    async def predict(self, advertisement: PredictRequest) -> bool:
        name, cached = await self._repository.get_for_request(advertisement)
        if cached is not None:
            return cached
        result = await predict_sync(advertisement)
        if name is not None:
            await self._repository.save(name, advertisement, result)
        return result

    async def predict_item(self, item_id: int) -> bool | None:
        return await self._repository.get_or_predict_item(item_id, predict_sync)
