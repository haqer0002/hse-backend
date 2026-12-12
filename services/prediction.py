from asyncio import sleep
from random import uniform

from repositories.predictions import PredictionRepository
from schemas.prediction import PredictRequest


async def has_violations(advertisement: PredictRequest) -> bool:
    await sleep(uniform(0.1, 6))
    return not (advertisement.is_verified_seller or advertisement.images_qty > 0)


class PredictionService:
    def __init__(self, repository: PredictionRepository) -> None:
        self._repository = repository

    async def predict(self, advertisement: PredictRequest) -> bool:
        cached = await self._repository.get_for_request(advertisement)
        if cached is not None:
            return cached
        result = await has_violations(advertisement)
        await self._repository.save(advertisement, result)
        return result

    async def predict_item(self, item_id: int) -> bool | None:
        return await self._repository.get_or_predict_item(item_id, has_violations)
