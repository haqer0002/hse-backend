import database
from repositories.items import ItemRepository
from repositories.predictions import PredictionRepository
from schemas.prediction import PredictRequest


def has_violations(advertisement: PredictRequest) -> bool:
    return not (advertisement.is_verified_seller or advertisement.images_qty > 0)


class PredictionService:
    def __init__(self, repository: PredictionRepository) -> None:
        self._repository = repository

    def predict(self, advertisement: PredictRequest) -> bool:
        result = has_violations(advertisement)
        self._repository.save(advertisement.item_id, result)
        return result

    async def predict_item(self, item_id: int) -> bool | None:
        async with database.connect_db() as connection:
            advertisement = await ItemRepository(connection).get_for_prediction(item_id)

        if advertisement is None:
            return None
        return self.predict(advertisement)
