from pydantic import BaseModel, ConfigDict, StrictBool


class PredictRequest(BaseModel):
    model_config = ConfigDict(strict=True)

    seller_id: int
    is_verified_seller: bool
    item_id: int
    name: str
    description: str
    category: int
    images_qty: int


class CachedPrediction(BaseModel):
    input: PredictRequest
    result: StrictBool
