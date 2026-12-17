from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, status

from repositories.predictions import predictions
from schemas.moderation import DatabaseId
from schemas.prediction import PredictRequest
from services.audit import log_prediction
from services.prediction import PredictionService

router = APIRouter()


def get_prediction_service() -> PredictionService:
    return PredictionService(predictions)


@router.post(
    "/predict",
    response_model=bool,
    status_code=status.HTTP_200_OK,
    summary="Проверить объявление на нарушения",
    response_description="true – есть нарушение, false – нарушений нет",
    responses={
        400: {"description": "Некорректные входные данные"},
        500: {"description": "Внутренняя ошибка сервиса"},
        503: {"description": "Временно недоступно"},
    },
)
async def predict(
    advertisement: PredictRequest,
    background_tasks: BackgroundTasks,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    result = await service.predict(advertisement)
    background_tasks.add_task(log_prediction, advertisement.item_id, result, "/predict")
    return result


@router.get(
    "/simple_predict",
    response_model=bool,
    summary="Проверить объявление по ID",
    response_description="true – есть нарушение, false – нарушений нет",
    responses={
        400: {"description": "Неверный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервиса"},
        503: {"description": "Временно недоступно"},
    },
)
async def simple_predict(
    item_id: DatabaseId,
    background_tasks: BackgroundTasks,
    service: Annotated[PredictionService, Depends(get_prediction_service)],
) -> bool:
    result = await service.predict_item(item_id)
    if result is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Item not found"
        )
    background_tasks.add_task(log_prediction, item_id, result, "/simple_predict")
    return result
