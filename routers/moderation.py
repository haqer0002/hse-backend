from fastapi import APIRouter, HTTPException, Response

import database
from observability.tracing import logger
from repositories.moderation import ModerationRepository
from repositories.predictions import predictions
from schemas.moderation import (
    DatabaseId,
    ItemRequest,
    ModerationResult,
    PendingTask,
)

router = APIRouter()


@router.post(
    "/async_predict",
    summary="Отправить объявление на модерацию",
    responses={
        400: {"description": "Неверный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервиса"},
        503: {"description": "Временно недоступно"},
    },
)
async def async_predict(request: ItemRequest) -> PendingTask:
    async with database.connect_db() as connection:
        task_id = await ModerationRepository(connection).create(request.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Item not found")
    logger.info("Создана задача %s", task_id)
    return PendingTask(task_id=task_id)


@router.get(
    "/moderation_result/{task_id}",
    summary="Получить результат модерации",
    responses={
        400: {"description": "Неверный идентификатор задачи"},
        404: {"description": "Задача не найдена"},
        500: {"description": "Внутренняя ошибка сервиса"},
        503: {"description": "Временно недоступно"},
    },
)
async def moderation_result(task_id: DatabaseId) -> ModerationResult:
    result = await predictions.get_result(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return result


@router.post(
    "/close",
    status_code=204,
    summary="Закрыть объявление",
    responses={
        400: {"description": "Неверный идентификатор объявления"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервиса"},
        503: {"description": "Временно недоступно"},
    },
)
async def close(request: ItemRequest) -> Response:
    if not await predictions.close(request.item_id):
        raise HTTPException(status_code=404, detail="Item not found")
    return Response(status_code=204)
