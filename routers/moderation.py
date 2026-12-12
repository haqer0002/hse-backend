from fastapi import APIRouter, HTTPException

import database
from repositories.moderation import ModerationRepository
from schemas.moderation import (
    AsyncPredictRequest,
    DatabaseId,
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
    },
)
async def async_predict(request: AsyncPredictRequest) -> PendingTask:
    async with database.connect_db() as connection:
        task_id = await ModerationRepository(connection).create(request.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Item not found")
    return PendingTask(task_id=task_id)


@router.get(
    "/moderation_result/{task_id}",
    summary="Получить результат модерации",
    responses={
        400: {"description": "Неверный идентификатор задачи"},
        404: {"description": "Задача не найдена"},
        500: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def moderation_result(task_id: DatabaseId) -> ModerationResult:
    async with database.connect_db() as connection:
        result = await ModerationRepository(connection).get(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return result
