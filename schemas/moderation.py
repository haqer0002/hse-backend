from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

MAX_DATABASE_ID = 2_147_483_647
DatabaseId = Annotated[int, Field(gt=0, le=MAX_DATABASE_ID)]


class ItemRequest(BaseModel):
    model_config = ConfigDict(strict=True)

    item_id: DatabaseId


class PendingTask(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


class ModerationEvent(BaseModel):
    event_id: UUID
    task_id: DatabaseId
    item_id: DatabaseId
    created_at: datetime
