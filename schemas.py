"""Контракт входных данных HTTP API."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

MAX_ID = 2**63 - 1
PositiveId = Annotated[int, Field(ge=1, le=MAX_ID)]


class PredictionRequest(BaseModel):
    """Все семь полей обязательны; JSON-типы не преобразуются автоматически."""

    model_config = ConfigDict(strict=True, extra="forbid")

    seller_id: int
    is_verified_seller: bool
    item_id: int
    name: str
    description: str
    category: int
    images_qty: int = Field(ge=0)


class AsyncPredictionRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    item_id: PositiveId


class AsyncPredictionResponse(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


class CloseAdvertisementRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    item_id: PositiveId


class CloseAdvertisementResponse(BaseModel):
    item_id: int
    is_closed: Literal[True] = True
    deleted_tasks: int
