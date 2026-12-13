from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path

from dependencies import get_task_repository
from repositories.moderation_tasks import ModerationTaskRepository
from schemas import MAX_ID, AsyncPredictionRequest, AsyncPredictionResponse, ModerationResult

router = APIRouter()
TaskRepository = Annotated[ModerationTaskRepository, Depends(get_task_repository)]


@router.post(
    "/async_predict",
    status_code=202,
    responses={
        400: {"description": "Некорректный item_id"},
        404: {"description": "Объявление не найдено"},
    },
)
async def async_predict(
    request: AsyncPredictionRequest, repository: TaskRepository
) -> AsyncPredictionResponse:
    task_id = await repository.create(request.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    return AsyncPredictionResponse(task_id=task_id)


@router.get(
    "/moderation_result/{task_id}",
    responses={
        400: {"description": "Некорректный task_id"},
        404: {"description": "Задача не найдена"},
    },
)
async def moderation_result(
    task_id: Annotated[int, Path(ge=1, le=MAX_ID)], repository: TaskRepository
) -> ModerationResult:
    result = await repository.get(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Moderation task not found")
    return result
