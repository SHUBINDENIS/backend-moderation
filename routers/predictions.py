from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request

from dependencies import get_advertisement_repository, get_moderation_service
from repositories.advertisements import AdvertisementRepository
from schemas import MAX_ID, PredictionRequest
from services.moderation import ModerationService
from services.prediction_audit import write_prediction_audit

router = APIRouter()


@router.post(
    "/predict",
    response_model=bool,
    summary="Проверить объявление на нарушения",
    description="Возвращает true при наличии нарушения и false при его отсутствии.",
    responses={
        400: {"description": "Некорректный JSON, отсутствующее поле или неверное значение"},
        500: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def predict(
    advertisement: PredictionRequest,
    request: Request,
    background_tasks: BackgroundTasks,
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    result = service.predict(advertisement)
    background_tasks.add_task(
        write_prediction_audit,
        request.app.state.audit_log_path, advertisement.item_id, result, "/predict",
    )
    return result


@router.get(
    "/simple_predict",
    response_model=bool,
    summary="Проверить объявление по идентификатору",
    description="Возвращает true при наличии нарушения и false при его отсутствии.",
    responses={
        400: {"description": "Отсутствует или некорректен item_id"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def simple_predict(
    item_id: Annotated[int, Query(ge=1, le=MAX_ID)],
    request: Request,
    background_tasks: BackgroundTasks,
    repository: Annotated[AdvertisementRepository, Depends(get_advertisement_repository)],
    service: Annotated[ModerationService, Depends(get_moderation_service)],
) -> bool:
    advertisement = await repository.get_prediction_data(item_id)
    if advertisement is None:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    result = service.predict(advertisement)
    background_tasks.add_task(
        write_prediction_audit,
        request.app.state.audit_log_path, item_id, result, "/simple_predict",
    )
    return result
