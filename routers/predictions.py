import asyncio
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request

from dependencies import (
    get_advertisement_repository,
    get_moderation_service,
    get_prediction_cache,
    get_repository,
)
from repositories.advertisements import AdvertisementRepository
from repositories.predictions import InMemoryPredictionRepository, PredictionRepository
from schemas import (
    MAX_ID,
    CloseAdvertisementRequest,
    CloseAdvertisementResponse,
    PredictionRequest,
)
from services.moderation import ModerationService
from services.prediction_audit import write_prediction_audit
from storages.prediction_cache import PredictionCache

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
    cache: Annotated[PredictionCache | None, Depends(get_prediction_cache)],
) -> bool:
    result = await asyncio.to_thread(service.predict, advertisement)
    if cache is not None:
        await cache.set_item_prediction(advertisement.item_id, result)
    background_tasks.add_task(
        write_prediction_audit,
        request.app.state.audit_log_path,
        advertisement.item_id,
        result,
        "/predict",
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
    cached = await repository.get_cached_prediction(item_id)
    if cached is not None:
        result = cached
    else:
        advertisement = await repository.get_prediction_data(item_id)
        if advertisement is None:
            raise HTTPException(status_code=404, detail="Advertisement not found")
        result = await asyncio.to_thread(service.predict, advertisement)
        await repository.save_cached_prediction(item_id, result)
    background_tasks.add_task(
        write_prediction_audit,
        request.app.state.audit_log_path,
        item_id,
        result,
        "/simple_predict",
    )
    return result


@router.post(
    "/close",
    response_model=CloseAdvertisementResponse,
    summary="Закрыть объявление и удалить результаты его предсказаний",
    responses={
        400: {"description": "Некорректный item_id"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка сервиса"},
    },
)
async def close_advertisement(
    body: CloseAdvertisementRequest,
    repository: Annotated[AdvertisementRepository, Depends(get_advertisement_repository)],
    in_memory: Annotated[PredictionRepository, Depends(get_repository)],
) -> CloseAdvertisementResponse:
    deleted_tasks = await repository.close(body.item_id)
    if deleted_tasks is None:
        raise HTTPException(status_code=404, detail="Advertisement not found")
    if isinstance(in_memory, InMemoryPredictionRepository):
        in_memory.delete(body.item_id)
    return CloseAdvertisementResponse(
        item_id=body.item_id,
        deleted_tasks=len(deleted_tasks),
    )
