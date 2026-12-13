from typing import Annotated, cast

from fastapi import Depends, Request

from repositories.advertisements import AdvertisementRepository
from repositories.moderation_tasks import ModerationTaskRepository
from repositories.predictions import PredictionRepository
from services.moderation import ModerationService


def get_repository(request: Request) -> PredictionRepository:
    return cast(PredictionRepository, request.app.state.prediction_repository)


def get_advertisement_repository(request: Request) -> AdvertisementRepository:
    return AdvertisementRepository(request.app.state.db_pool)


def get_task_repository(request: Request) -> ModerationTaskRepository:
    return ModerationTaskRepository(request.app.state.db_pool)


def get_moderation_service(
    repository: Annotated[PredictionRepository, Depends(get_repository)],
) -> ModerationService:
    return ModerationService(repository)
