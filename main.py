import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import asyncpg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse

from config import PROJECT_ROOT
from config import database_url as configured_database_url
from repositories.predictions import InMemoryPredictionRepository
from routers import moderation_tasks
from routers.predictions import router

logger = logging.getLogger(__name__)


def create_app(
    *, database_url: str | None = None, audit_log_path: Path | None = None
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        dsn = database_url or configured_database_url()
        # Первый запрос к БД открывает соединение; /predict работает и без PostgreSQL.
        async with asyncpg.create_pool(
            dsn, min_size=0, max_size=10, timeout=5, command_timeout=5
        ) as pool:
            application.state.db_pool = pool
            yield

    application = FastAPI(
        title="Сервис модерации объявлений", version="1.0.0", lifespan=lifespan
    )
    application.state.prediction_repository = InMemoryPredictionRepository()
    application.state.audit_log_path = audit_log_path or PROJECT_ROOT / "logs/predictions.jsonl"

    @application.get("/", include_in_schema=False)
    async def root() -> dict[str, str]:
        return {"message": "Hello World"}

    @application.exception_handler(RequestValidationError)
    async def validation_error_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        # Отдаём 400 по контракту задания вместо стандартного для FastAPI 422.
        details = [
            {"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
            for error in exc.errors()
        ]
        return JSONResponse(status_code=400, content={"detail": details})

    @application.exception_handler(Exception)
    async def internal_error_handler(request: Request, exc: Exception) -> JSONResponse:
        logger.error("Ошибка обработки запроса", exc_info=(type(exc), exc, exc.__traceback__))
        return JSONResponse(status_code=500, content={"detail": "Internal server error"})

    application.include_router(router)
    application.include_router(moderation_tasks.router)

    def custom_openapi() -> dict:
        if application.openapi_schema is None:
            schema = get_openapi(
                title=application.title,
                version=application.version,
                routes=application.routes,
            )
            # Документация отражает реальную замену 422 на 400.
            for path, method in (
                ("/predict", "post"),
                ("/simple_predict", "get"),
                ("/async_predict", "post"),
                ("/moderation_result/{task_id}", "get"),
            ):
                schema["paths"][path][method]["responses"].pop("422", None)
            application.openapi_schema = schema
        return application.openapi_schema

    application.openapi = custom_openapi
    return application


app = create_app()
