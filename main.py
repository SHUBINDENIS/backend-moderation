import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse

from repositories.predictions import InMemoryPredictionRepository
from routers.predictions import router

logger = logging.getLogger(__name__)
DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:5435/hw"


def create_app(*, database_url: str | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        dsn = database_url or os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)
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

    def custom_openapi() -> dict:
        if application.openapi_schema is None:
            schema = get_openapi(
                title=application.title,
                version=application.version,
                routes=application.routes,
            )
            # Документация отражает реальную замену 422 на 400.
            schema["paths"]["/predict"]["post"]["responses"].pop("422", None)
            schema["paths"]["/simple_predict"]["get"]["responses"].pop("422", None)
            application.openapi_schema = schema
        return application.openapi_schema

    application.openapi = custom_openapi
    return application


app = create_app()
