import os
import subprocess
import sysconfig
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import psycopg2
import pytest
from asyncpg import Pool
from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from psycopg2 import sql

from main import create_app
from repositories.advertisements import AdvertisementRepository
from repositories.users import UserRepository


@pytest.fixture(scope="session")
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def app(tmp_path: Path) -> FastAPI:
    return create_app(audit_log_path=tmp_path / "predictions.jsonl")


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    # Так проверяется HTTP-ответ 500, а не повторный выброс ошибки в сам тест.
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.fixture
def payload() -> dict:
    return {
        "seller_id": 1,
        "is_verified_seller": False,
        "item_id": 100,
        "name": "Стол",
        "description": "Письменный стол в хорошем состоянии",
        "category": 10,
        "images_qty": 0,
    }


@pytest.fixture
def test_database_url() -> Iterator[str]:
    admin_url = os.environ.get("TEST_DATABASE_URL")
    if not admin_url:
        pytest.skip("Set TEST_DATABASE_URL to run the PostgreSQL integration tests")

    database_name = f"moderation_test_{uuid4().hex}"
    database_url = urlsplit(admin_url)._replace(path=f"/{database_name}").geturl()
    admin_connection = psycopg2.connect(admin_url)
    try:
        admin_connection.autocommit = True
        with admin_connection.cursor() as cursor:
            cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database_name)))
            try:
                root = Path(__file__).resolve().parents[1]
                command = "pgmigrate.exe" if os.name == "nt" else "pgmigrate"
                executable = Path(sysconfig.get_path("scripts")) / command
                subprocess.run(
                    [str(executable), "-d", "db", "-c", database_url, "-t", "latest", "migrate"],
                    cwd=root,
                    check=True,
                )
                yield database_url
            finally:
                cursor.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(database_name)))
    finally:
        admin_connection.close()


@pytest.fixture
async def postgres_app(test_database_url: str, tmp_path: Path) -> AsyncIterator[FastAPI]:
    app = create_app(database_url=test_database_url, audit_log_path=tmp_path / "predictions.jsonl")
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
def pool(postgres_app: FastAPI) -> Pool:
    return postgres_app.state.db_pool


@pytest.fixture
async def postgres_client(postgres_app: FastAPI) -> AsyncIterator[AsyncClient]:
    transport = ASGITransport(app=postgres_app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
def item_details() -> tuple[bool, int]:
    return False, 0


@pytest.fixture
async def advertisement_id(pool: Pool, item_details: tuple[bool, int]) -> int:
    verified, images_qty = item_details
    seller_id = await UserRepository(pool).create("Иван", "Петров", is_verified=verified)
    return await AdvertisementRepository(pool).create(seller_id, "Стол", "Дубовый", 10, images_qty)
