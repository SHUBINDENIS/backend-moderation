import os
import subprocess
import sysconfig
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import psycopg2
import pytest
from asyncpg import ForeignKeyViolationError, Pool
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from psycopg2 import sql

from main import create_app
from repositories.advertisements import AdvertisementRepository
from repositories.users import UserRepository

pytestmark = pytest.mark.anyio


@pytest.fixture(scope="session")
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture(scope="session")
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
async def postgres_app(test_database_url: str) -> AsyncIterator[FastAPI]:
    app = create_app(database_url=test_database_url)
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
def pool(postgres_app: FastAPI) -> Pool:
    return postgres_app.state.db_pool


@pytest.fixture
async def postgres_client(postgres_app: FastAPI) -> AsyncIterator[AsyncClient]:
    transport = ASGITransport(app=postgres_app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
async def advertisement_id(pool: Pool, item_details: tuple[bool, int]) -> int:
    verified, images_qty = item_details
    seller_id = await UserRepository(pool).create("Иван", "Петров", is_verified=verified)
    return await AdvertisementRepository(pool).create(seller_id, "Стол", "Дубовый", 10, images_qty)


@pytest.mark.parametrize(
    ("item_details", "expected"),
    [((False, 0), True), ((True, 0), False), ((False, 1), False)],
)
async def test_simple_prediction_uses_postgres(
    postgres_client: AsyncClient, advertisement_id: int, expected: bool
) -> None:
    response = await postgres_client.get("/simple_predict", params={"item_id": advertisement_id})

    assert response.status_code == 200
    assert response.json() is expected


async def test_unknown_advertisement_returns_404(postgres_client: AsyncClient) -> None:
    response = await postgres_client.get("/simple_predict", params={"item_id": 2**63 - 1})

    assert response.status_code == 404
    assert response.json() == {"detail": "Advertisement not found"}


async def test_repositories_create_users_and_advertisements(pool: Pool) -> None:
    seller_id = await UserRepository(pool).create("Анна", "Иванова", violations_qty=2)
    user = await pool.fetchrow("SELECT * FROM users WHERE id = $1", seller_id)
    assert dict(user) == {
        "id": seller_id,
        "first_name": "Анна",
        "last_name": "Иванова",
        "is_verified": False,
        "violations_qty": 2,
    }

    repository = AdvertisementRepository(pool)
    item_id = await repository.create(seller_id, "Лампа", "Настольная", 23, 3)
    advertisement = await repository.get_prediction_data(item_id)
    assert advertisement is not None
    assert advertisement.model_dump() == {
        "item_id": item_id,
        "seller_id": seller_id,
        "is_verified_seller": False,
        "name": "Лампа",
        "description": "Настольная",
        "category": 23,
        "images_qty": 3,
    }


async def test_advertisement_requires_existing_seller(pool: Pool) -> None:
    with pytest.raises(ForeignKeyViolationError):
        await AdvertisementRepository(pool).create(2**63 - 1, "Стул", "Деревянный", 10, 0)
