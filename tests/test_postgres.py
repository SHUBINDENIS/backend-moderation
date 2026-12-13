import pytest
from asyncpg import ForeignKeyViolationError, Pool
from httpx import AsyncClient

from repositories.advertisements import AdvertisementRepository
from repositories.users import UserRepository

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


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
    is_closed = await pool.fetchval(
        "SELECT is_closed FROM advertisements WHERE id = $1",
        item_id,
    )
    assert is_closed is False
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
