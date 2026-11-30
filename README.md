# backend-moderation

HTTP API для модерации объявлений на FastAPI. Python 3.11+.

## Запуск

Из корня проекта в PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d --wait
.\.venv\Scripts\pgmigrate.exe -d db -t latest migrate
.\.venv\Scripts\fastapi.exe dev
```

Сервис: http://127.0.0.1:8000. Документация API: http://127.0.0.1:8000/docs.
После активации окружения сервер запускается командой `fastapi dev`.
PostgreSQL 16 слушает на `127.0.0.1:5435`. Для другого сервера укажите `DATABASE_URL`
для приложения и передайте его мигратору через `pgmigrate -d db -c <DSN> -t latest migrate`.
Остановить PostgreSQL с сохранением данных можно командой `docker compose stop`.

Если порт `5435` занят или зарезервирован, до запуска Compose задайте другой, например:

```powershell
$env:POSTGRES_PORT = '15435'
$env:DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:$($env:POSTGRES_PORT)/hw"
docker compose up -d --wait
.\.venv\Scripts\pgmigrate.exe -d db -c $env:DATABASE_URL -t latest migrate
```

## API

`POST /predict` принимает JSON:

| Поле | Тип |
|---|---|
| `seller_id` | int |
| `is_verified_seller` | bool |
| `item_id` | int |
| `name` | str |
| `description` | str |
| `category` | int |
| `images_qty` | int, не меньше 0 |

Все поля обязательны. Типы проверяются без автоматического преобразования;
`null` и лишние поля отклоняются.

Ответ – JSON boolean: `true`, если есть нарушение, и `false`, если нарушения нет.
Верифицированный продавец проходит проверку независимо от количества фотографий.
Неверифицированный – только при наличии хотя бы одной фотографии.

| HTTP-статус | Значение |
|---|---|
| 200 | Проверка выполнена; тело ответа – `true` или `false` |
| 400 | Некорректный JSON, отсутствующее поле или неверное значение |
| 500 | Внутренняя ошибка сервиса |

Пример запроса – [example_request.json](example_request.json).
Неверифицированный продавец без фотографий получает `200` и `true`:

```powershell
curl.exe -X POST http://127.0.0.1:8000/predict -H "Content-Type: application/json" --data-binary '@example_request.json'
```

### Проверка по идентификатору

`GET /simple_predict?item_id=1` принимает положительный целочисленный идентификатор.
Ответ `200` содержит JSON `true` или `false`, как у `/predict`. Неверный или пропущенный
`item_id` даёт `400`, неизвестное объявление – `404`, ошибка БД или сервиса – `500`.

Чтобы проверить ручку на пустой БД, создайте тестового продавца и объявление:

```powershell
@'
WITH seller AS (
    INSERT INTO users (first_name, last_name)
    VALUES ('Ivan', 'Petrov') RETURNING id
)
INSERT INTO advertisements (seller_id, name, description, category, images_qty)
SELECT id, 'Table', 'Oak table', 10, 0 FROM seller
RETURNING id;
'@ | docker compose exec -T postgres psql -U postgres -d hw -v ON_ERROR_STOP=1
```

Подставьте полученный `id` вместо `1`. Для этого объявления ответ будет `true`.

```powershell
curl.exe 'http://127.0.0.1:8000/simple_predict?item_id=1'
```

## Структура

- `routers/` – HTTP-обработчики.
- `services/` – правило модерации.
- `repositories/` – создание пользователей и объявлений, чтение через один `JOIN`,
  хранение последнего результата по `item_id` в памяти процесса.
- `db/` – настройки и миграция. Внешний ключ `advertisements.seller_id` связывает
  объявление с продавцом и гарантирует, что запись продавца существует.
- `schemas.py` – валидация входных данных.
- `main.py` – приложение, пул соединений и обработка ошибок.

Результаты проверок сбрасываются при перезапуске сервиса.

## Тесты

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
$env:TEST_DATABASE_URL = 'postgresql://postgres:postgres@127.0.0.1:5435/hw'
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check . --exclude hw2
```

Интеграционные тесты создают отдельную временную БД, применяют миграцию и проверяют
создание записей, внешний ключ, ответы `true`/`false` и `404`. Для `TEST_DATABASE_URL`
нужен пользователь с правом `CREATEDB`. Без этой переменной запускаются проверки,
которые не требуют PostgreSQL, включая валидацию и обработку ошибок API.
Если вы изменили порт, используйте в `TEST_DATABASE_URL` тот же адрес, что в `DATABASE_URL`.
