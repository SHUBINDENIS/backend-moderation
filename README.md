# backend-moderation

HTTP API для модерации объявлений на FastAPI. Python 3.11+.

## Запуск

Linux, macOS или WSL (Docker Compose должен быть доступен из того же терминала):

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
docker compose up -d --wait
bash docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

Windows, из корня проекта в PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d --wait
.\.venv\Scripts\pgmigrate.exe -d db -t latest migrate
```

Создайте топики командой `bash docker/redpanda/create_topics.sh` из Git Bash.
В Windows активируйте venv через `.\.venv\Scripts\Activate.ps1` в каждом терминале
или замените `python` ниже на `.\.venv\Scripts\python.exe`.

Из корня проекта запустите три команды в отдельных терминалах:

| Процесс | Команда |
|---|---|
| HTTP API | `python -m uvicorn main:app` |
| Relay | `python -m jobs.outbox_relay` |
| Воркер | `python -m jobs.moderation_worker` |

Сервис: http://127.0.0.1:8000. Документация API: http://127.0.0.1:8000/docs.
Redpanda Console: http://127.0.0.1:8080. Docker Compose поднимает PostgreSQL 16 на порту 5435,
Kafka-совместимый брокер Redpanda на порту 9092 и Redis на порту 6379, все на локальном интерфейсе.
Топик `moderation.requests` содержит три партиции, `moderation.requests.dlq` – одну.
Остановить контейнеры с сохранением данных можно командой `docker compose stop`.

Адрес Redis задаётся через `REDIS_URL` (по умолчанию `redis://127.0.0.1:6379/0`).
Границы случайной задержки модели задаются через `MODEL_DELAY_MIN_SECONDS` и `MODEL_DELAY_MAX_SECONDS`
(по умолчанию от `0.1` до `6.0` с).

Если порт `5435` занят или зарезервирован, до запуска Compose задайте другой, например:

```powershell
$env:POSTGRES_PORT = '15435'
$env:DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:$($env:POSTGRES_PORT)/hw"
docker compose up -d --wait
.\.venv\Scripts\pgmigrate.exe -d db -c $env:DATABASE_URL -t latest migrate
```

Используйте одинаковый `DATABASE_URL` для мигратора, API и всех jobs.
Порт брокера меняется через `KAFKA_PORT` при запуске Compose. В окружении relay и воркера
укажите соответствующий `KAFKA_BOOTSTRAP_SERVERS`, например `localhost:19092`.
Внутри сети Compose адрес брокера – `redpanda:29092`.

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

### Асинхронная проверка объявления

После создания тестового объявления:

```powershell
$task = Invoke-RestMethod http://127.0.0.1:8000/async_predict -Method Post `
    -ContentType 'application/json' -Body '{"item_id":1}'
Invoke-RestMethod "http://127.0.0.1:8000/moderation_result/$($task.task_id)"
```

`POST /async_predict` возвращает `202` и `{"task_id": 1, "status": "pending"}` после
коммита задачи и события в PostgreSQL. `GET /moderation_result/{task_id}` возвращает
`task_id`, `status`, `is_violation` и `error_message`. У `pending` оба последних
поля пустые. В `completed` заполнен `is_violation`, в `failed` – `error_message`.
Некорректный идентификатор даёт `400`, отсутствующее объявление или задача – `404`.

### Доставка и сбои

- Транзакция HTTP-запроса создаёт задачу и событие вместе. Relay берёт неопубликованную строку
  через `FOR UPDATE SKIP LOCKED` и заполняет `published_at` после подтверждения Kafka.
  Падение между подтверждением и коммитом PostgreSQL даёт повторную доставку.
- Воркеры отдельно коммитят следующий offset своей партиции после фиксации результата.
  Уникальный `event_id` в `processed_events` и результат сохраняются в одной транзакции.
  Повтор уже зафиксированного события пропускается. Для временных ошибок предусмотрено до трёх
  попыток с backoff, для постоянной ошибки – немедленный переход к DLQ.
- При ошибке обработки воркер фиксирует `failed` и отправляет сообщение в DLQ с исходным ключом,
  данными и координатами. Если подтверждение DLQ или коммит БД не получены, offset остаётся
  неподтверждённым. Перезапуск позволяет продолжить после восстановления зависимости. Возможна
  повторная запись в DLQ при сбое между подтверждением Kafka и коммитом БД.

### Аудит и cron

`/predict` и `/simple_predict` пишут решения в `logs/predictions.jsonl` через
`BackgroundTasks`. При аварийном завершении процесса сразу после ответа запись может
потеряться. Задачи модерации переживают перезапуск, потому что сохраняются в PostgreSQL
до ответа клиенту.

В Linux/WSL подготовьте абсолютные пути в [crontab.example](jobs/crontab.example),
создайте каталог `logs` и установите строки командой `crontab -e`. Если БД находится
на другом порту, задайте `DATABASE_URL` в crontab. Монитор запускается раз в пять минут
под `flock`, считает pending, неопубликованные события, возраст самых старых записей
и failed за час. Возраст пустой очереди – `null`. При возрасте pending больше 600 секунд
включается `alert`. Ошибка связи с БД пишется в `logs/moderation_monitor.log` с `ok: false`.

Очистка под `pg_try_advisory_lock` удаляет опубликованные события через сутки
и записи дедупликации через семь суток. Повторный запуск при занятой блокировке
завершается сразу. Обе задачи можно вызвать вручную:

```bash
python -m jobs.moderation_monitor
python -m jobs.outbox_cleanup
```

### Три воркера и завершение

Запустите `python -m jobs.moderation_worker` в трёх терминалах. Все процессы
присоединяются к группе `moderation-worker`. В Redpanda Console откройте
**Consumer Groups → moderation-worker → Topics**. На проверочном запуске партиции
0, 1 и 2 распределились по трём разным участникам группы, lag после обработки равен 0.

![Redpanda Console с назначением трёх партиций трём участникам](docs/redpanda-consumer-groups.jpg)

Порядок одного объявления сохраняется в порядке записи событий в Kafka, пока схема
партиционирования топика стабильна: ключ `item_id` направляет их в одну партицию,
которую читает один участник группы, последовательно обрабатывая сообщения и ретраи.
Три воркера параллельно работают с разными партициями.

По `SIGINT` или `SIGTERM` воркер прекращает брать новые сообщения, завершает текущее,
коммитит его offset и закрывает consumer и producer. При штатном завершении код выхода – 0.

### Закрытие объявления и кэширование в Redis

`POST /close` принимает JSON `{"item_id": 1}`: отмечает объявление закрытым (`advertisements.is_closed = TRUE`),
удаляет связанные строки в `moderation_results` и немедленно сбрасывает кэш в Redis по объявлению и всем его задачам.
Для закрытого объявления `/simple_predict`, `/async_predict` и `/moderation_result/{task_id}` возвращают `404`.

Кэш (`storages/prediction_cache.py`) проверяется до похода в PostgreSQL в `/simple_predict` и `/moderation_result/{task_id}`:
- При промахе результат читается из БД / вычисляется моделью (со случайной задержкой `0.1–6.0` с) и записывается в Redis.
- TTL: `3600` с для финальных результатов (`completed`/`failed`) и предсказаний по `item_id`; `15` с для `pending`.
- При завершении/ошибке задачи в воркере, повторной отправке `/async_predict` или закрытии через `/close` кэш инвалидируется сразу, не дожидаясь истечения TTL.

## Тесты

Юнит-тесты не требуют запущенных контейнеров:

```bash
pytest -m "not integration"
```

Интеграционные тесты требуют PostgreSQL и Redis из `docker compose up -d --wait`:

```powershell
$env:TEST_DATABASE_URL = 'postgresql://postgres:postgres@127.0.0.1:5435/hw'
$env:TEST_REDIS_URL = 'redis://127.0.0.1:6379/0'
pytest -m integration
```

## Структура

- `routers/` – HTTP-обработчики (`/predict`, `/simple_predict`, `/close`, `/async_predict`, `/moderation_result/{task_id}`).
- `services/` – правило модерации с имитацией задержки модели (`0.1–6.0` с) и аудит.
- `storages/` – Redis-кэш результатов предсказаний (`RedisPredictionCache`).
- `repositories/` – работа с пользователями, объявлениями, задачами модерации и кэшем.
- `db/` – настройки и миграции. Внешний ключ `advertisements.seller_id` связывает
  объявление с продавцом и гарантирует, что запись продавца существует.
- `schemas.py` – валидация входных данных.
- `main.py` – приложение, пул соединений и обработка ошибок.
- `jobs/` – relay, воркер, монитор и очистка.

Синхронный сервис хранит последнее решение в памяти. Результаты фоновых задач
хранятся в PostgreSQL и доступны после перезапуска API.

## Тесты

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
$env:TEST_DATABASE_URL = 'postgresql://postgres:postgres@127.0.0.1:5435/hw'
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check . --exclude hw2
```

Интеграционные тесты создают отдельную временную БД, применяют миграции и проверяют
API, атомарность, relay, дедупликацию, ретраи, DLQ и аудит. Kafka-клиенты замоканы,
для pytest брокер не требуется. Для `TEST_DATABASE_URL` нужен пользователь с правом
`CREATEDB`. Без этой переменной запускаются проверки, которые не требуют PostgreSQL.
Если вы изменили порт, используйте в `TEST_DATABASE_URL` тот же адрес, что в `DATABASE_URL`.
