## Установка и запуск

Нужны Python 3.11 или новее и Docker с Compose. Команды запускай из корня проекта.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
./docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

При сборке `psycopg2` из исходников нужен `pg_config` из клиентских
инструментов PostgreSQL. Он должен быть доступен в `PATH`.

Запусти каждый процесс в отдельном терминале. В каждом активируй окружение
командой `source .venv/bin/activate`.

| Процесс | Команда |
| --- | --- |
| API | `fastapi dev` |
| Relay | `python -m jobs.outbox_relay` |
| Воркер | `python -m jobs.moderation_worker` |

[Swagger](http://127.0.0.1:8000/docs) доступен на порту 8000,
[Redpanda Console](http://localhost:8080) на порту 8080.

`GET /` возвращает `{"message": "Hello World"}`.

## POST /predict

В теле запроса нужно передать JSON:

| Поле | Тип |
| --- | --- |
| `seller_id` | `int` |
| `is_verified_seller` | `bool` |
| `item_id` | `int` |
| `name` | `str` |
| `description` | `str` |
| `category` | `int` |
| `images_qty` | `int` |

Все поля обязательны. Типы проверяются строго: строки `"1"` и `"true"`
вместо числа и булева значения не принимаются.

Ответ – одно булево значение: `true`, если есть нарушение, и `false`,
если нарушений нет.

| Продавец подтверждён | Есть изображения | Ответ |
| --- | --- | --- |
| Да | Нет | `false` |
| Да | Да | `false` |
| Нет | Нет | `true` |
| Нет | Да | `false` |

Пример запроса:

```bash
curl -X POST http://127.0.0.1:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{
    "seller_id": 1,
    "is_verified_seller": false,
    "item_id": 10,
    "name": "Велосипед",
    "description": "Городской велосипед",
    "category": 2,
    "images_qty": 0
  }'
```

Ответ: `true`, статус `200`.

Статусы:

- `200` – запрос обработан, в ответе результат проверки;
- `400` – некорректный JSON, неверный тип или пропущенное обязательное поле;
- `500` – внутренняя ошибка сервиса или репозитория.

В ответе с ошибкой есть поле `detail` с её описанием.
Для `500` возвращается `{"detail": "Internal Server Error"}`.

## GET /simple_predict

Передай ID существующего объявления в параметре `item_id`.

```bash
curl 'http://127.0.0.1:8000/simple_predict?item_id=1'
```

Сервис читает объявление и статус продавца одним запросом к PostgreSQL
и возвращает `true` или `false` по тому же правилу, что и `/predict`.
При неверном ID ответ будет `400`, при отсутствии объявления – `404`.

## Фоновая модерация

Передай ID существующего объявления.

```bash
curl -X POST http://127.0.0.1:8000/async_predict \
  -H 'Content-Type: application/json' \
  -d '{"item_id": 1}'
```

Сервис вернёт, например, `{"task_id": 42, "status": "pending"}`.
Чтобы узнать результат, подставь полученный `task_id` в адрес.

```bash
curl http://127.0.0.1:8000/moderation_result/42
```

Пока задача в очереди, оба поля `is_violation` и `error_message` равны `null`.
При статусе `completed` результат будет в `is_violation`, при `failed` причина
ошибки будет в `error_message`.

## Три воркера

Запусти `python -m jobs.moderation_worker` в трёх отдельных терминалах.
На скриншоте у каждого воркера в группе `moderation-worker` по одной
партиции топика `moderation.requests`.

![Распределение партиций между тремя воркерами в Redpanda Console](docs/moderation-worker.png)

Даже при трёх воркерах задачи одного объявления обрабатываются в порядке
записи в Kafka. Ключ сообщения – `item_id`, поэтому при неизменном числе
партиций все задачи объявления попадают в одну партицию. Её обслуживает
один воркер, который обрабатывает сообщения последовательно.

По `SIGTERM` или `SIGINT` воркер заканчивает обработку текущего сообщения,
подтверждает offset, закрывает consumer и producer и выходит с кодом 0.

## Аудит и мониторинг

Если сервис перезапустится сразу после ответа `/predict` или `/simple_predict`,
фоновая задача может не успеть записать решение в `logs/predictions.jsonl`.
Поэтому для модерации вместо `BackgroundTasks` используем PostgreSQL и до ответа
клиенту сохраняем задачу и событие в `outbox` одной транзакцией.

Открой `crontab -e` и добавь обе строки из [`jobs/crontab.example`](jobs/crontab.example).
Замени `/opt/hse-backend` на путь к проекту. Оба скрипта запускаются раз в пять минут.

- `jobs.moderation_monitor` пишет метрики в `logs/moderation_monitor.log`.
  Если задача ждёт больше десяти минут, в записи будет `"alert": true`.
- `jobs.outbox_cleanup` удаляет из `outbox` события, опубликованные больше суток
  назад, а из `processed_events` – записи старше семи дней. Если другой процесс
  уже держит блокировку в PostgreSQL, скрипт сразу выходит.

## Структура

- `main.py` – приложение, корневой маршрут и обработка ошибок.
- `routers/` – обработчики запросов.
- `schemas/` – форматы запросов, ответов и событий.
- `services/` – правило модерации и запись в аудит.
- `repositories/` – запросы к PostgreSQL и хранение последних результатов
  синхронных проверок в памяти.
- `jobs/` – relay, воркер, мониторинг и очистка очереди.
- `db/` – миграции и настройки подключения для `pgmigrate`.
- `tests/` – тесты API, сервиса и фоновых задач.

## Тесты

Для тестов нужен PostgreSQL с применёнными миграциями. Kafka запускать не нужно.

```bash
pip install -r requirements-dev.txt
python -m pytest -q tests
```

После каждого теста фикстура откатывает транзакцию с тестовыми данными.
