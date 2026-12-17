# steam_games_system

Курсова робота з дисципліни «Бази даних та інформаційні системи» на тему «Відеоігри та Студії-розробники».
Розподілена система для каталогу ігор Steam: гексагональна архітектура (порти та адаптери) + CQRS + Polyglot Persistence.

| Сховище | Роль | Адаптер |
|---|---|---|
| MongoDB (шардований кластер, 3 шарди × 3 репліки) | основне сховище документа гри (ORM: MongoEngine) | `MongoAdapter`, `MongoShardAnalyticsAdapter` |
| Elasticsearch | повнотекстовий пошук, автодоповнення | `ElasticAdapter` |
| Neo4j | зв'язки гра–студія–дизайнер–платформа–жанр–рушій | `Neo4jAdapter` |
| Redis | кеш результатів пошуку/фільтрів, лічильники | `RedisAdapter` |
| Apache Kafka | події `game.events` для синхронізації сховищ | `KafkaEventPublisherAdapter`, `KafkaSyncConsumer` |

## Структура

```
src/
├── domain/            сутності, об'єкти-значення, доменні сервіси (QueryNormalizer, EngagementCalculator)
├── ports/             вхідні/вихідні порти та DTO
├── services/          use-case-и: команди, запити, синхронізація, map-reduce
├── adapters/
│   ├── driving/       GameAPIController, веб-UI (FastAPI + Jinja2), споживач Kafka, завантажувач датасету,
│   │                  фонове читання (BackgroundReader)
│   └── driven/        MongoDB (+ ORM-модель GameDocument), шарди MongoDB, Elasticsearch, Neo4j, Redis, Kafka
├── entrypoints/       web, sync_worker, load_dataset, load_reader, init_storage, migrate
├── bootstrap.py       створення адаптерів і сервісів (composition root)
└── config.py          налаштування зі змінних оточення
infra/mongo/           ініціалізація replica set'ів і шардування
infra/migrations/      нумеровані міграції структури документа
tests/                 модульні тести (mongomock + фейкові адаптери) та інтеграційні (test_integration.py)
docs/diagrams/         Python-код для чорно-білих схем звіту
```

## Запуск

```bash
cp .env.example .env                 # задати пароль Neo4j
docker compose up -d --build         # кластер MongoDB, ES, Neo4j, Redis, Kafka, web, sync-worker
# покласти оброблений датасет у data/steam_games_processed.csv, потім:
docker compose run --rm data-loader
```

Інтерфейс: http://localhost:8000 (каталог, картка гри, додавання/редагування, пошук з підсвічуванням,
фільтр за зв'язками, розподіл по шардах, map-reduce, моніторинг з повзунками швидкості, логи).
JSON API: `/api/games`, `/api/search`, `/api/filter`, `/api/analytics/map-reduce`, `/api/shards`, `/api/monitoring`,
`/api/config`, `/api/logs/stream` (SSE), `/api/logs/search`. Документація API: http://localhost:8000/docs.

Швидкість завантаження (0–5000 записів/с) і фонового читання (0–1000 запитів/с) задається повзунками
на сторінці «Моніторинг». Завантаження по колу (повторні рядки = модифікація даних):

```bash
docker compose run --rm data-loader python -m src.entrypoints.load_dataset --csv /data/steam_games_processed.csv --loop
```

Логи кожного сервісу - у файлах `logs/web.log`, `logs/sync-worker.log`, `logs/data-loader.log`, `logs/load-reader.log`
(ротація 10 МБ × 5). Рівень задається в `.env` (`LOG_LEVEL`, `LOG_LEVEL_WEB`, ...) або на сторінці «Логи» під час роботи.

Міграції та перевірка даних:

```bash
docker compose exec web python -m src.entrypoints.migrate --check                 # MongoDB = Elasticsearch = Neo4j?
docker compose exec web python -m src.entrypoints.migrate --rebuild-projections   # перебудувати ES і Neo4j з MongoDB
docker compose exec web python -m src.entrypoints.migrate --schema                # міграції з infra/migrations
docker compose exec web python -m src.entrypoints.migrate --to-uri mongodb://new-host:27017   # перенос на інший сервер
```

Перевірка шардування вручну:

```bash
docker compose exec mongos mongosh --eval 'sh.status()'
docker compose exec mongos mongosh steam --eval 'db.games.getShardDistribution()'
```

Для всієї системи потрібно приблизно 6–7 ГБ оперативної пам'яті Docker.

## Тести

```bash
pip install -r requirements-dev.txt
pytest                       # модульні тести, бази не потрібні
pytest -m integration        # інтеграційні: запис через ключ шардування, позитивний і негативний пошук
                             # (спочатку docker compose up -d)
```

## Схеми для звіту

```bash
pip install -r docs/diagrams/requirements.txt   # потрібен також встановлений Graphviz (dot)
python docs/diagrams/make_all.py                # PNG з'являться в docs/diagrams/out/
```
