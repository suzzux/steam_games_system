"""Міграції (розділ 12).

Перенос даних на інший сервер / іншу БД (адаптер-джерело -> адаптер-ціль, пакети по 1000 за _id):
    python -m src.entrypoints.migrate --to-uri mongodb://new-host:27017 [--to-db steam]
Перебудова проєкцій Elasticsearch і Neo4j з MongoDB (після збою або втрачених подій Kafka):
    python -m src.entrypoints.migrate --rebuild-projections
Перевірка, що дані не втрачено (MongoDB = Elasticsearch = вузли Game у Neo4j):
    python -m src.entrypoints.migrate --check
Міграції структури документа з папки infra/migrations (кожна виконується один раз):
    python -m src.entrypoints.migrate --schema
"""
import argparse
import hashlib
import importlib.util
import logging
from datetime import datetime, timezone
from pathlib import Path

from pymongo import MongoClient

from src.bootstrap import build_adapters, setup_logging
from src.config import Settings
from src.adapters.driven.mongo_adapter import MongoAdapter
from src.services.sync_service import GameSyncService

log = logging.getLogger("steam_app")

BATCH = 1000
MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "infra" / "migrations"


def checksum(games) -> str:
    """Контрольна сума пакета: хеш від відсортованих пар (_id, назва)."""
    pairs = sorted((g.game_id, g.name) for g in games)
    return hashlib.md5(repr(pairs).encode("utf-8")).hexdigest()


def copy_documents(source, target) -> int:
    """source і target - будь-які реалізації GameDocumentRepositoryPort.
    Запис через save_many (upsert), тому міграцію можна перервати і запустити знову."""
    copied, last_id = 0, None
    while True:
        batch = source.find_after(last_id, BATCH)
        if not batch:
            break
        target.save_many(batch)
        written = target.find_by_ids([g.game_id for g in batch], from_primary=True)
        if checksum(written) != checksum(batch):
            raise RuntimeError(f"Контрольна сума пакета після id={last_id} не збігається")
        copied += len(batch)
        last_id = batch[-1].game_id
        log.info("Скопійовано %d документів (останній id=%d)", copied, last_id)
    return copied


def migrate_to(settings: Settings, to_uri: str, to_db: str) -> None:
    source = MongoAdapter(MongoClient(settings.mongo_uri), settings.mongo_db)
    target = MongoAdapter(MongoClient(to_uri), to_db, bind=False)       # ціль - тільки пакетні операції драйвера
    copied = copy_documents(source, target)
    source_count, target_count = source.count_all(), target.count_all()
    log.info("Скопійовано %d. Документів у джерелі: %d, у цілі: %d", copied, source_count, target_count)
    if source_count != target_count:
        raise SystemExit("Кількість документів не збігається - адресу бази в .env не змінюйте")
    log.info("Перевірку пройдено: можна змінити MONGO_URI у .env і перезапустити сервіси")


def rebuild_projections(settings: Settings) -> None:
    c = build_adapters(settings, with_publisher=False, strict=True)
    sync = GameSyncService(c.repository, c.search, c.graph, c.cache)
    synced, last_id = 0, None
    while True:
        batch = c.repository.find_after(last_id, 500)
        if not batch:
            break
        synced += sync.sync_games([g.game_id for g in batch])
        last_id = batch[-1].game_id
        log.info("Проєкції оновлено для %d ігор", synced)
    check(settings, c)


def check(settings: Settings, c=None) -> None:
    c = c or build_adapters(settings, with_publisher=False, strict=True)
    mongo = c.repository.reads.count_documents({})
    elastic = c.search.count()
    neo4j = c.graph.count_games()
    log.info("MongoDB: %d, Elasticsearch: %d, Neo4j (вузли Game): %d -> %s", mongo, elastic, neo4j,
             "збігається" if mongo == elastic == neo4j else "НЕ збігається")


def apply_schema_migrations(settings: Settings) -> None:
    db = MongoClient(settings.mongo_uri)[settings.mongo_db]
    for path in sorted(MIGRATIONS_DIR.glob("[0-9][0-9][0-9]_*.py")):
        if db["migrations"].find_one({"_id": path.stem}):
            log.info("Міграцію %s вже виконано", path.stem)
            continue
        spec = importlib.util.spec_from_file_location(path.stem, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        module.up(db)
        db["migrations"].insert_one({"_id": path.stem, "applied_at": datetime.now(timezone.utc)})
        log.info("Міграцію %s виконано", path.stem)


def main():
    parser = argparse.ArgumentParser(description="Міграції даних")
    parser.add_argument("--to-uri", help="адреса нового сервера/кластера MongoDB")
    parser.add_argument("--to-db", default=None)
    parser.add_argument("--rebuild-projections", action="store_true")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--schema", action="store_true")
    args = parser.parse_args()

    settings = Settings()
    setup_logging(settings, "migrate")
    if args.to_uri:
        migrate_to(settings, args.to_uri, args.to_db or settings.mongo_db)
    if args.schema:
        apply_schema_migrations(settings)
    if args.rebuild_projections:
        rebuild_projections(settings)
    elif args.check:
        check(settings)


if __name__ == "__main__":
    main()
