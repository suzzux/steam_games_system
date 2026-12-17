"""Composition root: тут створюються підключення, адаптери і сервіси.

Тільки цей модуль знає про конкретні бібліотеки (pymongo, elasticsearch, neo4j, redis, kafka);
решта коду працює з портами.
"""
import logging
import os
import sys
import threading
import time
from dataclasses import dataclass
from logging.handlers import RotatingFileHandler

from src.config import Settings

log = logging.getLogger("steam_app")


LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")
# службові повідомлення бібліотек не засмічують лог (розділ 15.2)
NOISY_LOGGERS = ("pymongo", "mongoengine", "kafka", "elasticsearch", "elastic_transport", "neo4j", "urllib3",
                 "httpx", "uvicorn.access")


def setup_logging(settings: Settings, service: str = "app") -> None:
    """Кожен сервіс пише у свій файл logs/{service}.log з ротацією (10 МБ, 5 файлів)."""
    os.makedirs(settings.log_dir, exist_ok=True)
    level = settings.log_level(service)
    file_handler = RotatingFileHandler(os.path.join(settings.log_dir, f"{service}.log"),
                                       maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8")
    logging.basicConfig(
        level=level if level in LEVELS else "INFO",
        format=f"%(asctime)s %(levelname)s {service} %(name)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), file_handler],
        force=True,
    )
    for name in NOISY_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)


def watch_log_level(settings: Settings, service: str, cache, period: float = 5.0) -> None:
    """Раз на 5 с читає config:log_level:{service} з Redis і змінює рівень без перезапуску.
    Якщо ключа ще немає - діє рівень з .env; при тимчасовому збої Redis зберігається поточний рівень."""

    def loop():
        current = logging.getLevelName(logging.getLogger().level)
        while True:
            try:
                level = cache.get_json(f"config:log_level:{service}")
            except Exception:  # noqa: BLE001 - рівень логування не повинен зупиняти сервіс
                level = None
            if level in LEVELS and level != current:
                logging.getLogger().setLevel(level)
                log.info("Рівень логування змінено: %s -> %s", current, level)
                current = level
            time.sleep(period)

    threading.Thread(target=loop, name="log-level-watcher", daemon=True).start()


def retry(what: str, func, attempts: int = 40, delay: float = 3.0):
    """Сервіси в контейнерах стартують не одночасно, тому підключення повторюється (як у розділі 3.2)."""
    for attempt in range(1, attempts + 1):
        try:
            return func()
        except Exception as error:  # noqa: BLE001 - нам важливий будь-який збій підключення
            if type(error).__name__ == "AuthError":
                # неправильний логін або пароль: повтор не допоможе, а Neo4j після кількох невдалих спроб
                # тимчасово блокує вхід (ClientError), тому одразу зупиняємось
                raise RuntimeError(f"{what}: неправильний логін або пароль, перевірте .env") from error
            log.warning("%s ще не готовий (%d/%d): %s", what, attempt, attempts, type(error).__name__)
            time.sleep(delay)
    raise RuntimeError(f"Не вдалося підключитися: {what}")


@dataclass
class Container:
    settings: Settings
    mongo_client: object
    repository: object
    analytics_adapter: object
    search: object
    graph: object
    cache: object
    publisher: object
    shard_router: object = None
    shard_queue: object = None
    failover_service: object = None

    def close(self) -> None:
        """Зупиняє фонові монітори й закриває підключення до сховищ."""
        if self.shard_router is not None and hasattr(self.shard_router, "close"):
            self.shard_router.close()
        elif self.shard_router is not None and hasattr(self.shard_router, "stop_monitoring"):
            self.shard_router.stop_monitoring()
        if self.cache is not None and hasattr(self.cache, "stop_monitoring"):
            self.cache.stop_monitoring()
        if self.graph is not None and hasattr(self.graph, "driver"):
            self.graph.driver.close()
        if self.mongo_client is not None and hasattr(self.mongo_client, "close"):
            self.mongo_client.close()


def check_optional(what: str, func, strict: bool) -> bool:
    """Elasticsearch, Neo4j і Redis - не джерело істини, тому сервіс може стартувати й без них:
    клієнти цих бібліотек підключаються самі, щойно сховище запрацює. strict=True (app-init, міграції) -
    сховище обов'язкове, бо в ньому треба створити індекси або перебудувати дані."""
    if strict:
        retry(what, func)
        return True
    try:
        retry(what, func, attempts=3)
        return True
    except RuntimeError as error:
        if error.__cause__ is not None:        # неправильний логін або пароль - це помилка налаштувань
            raise
        log.error("%s недоступний: сервіс запускається без нього і підключиться, коли %s запрацює", what, what)
        return False


def build_adapters(settings: Settings, with_publisher: bool = True, strict: bool = False,
                   monitor_shards: bool = True) -> Container:
    from pymongo import MongoClient
    from elasticsearch import Elasticsearch
    from neo4j import GraphDatabase
    import redis

    from src.adapters.driven.mongo_adapter import MongoAdapter
    from src.adapters.driven.mongo_shard_adapter import MongoShardAnalyticsAdapter
    from src.adapters.driven.mongo_shard_router import MongoShardRouter
    from src.adapters.driven.redis_shard_queue import RedisShardWriteQueue
    from src.adapters.driven.elastic_adapter import ElasticAdapter
    from src.adapters.driven.neo4j_adapter import Neo4jAdapter
    from src.adapters.driven.redis_adapter import RedisAdapter
    from src.adapters.driven.kafka_adapter import KafkaEventPublisherAdapter
    from src.services.failover_service import ShardFailoverService

    # socketTimeoutMS: якщо mongos «завис», запит не чекає вічно
    mongo_client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000, socketTimeoutMS=30000)
    retry("MongoDB (mongos)", lambda: mongo_client.admin.command("ping"))

    es = Elasticsearch(settings.elastic_url, request_timeout=30)
    check_optional("Elasticsearch", lambda: es.info(), strict)

    # без цих параметрів драйвер при недоступному Neo4j повторює запит ~30 с, і сторінка «висить»
    driver = GraphDatabase.driver(settings.neo4j_uri, auth=(settings.neo4j_user, settings.neo4j_password),
                                  connection_timeout=5, max_transaction_retry_time=5)
    check_optional("Neo4j", driver.verify_connectivity, strict)

    # без тайм-аутів запит до Redis, який не відповідає (контейнер на паузі, мережа), чекав би вічно,
    # і разом з ним «зависали» всі сторінки (розділ 18.2)
    redis_client = redis.Redis.from_url(settings.redis_url, decode_responses=True,
                                        socket_connect_timeout=0.5, socket_timeout=1.5)
    redis_ok = check_optional("Redis", redis_client.ping, strict=False)     # кеш не обов'язковий навіть для app-init

    publisher = None
    if with_publisher:
        publisher = retry("Kafka", lambda: KafkaEventPublisherAdapter.create(settings.kafka_servers))

    cache = RedisAdapter(redis_client, start_monitor=not strict)
    if not redis_ok:
        cache.mark_down("ping", ConnectionError("Redis недоступний під час старту"))
    shard_queue = RedisShardWriteQueue(redis_client, default_max_size=settings.queue_max_size, cache=cache)
    shard_router = MongoShardRouter(mongo_client, settings.mongo_db, start_monitor=monitor_shards and not strict)
    failover = ShardFailoverService(shard_router, shard_queue, publisher, cache, dump_dir=settings.dump_dir)

    return Container(
        settings=settings,
        mongo_client=mongo_client,
        repository=MongoAdapter(mongo_client, settings.mongo_db,
                                shard_router=shard_router, shard_queue=shard_queue, cache=cache),
        analytics_adapter=MongoShardAnalyticsAdapter(mongo_client, settings.mongo_db,
                                                     shard_router=shard_router, shard_queue=shard_queue, cache=cache),
        search=ElasticAdapter(es, replicas=settings.elastic_replicas),
        graph=Neo4jAdapter(driver),
        cache=cache,
        publisher=publisher,
        shard_router=shard_router,
        shard_queue=shard_queue,
        failover_service=failover,
    )


def start_queue_drainer(container: Container, period: float = 2.0) -> None:
    """Фоновий потік: щойно відключений шард повертається в роботу, автоматично дозаписує його чергу."""
    if not container.failover_service or not container.shard_router or not container.shard_router.is_sharded:
        return

    failover = container.failover_service
    wake = threading.Event()
    container.shard_router.add_recovery_callback(lambda _shard: wake.set())

    def loop():
        while True:
            try:
                failover.drain_recovered_shards()
            except Exception:  # noqa: BLE001
                log.exception("Помилка фонового дозапису черги шардів")
            wake.wait(period)
            wake.clear()

    threading.Thread(target=loop, name="shard-queue-drainer", daemon=True).start()


def build_controller(c: Container):
    from src.services.command_service import GameCommandService
    from src.services.query_service import GameQueryService
    from src.services.analytics_service import ShardAnalyticsService, MonitoringService
    from src.adapters.driving.api_controller import GameAPIController

    commands = GameCommandService(c.repository, c.publisher, c.cache)
    queries = GameQueryService(c.cache, c.search, c.graph, c.repository, shard_info=c.analytics_adapter)
    monitoring = MonitoringService(c.cache, c.repository, failover_port=c.failover_service)
    return GameAPIController(
        command_port=commands, update_port=commands, delete_port=commands,
        list_port=queries, details_port=queries, search_port=queries, filter_port=queries,
        analytics_port=ShardAnalyticsService(c.analytics_adapter),
        monitoring_port=monitoring, config_port=monitoring,
        failover_port=c.failover_service,
    )
