"""Тести відмовостійкості: що відбувається, коли зупинено або «зависло» одне зі сховищ (розділ 18.2)."""
import socket
import threading
import time

import fakeredis
import pytest
import redis
from fastapi.testclient import TestClient

from src.adapters.driven import redis_adapter
from src.adapters.driven.kafka_adapter import KafkaEventPublisherAdapter
from src.adapters.driven.mongo_adapter import MongoAdapter
from src.adapters.driven.mongo_shard_adapter import MongoShardAnalyticsAdapter
from src.adapters.driven.redis_adapter import RedisAdapter
from src.adapters.driven.redis_shard_queue import RedisShardWriteQueue
from src.adapters.driving import dataset_loader
from src.adapters.driving.api_controller import GameAPIController
from src.adapters.driving.background_reader import BackgroundReader
from src.adapters.driving.dataset_loader import DatasetLoader
from src.adapters.driving.kafka_consumer import KafkaSyncConsumer, parse_event, split_events
from src.adapters.driving.web.app import create_app
from src.ports.dtos import GameCreateCommandDTO
from src.services.analytics_service import MonitoringService, ShardAnalyticsService
from src.services.failover_service import ShardFailoverService
from src.services.query_service import GameQueryService
from tests.fakes import FakeGraph


def make_client(system, cache=None, graph=None):
    qry = system["qry"] if cache is None and graph is None else GameQueryService(
        cache or system["cache"], system["search"], graph or system["graph"], system["repo"])
    monitoring = MonitoringService(cache or system["cache"], system["repo"])
    controller = GameAPIController(command_port=system["cmd"], update_port=system["cmd"], delete_port=system["cmd"],
                                   list_port=qry, details_port=qry, search_port=qry, filter_port=qry,
                                   monitoring_port=monitoring, config_port=monitoring)
    # raise_server_exceptions=False - як справжній сервер: помилка перетворюється на відповідь, а не на виняток
    return TestClient(create_app(controller), raise_server_exceptions=False)


# ---------------------------------------------------------------- Redis «завис» (контейнер на паузі)
@pytest.fixture
def frozen_redis():
    """TCP-сервер, який приймає з'єднання і нічого не відповідає - так поводиться Redis після docker pause."""
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(16)
    accepted = []

    def accept_loop():
        for _ in range(16):
            try:
                conn, _ = server.accept()
                accepted.append(conn)
            except OSError:
                break

    thread = threading.Thread(target=accept_loop, daemon=True)
    thread.start()
    yield server.getsockname()[1]
    server.close()
    thread.join(timeout=1.0)
    for conn in accepted:
        conn.close()


def test_frozen_redis_does_not_hang_pages(system, frozen_redis):
    cache = RedisAdapter(redis.Redis(port=frozen_redis, socket_connect_timeout=0.3, socket_timeout=0.3))
    client = make_client(system, cache=cache)
    started = time.monotonic()
    for url in ["/games", "/search?q=space", "/monitoring", "/api/config", "/filter?designer=X&platform=PC"]:
        assert client.get(url).status_code == 200
    # тайм-аут чекається один раз, далі Redis RETRY_AFTER секунд не опитується (раніше - вічне очікування)
    assert time.monotonic() - started < 2


def test_redis_is_used_again_after_pause(monkeypatch):
    cache = RedisAdapter(redis.Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2))
    assert cache.get_json("k") is None and cache.down_until > time.monotonic()
    cache.r = fakeredis.FakeRedis(decode_responses=True)          # Redis знову запустили
    cache.set_json("k", 1, ttl=None)
    assert cache.get_json("k") is None                            # ще пауза після збою
    monkeypatch.setattr(redis_adapter.time, "monotonic", lambda: cache.down_until + 1)
    cache.set_json("k", 1, ttl=None)
    assert cache.get_json("k") == 1                               # пауза минула - кеш працює


def test_config_is_not_silently_lost_when_redis_is_down(system):
    cache = RedisAdapter(redis.Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2))
    response = make_client(system, cache=cache).post("/api/config", json={"loader_rate": 300})
    assert response.status_code == 503 and "Redis недоступний" in response.json()["detail"]


def test_loader_keeps_last_rate_when_redis_disconnects(system, tmp_path, monkeypatch):
    cache = RedisAdapter(fakeredis.FakeRedis(decode_responses=True))
    loader = DatasetLoader(system["cmd"], get_rate=lambda: cache.get_json("config:loader:rate"), default_rate=500)
    assert loader.current_rate() == 500                           # поки повзунок не задано - default_rate

    cache.set_json("config:loader:rate", 0, ttl=None)             # користувач скрутив повзунок до 0 (пауза)
    assert loader.current_rate() == 0

    cache.r = redis.Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2)   # відключили Redis
    assert loader.current_rate() == 0                             # пауза лишається, на 500 не скидається

    # перевірка реального циклу load(): поки Redis вимкнено, рядки не завантажуються
    path = tmp_path / "games.csv"
    path.write_text("game_id,name,price,required_age,release_date\n71001,A,1,0,\n", encoding="utf-8")
    pauses = 0

    def on_sleep(_):
        nonlocal pauses
        pauses += 1
        if pauses == 2:
            assert system["repo"].find_by_id(71001) is None       # під час паузи без Redis нічого не записано
            cache.r = fakeredis.FakeRedis(decode_responses=True)  # Redis повернувся, повзунок зрушили до 120
            cache.down_until = 0.0
            cache.set_json("config:loader:rate", 120, ttl=None)

    monkeypatch.setattr(dataset_loader.time, "sleep", on_sleep)
    report = loader.load(str(path))
    assert pauses >= 2 and report.saved == 1 and loader.current_rate() == 120

    # якщо Redis знову зникне при ненульовій швидкості, вона також зберігається (не 500)
    cache.r = redis.Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2)
    assert loader.current_rate() == 120


def test_background_reader_keeps_last_rate_when_redis_disconnects(system):
    cache = RedisAdapter(fakeredis.FakeRedis(decode_responses=True))
    qry = system["qry"]
    reader = BackgroundReader(details=qry, catalog=qry, search=qry, relations=qry, cache=cache,
                              get_rate=lambda: cache.get_json("config:reader:rate"))
    assert reader.current_rate() == 0
    cache.set_json("config:reader:rate", 150, ttl=None)
    assert reader.current_rate() == 150
    cache.r = redis.Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2)
    assert reader.current_rate() == 150


def test_monitoring_keeps_last_config_when_redis_disconnects(system):
    cache = RedisAdapter(fakeredis.FakeRedis(decode_responses=True))
    client = make_client(system, cache=cache)
    assert client.post("/api/config", json={"loader_rate": 0, "reader_rate": 40,
                                            "log_level:web": "DEBUG"}).status_code == 200
    cache.r = redis.Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2)
    config = client.get("/api/config").json()
    assert (config["loader_rate"], config["reader_rate"], config["log_level:web"]) == (0, 40, "DEBUG")
    assert 'id="loader_rate" min="0" max="5000" step="10" value="0"' in client.get("/monitoring").text
    assert client.post("/api/config", json={"loader_rate": 300}).status_code == 503


def test_frozen_redis_does_not_slow_down_sharded_ui_and_queues(system, frozen_redis, tmp_path):
    """Навіть при «завислому» Redis усі сторінки UI, /shards, /api/shards/queues і /monitoring
    відповідають миттєво, а не зависають на десятках послідовних тайм-аутів черги шардів."""
    import mongomock
    from tests.test_shard_failover import MockShardedRouter, _three_shard_chunks

    shards = {
        "rs-shard1": mongomock.MongoClient(),
        "rs-shard2": mongomock.MongoClient(),
        "rs-shard3": mongomock.MongoClient(),
    }
    router = MockShardedRouter(shards, _three_shard_chunks())
    raw_redis = redis.Redis(port=frozen_redis, socket_connect_timeout=0.2, socket_timeout=0.2)
    cache = RedisAdapter(raw_redis)
    queue = RedisShardWriteQueue(raw_redis, default_max_size=5000, cache=cache)
    repo = MongoAdapter(system["client"], "steam", bind=False, shard_router=router, shard_queue=queue, cache=cache)
    analytics_adapter = MongoShardAnalyticsAdapter(
        system["client"], "steam", shard_clients=shards, shard_router=router, shard_queue=queue, cache=cache,
    )
    failover = ShardFailoverService(router, queue, system["publisher"], cache, dump_dir=str(tmp_path / "dumps"))
    qry = GameQueryService(cache, system["search"], system["graph"], repo, shard_info=analytics_adapter)
    monitoring = MonitoringService(cache, repo, failover_port=failover)
    controller = GameAPIController(
        command_port=system["cmd"], update_port=system["cmd"], delete_port=system["cmd"],
        list_port=qry, details_port=qry, search_port=qry, filter_port=qry,
        analytics_port=ShardAnalyticsService(analytics_adapter),
        monitoring_port=monitoring, config_port=monitoring, failover_port=failover,
    )
    client = TestClient(create_app(controller), raise_server_exceptions=False)

    started = time.monotonic()
    for url in [
        "/games", "/games/1117", "/search?q=space", "/filter?designer=X&platform=PC",
        "/shards", "/api/shards/live", "/api/shards/queues", "/analytics",
        "/monitoring", "/api/monitoring", "/logs", "/api/config",
    ]:
        assert client.get(url).status_code == 200, f"Несподіваний статус для {url}"
    # Раніше один тільки /api/shards/queues робив 14 викликів Redis без circuit breaker (14 * timeout)!
    assert time.monotonic() - started < 1.5

    # Адміністративна дія над чергою Redis має миттєво повернути 503, а не чекати 3 с у _acquire_with_wait
    t0 = time.monotonic()
    resp = client.post("/api/shards/rs-shard1/queue/clear")
    assert resp.status_code == 503 and "Redis недоступний" in resp.json()["detail"]
    assert time.monotonic() - t0 < 0.5


def test_background_redis_monitor_recovers_without_blocking_requests():
    raw_down = redis.Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.1, socket_timeout=0.1)
    cache = RedisAdapter(raw_down, start_monitor=True, monitor_interval=0.05)
    queue = RedisShardWriteQueue(raw_down, cache=cache)
    try:
        cache.mark_down("ping", ConnectionError("down"))
        assert cache.is_down() and not queue.is_available()
        # Поки Redis лежить, жоден запит не блокується
        t0 = time.monotonic()
        for _ in range(20):
            assert cache.get_json("k") is None
            assert queue.size("rs-shard1") == 0
        assert time.monotonic() - t0 < 0.1

        # Redis повернувся — фоновий монітор сам знімає блокування
        fake = fakeredis.FakeRedis(decode_responses=True)
        cache.r = fake
        queue.r = fake
        deadline = time.monotonic() + 2.0
        while cache.is_down() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert not cache.is_down() and queue.is_available()
        cache.set_json("k", 42, ttl=None)
        assert cache.get_json("k") == 42
    finally:
        cache.stop_monitoring()


# ---------------------------------------------------------------- Neo4j / MongoDB недоступні
class ServiceUnavailable(Exception):
    """Такий самий клас, як neo4j.exceptions.ServiceUnavailable (перевіряється назва і модуль)."""


ServiceUnavailable.__module__ = "neo4j.exceptions"


class DownGraph(FakeGraph):
    def find_games_by_platform_and_designer(self, platform, designer, limit=100):
        raise ServiceUnavailable("Couldn't connect to neo4j:7687")


def test_neo4j_down_gives_readable_503_page(system):
    client = make_client(system, graph=DownGraph())
    page = client.get("/filter", params={"designer": "X", "platform": "PC"})
    assert page.status_code == 503 and "Neo4j тимчасово недоступний" in page.text
    assert client.get("/api/filter", params={"designer": "X", "platform": "PC"}).status_code == 503
    assert client.get("/games").status_code == 200                # каталог з MongoDB працює


def test_unknown_error_gives_readable_500_page(system, monkeypatch):
    client = make_client(system)
    monkeypatch.setattr(system["qry"], "list_games", lambda f: 1 / 0)
    page = client.get("/games")
    assert page.status_code == 500 and "ZeroDivisionError" in page.text


# ---------------------------------------------------------------- неправильні запити до API: 400, а не 500
@pytest.mark.parametrize("body", [{"name": "X", "foo": 1}, {"name": "X"}, [1, 2],
                                  {"name": "X", "price": 1, "min_age": 0, "release_date": "", "short_description": "",
                                   "detailed_description": "", "engine": "", "genres": "Action"}])
def test_bad_api_body_gives_400(system, body):
    client = make_client(system)
    assert client.post("/api/games", json=body).status_code == 400
    assert client.post("/api/config", json=[1]).status_code == 400


def test_update_of_missing_game_is_404(system):
    client = make_client(system)
    body = dict(name="X", price=1, min_age=0, release_date="", short_description="", detailed_description="",
                engine="")
    assert client.put("/api/games/999999", json=body).status_code == 404
    assert client.put("/api/games/1117", json=body).status_code == 200


# ---------------------------------------------------------------- Kafka недоступна
def test_publisher_does_not_block_every_event_when_kafka_is_down():
    class DownProducer:
        sends = 0

        def send(self, *args, **kwargs):
            DownProducer.sends += 1
            raise TimeoutError("Failed to update metadata after 5.0 secs")   # KafkaTimeoutError

        def flush(self, timeout=None):
            raise AssertionError("flush не має чекати недоступний брокер")

    publisher = KafkaEventPublisherAdapter(DownProducer())
    for game_id in range(1000):
        publisher.publish_game_created_event(game_id)
    publisher.flush()
    assert DownProducer.sends == 1            # раніше кожна з 1000 подій чекала б 5 с


def test_malformed_kafka_messages_are_skipped():
    events = [parse_event(b'{"type": "game.upserted", "game_id": 5}'), parse_event(b"hello"), {"game_id": 1}, None]
    assert split_events(events) == ([5], [])


def test_commit_failure_does_not_stop_sync_worker(monkeypatch):
    class Message:
        value, offset = {"type": "game.upserted", "game_id": 1}, 0

    class FakeConsumer:
        polls = 0

        def poll(self, timeout_ms):
            FakeConsumer.polls += 1
            if FakeConsumer.polls > 2:
                raise InterruptedError
            return {"partition-0": [Message()]}

        def commit(self):
            raise RuntimeError("CommitFailedError: group rebalanced")

    class Sync:
        def sync_games(self, ids):
            return len(ids)

        def remove_games(self, ids):
            return 0

    consumer = KafkaSyncConsumer.__new__(KafkaSyncConsumer)
    consumer.sync_port, consumer.consumer = Sync(), FakeConsumer()
    with pytest.raises(InterruptedError):
        consumer.run_forever()
    assert FakeConsumer.polls == 3            # після збою commit worker читає далі, а не падає


# ---------------------------------------------------------------- MongoDB: вибори нового Primary під час завантаження
def test_loader_retries_batch_while_primary_is_elected(system, tmp_path, monkeypatch):
    path = tmp_path / "games.csv"
    path.write_text("game_id,name,price,required_age,release_date\n70001,A,1,0,\n70002,B,1,0,\n", encoding="utf-8")
    calls = []
    real = system["cmd"].ingest_many

    def flaky(batch):
        calls.append(len(batch))
        if len(calls) == 1:
            raise ConnectionError("AutoReconnect: not primary")
        return real(batch)

    monkeypatch.setattr(system["cmd"], "ingest_many", flaky)
    monkeypatch.setattr(dataset_loader.time, "sleep", lambda s: None)
    report = DatasetLoader(system["cmd"]).load(str(path))
    assert calls == [2, 2] and report.saved == 2
    assert system["repo"].find_by_id(70002) is not None


def test_dto_still_requires_fields():
    with pytest.raises(TypeError):
        GameCreateCommandDTO(name="X")
