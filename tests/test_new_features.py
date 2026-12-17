"""Тести для доробок: стемінг, підсвічування, останні запити, 409, лічильник id, недоступний Redis,
повзунок швидкості, фонове читання, налаштування з UI, логи."""
import csv
import random

import fakeredis
import pytest
import redis
from fastapi.testclient import TestClient

from src.adapters.driven.elastic_adapter import make_snippet
from src.adapters.driven.redis_adapter import RedisAdapter
from src.adapters.driving import dataset_loader
from src.adapters.driving.api_controller import GameAPIController
from src.adapters.driving.background_reader import BackgroundReader
from src.adapters.driving.dataset_loader import DatasetLoader
from src.adapters.driving.kafka_consumer import KafkaSyncConsumer
from src.adapters.driving.web.app import create_app
from src.adapters.driving.web.log_reader import LogReader
from src.domain.services import QueryNormalizer
from src.ports.dtos import GameCreateCommandDTO
from src.ports.outbound import DuplicateGameError
from src.services.analytics_service import MonitoringService
from tests.fakes import FakeSearch


# ---------------------------------------------------------------- нормалізація і пошук
def test_normalizer_handles_word_forms():
    assert QueryNormalizer.normalize("Shooting games") == QueryNormalizer.normalize("shoot GAME")
    assert QueryNormalizer.normalize("space shooters") == QueryNormalizer.normalize("Shooter Space")


class SnippetSearch(FakeSearch):
    """Фейковий пошук, який, як Elasticsearch, повертає фрагменти з <mark>."""

    def search_with_snippets(self, text_query, limit=50):
        return [(i, f"... <mark>{text_query}</mark> ...") for i in self.search_by_text(text_query, limit)]


def test_search_returns_and_caches_snippets(system):
    qry = system["qry"]
    qry.search = SnippetSearch()
    qry.search.index_games(system["repo"].find_by_ids([1117, 81506]))
    first = qry.search_games("space shooter")
    second = qry.search_games("Shooter SPACE")
    assert (first.source, second.source) == ("elasticsearch", "redis")
    assert first.snippets[1117] == second.snippets[1117] == "... <mark>space shooter</mark> ..."


def test_make_snippet_prefers_description():
    assert make_snippet({"name": ["<mark>Doom</mark>"], "detailed_description": ["a", "b", "c"]}) == "a … b"
    assert make_snippet({"name": ["<mark>Doom</mark>"]}) == "<mark>Doom</mark>"


def test_recent_searches_only_from_users(system):
    qry = system["qry"]
    qry.search_games("space shooter")
    qry.search_games("no such words here")
    qry.search_games("space", remember=False)               # так шукає load-reader
    recent = system["cache"].get_list("search:recent")
    assert [(r["query"], r["status"]) for r in recent] == [("no such words here", "Пусто"),
                                                           ("space shooter", "Знайдено")]


# ---------------------------------------------------------------- запис
def _command(**kwargs):
    data = dict(name="Dup", price=1, min_age=0, release_date="", short_description="", detailed_description="",
                engine="")
    data.update(kwargs)
    return GameCreateCommandDTO(**data)


def test_duplicate_id_gives_conflict(system):
    with pytest.raises(DuplicateGameError):
        system["cmd"].ingest_game(_command(game_id=1117))
    controller = GameAPIController(command_port=system["cmd"], update_port=system["cmd"], delete_port=system["cmd"],
                                   list_port=system["qry"], details_port=system["qry"], search_port=system["qry"],
                                   filter_port=system["qry"])
    client = TestClient(create_app(controller))
    response = client.post("/api/games", json=dict(_command(game_id=1117).__dict__))
    assert response.status_code == 409


def test_next_game_id_uses_atomic_counter(system):
    first, second = system["repo"].next_game_id(), system["repo"].next_game_id()
    assert (first, second) == (192663, 192664)                 # 192662 - найбільший id у тестових даних
    assert system["client"]["steam"]["counters"].find_one({"_id": "game_id"})["value"] == 192664


def test_sync_clears_facets_cache(system):
    system["qry"].get_facets()
    assert system["cache"].get_json("facets:catalog") is not None
    system["sync"].sync_games([1117])
    assert system["cache"].get_json("facets:catalog") is None


def test_empty_search_is_not_cached_and_newly_added_game_is_found(system):
    qry = system["qry"]
    before = qry.search_games("Test")
    assert before.items == [] and before.source == "elasticsearch"
    assert system["cache"].get_search_cache("test") is None

    new_id = system["cmd"].ingest_game(_command(name="Test", detailed_description="Brand new test game"))
    system["sync"].sync_games([new_id])

    after = qry.search_games("Test")
    assert [g.game_id for g in after.items] == [new_id] and after.source == "elasticsearch"
    assert qry.search_games("Test").source == "redis"


def test_sync_invalidates_search_and_filter_caches(system):
    qry = system["qry"]
    assert qry.search_games("space shooter").source == "elasticsearch"
    assert qry.search_games("space shooter").source == "redis"
    assert qry.filter_by_relations("Wii U", "Jacob Davis").source == "neo4j"
    assert qry.filter_by_relations("Wii U", "Jacob Davis").source == "redis"
    assert qry.filter_by_studio_and_engine("dReal", "Unity").source == "neo4j"
    assert qry.filter_by_studio_and_engine("dReal", "Unity").source == "redis"

    new_id = system["cmd"].ingest_game(_command(
        name="Space Shooter New", engine="Unity", platforms=["Wii U"],
        designers=["Jacob Davis"], publishers=["dReal"],
    ))
    system["sync"].sync_games([new_id])

    search_after = qry.search_games("space shooter")
    rel_after = qry.filter_by_relations("Wii U", "Jacob Davis")
    studio_after = qry.filter_by_studio_and_engine("dReal", "Unity")
    assert search_after.source == "elasticsearch" and new_id in [g.game_id for g in search_after.items]
    assert rel_after.source == "neo4j" and new_id in [g.game_id for g in rel_after.items]
    assert studio_after.source == "neo4j" and new_id in [g.game_id for g in studio_after.items]

    # повторно прогріваємо кеш і перевіряємо інвалідацію при видаленні
    assert qry.search_games("space shooter").source == "redis"
    assert system["cmd"].delete_game(new_id) is True
    system["sync"].remove_games([new_id])
    after_delete = qry.search_games("space shooter")
    assert after_delete.source == "elasticsearch" and new_id not in [g.game_id for g in after_delete.items]


# ---------------------------------------------------------------- Redis
def test_redis_adapter_survives_unavailable_redis():
    cache = RedisAdapter(redis.Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.2))
    assert cache.get_search_cache("x") is None
    cache.set_search_cache("x", [[1, ""]], ttl=10)
    assert cache.delete_by_prefix("search:query:") == 0
    assert cache.increment("stats:x") == 0 and cache.get_counters() == {} and cache.get_list("k") == []


def test_redis_delete_by_prefix_keeps_non_cache_keys():
    cache = RedisAdapter(fakeredis.FakeRedis(decode_responses=True))
    cache.set_search_cache("test", [[1, ""]], ttl=60)
    cache.set_search_cache("space", [[2, ""]], ttl=60)
    cache.set_filter_cache("PC", "Gabe", [1], ttl=60)
    cache.set_json("filter:studio:Valve:Source", [1], ttl=60)
    cache.push_to_list("search:recent", {"query": "test"}, max_len=20)
    cache.set_json("config:loader:rate", 500, ttl=None)
    cache.increment("stats:cache:hits")

    assert cache.delete_by_prefix("search:query:") == 2
    assert cache.delete_by_prefix("filter:") == 2
    assert cache.get_search_cache("test") is None and cache.get_search_cache("space") is None
    assert cache.get_filter_cache("PC", "Gabe") is None
    assert cache.get_json("filter:studio:Valve:Source") is None
    assert cache.get_list("search:recent") == [{"query": "test"}]
    assert cache.get_json("config:loader:rate") == 500
    assert cache.get_counters() == {"stats:cache:hits": 1}


def test_redis_recent_list_is_trimmed():
    cache = RedisAdapter(fakeredis.FakeRedis(decode_responses=True))
    for i in range(25):
        cache.push_to_list("search:recent", {"query": str(i)}, max_len=20)
    items = cache.get_list("search:recent")
    assert len(items) == 20 and items[0]["query"] == "24"


# ---------------------------------------------------------------- повзунок швидкості завантаження
def _csv(tmp_path, rows):
    path = tmp_path / "games.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["appID", "name", "price"])
        for i in range(rows):
            w.writerow([70000 + i, f"Game {i}", "1"])
    return str(path)


def test_loader_respects_rate(tmp_path, system, monkeypatch):
    sleeps = []
    monkeypatch.setattr(dataset_loader.time, "sleep", sleeps.append)
    batches = []
    original = system["cmd"].ingest_many
    system["cmd"].ingest_many = lambda batch: batches.append(len(batch)) or original(batch)
    loader = DatasetLoader(system["cmd"], batch_size=1000, get_rate=lambda: 3)
    report = loader.load(_csv(tmp_path, 7))
    assert batches == [3, 3, 1] and report.saved == 7
    assert sleeps and all(0 < s <= 1.0 for s in sleeps)        # 3 записи мають зайняти 1 с


def test_loader_pause_and_loop(tmp_path, system, monkeypatch):
    rates = iter([0, 0] + [100] * 10)                            # спочатку пауза, потім 100 записів/с
    monkeypatch.setattr(dataset_loader.time, "sleep", lambda s: None)
    loader = DatasetLoader(system["cmd"], get_rate=lambda: next(rates))
    report = loader.load(_csv(tmp_path, 2), limit=5, loop=True)   # файл з 2 рядків читається по колу
    assert report.processed == 5
    assert system["client"]["steam"]["games"].count_documents({"_id": {"$gte": 70000, "$lt": 70100}}) == 2


# ---------------------------------------------------------------- фонове читання
def test_background_reader_counts_and_repeats(system):
    random.seed(1)
    qry = system["qry"]
    reader = BackgroundReader(details=qry, catalog=qry, search=qry, relations=qry, cache=system["cache"],
                              get_rate=lambda: 200)
    for _ in range(3):
        reader.run_second(200)
    counters = system["cache"].counters
    assert counters["stats:reader:total"] == 600
    assert counters["stats:reader:repeated"] <= 0.25 * 600     # повторів близько 20 %
    assert "stats:reader:errors" not in counters
    assert system["cache"].get_list("search:recent") == []      # фонові запити не видно в «останніх запитах»


# ---------------------------------------------------------------- налаштування з UI і моніторинг
def test_config_from_ui(system):
    monitoring = MonitoringService(system["cache"], system["repo"])
    controller = GameAPIController(command_port=system["cmd"], update_port=system["cmd"], delete_port=system["cmd"],
                                   list_port=system["qry"], details_port=system["qry"], search_port=system["qry"],
                                   filter_port=system["qry"], monitoring_port=monitoring, config_port=monitoring)
    client = TestClient(create_app(controller))
    config = client.post("/api/config", json={"loader_rate": 99999, "reader_rate": 50,
                                              "log_level:web": "debug"}).json()
    assert (config["loader_rate"], config["reader_rate"], config["log_level:web"]) == (5000, 50, "DEBUG")
    assert system["cache"].get_json("config:loader:rate") == 5000
    assert client.post("/api/config", json={"log_level:web": "LOUD"}).status_code == 400
    data = client.get("/api/monitoring").json()
    assert data["documents_in_db"] == 5 and data["config"]["reader_rate"] == 50
    assert "loader_rate" in client.get("/monitoring").text


# ---------------------------------------------------------------- логи
def _write_logs(folder):
    (folder / "web.log").write_text(
        "2026-12-15 10:00:00,000 INFO web src.x Пошук 'space': Знайдено (2)\n"
        "2026-12-15 10:00:05,000 ERROR web src.x Помилка 500\n"
        "Traceback (most recent call last):\n", encoding="utf-8")
    (folder / "sync-worker.log").write_text(
        "2026-12-15 10:00:03,000 WARNING sync-worker src.y Elasticsearch ще не готовий\n", encoding="utf-8")


def test_log_reader_tail_search_and_follow(tmp_path):
    _write_logs(tmp_path)
    reader = LogReader(str(tmp_path))
    assert [e["service"] for e in reader.tail()] == ["web", "sync-worker", "web", "web"]
    found = reader.search(level="ERROR")
    assert len(found) == 2 and found[0]["text"].startswith(("Traceback", "2026"))   # traceback - разом з ERROR
    assert [e["level"] for e in reader.search(text="space")] == ["INFO"]
    assert reader.search(since="2026-12-15T10:00:04", service="web", level="INFO") == []
    follower = reader.follower()
    # newline="\r\n" - так рядки записує logging на Windows
    with open(tmp_path / "web.log", "a", encoding="utf-8", newline="\r\n") as f:
        f.write("2026-12-15 10:01:00,000 DEBUG web src.z новий рядок\n")
    assert [e["text"][-11:] for e in follower.read_new()] == ["новий рядок"]
    assert follower.read_new() == []


def test_logs_page_and_search_api(tmp_path, system):
    _write_logs(tmp_path)
    monitoring = MonitoringService(system["cache"])
    controller = GameAPIController(command_port=system["cmd"], update_port=system["cmd"], delete_port=system["cmd"],
                                   list_port=system["qry"], details_port=system["qry"], search_port=system["qry"],
                                   filter_port=system["qry"], monitoring_port=monitoring, config_port=monitoring)
    client = TestClient(create_app(controller, log_dir=str(tmp_path)))
    assert "/api/logs/stream" in client.get("/logs").text
    rows = client.get("/api/logs/search", params={"q": "ще не готовий"}).json()
    assert [r["service"] for r in rows] == ["sync-worker"]


# ---------------------------------------------------------------- sync-worker не втрачає пакет при помилці
class _Message:
    def __init__(self, offset, value):
        self.offset, self.value = offset, value


def test_kafka_consumer_retries_failed_batch(monkeypatch):
    class FakeConsumer:
        def __init__(self):
            self.seeks, self.commits = [], 0

        def poll(self, timeout_ms):
            return {"partition-0": [_Message(7, {"type": "game.upserted", "game_id": 1})]}

        def seek(self, partition, offset):
            self.seeks.append((partition, offset))

        def commit(self):
            self.commits += 1

    class FailingSync:
        def sync_games(self, ids):
            raise RuntimeError("Elasticsearch недоступний")

    consumer = KafkaSyncConsumer.__new__(KafkaSyncConsumer)
    consumer.sync_port, consumer.consumer = FailingSync(), FakeConsumer()

    def stop(_):
        raise InterruptedError

    monkeypatch.setattr("src.adapters.driving.kafka_consumer.time.sleep", stop)
    with pytest.raises(InterruptedError):
        consumer.run_forever()
    assert consumer.consumer.seeks == [("partition-0", 7)] and consumer.consumer.commits == 0


# ---------------------------------------------------------------- міграції (розділ 12)
def test_migration_copies_in_batches_and_is_repeatable(system, monkeypatch):
    import mongomock
    from src.adapters.driven.mongo_adapter import MongoAdapter
    from src.entrypoints import migrate

    monkeypatch.setattr(migrate, "BATCH", 2)                    # 5 ігор -> 3 пакети
    target = MongoAdapter(mongomock.MongoClient(), "steam_new", bind=False)
    assert migrate.copy_documents(system["repo"], target) == 5
    assert migrate.copy_documents(system["repo"], target) == 5   # повторний запуск без дублікатів
    assert target.count_all() == system["repo"].count_all() == 5


def test_schema_migration_fills_missing_fields():
    import importlib.util
    import mongomock
    path = "infra/migrations/001_fill_missing_fields.py"
    spec = importlib.util.spec_from_file_location("m001", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    db = mongomock.MongoClient()["steam"]
    db["games"].insert_one({"_id": 1, "name": "Old"})
    module.up(db)
    assert db["games"].find_one({"_id": 1})["platforms"] == []


# ---------------------------------------------------------------- другий фільтр Neo4j: студія + рушій
def test_filter_by_studio_and_engine(system):
    qry = system["qry"]
    first = qry.filter_by_studio_and_engine("dReal", "Unity")           # dReal - видавець FALLEN ANGELS
    assert [g.name for g in first.items] == ["FALLEN ANGELS"] and first.source == "neo4j"
    assert qry.filter_by_studio_and_engine(" dReal ", "Unity").source == "redis"   # той самий ключ кешу
    assert qry.filter_by_studio_and_engine("dReal", "Godot").items == []
    controller = GameAPIController(command_port=system["cmd"], update_port=system["cmd"], delete_port=system["cmd"],
                                   list_port=system["qry"], details_port=system["qry"], search_port=system["qry"],
                                   filter_port=system["qry"])
    client = TestClient(create_app(controller))
    page = client.get("/filter", params={"studio": "Ropeat Team", "engine": "Giants Engine"}).text
    assert "Patterna Environmental" in page and "Ігри студії на рушії" in page
    assert client.get("/api/filter/studio", params={"studio": "dReal", "engine": "Unity"}).status_code == 200
    # Розрізнення ролей DEVELOPED_BY / PUBLISHED_BY
    pub_only = client.get("/api/filter/studio", params={"studio": "dReal", "engine": "Unity", "role": "publisher"}).json()
    dev_only = client.get("/api/filter/studio", params={"studio": "dReal", "engine": "Unity", "role": "developer"}).json()
    assert [g["name"] for g in pub_only["items"]] == ["FALLEN ANGELS"]
    assert dev_only["items"] == []
    assert client.get("/api/filter/studio", params={"studio": "dReal", "engine": "Unity", "role": "bad"}).status_code == 400


def test_filter_by_genre_relations(system):
    qry = system["qry"]
    first = qry.filter_by_genre("Action", platform_name="PC", developer_name="Ropeat Team", publisher_name="dReal")
    assert [g.name for g in first.items] == ["Emily Wants To Play"] and first.source == "neo4j"
    assert qry.filter_by_genre("Action", platform_name="PC", developer_name="Ropeat Team",
                               publisher_name="dReal").source == "redis"
    controller = GameAPIController(command_port=system["cmd"], update_port=system["cmd"], delete_port=system["cmd"],
                                   list_port=qry, details_port=qry, search_port=qry, filter_port=qry)
    client = TestClient(create_app(controller))
    html = client.get("/filter", params={"genre": "Sci-Fi", "genre_platform": "Wii U",
                                         "developer": "Spell Helix", "publisher": "dReal"}).text
    assert "FALLEN ANGELS" in html and "HAS_GENRE" in html
    api = client.get("/api/filter/genre", params={"genre": "Sports", "platform": "PS5"})
    assert api.status_code == 200 and [g["name"] for g in api.json()["items"]] == ["Rebound VR"]


# ---------------------------------------------------------------- Elasticsearch зупинено: сторінка пошуку без 500
class DownSearch(FakeSearch):
    def search_with_snippets(self, text_query, limit=50):
        from src.ports.outbound import SearchUnavailableError
        raise SearchUnavailableError("Elasticsearch недоступний (ConnectionError)")

    def autocomplete(self, prefix, limit=8):
        from src.ports.outbound import SearchUnavailableError
        raise SearchUnavailableError("Elasticsearch недоступний (ConnectionError)")


def test_search_page_when_elasticsearch_is_down(system):
    qry = system["qry"]
    qry.search_games("space shooter")                     # цей результат потрапив у кеш, поки ES працював
    qry.search = DownSearch()
    controller = GameAPIController(command_port=system["cmd"], update_port=system["cmd"], delete_port=system["cmd"],
                                   list_port=qry, details_port=qry, search_port=qry, filter_port=qry)
    client = TestClient(create_app(controller))
    page = client.get("/search", params={"q": "offlinemarker"})
    assert page.status_code == 503 and "Пошук тимчасово недоступний" in page.text and 'name="q"' in page.text
    assert client.get("/api/search", params={"q": "offlinemarker"}).status_code == 503
    assert client.get("/api/autocomplete", params={"prefix": "spa"}).json() == []
    cached = client.get("/api/search", params={"q": "shooter space"})          # з кешу Redis - працює
    assert cached.status_code == 200 and cached.json()["source"] == "redis"
    statuses = [r["status"] for r in system["cache"].get_list("search:recent")]
    assert statuses[:3] == ["Знайдено", "Пошук недоступний", "Пошук недоступний"]
