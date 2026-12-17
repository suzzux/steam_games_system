"""Тести відмовостійкості шардованого запису (відключення 1 з 3 шардів, черга, автодозапис і переповнення)."""
from pathlib import Path
from typing import Dict, List

import fakeredis
import mongomock
import pytest
from bson import json_util
from fastapi.testclient import TestClient
from pymongo import ReplaceOne
from pymongo.errors import BulkWriteError

from src.adapters.driven.mongo_adapter import MongoAdapter
from src.adapters.driven.mongo_shard_adapter import MongoShardAnalyticsAdapter
from src.adapters.driven.mongo_shard_router import (
    MAX_INT64_SENTINEL,
    MIN_INT64_SENTINEL,
    MongoShardRouter,
    extract_unavailable_shard,
    is_shard_unavailable_error,
    mongo_hashed_int64,
)
from src.adapters.driven.redis_adapter import RedisAdapter
from src.adapters.driven.redis_shard_queue import RedisShardWriteQueue
from src.adapters.driving.api_controller import GameAPIController
from src.adapters.driving.dataset_loader import DatasetLoader
from src.adapters.driving.web.app import create_app
from src.ports.dtos import GameCreateCommandDTO
from src.services.analytics_service import MonitoringService, ShardAnalyticsService
from src.services.command_service import GameCommandService
from src.services.failover_service import ShardFailoverService
from src.services.query_service import GameQueryService
from src.services.sync_service import GameSyncService
from tests.fakes import FakeGraph, FakePublisher, FakeSearch


class MockShardedRouter(MongoShardRouter):
    """Тестовий маршрутизатор із 3 окремими mongomock-шардами, який імітує поведінку mongos."""

    def __init__(self, shard_clients: Dict[str, mongomock.MongoClient], chunks):
        # router-клієнт тут лише запасний, бо write_to_shard пише в конкретний шард із shard_clients
        super().__init__(
            router_client=mongomock.MongoClient(),
            db_name="steam",
            collection="games",
            shard_clients=shard_clients,
            chunks=chunks,
            start_monitor=False,
        )

    def write_to_shard(self, shard: str, docs: List[dict]) -> int:
        if not self.is_shard_healthy(shard):
            raise BulkWriteError({
                "writeErrors": [{
                    "index": 0,
                    "code": 133,
                    "errmsg": (
                        f"Write results unavailable from failing to target a host in the shard {shard} "
                        f":: caused by :: Could not find host matching read preference "
                        f'{{ mode: "primary" }} for set {shard}'
                    ),
                }],
            })
        coll = self._shard_clients[shard][self.db_name][self.collection]
        ops = [ReplaceOne({"_id": int(d["_id"])}, d, upsert=True) for d in docs]
        res = coll.bulk_write(ops, ordered=False)
        return int(res.upserted_count + res.matched_count)


def _three_shard_chunks():
    """Три рівні хеш-діапазони int64 для rs-shard1, rs-shard2, rs-shard3."""
    step = (1 << 64) // 3
    lo = -(1 << 63)
    b1 = lo + step
    b2 = lo + 2 * step
    return [
        (MIN_INT64_SENTINEL, b1, "rs-shard1"),
        (b1, b2, "rs-shard2"),
        (b2, MAX_INT64_SENTINEL, "rs-shard3"),
    ]


def _make_cmd(game_id: int) -> GameCreateCommandDTO:
    return GameCreateCommandDTO(
        game_id=game_id,
        name=f"Game #{game_id}",
        price=9.99,
        min_age=0,
        release_date="2025-06-15",
        short_description="short",
        detailed_description="detailed",
        engine="Godot",
        genres=["Indie"],
        platforms=["PC"],
    )


@pytest.fixture
def sharded_env(tmp_path):
    """Повноцінне тестове середовище з 3 шардами, Redis-чергою, сервісами та HTTP-клієнтом."""
    shards = {
        "rs-shard1": mongomock.MongoClient(),
        "rs-shard2": mongomock.MongoClient(),
        "rs-shard3": mongomock.MongoClient(),
    }
    router = MockShardedRouter(shards, _three_shard_chunks())
    fake_redis = fakeredis.FakeRedis(decode_responses=True)
    cache = RedisAdapter(fake_redis)
    queue = RedisShardWriteQueue(fake_redis, default_max_size=5000)
    publisher = FakePublisher()
    search, graph = FakeSearch(), FakeGraph()

    repo = MongoAdapter(router.router, "steam", shard_router=router, shard_queue=queue, cache=cache)
    analytics_adapter = MongoShardAnalyticsAdapter(
        router.router, "steam", shard_clients=shards, shard_router=router, shard_queue=queue, cache=cache,
    )
    cmd = GameCommandService(repo, publisher, cache)
    qry = GameQueryService(cache, search, graph, repo, shard_info=analytics_adapter)
    sync = GameSyncService(repo, search, graph, cache)
    failover = ShardFailoverService(router, queue, publisher, cache, dump_dir=str(tmp_path / "dumps"))
    monitoring = MonitoringService(cache, repo, failover_port=failover)
    controller = GameAPIController(
        command_port=cmd, update_port=cmd, delete_port=cmd,
        list_port=qry, details_port=qry, search_port=qry, filter_port=qry,
        analytics_port=ShardAnalyticsService(analytics_adapter),
        monitoring_port=monitoring, config_port=monitoring, failover_port=failover,
    )
    client = TestClient(create_app(controller), raise_server_exceptions=False)
    return dict(
        shards=shards, router=router, cache=cache, queue=queue, publisher=publisher,
        search=search, graph=graph, repo=repo, analytics=analytics_adapter,
        cmd=cmd, qry=qry, sync=sync, failover=failover, monitoring=monitoring,
        client=client, dump_dir=tmp_path / "dumps",
    )


def _ids_for_shard(router: MongoShardRouter, target: str, count: int, start: int = 10000) -> List[int]:
    ids = []
    gid = start
    while len(ids) < count:
        if router.shard_for_id(gid) == target:
            ids.append(gid)
        gid += 1
    return ids


# ---------------------------------------------------------------- 1. Хешування та парсинг помилок
def test_mongo_hashed_int64_distributes_evenly():
    router = MockShardedRouter(
        {f"rs-shard{i}": mongomock.MongoClient() for i in (1, 2, 3)},
        _three_shard_chunks(),
    )
    counts = {"rs-shard1": 0, "rs-shard2": 0, "rs-shard3": 0}
    for gid in range(1, 301):
        h = mongo_hashed_int64(gid)
        assert -(1 << 63) <= h < (1 << 63)
        counts[router.shard_for_id(gid)] += 1
    # Усі 3 шарди отримують приблизно по третині ключів
    assert all(70 <= c <= 130 for c in counts.values())


def test_parse_mongodb_code_133_error():
    bwe = BulkWriteError({
        "writeErrors": [{
            "index": 12,
            "code": 133,
            "errmsg": (
                "Write results unavailable from failing to target a host in the shard rs-shard1 "
                ':: caused by :: Could not find host matching read preference { mode: "primary" } for set rs-shard1'
            ),
        }],
    })
    assert is_shard_unavailable_error(bwe) is True
    assert extract_unavailable_shard(bwe) == "rs-shard1"

    wce = BulkWriteError({
        "writeErrors": [],
        "writeConcernErrors": [{"code": 64, "errmsg": "waiting for replication timed out on shard rs-shard2"}],
    })
    assert is_shard_unavailable_error(wce) is True
    assert extract_unavailable_shard(wce) == "rs-shard2"

    from mongoengine.errors import OperationError
    orm_err = OperationError('Could not save document (Could not find host matching read preference for set rs-shard3)')
    assert is_shard_unavailable_error(orm_err) is True
    assert extract_unavailable_shard(orm_err) == "rs-shard3"


# ---------------------------------------------------------------- 2. Відключення 1 шарду -> 2 пишуть як раніше, 3-й у черзі, потім дозапис
def test_disconnect_one_shard_keeps_two_writing_and_drains_on_recovery(sharded_env):
    env = sharded_env
    router, shards, cmd, queue, failover = env["router"], env["shards"], env["cmd"], env["queue"], env["failover"]

    # Пакет 1: усі 3 шарди працюють — по 10 ігор на кожен шард
    s1_b1 = _ids_for_shard(router, "rs-shard1", 10, start=1000)
    s2_b1 = _ids_for_shard(router, "rs-shard2", 10, start=1000)
    s3_b1 = _ids_for_shard(router, "rs-shard3", 10, start=1000)
    rep1 = cmd.ingest_many([_make_cmd(i) for i in s1_b1 + s2_b1 + s3_b1])
    assert (rep1.saved, rep1.queued, rep1.dropped) == (30, 0, 0)
    assert shards["rs-shard1"]["steam"]["games"].count_documents({}) == 10
    assert shards["rs-shard2"]["steam"]["games"].count_documents({}) == 10
    assert shards["rs-shard3"]["steam"]["games"].count_documents({}) == 10

    # Відключаємо rs-shard1
    router.mark_unhealthy("rs-shard1", "Container stopped")
    events_before = len(env["publisher"].events)

    # Пакет 2: знову по 10 ігор на кожен шард
    s1_b2 = _ids_for_shard(router, "rs-shard1", 10, start=50000)
    s2_b2 = _ids_for_shard(router, "rs-shard2", 10, start=50000)
    s3_b2 = _ids_for_shard(router, "rs-shard3", 10, start=50000)
    rep2 = cmd.ingest_many([_make_cmd(i) for i in s1_b2 + s2_b2 + s3_b2])

    # 2 інші шарди записали ТУ САМУ кількість (по 10), як і раніше!
    assert (rep2.saved, rep2.queued, rep2.dropped) == (20, 10, 0)
    assert shards["rs-shard1"]["steam"]["games"].count_documents({}) == 10      # не змінився
    assert shards["rs-shard2"]["steam"]["games"].count_documents({}) == 20      # +10, як і раніше
    assert shards["rs-shard3"]["steam"]["games"].count_documents({}) == 20      # +10, як і раніше
    assert queue.size("rs-shard1") == 10                                        # накопичились у черзі
    assert queue.size("rs-shard2") == 0 and queue.size("rs-shard3") == 0

    # Події Kafka опубліковано тільки для 20 реально збережених ігор (не для тих, що в черзі)
    new_events = env["publisher"].events[events_before:]
    assert len(new_events) == 20
    assert set(gid for _, gid in new_events) == set(s2_b2 + s3_b2)

    # sync_worker не видаляє вже проіндексовані ігри з недоступного шарду
    env["search"].docs[s1_b1[0]] = "existing game"
    env["sync"].sync_games([s1_b1[0], s2_b2[0]])
    assert s1_b1[0] in env["search"].docs and s2_b2[0] in env["search"].docs

    # Повертаємо rs-shard1 в роботу -> черга автоматично дозаписується на нього!
    router.mark_healthy("rs-shard1")
    drained = failover.drain_recovered_shards()
    assert len(drained) == 1 and drained[0].processed == 10
    assert queue.size("rs-shard1") == 0
    assert shards["rs-shard1"]["steam"]["games"].count_documents({}) == 20      # догнав інші шарди!
    # Перевіряємо, що BSON datetime (release_date) пережив чергу без втрат
    doc = shards["rs-shard1"]["steam"]["games"].find_one({"_id": s1_b2[0]})
    assert doc["name"] == f"Game #{s1_b2[0]}" and doc["release_date"].year == 2025
    # Події Kafka для 10 дозаписаних ігор тепер опубліковано
    assert set(s1_b2).issubset({gid for _, gid in env["publisher"].events})


# ---------------------------------------------------------------- 3. Переповнення черги і 3 варіанти вибору адміністратора
def _trigger_overflow(env, limit: int = 100):
    env["queue"].set_max_size(limit)
    env["router"].mark_unhealthy("rs-shard1", "Stopped")
    s1_ids = _ids_for_shard(env["router"], "rs-shard1", limit + 15, start=200000)
    s2_ids = _ids_for_shard(env["router"], "rs-shard2", 20, start=200000)
    s3_ids = _ids_for_shard(env["router"], "rs-shard3", 20, start=200000)
    rep = env["cmd"].ingest_many([_make_cmd(i) for i in s1_ids + s2_ids + s3_ids])
    return rep, s1_ids, s2_ids, s3_ids


def test_overflow_choice_1_clear_queue(sharded_env):
    env = sharded_env
    rep, _, _, _ = _trigger_overflow(env, limit=100)
    assert rep.saved == 40 and rep.queued == 100 and rep.dropped == 15

    # Система видає сповіщення адміністратору про переповнення
    q_resp = env["client"].get("/api/shards/queues").json()
    assert len(q_resp["alerts"]) == 1
    assert q_resp["alerts"][0]["shard"] == "rs-shard1"
    assert q_resp["alerts"][0]["queued"] == 100 and q_resp["alerts"][0]["overflow_dropped"] == 15
    assert "СПОВІЩЕННЯ АДМІНІСТРАТОРУ" in env["client"].get("/shards").text

    # Вибір 1: очистити чергу
    res = env["client"].post("/api/shards/rs-shard1/queue/clear")
    assert res.status_code == 200 and res.json()["processed"] == 100
    assert env["queue"].size("rs-shard1") == 0
    assert env["client"].get("/api/shards/queues").json()["alerts"] == []
    assert env["cache"].get_counters()["stats:queue:cleared"] == 100


def test_overflow_choice_2_dump_to_disk_and_restore(sharded_env):
    env = sharded_env
    _, s1_ids, _, _ = _trigger_overflow(env, limit=100)

    # Вибір 2: вивантажити всі дані на жорсткий диск
    res = env["client"].post("/api/shards/rs-shard1/queue/dump")
    assert res.status_code == 200
    body = res.json()
    assert body["processed"] == 100
    filename = body["details"]["filename"]
    dump_file = Path(env["dump_dir"]) / filename
    assert dump_file.is_file()

    lines = [json_util.loads(line) for line in dump_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(lines) == 100
    assert [d["_id"] for d in lines] == s1_ids[:100]
    assert lines[0]["release_date"].year == 2025

    # Черга очищена і сповіщення зникло
    assert env["queue"].size("rs-shard1") == 0
    assert env["client"].get("/api/shards/queues").json()["alerts"] == []

    # Файл видно в списку і його можна завантажити
    dumps = env["client"].get("/api/shards/dumps").json()
    assert len(dumps) == 1 and dumps[0]["filename"] == filename and dumps[0]["records"] == 100
    dl = env["client"].get(f"/api/shards/dumps/{filename}")
    assert dl.status_code == 200 and str(s1_ids[0]) in dl.text

    # Захист від path traversal
    assert env["client"].get("/api/shards/dumps/..secret.jsonl").status_code in (400, 404)

    # Коли шард повернувся — файл можна дозаписати назад у БД
    env["router"].mark_healthy("rs-shard1")
    restored = env["client"].post(f"/api/shards/dumps/{filename}/restore")
    assert restored.status_code == 200 and restored.json()["processed"] == 100
    assert env["shards"]["rs-shard1"]["steam"]["games"].count_documents({}) == 100


def test_overflow_choice_3_redistribute_between_other_shards(sharded_env):
    env = sharded_env
    _, s1_ids, _, _ = _trigger_overflow(env, limit=100)
    s2_before = env["shards"]["rs-shard2"]["steam"]["games"].count_documents({})
    s3_before = env["shards"]["rs-shard3"]["steam"]["games"].count_documents({})

    # Вибір 3: перерозподілити між двома іншими активними шардами (rs-shard2, rs-shard3)
    res = env["client"].post("/api/shards/rs-shard1/queue/redistribute")
    assert res.status_code == 200
    body = res.json()
    assert body["processed"] == 100
    assert body["details"]["targets"] == {"rs-shard2": 50, "rs-shard3": 50}

    # Документи фізично записалися порівну (50 / 50) на rs-shard2 і rs-shard3!
    assert env["shards"]["rs-shard2"]["steam"]["games"].count_documents({}) == s2_before + 50
    assert env["shards"]["rs-shard3"]["steam"]["games"].count_documents({}) == s3_before + 50
    assert env["queue"].size("rs-shard1") == 0
    assert env["client"].get("/api/shards/queues").json()["alerts"] == []

    # Перерозподілені ігри читаються додатком, навіть поки rs-shard1 усе ще вимкнений!
    first_id = s1_ids[0]
    found = env["repo"].find_by_id(first_id)
    assert found is not None and found.game_id == first_id
    located = env["analytics"].locate_shard(first_id)
    assert located in ("rs-shard2 (перерозподілено)", "rs-shard3 (перерозподілено)")

    # І batch-читання (для sync-worker / пошуку) теж знаходить усі 100 перерозподілених ігор
    batch = env["repo"].find_by_ids(s1_ids[:100], from_primary=True)
    assert len(batch) == 100


# ---------------------------------------------------------------- 4. Раптовий збій шарду прямо під час запису пакета + UI /shards і /monitoring
def test_sudden_shard_failure_mid_batch_does_not_stop_loader(sharded_env, tmp_path):
    env = sharded_env
    router = env["router"]
    # Шард ще позначений як online, але write_to_shard кидає BulkWriteError (код 133)
    orig_write = router.write_to_shard

    def failing_shard1(shard, docs):
        if shard == "rs-shard1":
            raise BulkWriteError({
                "writeErrors": [{
                    "index": i,
                    "code": 133,
                    "errmsg": "Write results unavailable from failing to target a host in the shard rs-shard1",
                } for i in range(len(docs))],
            })
        return orig_write(shard, docs)

    router.write_to_shard = failing_shard1
    csv_path = tmp_path / "batch.csv"
    ids = (_ids_for_shard(router, "rs-shard1", 5, start=300000)
           + _ids_for_shard(router, "rs-shard2", 5, start=300000)
           + _ids_for_shard(router, "rs-shard3", 5, start=300000))
    lines = ["appID,name,price"] + [f"{i},Game {i},1.0" for i in ids]
    csv_path.write_text("\n".join(lines), encoding="utf-8")

    # DatasetLoader не падає і не зупиняє запис: 10 збережено на живі шарди, 5 пішли в чергу
    report = DatasetLoader(env["cmd"], batch_size=15).load(str(csv_path))
    assert (report.processed, report.saved, report.queued, report.failed) == (15, 10, 5, 0)
    assert router.is_shard_healthy("rs-shard1") is False
    assert env["queue"].size("rs-shard1") == 5


def test_shards_and_monitoring_pages_work_when_one_shard_is_offline(sharded_env):
    env = sharded_env
    # Записуємо трохи даних, поки всі 3 шарди працюють, щоб кешувати статистику
    ids = _ids_for_shard(env["router"], "rs-shard1", 3, start=400000)
    env["cmd"].ingest_many([_make_cmd(i) for i in ids])
    assert env["client"].get("/shards").status_code == 200

    # Змінюємо ліміт черги через /api/config
    cfg = env["client"].post("/api/config", json={"queue_max_size": 250})
    assert cfg.status_code == 200 and cfg.json()["queue_max_size"] == 250
    assert env["queue"].get_max_size() == 250

    # Відключаємо rs-shard1 і перевіряємо /shards, /api/shards/live, /monitoring, /api/monitoring
    env["router"].mark_unhealthy("rs-shard1", "Stopped")
    live = env["client"].get("/api/shards/live")
    assert live.status_code == 200
    shards_map = {s["shard"]: s for s in live.json()["shards"]}
    assert shards_map["rs-shard1"]["status"] == "offline"
    assert shards_map["rs-shard1"]["documents"] == 3            # збереглося останнє відоме число
    assert shards_map["rs-shard2"]["status"] == "online"
    assert shards_map["rs-shard3"]["status"] == "online"

    mon = env["client"].get("/api/monitoring")
    assert mon.status_code == 200 and mon.json()["documents_in_db"] == 3
    assert env["client"].get("/monitoring").status_code == 200


def test_single_game_api_queues_when_target_shard_offline(sharded_env):
    env = sharded_env
    env["router"].mark_unhealthy("rs-shard1", "Stopped")
    s1_id = _ids_for_shard(env["router"], "rs-shard1", 1, start=500000)[0]
    body = {
        "game_id": s1_id, "name": "Queued Game", "price": 5.0, "min_age": 0,
        "release_date": "2026-01-01", "short_description": "s", "detailed_description": "d", "engine": "Unity",
    }
    resp = env["client"].post("/api/games", json=body)
    assert resp.status_code == 202
    assert resp.json()["queued"] is True and resp.json()["shard"] == "rs-shard1"
    assert env["queue"].size("rs-shard1") == 1


def test_router_falls_back_to_mongos_when_direct_shard_hosts_unreachable_from_host():
    """Імітація запуску з хостової ОС (pytest -m integration): прямі Docker-хости шардів не резолвляться,
    але сам mongos працює — роутер не має блокувати запис помилковим статусом offline."""
    fake_router = mongomock.MongoClient()
    fake_router["config"]["shards"].insert_many([
        {"_id": "rs-shard1", "host": "rs-shard1/shard1a:27017"},
        {"_id": "rs-shard2", "host": "rs-shard2/shard2a:27017"},
    ])
    closed = []

    class UnreachableClient:
        def close(self):
            closed.append(True)

    # mongos відповідає isdbgrid і find_one() працює, але прямі _probe_shard падають
    orig_cmd = fake_router.admin.command
    fake_router.admin.command = lambda name, *a, **kw: {"msg": "isdbgrid"} if name == "hello" else orig_cmd(name, *a, **kw)

    router = MongoShardRouter(
        fake_router,
        db_name="steam",
        start_monitor=True,
        client_factory=lambda _uri: UnreachableClient(),
        health_checker=lambda _s, _c: (False, "getaddrinfo failed"),
    )
    assert router.is_sharded is False
    assert router.shard_clients() == {}
    assert len(closed) == 2
    assert router._monitor_thread is None


def test_router_stop_monitoring_joins_thread_cleanly():
    router = MockShardedRouter(
        {f"rs-shard{i}": mongomock.MongoClient() for i in (1, 2, 3)},
        _three_shard_chunks(),
    )
    router.health_interval = 0.05
    router._health_checker = lambda _s, _c: (True, "")
    router.start_monitoring()
    assert router._monitor_thread is not None and router._monitor_thread.is_alive()
    router.close()
    assert not router._monitor_thread.is_alive()
