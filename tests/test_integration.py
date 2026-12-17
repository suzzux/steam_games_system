"""Інтеграційні тести на справжньому кластері (розділ 5 методички).

Спочатку потрібно запустити систему: docker compose up -d --build
Запуск тестів з комп'ютера (порти mongos 27017, Elasticsearch 9200, Neo4j 7687, Redis 6379 відкриті):
    pytest -m integration
Звичайний запуск pytest ці тести пропускає (pytest.ini: -m "not integration").
Логін і пароль Neo4j тести беруть з файлу .env (як і docker compose), тому окремо їх задавати не треба.
"""
import os
import uuid
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from src.adapters.driven.mongo_mapper import game_to_document
from src.adapters.driven.mongo_shard_adapter import MongoShardAnalyticsAdapter
from src.adapters.driving.web.app import create_app
from src.bootstrap import build_adapters, build_controller
from src.config import Settings
from src.services.mappers import command_to_game
from src.services.query_service import GameQueryService
from src.ports.dtos import GameCreateCommandDTO

pytestmark = pytest.mark.integration


ENV_FILE = Path(__file__).resolve().parents[1] / ".env"


def load_neo4j_credentials():
    """Контейнери отримують пароль Neo4j з .env, а тести запускаються на комп'ютері, де цієї змінної немає.
    Тому NEO4J_USER і NEO4J_PASSWORD читаються з .env (якщо їх не задано в оточенні). Адреси баз не
    читаються: у .env вони можуть бути іменами контейнерів, а з комп'ютера бази доступні через localhost."""
    if not ENV_FILE.exists():
        return
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        name, _, value = line.strip().partition("=")
        if name in ("NEO4J_USER", "NEO4J_PASSWORD"):
            os.environ.setdefault(name, value.strip().strip('"').strip("'"))


@pytest.fixture(scope="module")
def cluster():
    load_neo4j_credentials()
    settings = Settings()
    c = build_adapters(settings, with_publisher=False, monitor_shards=False)
    yield c
    c.close()                        # зупиняє фонові монітори та закриває драйвери (Neo4j, MongoDB)


@pytest.fixture
def marked_game(cluster):
    """Тестова гра з унікальним маркером у назві та описі; після тесту видаляється з усіх сховищ."""
    marker = "zqx" + uuid.uuid4().hex[:12]
    game_id = 900_000_000 + int(uuid.uuid4().int % 1_000_000)
    game = command_to_game(GameCreateCommandDTO(
        game_id=game_id, name=f"Integration {marker}", price=4.99, min_age=0, release_date="Dec 15, 2026",
        short_description="test", detailed_description=f"Unique {marker} description for search test",
        engine="Godot", genres=["Indie"], platforms=["PC"], designers=["Test Designer"]), game_id)
    yield game, marker
    cluster.repository.delete_by_id(game_id)
    cluster.search.delete_games([game_id])
    cluster.graph.delete_games([game_id])


def shard_names(plan) -> set:
    """Назви шардів з плану виконання (explain). Формат плану різниться між версіями MongoDB,
    тому ключі shardName шукаються по всьому документу."""
    if isinstance(plan, dict):
        found = {plan["shardName"]} if "shardName" in plan else set()
        return found.union(*(shard_names(v) for v in plan.values()))
    if isinstance(plan, list):
        return set().union(*(shard_names(v) for v in plan))
    return set()


def test_write_goes_through_shard_key_to_one_shard(cluster, marked_game):
    # тест має працювати з маршрутизатором mongos шардованого кластера, а не з окремим сервером MongoDB
    hello = cluster.mongo_client.admin.command("hello")
    assert hello.get("msg") == "isdbgrid", (
        f"{cluster.settings.mongo_uri} - це не mongos, а окремий сервер MongoDB (версія "
        f"{cluster.mongo_client.server_info().get('version')}). Найчастіше порт 27017 займає MongoDB, "
        "встановлений на комп'ютері: зупиніть його (Stop-Service MongoDB) і запустіть тести знову.")

    game, _ = marked_game
    cluster.repository.save(game)

    # документ записано без втрат: прочитаний з Primary збігається з тим, що серіалізували
    stored = cluster.mongo_client[cluster.settings.mongo_db]["games"].find_one({"_id": game.game_id})
    assert stored == game_to_document(game)

    # запит за ключем шардування (_id) mongos надсилає рівно в один шард
    explain = cluster.mongo_client[cluster.settings.mongo_db].command(
        "explain", {"find": "games", "filter": {"_id": game.game_id}}, verbosity="executionStats")
    shards = shard_names(explain)
    assert len(shards) == 1, f"запит пішов у шарди {shards}, а мав піти в один"
    assert explain["executionStats"]["nReturned"] == 1

    shard = MongoShardAnalyticsAdapter(cluster.mongo_client, cluster.settings.mongo_db).locate_shard(game.game_id)
    assert shard in shards and shard.startswith("rs-shard")


def test_search_positive_finds_marker_with_highlight(cluster, marked_game):
    game, marker = marked_game
    cluster.repository.save(game)
    cluster.search.index_games([game])                       # те саме робить sync-worker після події Kafka
    cluster.search.es.indices.refresh(index=cluster.search.index)   # інакше документ стане видимим лише через ~1 с

    result = GameQueryService(cluster.cache, cluster.search, cluster.graph, cluster.repository).search_games(
        marker, remember=False)
    assert [g.game_id for g in result.items] == [game.game_id]
    assert f"<mark>{marker}</mark>" in result.snippets[game.game_id]


def test_search_negative_returns_empty_not_500(cluster):
    missing = "zqxmissing" + uuid.uuid4().hex
    assert cluster.search.search_by_text(missing) == []

    client = TestClient(create_app(build_controller(cluster)))
    response = client.get("/api/search", params={"q": missing})
    assert response.status_code == 200 and response.json()["items"] == []
