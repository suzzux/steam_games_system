"""Map-reduce по шардах MongoDB і статистика розподілу документів.

Map:     на кожному шарді (окремому replica set) паралельно виконується агрегація,
         яка рахує ЧАСТКОВІ суми по групах тільки для своїх документів.
Shuffle: часткові результати групуються за ключем (жанр, платформа, ...).
Reduce:  часткові суми складаються, з них рахуються середні значення та частки.

Для контролю той самий запит виконується через mongos (aggregate_via_router),
де MongoDB сама ділить $group на частини для шардів і частину злиття.
"""
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Callable, Dict, List, Optional

from pymongo import MongoClient
from pymongo.read_preferences import ReadPreference

from src.ports.outbound import CachePort, ShardRoutingPort, ShardWriteQueuePort, ShardedAnalyticsPort
from src.ports.dtos import (
    MapReduceQueryDTO, MapReduceResultDTO, GroupStatDTO, ShardPartialDTO, ShardDistributionDTO,
)

log = logging.getLogger(__name__)

ARRAY_FIELDS = {"genres", "platforms", "developers", "publishers", "game_designers"}


def shard_uri_from_host(host: str) -> str:
    """'rs-shard1/shard1a:27017,shard1b:27017' -> URI для прямого підключення до replica set шарду."""
    rs_name, members = host.split("/", 1)
    return f"mongodb://{members}/?replicaSet={rs_name}&readPreference=secondaryPreferred"


def build_match(query: MapReduceQueryDTO) -> dict:
    match = {}
    if query.year_from or query.year_to:
        rng = {}
        if query.year_from:
            rng["$gte"] = datetime(int(query.year_from), 1, 1)
        if query.year_to:
            rng["$lt"] = datetime(int(query.year_to) + 1, 1, 1)
        match["release_date"] = rng
    if query.platform:
        match["platforms"] = query.platform
    return match


def build_map_pipeline(query: MapReduceQueryDTO) -> list:
    """Map-етап: фільтр + часткове групування. Повертає (ключ, часткові суми)."""
    field = query.group_by
    pipeline = [{"$match": build_match(query)}]
    if field in ARRAY_FIELDS:
        pipeline.append({"$unwind": "$" + field})       # одна гра з 3 жанрами дає 3 пари (жанр, гра)
    pipeline.append({"$match": {field: {"$nin": [None, ""]}}})
    pipeline.append({"$group": {
        "_id": "$" + field,
        "games": {"$sum": 1},
        "sum_price": {"$sum": "$price"},
        "sum_positive": {"$sum": "$positive"},
        "sum_negative": {"$sum": "$negative"},
        "max_peak_ccu": {"$max": "$peak_ccu"},
        "free_games": {"$sum": {"$cond": [{"$eq": ["$price", 0]}, 1, 0]}},
    }})
    return pipeline


def reduce_partials(partials: List[List[dict]]) -> Dict[str, dict]:
    """Reduce-етап: складання часткових сум з усіх шардів за ключем групи."""
    merged: Dict[str, dict] = {}
    for rows in partials:
        for row in rows:
            acc = merged.setdefault(str(row["_id"]), {"games": 0, "sum_price": 0.0, "sum_positive": 0,
                                                      "sum_negative": 0, "max_peak_ccu": 0, "free_games": 0})
            acc["games"] += row["games"]
            acc["sum_price"] += row["sum_price"] or 0
            acc["sum_positive"] += row["sum_positive"] or 0
            acc["sum_negative"] += row["sum_negative"] or 0
            acc["free_games"] += row["free_games"]
            acc["max_peak_ccu"] = max(acc["max_peak_ccu"], row["max_peak_ccu"] or 0)
    return merged


def finalize(merged: Dict[str, dict], top_n: int) -> List[GroupStatDTO]:
    rows = []
    for key, acc in merged.items():
        reviews = acc["sum_positive"] + acc["sum_negative"]
        rows.append(GroupStatDTO(
            key=key,
            games=acc["games"],
            avg_price=round(acc["sum_price"] / acc["games"], 2) if acc["games"] else 0.0,
            positive_ratio=round(acc["sum_positive"] / reviews, 3) if reviews else 0.0,
            max_peak_ccu=int(acc["max_peak_ccu"]),
            free_share=round(acc["free_games"] / acc["games"], 3) if acc["games"] else 0.0,
        ))
    rows.sort(key=lambda r: (-r.games, r.key))
    return rows[:top_n]


class MongoShardAnalyticsAdapter(ShardedAnalyticsPort):

    def __init__(
        self,
        router_client,
        db_name: str = "steam",
        collection: str = "games",
        shard_clients: Optional[Dict[str, object]] = None,
        client_factory: Callable[[str], object] = None,
        shard_router: Optional[ShardRoutingPort] = None,
        shard_queue: Optional[ShardWriteQueuePort] = None,
        cache: Optional[CachePort] = None,
    ):
        """router_client - підключення до mongos.
        shard_clients - готові підключення до шардів {назва: client} (використовується в тестах);
        якщо не задано, список шардів читається з config.shards.
        """
        self.router = router_client
        self.db_name = db_name
        self.collection = collection
        self._shard_clients = shard_clients
        self._client_factory = client_factory or (lambda uri: MongoClient(uri, serverSelectionTimeoutMS=5000))
        self.shard_router = shard_router
        self.shard_queue = shard_queue
        self.cache = cache

    # ------------------------------------------------------------ підключення до шардів
    def shard_clients(self) -> Dict[str, object]:
        if self._shard_clients is None:
            if self.shard_router and self.shard_router.is_sharded and hasattr(self.shard_router, "shard_clients"):
                return self.shard_router.shard_clients()
            shards = self.router["config"]["shards"].find({}, {"_id": 1, "host": 1})
            self._shard_clients = {s["_id"]: self._client_factory(shard_uri_from_host(s["host"])) for s in shards}
        return self._shard_clients

    def _shard_collection(self, client):
        return client[self.db_name][self.collection].with_options(
            read_preference=ReadPreference.SECONDARY_PREFERRED)

    # ------------------------------------------------------------ map-reduce
    def _map_on_shard(self, shard_name: str, client, query: MapReduceQueryDTO):
        started = time.perf_counter()
        if self.shard_router and self.shard_router.is_sharded and not self.shard_router.is_shard_healthy(shard_name):
            log.warning("map пропущено на недоступному шарді %s", shard_name)
            return ShardPartialDTO(shard=f"{shard_name} (offline)", matched_docs=0, groups=0, elapsed_ms=0.0), []
        coll = self._shard_collection(client)
        rows = list(coll.aggregate(build_map_pipeline(query), allowDiskUse=True))
        matched = coll.count_documents(build_match(query))
        partial = ShardPartialDTO(shard=shard_name, matched_docs=matched, groups=len(rows),
                                  elapsed_ms=round((time.perf_counter() - started) * 1000, 1))
        log.debug("map на шарді %s: %d документів, %d груп, %.1f мс", shard_name, matched, len(rows),
                  partial.elapsed_ms)
        return partial, rows

    def map_reduce(self, query: MapReduceQueryDTO) -> MapReduceResultDTO:
        started = time.perf_counter()
        clients = self.shard_clients()
        with ThreadPoolExecutor(max_workers=max(1, len(clients))) as pool:      # map - паралельно на всіх шардах
            futures = [pool.submit(self._map_on_shard, name, client, query) for name, client in clients.items()]
            results = [f.result() for f in futures]
        merged = reduce_partials([rows for _, rows in results])                  # shuffle + reduce
        return MapReduceResultDTO(
            query=query,
            rows=finalize(merged, query.top_n),
            shards=sorted((p for p, _ in results), key=lambda p: p.shard),
            total_groups=len(merged),
            elapsed_ms=round((time.perf_counter() - started) * 1000, 1),
        )

    def aggregate_via_router(self, query: MapReduceQueryDTO) -> MapReduceResultDTO:
        started = time.perf_counter()
        coll = self.router[self.db_name][self.collection]
        rows = list(coll.aggregate(build_map_pipeline(query), allowDiskUse=True))
        merged = reduce_partials([rows])
        return MapReduceResultDTO(query=query, rows=finalize(merged, query.top_n), shards=[],
                                  total_groups=len(merged),
                                  elapsed_ms=round((time.perf_counter() - started) * 1000, 1))

    # ------------------------------------------------------------ розподіл даних між шардами
    def _direct_distribution(self) -> List[ShardDistributionDTO]:
        """Опитує кожен шард окремо, тому сторінка /shards працює навіть коли один шард відключено."""
        shards = list(self.shard_router.all_shards())
        if self.shard_queue:
            for s in self.shard_queue.known_shards():
                if s not in shards:
                    shards.append(s)
            shards.sort()
        chunks = self._chunks_per_shard() or (
            self.shard_router.chunks_per_shard() if hasattr(self.shard_router, "chunks_per_shard") else {}
        )
        counters = self.cache.get_counters() if self.cache else {}
        queue_limit = self.shard_queue.get_max_size() if self.shard_queue else 5000

        def inspect_one(shard: str) -> ShardDistributionDTO:
            healthy = self.shard_router.is_shard_healthy(shard)
            docs, size_mb = 0, 0.0
            if healthy and hasattr(self.shard_router, "direct_shard_stats"):
                fresh = self.shard_router.direct_shard_stats(shard)
                if fresh is not None:
                    docs, size_mb = fresh
                    if self.cache:
                        self.cache.set_json(f"shard:last_stats:{shard}", {"documents": docs, "size_mb": size_mb},
                                            ttl=None)
                else:
                    healthy = self.shard_router.is_shard_healthy(shard)
            if not healthy or (docs == 0 and size_mb == 0.0 and not healthy):
                if hasattr(self.shard_router, "cached_shard_stats"):
                    docs, size_mb = self.shard_router.cached_shard_stats(shard)
                if docs == 0 and self.cache:
                    cached = self.cache.get_json(f"shard:last_stats:{shard}")
                    if isinstance(cached, dict):
                        docs = int(cached.get("documents", 0))
                        size_mb = float(cached.get("size_mb", 0.0))

            queued = self.shard_queue.size(shard) if self.shard_queue else 0
            overflow = (
                bool(self.shard_queue.get_overflow(shard)) or (queued >= queue_limit and queue_limit > 0)
            ) if self.shard_queue else False
            dropped = self.shard_queue.get_dropped(shard) if self.shard_queue else 0
            written_total = int(counters.get(f"stats:shard:written:{shard}", 0))
            return ShardDistributionDTO(
                shard=shard,
                documents=docs,
                size_mb=size_mb,
                chunks=chunks.get(shard, 0),
                status="online" if healthy else "offline",
                queued=queued,
                queue_limit=queue_limit,
                overflow=overflow,
                overflow_dropped=dropped,
                written_total=written_total,
                error="" if healthy else self.shard_router.shard_error(shard),
            )

        with ThreadPoolExecutor(max_workers=max(1, len(shards))) as pool:
            return list(pool.map(inspect_one, shards))

    def shard_distribution(self) -> List[ShardDistributionDTO]:
        if self.shard_router and self.shard_router.is_sharded:
            return self._direct_distribution()
        coll = self.router[self.db_name][self.collection]
        stats = list(coll.aggregate([{"$collStats": {"storageStats": {}}}]))
        chunks = self._chunks_per_shard()
        return [ShardDistributionDTO(shard=s.get("shard", "?"),
                                     documents=int(s["storageStats"].get("count", 0)),
                                     size_mb=round(s["storageStats"].get("size", 0) / 1024 / 1024, 1),
                                     chunks=chunks.get(s.get("shard"), 0))
                for s in sorted(stats, key=lambda x: x.get("shard", ""))]

    def _chunks_per_shard(self) -> Dict[str, int]:
        try:
            config = self.router["config"]
            ns = f"{self.db_name}.{self.collection}"
            meta = config["collections"].find_one({"_id": ns})
            if not meta:
                return {}
            # з MongoDB 5.0 чанки прив'язані до uuid колекції, а не до її імені
            match = {"uuid": meta["uuid"]} if "uuid" in meta else {"ns": ns}
            pipeline = [{"$match": match}, {"$group": {"_id": "$shard", "n": {"$sum": 1}}}]
            return {r["_id"]: r["n"] for r in config["chunks"].aggregate(pipeline)}
        except Exception:  # noqa: BLE001
            return {}

    def locate_shard(self, game_id: int) -> Optional[str]:
        """У якому шарді лежить гра: перевіряє перерозподіл, локальну карту чанків або explain()."""
        gid = int(game_id)
        if self.shard_queue:
            redist = self.shard_queue.get_redistributed_shards([gid])
            if gid in redist:
                return f"{redist[gid]} (перерозподілено)"
        if self.shard_router and self.shard_router.is_sharded:
            shard = self.shard_router.shard_for_id(gid)
            if shard:
                return shard
        try:
            plan = self.router[self.db_name][self.collection].find({"_id": gid}).explain()
        except Exception:
            return None
        return _find_key(plan, "shardName")


def _find_key(obj, key):
    if isinstance(obj, dict):
        if key in obj:
            return obj[key]
        for value in obj.values():
            found = _find_key(value, key)
            if found:
                return found
    elif isinstance(obj, list):
        for value in obj:
            found = _find_key(value, key)
            if found:
                return found
    return None
