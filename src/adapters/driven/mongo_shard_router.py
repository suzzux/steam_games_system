"""Маршрутизатор шардів MongoDB і моніторинг стану кожного шарду.

У шардованому кластері MongoDB ({ _id: "hashed" }) маршрутизатор mongos під час пакетного запису
намагається дістатись до недоступного шарду і затримує весь пакет на десятки секунд або кидає
BulkWriteError (код 133). Цей модуль:
1. Читає таблицю шардів (config.shards) і діапазонів чанків (config.chunks) з config-сервера;
2. Обчислює точний хеш MongoDB (BSONElementHasher::hash64) для _id і визначає шард за O(log C);
3. У фоновому потоці раз на 1.5 с перевіряє наявність Primary на кожному шарді паралельно;
4. Дозволяє писати у здорові шарди без затримки, а документи для недоступного шарду одразу
   направляти в чергу очікування;
5. Підтримує прямий запис на обраний активний шард для перерозподілу переповненої черги.
"""
import bisect
import hashlib
import logging
import re
import struct
import sys
import threading
import time
from contextlib import nullcontext
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Dict, List, Optional, Tuple

import pymongo
from bson.max_key import MaxKey
from bson.min_key import MinKey
from pymongo import MongoClient, ReplaceOne
from pymongo.errors import (
    AutoReconnect,
    BulkWriteError,
    ConnectionFailure,
    ExecutionTimeout,
    NetworkTimeout,
    NotPrimaryError,
    OperationFailure,
    PyMongoError,
    ServerSelectionTimeoutError,
)
from pymongo.read_preferences import ReadPreference
from pymongo.write_concern import WriteConcern

from src.ports.outbound import ShardRoutingPort

log = logging.getLogger(__name__)

MIN_INT64_SENTINEL = -(1 << 63) - 1
MAX_INT64_SENTINEL = (1 << 63)

# Коди помилок MongoDB, які означають недоступність шарду або відсутність Primary
SHARD_UNAVAILABLE_CODES = {
    50,     # MaxTimeMSExpired
    64,     # WriteConcernFailed (wtimeout при втраті кворуму в replica set шарду)
    91,     # ShutdownInProgress
    133,    # FailedToSatisfyReadPreference (немає Primary у replica set шарду)
    189,    # PrimarySteppedDown
    10107,  # NotWritablePrimary
    11600,  # InterruptedAtShutdown
    11602,  # InterruptedDueToReplStateChange
}
SHARD_NAME_RE = re.compile(r"(?:shard|set)\s+([A-Za-z0-9_.-]+)")
SHARD_ERROR_MARKERS = (
    "could not find host",
    "failedtosatisfyreadpreference",
    "not primary",
    "notwritableprimary",
    "write results unavailable",
    "waiting for replication timed out",
    "wtimeout",
)


def mongo_hashed_int64(value: int, seed: int = 0) -> int:
    """Точний 64-бітний хеш MongoDB (BSONElementHasher::hash64) для цілого числа {_id: 'hashed'}.

    У вихідному коді MongoDB (src/mongo/db/hasher.cpp):
      - seed (int32 LE) = 0
      - canonicalType для всіх числових BSON-типів (int32/int64/double) (int32 LE) = 10
      - значення, зведене до int64 LE
      - перші 8 байт MD5 інтерпретуються як знаковий int64 LE.
    """
    payload = struct.pack("<iiq", seed, 10, int(value))
    return struct.unpack("<q", hashlib.md5(payload).digest()[:8])[0]


def shard_primary_uri_from_host(host: str) -> str:
    """'rs-shard1/shard1a:27017,shard1b:27017' -> прямий URI replica set шарду."""
    rs_name, members = host.split("/", 1)
    return f"mongodb://{members}/?replicaSet={rs_name}"


def _bound_to_int(bound) -> int:
    if isinstance(bound, MinKey):
        return MIN_INT64_SENTINEL
    if isinstance(bound, MaxKey):
        return MAX_INT64_SENTINEL
    return int(bound)


def extract_unavailable_shard(error: Exception) -> Optional[str]:
    """Витягує ім'я недоступного шарду (напр. 'rs-shard1') з тексту помилки MongoDB."""
    if isinstance(error, BulkWriteError):
        for key in ("writeErrors", "writeConcernErrors"):
            for entry in error.details.get(key, []):
                match = SHARD_NAME_RE.search(str(entry.get("errmsg", "")))
                if match:
                    return match.group(1)
    match = SHARD_NAME_RE.search(str(error))
    if match:
        return match.group(1)
    cause = getattr(error, "__cause__", None) or getattr(error, "__context__", None)
    if cause is not None and cause is not error:
        match = SHARD_NAME_RE.search(str(cause))
        if match:
            return match.group(1)
    return None


def _has_shard_error_marker(text: str) -> bool:
    low = text.lower()
    return any(marker in low for marker in SHARD_ERROR_MARKERS)


def is_shard_unavailable_error(error: Exception) -> bool:
    """Перевіряє, чи свідчить помилка про недоступність шарду або відсутність Primary."""
    if isinstance(error, (ServerSelectionTimeoutError, AutoReconnect, NotPrimaryError,
                          NetworkTimeout, ExecutionTimeout, ConnectionFailure)):
        return True
    if isinstance(error, BulkWriteError):
        for key in ("writeErrors", "writeConcernErrors"):
            for entry in error.details.get(key, []):
                if entry.get("code") in SHARD_UNAVAILABLE_CODES:
                    return True
                if _has_shard_error_marker(str(entry.get("errmsg", ""))):
                    return True
        return False
    if isinstance(error, OperationFailure):
        return (error.code in SHARD_UNAVAILABLE_CODES) or _has_shard_error_marker(str(error))
    if _has_shard_error_marker(str(error)):
        return True
    cause = getattr(error, "__cause__", None) or getattr(error, "__context__", None)
    if cause is not None and cause is not error:
        return is_shard_unavailable_error(cause)
    return False


def _timeout_ctx(client, seconds: float):
    """pymongo.timeout працює зі справжнім MongoClient (4.10+), але не потрібен для mongomock у тестах."""
    if isinstance(client, MongoClient) and hasattr(pymongo, "timeout"):
        return pymongo.timeout(seconds)
    return nullcontext()


class MongoShardRouter(ShardRoutingPort):
    """Визначає цільовий шард для _id, відстежує стан шардів і виконує безпечні операції."""

    def __init__(
        self,
        router_client,
        db_name: str = "steam",
        collection: str = "games",
        shard_clients: Optional[Dict[str, object]] = None,
        chunks: Optional[List[Tuple[int, int, str]]] = None,
        health_interval: float = 1.5,
        chunk_refresh_interval: float = 10.0,
        write_timeout: float = 8.0,
        start_monitor: bool = True,
        client_factory: Optional[Callable[[str], object]] = None,
        health_checker: Optional[Callable[[str, object], Tuple[bool, str]]] = None,
        hash_fn: Optional[Callable[[int], int]] = None,
    ):
        self.router = router_client
        self.db_name = db_name
        self.collection = collection
        self.health_interval = health_interval
        self.chunk_refresh_interval = chunk_refresh_interval
        self.write_timeout = write_timeout
        self._client_factory = client_factory or (
            lambda uri: MongoClient(
                uri,
                serverSelectionTimeoutMS=1500,
                connectTimeoutMS=1500,
                socketTimeoutMS=5000,
                heartbeatFrequencyMS=2000,
            )
        )
        self._health_checker = health_checker
        self._hash_fn = hash_fn or mongo_hashed_int64
        self._use_server_hash = False

        self._lock = threading.RLock()
        self._shard_clients: Dict[str, object] = dict(shard_clients) if shard_clients is not None else {}
        self._chunks: List[Tuple[int, int, str]] = []
        self._chunk_mins: List[int] = []
        self._health: Dict[str, bool] = {}
        self._errors: Dict[str, str] = {}
        self._last_stats: Dict[str, Tuple[int, float]] = {}
        self._last_chunk_refresh = 0.0
        self._recovery_callbacks: List[Callable[[str], None]] = []
        self._stop_event = threading.Event()
        self._monitor_thread: Optional[threading.Thread] = None

        if shard_clients is not None or chunks is not None:
            # Режим з явно переданими шардами (напр., у модульних тестах)
            self._sharded = True
            for name in self._shard_clients:
                self._health[name] = True
                self._errors[name] = ""
            if chunks is not None:
                self._set_chunks(chunks)
            if self._health_checker is not None:
                self.check_all_shards()
        else:
            self._sharded = self._detect_mongos()
            if self._sharded:
                self._verify_hash_function()
                self.refresh_shards()
                self.refresh_chunks()
                self.check_all_shards()
                if self._shard_clients and not self.healthy_shards() and self._router_can_reach_shards():
                    # Прямі хости шардів з config.shards (напр. shard1a:27017 у Docker-мережі) недосяжні
                    # ззовні (з хостового ПК), хоча сам mongos працює з усіма шардами.
                    log.info("Прямі адреси шардів недоступні з цього хоста, але mongos працює — "
                             "використовується стандартна маршрутизація через mongos")
                    self._close_shard_clients()
                    self._sharded = False
                else:
                    for shard in self.healthy_shards():
                        self.direct_shard_stats(shard)
                    if start_monitor:
                        self.start_monitoring()

    # ------------------------------------------------------------ ініціалізація та перевірка хешу
    def _detect_mongos(self) -> bool:
        try:
            hello = self.router.admin.command("hello")
            return isinstance(hello, dict) and hello.get("msg") == "isdbgrid"
        except Exception:  # noqa: BLE001 - mongomock або standalone
            return False

    def _router_can_reach_shards(self) -> bool:
        """Перевіряє, чи сам mongos має доступ до шардів (відрізняє зовнішній хост від реальної аварії)."""
        try:
            coll = self.router[self.db_name][self.collection].with_options(read_preference=ReadPreference.PRIMARY)
            with _timeout_ctx(self.router, 2.5):
                coll.find_one({}, {"_id": 1})
            return True
        except Exception:  # noqa: BLE001
            return False

    def _close_shard_clients(self) -> None:
        with self._lock:
            clients = list(self._shard_clients.values())
            self._shard_clients.clear()
            self._health.clear()
            self._errors.clear()
        for client in clients:
            if hasattr(client, "close"):
                try:
                    client.close()
                except Exception:  # noqa: BLE001
                    pass

    def _verify_hash_function(self) -> None:
        """Одноразова перевірка збігу локального mongo_hashed_int64 з $toHashedIndexKey у mongos."""
        try:
            samples = [0, 1, 142275]
            rows = list(self.router["admin"].aggregate([
                {"$documents": [{"v": v} for v in samples]},
                {"$project": {"v": 1, "h": {"$toHashedIndexKey": "$v"}}},
            ]))
            if len(rows) == len(samples) and all(int(r["h"]) == self._hash_fn(int(r["v"])) for r in rows):
                log.debug("Локальний хеш shard key збігається з MongoDB $toHashedIndexKey")
            else:
                log.warning("Локальний хеш відрізняється від $toHashedIndexKey — перемикаюсь на обчислення через mongos")
                self._use_server_hash = True
        except Exception as error:  # noqa: BLE001
            log.debug("Перевірка $toHashedIndexKey недоступна (%s), використовую локальний хеш", type(error).__name__)

    def add_recovery_callback(self, callback: Callable[[str], None]) -> None:
        with self._lock:
            self._recovery_callbacks.append(callback)

    @property
    def is_sharded(self) -> bool:
        return self._sharded

    # ------------------------------------------------------------ топологія шардів і чанків
    def refresh_shards(self) -> Dict[str, object]:
        if not self._sharded:
            return {}
        try:
            docs = list(self.router["config"]["shards"].find({}, {"_id": 1, "host": 1}))
        except Exception as error:  # noqa: BLE001
            log.warning("Не вдалося прочитати config.shards: %s", error)
            with self._lock:
                return dict(self._shard_clients)
        with self._lock:
            for doc in docs:
                name = doc["_id"]
                if name not in self._shard_clients:
                    self._shard_clients[name] = self._client_factory(shard_primary_uri_from_host(doc["host"]))
                    self._health.setdefault(name, True)
                    self._errors.setdefault(name, "")
            return dict(self._shard_clients)

    def _set_chunks(self, chunks: List[Tuple[int, int, str]]) -> None:
        ordered = sorted(chunks, key=lambda c: c[0])
        with self._lock:
            self._chunks = ordered
            self._chunk_mins = [c[0] for c in ordered]
            self._last_chunk_refresh = time.monotonic()

    def refresh_chunks(self) -> None:
        if not self._sharded:
            return
        try:
            config = self.router["config"]
            ns = f"{self.db_name}.{self.collection}"
            meta = config["collections"].find_one({"_id": ns})
            if not meta:
                return
            query = {"uuid": meta["uuid"]} if "uuid" in meta else {"ns": ns}
            raw_chunks = list(config["chunks"].find(query, {"min": 1, "max": 1, "shard": 1}))
            parsed = [
                (_bound_to_int(c["min"]["_id"]), _bound_to_int(c["max"]["_id"]), c["shard"])
                for c in raw_chunks
                if "min" in c and "max" in c and "_id" in c["min"] and "_id" in c["max"]
            ]
            if parsed:
                self._set_chunks(parsed)
        except Exception as error:  # noqa: BLE001
            log.warning("Не вдалося оновити карту чанків config.chunks: %s", error)

    def chunks_per_shard(self) -> Dict[str, int]:
        with self._lock:
            if self._chunks:
                counts: Dict[str, int] = {}
                for _, _, shard in self._chunks:
                    counts[shard] = counts.get(shard, 0) + 1
                return counts
        return {}

    def shard_clients(self) -> Dict[str, object]:
        with self._lock:
            return dict(self._shard_clients)

    def all_shards(self) -> List[str]:
        with self._lock:
            names = set(self._shard_clients.keys())
            names.update(s for _, _, s in self._chunks)
            return sorted(names)

    def healthy_shards(self) -> List[str]:
        with self._lock:
            return sorted(name for name in self._shard_clients if self._health.get(name, True))

    def offline_shards(self) -> List[str]:
        with self._lock:
            return sorted(name for name in self._shard_clients if not self._health.get(name, True))

    def is_shard_healthy(self, shard: str) -> bool:
        with self._lock:
            return self._health.get(shard, True)

    def shard_error(self, shard: str) -> str:
        with self._lock:
            return self._errors.get(shard, "")

    def mark_unhealthy(self, shard: str, reason: str = "") -> None:
        changed = False
        with self._lock:
            prev = self._health.get(shard, True)
            self._health[shard] = False
            self._errors[shard] = (reason or "Шард недоступний")[:200]
            changed = prev is True
        if changed:
            log.warning("Шард %s позначено як НЕДОСТУПНИЙ: %s. Записи для нього перенаправлено в чергу.",
                        shard, self._errors[shard])

    def mark_healthy(self, shard: str) -> None:
        recovered = False
        callbacks: List[Callable[[str], None]] = []
        with self._lock:
            prev = self._health.get(shard, True)
            self._health[shard] = True
            self._errors[shard] = ""
            if prev is False:
                recovered = True
                callbacks = list(self._recovery_callbacks)
        if recovered:
            log.info("Шард %s повернувся в роботу (Primary доступний)", shard)
            for cb in callbacks:
                try:
                    cb(shard)
                except Exception:  # noqa: BLE001
                    log.exception("Помилка в обробнику відновлення шарду %s", shard)

    # ------------------------------------------------------------ фоновий моніторинг здоров'я
    def _probe_shard(self, shard: str, client) -> Tuple[bool, str]:
        if self._health_checker is not None:
            return self._health_checker(shard, client)
        try:
            with _timeout_ctx(client, 2.0):
                res = client.admin.command("hello", read_preference=ReadPreference.PRIMARY)
            if isinstance(res, dict) and res.get("isWritablePrimary"):
                return True, ""
            return False, "Немає активного Primary у replica set"
        except Exception as error:  # noqa: BLE001
            return False, f"{type(error).__name__}: {str(error)[:120]}"

    def check_all_shards(self) -> Dict[str, bool]:
        if self._stop_event.is_set() or sys.is_finalizing():
            return {}
        clients = self.shard_clients()
        if not clients:
            return {}
        results: Dict[str, Tuple[bool, str]] = {}
        try:
            with ThreadPoolExecutor(max_workers=max(1, len(clients))) as pool:
                futures = {name: pool.submit(self._probe_shard, name, client) for name, client in clients.items()}
                for name, fut in futures.items():
                    try:
                        results[name] = fut.result()
                    except Exception as error:  # noqa: BLE001
                        results[name] = (False, str(error)[:120])
        except RuntimeError as error:
            if "interpreter shutdown" in str(error) or sys.is_finalizing():
                return {}
            raise
        for name, (ok, reason) in results.items():
            if ok:
                self.mark_healthy(name)
            else:
                self.mark_unhealthy(name, reason)
        return {name: ok for name, (ok, _) in results.items()}

    def start_monitoring(self) -> None:
        if self._monitor_thread is not None and self._monitor_thread.is_alive():
            return
        self._stop_event.clear()

        def loop():
            while not self._stop_event.wait(self.health_interval):
                if sys.is_finalizing():
                    break
                try:
                    self.check_all_shards()
                    if self._stop_event.is_set() or sys.is_finalizing():
                        break
                    if time.monotonic() - self._last_chunk_refresh >= self.chunk_refresh_interval:
                        self.refresh_chunks()
                except RuntimeError as error:
                    if "interpreter shutdown" in str(error) or sys.is_finalizing():
                        break
                    log.exception("Помилка фонової перевірки стану шардів")
                except Exception:  # noqa: BLE001
                    if self._stop_event.is_set() or sys.is_finalizing():
                        break
                    log.exception("Помилка фонової перевірки стану шардів")

        self._monitor_thread = threading.Thread(target=loop, name="shard-health-monitor", daemon=True)
        self._monitor_thread.start()

    def stop_monitoring(self) -> None:
        self._stop_event.set()
        thread = self._monitor_thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=2.0)

    def close(self) -> None:
        self.stop_monitoring()
        self._close_shard_clients()

    # ------------------------------------------------------------ маршрутизація _id -> шард
    def _hash_values_via_server(self, game_ids: List[int]) -> Dict[int, int]:
        rows = self.router["admin"].aggregate([
            {"$documents": [{"v": int(gid)} for gid in game_ids]},
            {"$project": {"v": 1, "h": {"$toHashedIndexKey": "$v"}}},
        ])
        return {int(r["v"]): int(r["h"]) for r in rows}

    def _shard_for_hash(self, hashed: int) -> Optional[str]:
        with self._lock:
            if not self._chunks:
                return None
            idx = bisect.bisect_right(self._chunk_mins, hashed) - 1
            if 0 <= idx < len(self._chunks):
                lo, hi, shard = self._chunks[idx]
                if lo <= hashed < hi:
                    return shard
            return self._chunks[-1][2]

    def shard_for_id(self, game_id: int) -> Optional[str]:
        if not self._sharded:
            return None
        with self._lock:
            has_chunks = bool(self._chunks)
        if not has_chunks:
            self.refresh_chunks()
        if self._use_server_hash:
            hashed = self._hash_values_via_server([int(game_id)]).get(int(game_id))
            if hashed is None:
                return None
        else:
            hashed = self._hash_fn(int(game_id))
        return self._shard_for_hash(hashed)

    def shards_for_ids(self, game_ids: List[int]) -> Dict[int, str]:
        """Повертає відображення {unique_game_id: shard_name} за O(N log C)."""
        if not self._sharded or not game_ids:
            return {}
        with self._lock:
            has_chunks = bool(self._chunks)
        if not has_chunks:
            self.refresh_chunks()
        unique_ids = list(dict.fromkeys(int(gid) for gid in game_ids))
        mapping: Dict[int, str] = {}
        if self._use_server_hash:
            hashes = self._hash_values_via_server(unique_ids)
            for gid in unique_ids:
                shard = self._shard_for_hash(hashes[gid])
                if shard:
                    mapping[gid] = shard
        else:
            for gid in unique_ids:
                shard = self._shard_for_hash(self._hash_fn(gid))
                if shard:
                    mapping[gid] = shard
        return mapping

    def partition_ids(self, game_ids: List[int]) -> Dict[str, List[int]]:
        """Розбиває список game_id за їхніми цільовими шардами за O(N log C)."""
        mapping = self.shards_for_ids(game_ids)
        grouped: Dict[str, List[int]] = {}
        for gid in game_ids:
            shard = mapping.get(int(gid))
            if shard:
                grouped.setdefault(shard, []).append(int(gid))
        return grouped

    # ------------------------------------------------------------ операції запису та читання
    def write_to_shard(self, shard: str, docs: List[dict]) -> int:
        """Запис документів, які належать шарду shard, через маршрутизатор mongos (write concern majority)."""
        if not docs:
            return 0
        ops = [ReplaceOne({"_id": int(d["_id"])}, d, upsert=True) for d in docs]
        coll = self.router[self.db_name][self.collection].with_options(
            write_concern=WriteConcern(w="majority", wtimeout=10000)
        )
        with _timeout_ctx(self.router, self.write_timeout):
            result = coll.bulk_write(ops, ordered=False)
        return int(result.upserted_count + result.matched_count)

    def write_direct_to_shard(self, shard: str, docs: List[dict]) -> int:
        """Прямий запис на обраний активний шард (використовується для перерозподілу переповненої черги)."""
        if not docs:
            return 0
        clients = self.shard_clients()
        if shard not in clients:
            raise KeyError(f"Шард {shard} не знайдено")
        client = clients[shard]
        ops = [ReplaceOne({"_id": int(d["_id"])}, d, upsert=True) for d in docs]
        coll = client[self.db_name][self.collection].with_options(
            write_concern=WriteConcern(w="majority", wtimeout=10000)
        )
        with _timeout_ctx(client, self.write_timeout):
            result = coll.bulk_write(ops, ordered=False)
        return int(result.upserted_count + result.matched_count)

    def read_from_shard(self, shard: str, game_ids: List[int], from_primary: bool = False) -> List[dict]:
        """Пряме читання документів з конкретного шарду (для перерозподілених даних або при частковій аварії)."""
        if not game_ids:
            return []
        clients = self.shard_clients()
        if shard not in clients:
            return []
        client = clients[shard]
        pref = ReadPreference.PRIMARY if from_primary else ReadPreference.SECONDARY_PREFERRED
        coll = client[self.db_name][self.collection].with_options(read_preference=pref)
        with _timeout_ctx(client, 4.0):
            return list(coll.find({"_id": {"$in": [int(i) for i in game_ids]}}))

    def max_id_from_healthy_shards(self) -> int:
        """Найбільший _id серед усіх доступних шардів (резервний варіант, якщо steam.counters недоступна)."""
        best = 0
        for shard in self.healthy_shards():
            client = self._shard_clients.get(shard)
            if client is None:
                continue
            try:
                coll = client[self.db_name][self.collection].with_options(read_preference=ReadPreference.PRIMARY)
                with _timeout_ctx(client, 2.0):
                    docs = list(coll.find({}, {"_id": 1}).sort("_id", pymongo.DESCENDING).limit(1))
                if docs:
                    best = max(best, int(docs[0]["_id"]))
            except Exception:  # noqa: BLE001
                continue
        return best

    def direct_shard_stats(self, shard: str) -> Optional[Tuple[int, float]]:
        """Повертає (documents, size_mb) безпосередньо з шарду, оновлюючи кеш останніх відомих значень."""
        clients = self.shard_clients()
        client = clients.get(shard)
        if client is None:
            return None
        try:
            db = client[self.db_name]
            with _timeout_ctx(client, 2.5):
                try:
                    stats = db.command("collStats", self.collection,
                                       read_preference=ReadPreference.SECONDARY_PREFERRED)
                    docs = int(stats.get("count", 0))
                    size_mb = round(stats.get("size", 0) / 1024 / 1024, 1)
                except (OperationFailure, NotImplementedError, TypeError, AttributeError):
                    coll = db[self.collection].with_options(read_preference=ReadPreference.SECONDARY_PREFERRED)
                    docs = int(coll.count_documents({}))
                    size_mb = 0.0
            with self._lock:
                self._last_stats[shard] = (docs, size_mb)
            return docs, size_mb
        except Exception as error:  # noqa: BLE001
            if is_shard_unavailable_error(error):
                self.mark_unhealthy(shard, str(error))
            return None

    def cached_shard_stats(self, shard: str) -> Tuple[int, float]:
        with self._lock:
            return self._last_stats.get(shard, (0, 0.0))

    def estimate_total_documents(self) -> Optional[int]:
        """Оцінка загальної кількості документів по всіх шардах (не падає, якщо 1 шард відключено)."""
        shards = self.all_shards()
        if not shards:
            return None
        total = 0
        any_ok = False
        for shard in shards:
            if self.is_shard_healthy(shard):
                st = self.direct_shard_stats(shard)
                if st is not None:
                    total += st[0]
                    any_ok = True
                    continue
            # Для недоступного шарду додаємо останнє відоме число, щоб загальний графік не стрибав вниз
            docs, _ = self.cached_shard_stats(shard)
            total += docs
        return total if any_ok else None
