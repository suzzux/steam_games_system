"""Спільна черга відкладеного запису в Redis для тимчасово недоступних шардів MongoDB.

Ключі в Redis (без TTL — політика volatile-lru їх не витісняє):
  shard:queue:items:{shard}       -> List з Extended JSON документів (FIFO: RPUSH / LRANGE / LTRIM)
  shard:queue:overflow:{shard}    -> JSON {"since", "limit", "queued"} — активне сповіщення про переповнення
  shard:queue:dropped:{shard}     -> int: скільки записів не вмістилося після переповнення
  shard:queue:last_action:{shard} -> str: опис останньої дії (автодозапис / очищення / диск / перерозподіл)
  shard:queue:known_shards        -> Set: усі шарди, для яких хоч раз створювалась черга
  shard:queue:lock:{shard}        -> розподілений замок на час дренажу або дії адміністратора
  shard:redistributed             -> Hash: game_id -> target_shard (для перерозподілених документів)
  config:queue:max_size           -> int: максимальний розмір черги на один шард (змінюється з UI)
"""
import json
import logging
import uuid
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from bson import json_util

from src.adapters.driven.redis_adapter import RedisAdapter
from src.ports.outbound import ShardWriteQueuePort, StorageUnavailableError

log = logging.getLogger(__name__)

KNOWN_SHARDS_KEY = "shard:queue:known_shards"
MAX_SIZE_CONFIG_KEY = "config:queue:max_size"
REDISTRIBUTED_HASH_KEY = "shard:redistributed"
MIN_QUEUE_SIZE = 100
MAX_QUEUE_SIZE = 50000


class RedisShardWriteQueue(ShardWriteQueuePort):
    """Черга відкладеного запису на базі Redis (доступна одночасно з data-loader, web і sync-worker)."""

    def __init__(self, client, default_max_size: int = 5000, cache: Optional[RedisAdapter] = None):
        self.r = client
        self.default_max_size = max(MIN_QUEUE_SIZE, min(MAX_QUEUE_SIZE, int(default_max_size)))
        self._last_max_size = self.default_max_size
        # Спільний circuit breaker з RedisAdapter: якщо Redis упав, усі методи черги миттєво не блокуються
        self._breaker = cache if cache is not None else RedisAdapter(client)

    def is_available(self) -> bool:
        return not self._breaker.is_down()

    def _require_redis(self) -> None:
        if self._breaker.is_down():
            raise StorageUnavailableError("Redis недоступний: операція з чергою шардів тимчасово неможлива.")

    @staticmethod
    def _items_key(shard: str) -> str:
        return f"shard:queue:items:{shard}"

    @staticmethod
    def _overflow_key(shard: str) -> str:
        return f"shard:queue:overflow:{shard}"

    @staticmethod
    def _dropped_key(shard: str) -> str:
        return f"shard:queue:dropped:{shard}"

    @staticmethod
    def _last_action_key(shard: str) -> str:
        return f"shard:queue:last_action:{shard}"

    @staticmethod
    def _lock_key(shard: str) -> str:
        return f"shard:queue:lock:{shard}"

    # ------------------------------------------------------------ налаштування ліміту
    def get_max_size(self) -> int:
        def _read():
            raw = self.r.get(MAX_SIZE_CONFIG_KEY)
            if raw is None:
                return None
            val = int(json.loads(raw))
            return max(MIN_QUEUE_SIZE, min(MAX_QUEUE_SIZE, val))

        val = self._breaker.call("get_max_size", _read, default=None)
        if val is not None:
            self._last_max_size = val
        return self._last_max_size

    def set_max_size(self, value: int) -> None:
        clamped = max(MIN_QUEUE_SIZE, min(MAX_QUEUE_SIZE, int(value)))
        self._require_redis()
        try:
            self.r.set(MAX_SIZE_CONFIG_KEY, json.dumps(clamped))
            self._last_max_size = clamped
        except Exception as error:  # noqa: BLE001
            self._breaker.mark_down("set_max_size", error)
            raise StorageUnavailableError("Redis недоступний: не вдалося зберегти ліміт черги.") from error

    # ------------------------------------------------------------ додавання в чергу і переповнення
    def enqueue(self, shard: str, docs: List[dict], max_size: Optional[int] = None) -> Tuple[int, int, bool]:
        if not docs:
            return 0, 0, bool(self.get_overflow(shard))
        if self._breaker.is_down():
            return 0, len(docs), False
        limit = int(max_size) if max_size is not None else self.get_max_size()
        items_key = self._items_key(shard)
        try:
            current = int(self.r.llen(items_key))
            space = max(0, limit - current)
            to_push = docs[:space]
            dropped = len(docs) - len(to_push)
            self.r.sadd(KNOWN_SHARDS_KEY, shard)

            if to_push:
                encoded = [json_util.dumps(doc, ensure_ascii=False) for doc in to_push]
                new_len = int(self.r.rpush(items_key, *encoded))
                self.r.incrby("stats:queue:enqueued", len(to_push))
            else:
                new_len = current

            is_overflow = (dropped > 0) or (new_len >= limit)
            if is_overflow:
                existing = self.get_overflow(shard)
                since = existing.get("since") if existing else datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                if not existing:
                    log.error(
                        "СПОВІЩЕННЯ АДМІНІСТРАТОРУ: черга для недоступного шарду %s переповнена (%d/%d)! "
                        "Оберіть дію: очистити чергу, вивантажити дані на диск або перерозподілити між активними шардами.",
                        shard, new_len, limit,
                    )
                self.r.set(
                    self._overflow_key(shard),
                    json.dumps({"since": since, "limit": limit, "queued": new_len}, ensure_ascii=False),
                )
                if dropped > 0:
                    self.r.incrby(self._dropped_key(shard), dropped)
                    self.r.incrby("stats:queue:dropped", dropped)
            return len(to_push), dropped, is_overflow
        except Exception as error:  # noqa: BLE001
            self._breaker.mark_down("enqueue", error, (shard,))
            log.error("Помилка запису в чергу Redis для шарду %s: %s", shard, error)
            return 0, len(docs), False

    # ------------------------------------------------------------ читання, підтвердження, очищення
    def size(self, shard: str) -> int:
        return self._breaker.call("queue_size", lambda: int(self.r.llen(self._items_key(shard))),
                                  default=0, args_hint=(shard,))

    def peek_batch(self, shard: str, limit: int) -> List[dict]:
        if limit <= 0:
            return []
        self._require_redis()
        try:
            raw_items = self.r.lrange(self._items_key(shard), 0, limit - 1)
            return [json_util.loads(item) for item in raw_items]
        except Exception as error:  # noqa: BLE001
            self._breaker.mark_down("peek_batch", error, (shard,))
            raise StorageUnavailableError("Redis недоступний: не вдалося прочитати чергу.") from error

    def peek_all(self, shard: str) -> List[dict]:
        self._require_redis()
        try:
            raw_items = self.r.lrange(self._items_key(shard), 0, -1)
            return [json_util.loads(item) for item in raw_items]
        except Exception as error:  # noqa: BLE001
            self._breaker.mark_down("peek_all", error, (shard,))
            raise StorageUnavailableError("Redis недоступний: не вдалося прочитати чергу.") from error

    def ack_batch(self, shard: str, count: int) -> None:
        if count <= 0:
            return
        self._require_redis()
        items_key = self._items_key(shard)
        try:
            self.r.ltrim(items_key, count, -1)
            remaining = int(self.r.llen(items_key))
            if remaining < self.get_max_size():
                self.clear_overflow(shard)
        except Exception as error:  # noqa: BLE001
            self._breaker.mark_down("ack_batch", error, (shard,))
            raise StorageUnavailableError("Redis недоступний: не вдалося оновити чергу.") from error

    def clear(self, shard: str) -> int:
        self._require_redis()
        items_key = self._items_key(shard)
        try:
            count = int(self.r.llen(items_key))
            if count > 0:
                self.r.ltrim(items_key, count, -1)
            self.clear_overflow(shard)
            return count
        except Exception as error:  # noqa: BLE001
            self._breaker.mark_down("clear", error, (shard,))
            raise StorageUnavailableError("Redis недоступний: не вдалося очистити чергу.") from error

    # ------------------------------------------------------------ стан переповнення та історія дій
    def get_overflow(self, shard: str) -> Optional[dict]:
        def _read():
            raw = self.r.get(self._overflow_key(shard))
            return json.loads(raw) if raw is not None else None

        return self._breaker.call("get_overflow", _read, default=None, args_hint=(shard,))

    def clear_overflow(self, shard: str) -> None:
        self._breaker.call("clear_overflow",
                           lambda: self.r.delete(self._overflow_key(shard), self._dropped_key(shard)),
                           default=None, args_hint=(shard,))

    def get_dropped(self, shard: str) -> int:
        def _read():
            raw = self.r.get(self._dropped_key(shard))
            return int(raw) if raw is not None else 0

        return self._breaker.call("get_dropped", _read, default=0, args_hint=(shard,))

    def get_last_action(self, shard: str) -> str:
        return self._breaker.call("get_last_action", lambda: self.r.get(self._last_action_key(shard)) or "",
                                  default="", args_hint=(shard,))

    def set_last_action(self, shard: str, message: str) -> None:
        self._breaker.call("set_last_action", lambda: self.r.set(self._last_action_key(shard), message),
                           default=None, args_hint=(shard,))

    def known_shards(self) -> List[str]:
        return self._breaker.call("known_shards", lambda: sorted(self.r.smembers(KNOWN_SHARDS_KEY)), default=[])

    # ------------------------------------------------------------ розподілений замок
    def acquire_lock(self, shard: str, ttl_seconds: int = 30) -> Optional[str]:
        token = uuid.uuid4().hex

        def _acquire():
            acquired = self.r.set(self._lock_key(shard), token, nx=True, ex=ttl_seconds)
            return token if acquired else None

        return self._breaker.call("acquire_lock", _acquire, default=None, args_hint=(shard,))

    def release_lock(self, shard: str, token: str) -> None:
        if not token:
            return
        lock_key = self._lock_key(shard)

        def _release():
            if self.r.get(lock_key) == token:
                self.r.delete(lock_key)

        self._breaker.call("release_lock", _release, default=None, args_hint=(shard,))

    # ------------------------------------------------------------ реєстр перерозподілених ігор
    def record_redistributed(self, game_ids: List[int], target_shard: str) -> None:
        if not game_ids:
            return

        def _record():
            mapping = {str(int(gid)): target_shard for gid in game_ids}
            self.r.hset(REDISTRIBUTED_HASH_KEY, mapping=mapping)

        self._breaker.call("record_redistributed", _record, default=None, args_hint=(target_shard,))

    def get_redistributed_shards(self, game_ids: List[int]) -> Dict[int, str]:
        if not game_ids:
            return {}

        def _read():
            keys = [str(int(gid)) for gid in game_ids]
            values = self.r.hmget(REDISTRIBUTED_HASH_KEY, keys)
            return {int(gid): shard for gid, shard in zip(game_ids, values) if shard}

        return self._breaker.call("get_redistributed_shards", _read, default={})
