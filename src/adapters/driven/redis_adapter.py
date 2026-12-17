import functools
import json
import logging
import sys
import threading
import time
from typing import Dict, List, Optional

from src.ports.outbound import CachePort

log = logging.getLogger(__name__)

RETRY_AFTER = 10        # с: стільки часу після збою Redis не опитується (без фонового монітора)
MONITOR_INTERVAL = 3.0  # с: інтервал фонової перевірки доступності та відновлення Redis


def _clone_default(default):
    return default.copy() if isinstance(default, (list, dict)) else default


def safe(default=None):
    """Якщо Redis недоступний, метод не падає: повертає «кеш порожній» і пише WARNING (розділ 18.2).
    Система працює без функцій Redis, але без помилок і без затримок на кожному запиті."""
    def decorator(method):
        @functools.wraps(method)
        def wrapper(self, *args, **kwargs):
            return self.call(
                method.__name__,
                lambda: method(self, *args, **kwargs),
                default=default,
                args_hint=args[:1],
            )
        return wrapper
    return decorator


class RedisAdapter(CachePort):
    """Redis: кеш результатів пошуку/фільтрів (cache-aside з TTL) і атомарні лічильники.

    Ключі:
      search:query:{normalized_tokens}  -> JSON-масив [[game_id, фрагмент], ...]
      filter:{platform}:{designer}      -> JSON-масив [game_id, ...]
      facets:catalog                    -> JSON зі списками жанрів і платформ
      search:recent                     -> список 20 останніх пошукових запитів користувачів
      config:*                          -> налаштування з інтерфейсу (швидкість, рівні логування)
      stats:*                           -> лічильники (INCR)
    """

    def __init__(self, client, retry_after: float = RETRY_AFTER, start_monitor: bool = False,
                 monitor_interval: float = MONITOR_INTERVAL):
        self.r = client       # redis.Redis(host=..., decode_responses=True, socket_timeout=...)
        self.retry_after = retry_after
        self.down_until = 0.0  # до якого моменту Redis вважається недоступним (див. call)
        self._probe_lock = threading.Lock()
        self._monitor_active = False
        self._stop_monitor = threading.Event()
        self._monitor_thread: Optional[threading.Thread] = None
        if start_monitor:
            self.start_monitoring(monitor_interval)

    def is_down(self) -> bool:
        """Чи вважається Redis зараз недоступним (миттєва перевірка без мережевих викликів)."""
        if self.down_until <= 0.0:
            return False
        if self._monitor_active:
            return True
        return time.monotonic() < self.down_until

    def mark_down(self, method_name: str, error: Exception, args_hint=()) -> None:
        was_down = self.is_down()
        self.down_until = time.monotonic() + self.retry_after
        if not was_down:
            if self._monitor_active:
                log.warning("Redis недоступний (%s), %s пропущено: %s. Перевірка відновлення у фоні",
                            method_name, args_hint, type(error).__name__)
            else:
                log.warning("Redis недоступний (%s), %s пропущено: %s. Наступна спроба через %d с",
                            method_name, args_hint, type(error).__name__, int(self.retry_after))

    def mark_up(self) -> None:
        if self.down_until > 0.0:
            self.down_until = 0.0
            log.info("Redis знову доступний: кеш, лічильники та черги відновлено")

    def call(self, method_name: str, func, default=None, args_hint=()):
        """Виконує операцію в Redis із circuit breaker: при збої наступні запити не блокуються."""
        if self.down_until > 0.0:
            if self._monitor_active or time.monotonic() < self.down_until:
                return _clone_default(default)
            # Без фонового монітора після паузи пробує лише один потік, решта повертають default миттєво
            if not self._probe_lock.acquire(blocking=False):
                return _clone_default(default)
            try:
                result = func()
                self.mark_up()
                return result
            except Exception as error:  # noqa: BLE001 - redis.ConnectionError, TimeoutError тощо
                self.mark_down(method_name, error, args_hint)
                return _clone_default(default)
            finally:
                self._probe_lock.release()
        try:
            return func()
        except Exception as error:  # noqa: BLE001 - redis.ConnectionError, TimeoutError тощо
            self.mark_down(method_name, error, args_hint)
            return _clone_default(default)

    def start_monitoring(self, interval: float = MONITOR_INTERVAL) -> None:
        """Фоновий потік перевірки доступності Redis: HTTP-запити користувачів ніколи не чекають тайм-аут."""
        if self._monitor_thread is not None and self._monitor_thread.is_alive():
            return
        self._stop_monitor.clear()
        self._monitor_active = True

        def loop():
            while not self._stop_monitor.wait(interval):
                if sys.is_finalizing():
                    break
                try:
                    self.r.ping()
                except Exception as error:  # noqa: BLE001 - Redis недоступний
                    if self._stop_monitor.is_set() or sys.is_finalizing():
                        break
                    self.mark_down("ping", error)
                else:
                    self.mark_up()

        self._monitor_thread = threading.Thread(target=loop, name="redis-health-monitor", daemon=True)
        self._monitor_thread.start()

    def stop_monitoring(self) -> None:
        self._stop_monitor.set()
        self._monitor_active = False
        thread = self._monitor_thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=2.0)

    @staticmethod
    def search_key(normalized_query: str) -> str:
        return f"search:query:{normalized_query}"

    @staticmethod
    def filter_key(platform: str, designer: str) -> str:
        return f"filter:{platform.strip().lower()}:{designer.strip().lower()}"

    def _get_ids(self, key: str) -> Optional[list]:
        raw = self.r.get(key)
        return json.loads(raw) if raw is not None else None

    @safe()
    def get_search_cache(self, normalized_query: str) -> Optional[list]:
        return self._get_ids(self.search_key(normalized_query))

    @safe()
    def set_search_cache(self, normalized_query: str, hits: list, ttl: int) -> None:
        self.r.set(self.search_key(normalized_query), json.dumps(hits, ensure_ascii=False), ex=ttl)

    @safe()
    def get_filter_cache(self, platform: str, designer: str) -> Optional[List[int]]:
        return self._get_ids(self.filter_key(platform, designer))

    @safe()
    def set_filter_cache(self, platform: str, designer: str, game_ids: List[int], ttl: int) -> None:
        self.r.set(self.filter_key(platform, designer), json.dumps(game_ids), ex=ttl)

    @safe()
    def get_json(self, key: str):
        raw = self.r.get(key)
        return json.loads(raw) if raw is not None else None

    @safe()
    def set_json(self, key: str, value, ttl: Optional[int]) -> None:
        self.r.set(key, json.dumps(value, ensure_ascii=False), ex=ttl)

    @safe()
    def delete(self, key: str) -> None:
        self.r.delete(key)

    @safe(default=0)
    def delete_by_prefix(self, prefix: str) -> int:
        deleted = 0
        batch = []
        for key in self.r.scan_iter(match=f"{prefix}*", count=200):
            batch.append(key)
            if len(batch) >= 200:
                deleted += int(self.r.unlink(*batch))
                batch.clear()
        if batch:
            deleted += int(self.r.unlink(*batch))
        return deleted

    @safe()
    def push_to_list(self, key: str, value, max_len: int) -> None:
        pipe = self.r.pipeline()
        pipe.lpush(key, json.dumps(value, ensure_ascii=False))
        pipe.ltrim(key, 0, max_len - 1)                       # у списку лишаються тільки останні max_len записів
        pipe.execute()

    @safe(default=[])
    def get_list(self, key: str) -> list:
        return [json.loads(v) for v in self.r.lrange(key, 0, -1)]

    @safe(default=0)
    def increment(self, counter: str, amount: int = 1) -> int:
        return int(self.r.incrby(counter, amount))           # атомарна операція, безпечна для кількох процесів

    @safe(default={})
    def get_counters(self) -> Dict[str, int]:
        keys = sorted(self.r.scan_iter(match="stats:*", count=100))
        values = self.r.mget(keys) if keys else []
        return {k: int(v or 0) for k, v in zip(keys, values)}
