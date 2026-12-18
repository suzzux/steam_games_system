"""Driving-адаптер load-reader: фонове читання з бази з регульованою швидкістю (розділ 16.2).

Працює як демон: результати запитів нікуди не виводяться, видно лише лічильники
stats:reader:* на сторінці «Моніторинг» і рядки DEBUG у лозі. Запити йдуть тими самими
вхідними портами, що й запити користувачів, тобто проходять увесь шлях:
кеш Redis -> Elasticsearch / Neo4j -> MongoDB.
"""
import logging
import random
import threading
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from typing import Callable, Optional, Tuple

from src.ports.inbound import (
    GetGameDetailsQueryPort, ListGamesQueryPort, SearchGamesQueryPort, FilterGamesByRelationsQueryPort,
)
from src.ports.outbound import CachePort
from src.ports.dtos import GameFilterDTO

log = logging.getLogger(__name__)

WORDS = ["space", "shooter", "puzzle", "racing", "zombie", "strategy", "adventure", "horror", "survival", "farm",
         "war", "magic", "dragon", "city", "football", "anime", "pixel", "story", "multiplayer", "open world"]
PLATFORMS = ["PC", "PS5", "PS4", "Xbox Series X/S", "Xbox One", "Nintendo Switch 2", "Nintendo Switch 1", "Wii U"]
SORTS = ["release_desc", "release_asc", "price_asc", "price_desc", "positive_desc", "ccu_desc", "name_asc"]
MAX_REPEAT_SHARE = 0.2          # не більше 20 % запитів повторюються
HISTORY_SIZE = 100              # з яких запитів обирається повтор
MAX_RATE = 1000
FLUSH_INTERVAL = 0.25           # як часто скидати накопичені лічильники stats:reader:* у Redis
RATE_CHECK_INTERVAL = 0.5       # як часто перечитувати повзунок config:reader:rate


class BackgroundReader:

    def __init__(self, details: GetGameDetailsQueryPort, catalog: ListGamesQueryPort,
                 search: SearchGamesQueryPort, relations: FilterGamesByRelationsQueryPort,
                 cache: CachePort, get_rate: Callable[[], Optional[int]], threads: int = 16,
                 flush_interval: float = FLUSH_INTERVAL, rate_check_interval: float = RATE_CHECK_INTERVAL):
        self.details = details
        self.catalog = catalog
        self.search = search
        self.relations = relations
        self.cache = cache
        self.get_rate = get_rate
        self._last_rate = 0
        self._threads = max(1, int(threads))
        self.flush_interval = max(0.01, float(flush_interval))
        self.rate_check_interval = max(0.01, float(rate_check_interval))
        self.pool = ThreadPoolExecutor(max_workers=self._threads)
        self.history = deque(maxlen=HISTORY_SIZE)       # останні запити (для повторів)
        self.game_ids = deque(maxlen=1000)               # id, які траплялись у результатах каталогу
        self.designers = deque(maxlen=200)               # дизайнери з карток ігор (для фільтра за зв'язками)

    def current_rate(self) -> int:
        """Остання відома швидкість повзунка: при збої Redis (None) навантаження не скидається."""
        rate = self.get_rate()
        if rate is not None:
            self._last_rate = min(MAX_RATE, max(0, int(rate)))
        return self._last_rate

    # ------------------------------------------------------------ вибір запиту
    def new_query(self) -> tuple:
        kind = random.choice(["card", "catalog", "search", "relations"])
        if kind == "card" and self.game_ids:
            return ("card", random.choice(self.game_ids))
        if kind == "search":
            return ("search", " ".join(random.sample(WORDS, random.randint(1, 2))))
        if kind == "relations" and self.designers:
            return ("relations", random.choice(PLATFORMS), random.choice(self.designers))
        return ("catalog", random.choice(PLATFORMS + [""]), random.choice(SORTS), random.randint(1, 20))

    def next_query(self) -> tuple:
        """З імовірністю 0,2 повторюється один з останніх 100 запитів, інакше створюється новий."""
        if self.history and random.random() < MAX_REPEAT_SHARE:
            return random.choice(self.history), True
        query = self.new_query()
        self.history.append(query)
        return query, False

    # ------------------------------------------------------------ виконання запиту
    def execute(self, query: tuple) -> None:
        started = time.perf_counter()
        kind = query[0]
        if kind == "card":
            game = self.details.get_details(query[1])
            self.designers.extend(game.designers)
        elif kind == "catalog":
            page = self.catalog.list_games(GameFilterDTO(platform=query[1] or None, sort=query[2], page=query[3]))
            self.game_ids.extend(item.game_id for item in page.items)
        elif kind == "search":
            self.search.search_games(query[1], remember=False)       # не потрапляє в «останні запити користувачів»
        else:
            self.relations.filter_by_relations(query[1], query[2])
        log.debug("Фонове читання %s: %.1f мс", query, (time.perf_counter() - started) * 1000)

    def _safe_execute(self, query: tuple) -> bool:
        try:
            self.execute(query)
            return True
        except KeyError:                       # гру встигли видалити - це не помилка системи
            return True
        except Exception as error:  # noqa: BLE001 - фонове читання не зупиняється через один запит
            log.warning("Фонове читання %s завершилось помилкою: %s", query, error)
            return False

    def _flush_stats(self, total: int, repeated: int, errors: int) -> None:
        if total:
            self.cache.increment("stats:reader:total", total)
        if repeated:
            self.cache.increment("stats:reader:repeated", repeated)
        if errors:
            self.cache.increment("stats:reader:errors", errors)

    @staticmethod
    def _collect_completed(in_flight: dict, timeout: float) -> Tuple[int, int, int]:
        if not in_flight:
            return 0, 0, 0
        done, _ = wait(in_flight, timeout=timeout, return_when=FIRST_COMPLETED)
        total = repeated = errors = 0
        for fut in done:
            is_repeated = in_flight.pop(fut)
            total += 1
            if is_repeated:
                repeated += 1
            if not fut.result():
                errors += 1
        return total, repeated, errors

    def run_second(self, rate: int) -> None:
        """Виконує rate запитів паралельно в пулі потоків, періодично оновлюючи stats:reader:* у Redis."""
        in_flight: dict = {}
        submitted = 0
        pending_total = pending_repeated = pending_errors = 0
        last_flush = time.monotonic()

        while submitted < rate or in_flight:
            while submitted < rate and len(in_flight) < self._threads:
                query, repeated = self.next_query()
                in_flight[self.pool.submit(self._safe_execute, query)] = repeated
                submitted += 1
            t, r, e = self._collect_completed(in_flight, timeout=self.flush_interval)
            pending_total += t
            pending_repeated += r
            pending_errors += e
            now = time.monotonic()
            if pending_total and (now - last_flush >= self.flush_interval or not in_flight):
                self._flush_stats(pending_total, pending_repeated, pending_errors)
                pending_total = pending_repeated = pending_errors = 0
                last_flush = now

    def run_forever(self, stop_event: Optional[threading.Event] = None) -> None:
        log.info("load-reader запущено, швидкість задається ключем config:reader:rate")
        in_flight: dict = {}
        pending_total = pending_repeated = pending_errors = 0
        now = time.monotonic()
        last_flush = now
        last_rate_check = now - self.rate_check_interval
        window_start = now
        submitted_in_window = 0
        rate = 0

        while stop_event is None or not stop_event.is_set():
            now = time.monotonic()
            if now - last_rate_check >= self.rate_check_interval:
                rate = self.current_rate()
                last_rate_check = now

            if submitted_in_window == 0 or now - window_start >= 1.0:
                window_start = now
                submitted_in_window = 0

            while rate > 0 and submitted_in_window < rate and len(in_flight) < self._threads:
                query, repeated = self.next_query()
                in_flight[self.pool.submit(self._safe_execute, query)] = repeated
                submitted_in_window += 1

            if in_flight:
                remaining_window = max(0.01, window_start + 1.0 - time.monotonic())
                remaining_rate_check = max(0.01, last_rate_check + self.rate_check_interval - time.monotonic())
                wait_for = min(self.flush_interval, remaining_window, remaining_rate_check)
                t, r, e = self._collect_completed(in_flight, timeout=wait_for)
                pending_total += t
                pending_repeated += r
                pending_errors += e
            else:
                if rate == 0:
                    sleep_for = self.rate_check_interval
                else:
                    remaining_window = max(0.0, window_start + 1.0 - time.monotonic())
                    remaining_rate_check = max(0.0, last_rate_check + self.rate_check_interval - time.monotonic())
                    sleep_for = min(remaining_window, remaining_rate_check)
                if sleep_for > 0:
                    if stop_event is not None:
                        stop_event.wait(sleep_for)
                    else:
                        time.sleep(sleep_for)

            now = time.monotonic()
            if pending_total and (now - last_flush >= self.flush_interval or not in_flight):
                self._flush_stats(pending_total, pending_repeated, pending_errors)
                pending_total = pending_repeated = pending_errors = 0
                last_flush = now

        while in_flight:
            t, r, e = self._collect_completed(in_flight, timeout=self.flush_interval)
            pending_total += t
            pending_repeated += r
            pending_errors += e
        if pending_total:
            self._flush_stats(pending_total, pending_repeated, pending_errors)
