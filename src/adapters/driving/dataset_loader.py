"""Driving-адаптер data-generator: читає оброблений CSV датасету і передає рядки в IngestGameCommandPort."""
import ast
import csv
import itertools
import logging
import sys
import time
from typing import Callable, Iterator, List, Optional

from src.ports.inbound import IngestGameCommandPort
from src.ports.dtos import GameCreateCommandDTO, IngestReportDTO

log = logging.getLogger(__name__)
csv.field_size_limit(min(sys.maxsize, 2 ** 31 - 1))      # описи та відгуки бувають дуже довгими

# Можливі назви колонок у CSV -> поле системи (таблиця 1.2)
COLUMN_ALIASES = {
    "game_id": ["game_id", "appID", "AppID", "app_id"],
    "name": ["name", "Name"],
    "release_date": ["release_date", "Release date"],
    "price": ["price", "Price"],
    "required_age": ["required_age", "Required age"],
    "dlc_count": ["dlc_count", "DLC count"],
    "short_description": ["short_description"],
    "detailed_description": ["detailed_description", "About the game"],
    "reviews": ["reviews", "Reviews"],
    "estimated_owners": ["estimated_owners", "Estimated owners"],
    "peak_ccu": ["peak_ccu", "Peak CCU"],
    "positive": ["positive", "Positive"],
    "negative": ["negative", "Negative"],
    "recommendations": ["recommendations", "Recommendations"],
    "achievements": ["achievements", "Achievements"],
    "average_playtime_forever": ["average_playtime_forever", "Average playtime forever"],
    "median_playtime_2weeks": ["median_playtime_2weeks", "Median playtime two weeks"],
    "supported_languages": ["supported_languages", "Supported languages"],
    "full_audio_languages": ["full_audio_languages", "Full audio languages"],
    "genres": ["genres", "Genres"],
    "categories": ["categories", "Categories"],
    "developers": ["developers", "Developers"],
    "publishers": ["publishers", "Publishers"],
    "game_designers": ["game_designers"],
    "platforms": ["platforms"],
    "engine": ["engine"],
    "game_trailer": ["game_trailer"],
}


def parse_list(raw) -> List[str]:
    """Списки в CSV бувають у вигляді "['Action', 'Indie']" або "Action,Indie"."""
    if raw is None:
        return []
    text = str(raw).strip()
    if not text or text in ("[]", "nan", "None"):
        return []
    if text.startswith("["):
        try:
            return [str(x).strip() for x in ast.literal_eval(text) if str(x).strip()]
        except (ValueError, SyntaxError):
            text = text.strip("[]")
    return [part.strip().strip("'\"") for part in text.split(",") if part.strip().strip("'\"")]


def _int(raw, default=0) -> int:
    try:
        return int(float(raw))
    except (TypeError, ValueError):
        return default


def _float(raw, default=0.0) -> float:
    try:
        return float(raw)
    except (TypeError, ValueError):
        return default


def _pick(row: dict, field: str, default=""):
    for column in COLUMN_ALIASES[field]:
        if column in row and row[column] not in (None, ""):
            return row[column]
    return default


def row_to_command(row: dict) -> GameCreateCommandDTO:
    game_id = _pick(row, "game_id", None)
    return GameCreateCommandDTO(
        game_id=_int(game_id, None) if game_id is not None else None,
        name=str(_pick(row, "name")),
        price=_float(_pick(row, "price", 0)),
        min_age=_int(_pick(row, "required_age", 0)),
        release_date=str(_pick(row, "release_date")),
        short_description=str(_pick(row, "short_description")),
        detailed_description=str(_pick(row, "detailed_description")),
        engine=str(_pick(row, "engine")),
        genres=parse_list(_pick(row, "genres")),
        developers=parse_list(_pick(row, "developers")),
        publishers=parse_list(_pick(row, "publishers")),
        designers=parse_list(_pick(row, "game_designers")),
        platforms=parse_list(_pick(row, "platforms")),
        game_trailer=str(_pick(row, "game_trailer")),
        reviews=str(_pick(row, "reviews")),
        dlc_count=_int(_pick(row, "dlc_count", 0)),
        achievements=_int(_pick(row, "achievements", 0)),
        estimated_owners=str(_pick(row, "estimated_owners", "0 - 20000")),
        peak_ccu=_int(_pick(row, "peak_ccu", 0)),
        positive=_int(_pick(row, "positive", 0)),
        negative=_int(_pick(row, "negative", 0)),
        recommendations=_int(_pick(row, "recommendations", 0)),
        average_playtime_forever=_int(_pick(row, "average_playtime_forever", 0)),
        median_playtime_2weeks=_int(_pick(row, "median_playtime_2weeks", 0)),
        categories=parse_list(_pick(row, "categories")),
        supported_languages=parse_list(_pick(row, "supported_languages")),
        full_audio_languages=parse_list(_pick(row, "full_audio_languages")),
    )


def read_rows(path: str, loop: bool = False) -> Iterator[GameCreateCommandDTO]:
    """Рядки CSV по одному. loop=True - після кінця файлу читання починається спочатку:
    повторні рядки замінюють уже існуючі документи (навантаження запитами на модифікацію)."""
    while True:
        rows = 0
        with open(path, encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                rows += 1
                yield row_to_command(row)
        if not loop or rows == 0:
            return
        log.info("Файл %s прочитано до кінця, починаю спочатку (модифікація даних)", path)


MAX_RATE = 5000
WRITE_ATTEMPTS = 5          # вибори нового Primary в шарді тривають ~10-12 с, тому пакет повторюється
RETRY_DELAY = 5             # с між спробами


class DatasetLoader:
    """Читає CSV і передає рядки пакетами в IngestGameCommandPort.

    Швидкість задається функцією get_rate() (записів за секунду, значення повзунка з Redis
    config:loader:rate). Перед кожним пакетом швидкість читається заново, тому зміна повзунка
    діє одразу: пакет містить не більше rate рядків (і не більше batch_size), а після нього
    завантажувач чекає, щоб за секунду пройшло не більше rate записів. 0 - пауза.
    Якщо get_rate() повернула None (ключ ще не задано або Redis тимчасово недоступний),
    зберігається останнє відоме значення повзунка, а до першого прочитаного значення діє default_rate.
    Якщо get_rate не задано, дані пишуться з максимальною швидкістю.
    """

    def __init__(self, command_port: IngestGameCommandPort, batch_size: int = 1000,
                 get_rate: Optional[Callable[[], Optional[int]]] = None, default_rate: int = 500):
        self.command_port = command_port
        self.batch_size = batch_size
        self.get_rate = get_rate
        self.default_rate = default_rate
        self._last_rate: Optional[int] = None

    def current_rate(self) -> Optional[int]:
        if self.get_rate is None:
            return None
        rate = self.get_rate()
        if rate is not None:
            self._last_rate = min(MAX_RATE, max(0, int(rate)))
        effective = self.default_rate if self._last_rate is None else self._last_rate
        return min(MAX_RATE, max(0, int(effective)))

    def _ingest_with_retry(self, batch) -> IngestReportDTO:
        """Повторна спроба безпечна: save_many робить upsert за _id, тож дублікатів не буде."""
        for attempt in range(1, WRITE_ATTEMPTS + 1):
            try:
                return self.command_port.ingest_many(batch)
            except Exception as error:  # noqa: BLE001 - AutoReconnect, NotPrimaryError, тайм-аут тощо
                if attempt == WRITE_ATTEMPTS:
                    log.exception("Не вдалося записати пакет з %d рядків у MongoDB", len(batch))
                    raise
                log.warning("Пакет з %d рядків не записано (%s), спроба %d/%d через %d с",
                            len(batch), type(error).__name__, attempt, WRITE_ATTEMPTS, RETRY_DELAY)
                time.sleep(RETRY_DELAY)

    def load(self, path: str, limit: int = None, loop: bool = False) -> IngestReportDTO:
        total = IngestReportDTO()
        rows = read_rows(path, loop=loop)
        while limit is None or total.processed < limit:
            rate = self.current_rate()
            if rate == 0:                                    # пауза: чекаємо, поки повзунок зрушать
                time.sleep(1)
                continue
            size = self.batch_size if rate is None else min(self.batch_size, rate)
            if limit is not None:
                size = min(size, limit - total.processed)
            batch = list(itertools.islice(rows, size))
            if not batch:
                break
            started = time.monotonic()
            report = self._ingest_with_retry(batch)
            total.processed += report.processed
            total.saved += report.saved
            total.queued += report.queued
            total.dropped += report.dropped
            total.failed += report.failed
            total.errors.extend(report.errors[: max(0, 20 - len(total.errors))])
            if report.queued or report.dropped:
                log.info("Оброблено %d, збережено %d, у черзі %d, відхилено(переповнення) %d, з помилками %d "
                         "(швидкість %s записів/с)",
                         total.processed, total.saved, total.queued, total.dropped, total.failed,
                         rate if rate is not None else "макс.")
            else:
                log.info("Оброблено %d, збережено %d, з помилками %d (швидкість %s записів/с)",
                         total.processed, total.saved, total.failed, rate if rate is not None else "макс.")
            if rate is not None:                             # пакет з n рядків має зайняти n / rate секунд
                time.sleep(max(0.0, len(batch) / rate - (time.monotonic() - started)))
        return total
