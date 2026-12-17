"""Читання файлів логів для сторінки «Логи» (розділ 15.3-15.4).

Кожен сервіс пише у свій файл logs/{service}.log (web, sync-worker, data-loader, load-reader).
Рядок логу: "2026-12-15 17:42:09,695 INFO web src.services.query_service Пошук 'space': ..."
Папка ./logs підключена в усі контейнери, тому контейнер web бачить логи всіх сервісів.
"""
import glob
import heapq
import os
import re
from collections import deque
from typing import Dict, List, Optional

LINE_RE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}) (DEBUG|INFO|WARNING|ERROR|CRITICAL) (\S+) ")


def parse_line(line: str, previous: Optional[dict] = None) -> dict:
    """Рядок без дати (наприклад, рядок traceback) отримує час, рівень і сервіс попереднього рядка."""
    match = LINE_RE.match(line)
    if match:
        time, level, service = match.groups()
    elif previous:
        time, level, service = previous["time"], previous["level"], previous["service"]
    else:
        time, level, service = "", "", ""
    return {"time": time, "level": level, "service": service, "text": line.rstrip("\n")}


def _parse_lines(lines):
    """Генератор: рядки розбираються по одному, а не всі разом у пам'яті."""
    previous = None
    for line in lines:
        previous = parse_line(line, previous)
        yield previous


class LogReader:

    def __init__(self, log_dir: str):
        self.log_dir = log_dir

    def _current_files(self) -> List[str]:
        return sorted(glob.glob(os.path.join(self.log_dir, "*.log")))

    def _all_files(self) -> List[str]:
        """Поточні файли і файли після ротації (web.log.1 ... web.log.5)."""
        return sorted(glob.glob(os.path.join(self.log_dir, "*.log")) + glob.glob(os.path.join(self.log_dir, "*.log.*")))

    @staticmethod
    def _read(path: str):
        """Файл читається по рядку. Раніше readlines() завантажував у пам'ять усі файли разом з ротованими
        (до 6 файлів по 10 МБ на кожен сервіс), і один пошук по логах займав сотні мегабайт."""
        try:
            with open(path, encoding="utf-8", errors="replace") as f:
                yield from f
        except OSError:
            return

    def tail(self, n: int = 500) -> List[dict]:
        """Останні n рядків з усіх сервісів, від старіших до новіших."""
        entries = []
        for path in self._current_files():
            entries.extend(deque(_parse_lines(self._read(path)), maxlen=n))
        entries.sort(key=lambda e: e["time"])          # sort стабільний: порядок рядків з одного файлу зберігається
        return entries[-n:]

    def search(self, text: str = "", level: str = "", service: str = "", since: str = "", until: str = "",
               limit: int = 200) -> List[dict]:
        """Пошук по всіх файлах логів, від новіших рядків до старіших. since/until: '2026-12-15T17:40'."""
        text, since, until = text.lower(), since.replace("T", " "), until.replace("T", " ")

        def matches():
            for path in self._all_files():
                for entry in _parse_lines(self._read(path)):
                    if text and text not in entry["text"].lower():
                        continue
                    if level and entry["level"] != level:
                        continue
                    if service and entry["service"] != service:
                        continue
                    if since and entry["time"] < since:
                        continue
                    if until and entry["time"][:len(until)] > until:
                        continue
                    yield entry

        # у пам'яті тримаються лише limit найновіших рядків (як sorted(..., reverse=True)[:limit])
        return heapq.nlargest(limit, matches(), key=lambda e: e["time"])

    def follower(self) -> "LogFollower":
        return LogFollower(self)


def _size(path: str) -> int:
    """Розмір файлу; файл міг зникнути між glob і getsize (ротація) - тоді 0, а не обрив потоку логів."""
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


class LogFollower:
    """Повертає тільки нові рядки, які з'явились у файлах з минулого виклику (для SSE)."""

    def __init__(self, reader: LogReader):
        self.reader = reader
        self.positions: Dict[str, int] = {path: _size(path) for path in reader._current_files()}
        self.previous: Dict[str, dict] = {}

    def read_new(self) -> List[dict]:
        entries = []
        for path in self.reader._current_files():
            size = _size(path)
            position = self.positions.get(path, 0)        # новий файл читаємо з початку
            if size < position:                           # файл ротовано - читаємо новий з початку
                position = 0
            if size == position:
                continue
            # файл читається в байтах: на Windows рядки закінчуються \r\n, і в текстовому режимі
            # позиція в символах не збігалася б з позицією в байтах
            try:
                with open(path, "rb") as f:
                    f.seek(position)
                    chunk = f.read()
            except OSError:
                continue
            # неповний останній рядок дочитаємо наступного разу
            complete = chunk[: chunk.rfind(b"\n") + 1]
            self.positions[path] = position + len(complete)
            for line in complete.decode("utf-8", errors="replace").splitlines():
                entry = parse_line(line, self.previous.get(path))
                self.previous[path] = entry
                entries.append(entry)
        entries.sort(key=lambda e: e["time"])
        return entries
