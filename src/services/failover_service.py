"""Сервіс керування чергами недоступних шардів (відмовостійкість запису).

Сценарії:
1. Автоматичне повернення шарду: коли шард знову отримує Primary, накопичена черга
   пакетами дозаписується на нього через mongos, а в Kafka публікуються події для ES/Neo4j.
2. Переповнення черги (рішення адміністратора):
   - clear_queue: очистити чергу;
   - dump_queue_to_disk: вивантажити всі документи черги у .jsonl-файл на жорсткий диск;
   - redistribute_queue: рівномірно перерозподілити документи черги між іншими активними шардами.
"""
import logging
import os
import re
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

from bson import json_util

from src.adapters.driven.mongo_shard_router import is_shard_unavailable_error
from src.ports.dtos import ShardQueueActionResultDTO, ShardQueueStatusDTO
from src.ports.inbound import ShardFailoverPort
from src.ports.outbound import (
    CachePort,
    EventPublisherPort,
    ShardRoutingPort,
    ShardWriteQueuePort,
    StorageUnavailableError,
)
from src.services.command_service import COUNTER_SAVED

log = logging.getLogger(__name__)

DRAIN_BATCH = 500
SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9_.-]+")


def _safe_shard_name(shard: str) -> str:
    return SAFE_NAME_RE.sub("_", shard.strip()) or "shard"


class ShardFailoverService(ShardFailoverPort):
    """Use-case шар для відкладеного запису на недоступні шарди й обробки переповнення черги."""

    def __init__(
        self,
        shard_router: ShardRoutingPort,
        shard_queue: ShardWriteQueuePort,
        event_publisher: Optional[EventPublisherPort] = None,
        cache: Optional[CachePort] = None,
        dump_dir: str = "dumps",
    ):
        self.shard_router = shard_router
        self.shard_queue = shard_queue
        self.event_publisher = event_publisher
        self.cache = cache
        self.dump_dir = dump_dir

    # ------------------------------------------------------------ допоміжні методи
    def _acquire_with_wait(self, shard: str, wait_seconds: float = 3.0) -> str:
        if not getattr(self.shard_queue, "is_available", lambda: True)():
            raise StorageUnavailableError(
                "Redis недоступний: керування чергами шардів тимчасово не працює, спробуйте пізніше."
            )
        deadline = time.monotonic() + wait_seconds
        while True:
            token = self.shard_queue.acquire_lock(shard, ttl_seconds=60)
            if token:
                return token
            if not getattr(self.shard_queue, "is_available", lambda: True)():
                raise StorageUnavailableError(
                    "Redis недоступний: керування чергами шардів тимчасово не працює, спробуйте пізніше."
                )
            if time.monotonic() >= deadline:
                raise StorageUnavailableError(
                    f"Над чергою шарду {shard} вже виконується інша операція, спробуйте за кілька секунд."
                )
            time.sleep(0.1)

    def _publish_events(self, game_ids: List[int]) -> None:
        if not self.event_publisher or not game_ids:
            return
        for gid in game_ids:
            self.event_publisher.publish_game_created_event(int(gid))
        self.event_publisher.flush()

    def _inc(self, key: str, amount: int) -> None:
        if self.cache and amount > 0:
            self.cache.increment(key, amount)

    # ------------------------------------------------------------ стан черг і сповіщень
    def get_queue_statuses(self) -> List[ShardQueueStatusDTO]:
        shards = sorted(set(self.shard_router.all_shards()) | set(self.shard_queue.known_shards()))
        healthy = set(self.shard_router.healthy_shards())
        max_size = self.shard_queue.get_max_size()
        statuses: List[ShardQueueStatusDTO] = []
        for shard in shards:
            overflow_info = self.shard_queue.get_overflow(shard)
            queued = self.shard_queue.size(shard)
            is_overflow = bool(overflow_info) or (queued >= max_size and max_size > 0)
            statuses.append(ShardQueueStatusDTO(
                shard=shard,
                status="online" if shard in healthy else "offline",
                queued=queued,
                max_size=max_size,
                overflow=is_overflow,
                overflow_dropped=self.shard_queue.get_dropped(shard),
                overflow_since=(overflow_info.get("since", "") if isinstance(overflow_info, dict)
                                else (datetime.now().strftime("%Y-%m-%d %H:%M:%S") if is_overflow else "")),
                last_action=self.shard_queue.get_last_action(shard),
                healthy_shards=sorted(s for s in healthy if s != shard),
            ))
        return statuses

    # ------------------------------------------------------------ дія 1: очистити чергу
    def clear_queue(self, shard: str) -> ShardQueueActionResultDTO:
        token = self._acquire_with_wait(shard)
        try:
            removed = self.shard_queue.clear(shard)
            self._inc("stats:queue:cleared", removed)
            now = datetime.now().strftime("%H:%M:%S")
            msg = f"Чергу шарду {shard} очищено адміністратором: видалено {removed} записів ({now})."
            self.shard_queue.set_last_action(shard, msg)
            log.warning("Адміністратор очистив чергу шарду %s: видалено %d записів", shard, removed)
            return ShardQueueActionResultDTO(shard=shard, action="clear", processed=removed, message=msg)
        finally:
            self.shard_queue.release_lock(shard, token)

    # ------------------------------------------------------------ дія 2: вивантажити на жорсткий диск
    def dump_queue_to_disk(self, shard: str) -> ShardQueueActionResultDTO:
        token = self._acquire_with_wait(shard)
        try:
            docs = self.shard_queue.peek_all(shard)
            if not docs:
                self.shard_queue.clear_overflow(shard)
                msg = f"Черга шарду {shard} порожня — вивантажувати нічого."
                return ShardQueueActionResultDTO(shard=shard, action="dump", processed=0, message=msg)

            os.makedirs(self.dump_dir, exist_ok=True)
            stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            safe = _safe_shard_name(shard)
            base_name = f"shard_{safe}_{stamp}"
            filename = f"{base_name}.jsonl"
            full_path = Path(self.dump_dir) / filename
            suffix = 1
            while full_path.exists():
                filename = f"{base_name}_{suffix}.jsonl"
                full_path = Path(self.dump_dir) / filename
                suffix += 1

            tmp_path = Path(self.dump_dir) / f".{filename}.tmp"
            with open(tmp_path, "w", encoding="utf-8", newline="\n") as fh:
                for doc in docs:
                    fh.write(json_util.dumps(doc, ensure_ascii=False))
                    fh.write("\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, full_path)

            size_bytes = full_path.stat().st_size
            size_kb = round(size_bytes / 1024, 1)
            self.shard_queue.ack_batch(shard, len(docs))
            self._inc("stats:queue:dumped", len(docs))
            now = datetime.now().strftime("%H:%M:%S")
            msg = (f"Вивантажено {len(docs)} записів з черги {shard} на жорсткий диск: "
                   f"{filename} ({size_kb} КБ, {now}).")
            self.shard_queue.set_last_action(shard, msg)
            log.warning("Адміністратор вивантажив чергу шарду %s на диск: %d записів -> %s (%s КБ)",
                        shard, len(docs), full_path, size_kb)
            return ShardQueueActionResultDTO(
                shard=shard,
                action="dump",
                processed=len(docs),
                message=msg,
                details={
                    "filename": filename,
                    "path": str(full_path),
                    "size_bytes": size_bytes,
                    "size_kb": size_kb,
                },
            )
        finally:
            self.shard_queue.release_lock(shard, token)

    # ------------------------------------------------------------ дія 3: перерозподілити між іншими шардами
    def redistribute_queue(self, shard: str) -> ShardQueueActionResultDTO:
        token = self._acquire_with_wait(shard)
        try:
            targets = [s for s in self.shard_router.healthy_shards() if s != shard]
            if not targets:
                raise StorageUnavailableError(
                    "Немає активних шардів для перерозподілу даних. Спробуйте вивантажити чергу на диск."
                )
            docs = self.shard_queue.peek_all(shard)
            if not docs:
                self.shard_queue.clear_overflow(shard)
                msg = f"Черга шарду {shard} порожня — перерозподіляти нічого."
                return ShardQueueActionResultDTO(shard=shard, action="redistribute", processed=0, message=msg)

            buckets: Dict[str, List[dict]] = {t: [] for t in targets}
            for idx, doc in enumerate(docs):
                buckets[targets[idx % len(targets)]].append(doc)

            written_per_target: Dict[str, int] = {}
            all_written_ids: List[int] = []
            for target, target_docs in buckets.items():
                if not target_docs:
                    continue
                target_written = 0
                for start in range(0, len(target_docs), DRAIN_BATCH):
                    chunk = target_docs[start : start + DRAIN_BATCH]
                    self.shard_router.write_direct_to_shard(target, chunk)
                    chunk_ids = [int(d["_id"]) for d in chunk]
                    self.shard_queue.record_redistributed(chunk_ids, target)
                    all_written_ids.extend(chunk_ids)
                    target_written += len(chunk)
                written_per_target[target] = target_written
                self._inc(f"stats:shard:written:{target}", target_written)

            self.shard_queue.ack_batch(shard, len(docs))
            self._inc("stats:queue:redistributed", len(docs))
            self._inc(COUNTER_SAVED, len(docs))
            self._publish_events(all_written_ids)

            breakdown = ", ".join(f"{t}: +{n}" for t, n in sorted(written_per_target.items()))
            now = datetime.now().strftime("%H:%M:%S")
            msg = f"Перерозподілено {len(docs)} записів з черги {shard} між активними шардами ({breakdown}) о {now}."
            self.shard_queue.set_last_action(shard, msg)
            log.warning("Адміністратор перерозподілив %d записів з черги %s -> %s", len(docs), shard, breakdown)
            return ShardQueueActionResultDTO(
                shard=shard,
                action="redistribute",
                processed=len(docs),
                message=msg,
                details={"targets": written_per_target},
            )
        finally:
            self.shard_queue.release_lock(shard, token)

    # ------------------------------------------------------------ автоматичне дозаписування після повернення шарду
    def drain_shard(self, shard: str, non_blocking: bool = False) -> ShardQueueActionResultDTO:
        if not self.shard_router.is_shard_healthy(shard):
            if non_blocking:
                return ShardQueueActionResultDTO(shard=shard, action="drain", processed=0,
                                                 message=f"Шард {shard} ще недоступний.")
            raise StorageUnavailableError(f"Шард {shard} досі недоступний, дозапис неможливий.")

        token = self.shard_queue.acquire_lock(shard, ttl_seconds=60) if non_blocking else self._acquire_with_wait(shard)
        if not token:
            return ShardQueueActionResultDTO(shard=shard, action="drain", processed=0,
                                             message=f"Черга {shard} вже обробляється.")

        drained = 0
        try:
            while True:
                batch = self.shard_queue.peek_batch(shard, DRAIN_BATCH)
                if not batch:
                    break
                try:
                    self.shard_router.write_to_shard(shard, batch)
                except Exception as error:
                    if is_shard_unavailable_error(error):
                        self.shard_router.mark_unhealthy(shard, str(error)[:160])
                        log.warning("Шард %s знову відключився під час дозапису черги (%d вже дозаписано): %s",
                                    shard, drained, error)
                        break
                    raise
                self.shard_queue.ack_batch(shard, len(batch))
                drained += len(batch)
                self._inc(f"stats:shard:written:{shard}", len(batch))
                self._inc("stats:queue:drained", len(batch))
                self._inc(COUNTER_SAVED, len(batch))
                self._publish_events([int(d["_id"]) for d in batch])

            if self.shard_queue.size(shard) < self.shard_queue.get_max_size():
                self.shard_queue.clear_overflow(shard)

            if drained > 0:
                now = datetime.now().strftime("%H:%M:%S")
                msg = f"Шард {shard} повернувся: автоматично дозаписано {drained} записів з черги о {now}."
                self.shard_queue.set_last_action(shard, msg)
                log.info("Шард %s повернувся в роботу: дозаписано %d записів з черги", shard, drained)
            else:
                msg = f"Черга шарду {shard} порожня."
            return ShardQueueActionResultDTO(shard=shard, action="drain", processed=drained, message=msg)
        finally:
            self.shard_queue.release_lock(shard, token)

    def drain_recovered_shards(self) -> List[ShardQueueActionResultDTO]:
        results: List[ShardQueueActionResultDTO] = []
        if not self.shard_router.is_sharded or not getattr(self.shard_queue, "is_available", lambda: True)():
            return results
        shards = sorted(set(self.shard_router.all_shards()) | set(self.shard_queue.known_shards()))
        for shard in shards:
            if self.shard_queue.size(shard) > 0 and self.shard_router.is_shard_healthy(shard):
                res = self.drain_shard(shard, non_blocking=True)
                if res.processed > 0:
                    results.append(res)
        return results

    # ------------------------------------------------------------ перегляд і відновлення файлів дампів на диску
    def dump_file_path(self, filename: str) -> str:
        clean = os.path.basename(filename)
        if clean != filename or not clean.endswith(".jsonl") or clean.startswith("."):
            raise ValueError("Некоректна назва файлу дампу")
        path = Path(self.dump_dir) / clean
        if not path.is_file():
            raise KeyError(f"Файл дампу {clean} не знайдено")
        return str(path)

    def list_dumps(self) -> List[dict]:
        folder = Path(self.dump_dir)
        if not folder.is_dir():
            return []
        items = []
        for entry in sorted(folder.glob("*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True):
            st = entry.stat()
            records = 0
            try:
                with open(entry, "r", encoding="utf-8") as fh:
                    for line in fh:
                        if line.strip():
                            records += 1
            except OSError:
                continue
            name = entry.name
            shard_guess = ""
            if name.startswith("shard_"):
                parts = name[len("shard_"):].rsplit("_", 2)
                if len(parts) >= 3:
                    shard_guess = parts[0]
            items.append({
                "filename": name,
                "shard": shard_guess,
                "records": records,
                "size_kb": round(st.st_size / 1024, 1),
                "created_at": datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M:%S"),
            })
        return items

    def restore_dump(self, filename: str) -> ShardQueueActionResultDTO:
        """Дозаписує збережений .jsonl дамп назад у кластер (коли шард повернувся)."""
        path = self.dump_file_path(filename)
        docs = []
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    docs.append(json_util.loads(line))
        if not docs:
            return ShardQueueActionResultDTO(shard="*", action="restore", processed=0,
                                             message=f"Файл {filename} порожній.")

        grouped: Dict[str, List[dict]] = {}
        for doc in docs:
            target = self.shard_router.shard_for_id(int(doc["_id"])) or "default"
            grouped.setdefault(target, []).append(doc)

        written = 0
        queued = 0
        written_ids: List[int] = []
        for target, target_docs in grouped.items():
            if target != "default" and not self.shard_router.is_shard_healthy(target):
                enq, _, _ = self.shard_queue.enqueue(target, target_docs)
                queued += enq
                continue
            for start in range(0, len(target_docs), DRAIN_BATCH):
                chunk = target_docs[start : start + DRAIN_BATCH]
                self.shard_router.write_to_shard(target, chunk)
                written += len(chunk)
                written_ids.extend(int(d["_id"]) for d in chunk)
                self._inc(f"stats:shard:written:{target}", len(chunk))

        self._inc(COUNTER_SAVED, written)
        self._publish_events(written_ids)
        msg = f"Відновлено з файлу {filename}: записано {written} док." + (f", у черзі {queued}" if queued else "")
        log.info(msg)
        return ShardQueueActionResultDTO(
            shard=",".join(sorted(grouped)),
            action="restore",
            processed=written,
            message=msg,
            details={"filename": filename, "written": written, "queued": queued},
        )
