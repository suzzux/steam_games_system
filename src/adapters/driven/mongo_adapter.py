import logging
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Dict, List, Optional, Tuple

from mongoengine.errors import NotUniqueError
from pymongo import ASCENDING, DESCENDING, ReplaceOne, ReturnDocument
from pymongo.errors import BulkWriteError, DuplicateKeyError
from pymongo.read_preferences import ReadPreference
from pymongo.write_concern import WriteConcern

from src.ports.outbound import (
    CachePort,
    DuplicateGameError,
    GameDocumentRepositoryPort,
    GameQueuedError,
    ShardRoutingPort,
    ShardWriteQueuePort,
    StorageUnavailableError,
)
from src.ports.dtos import GameFilterDTO
from src.domain.entities import Game
from src.adapters.driven.mongo_mapper import game_to_document, document_to_game, game_to_model, model_to_game
from src.adapters.driven.mongo_models import GameDocument, bind_orm
from src.adapters.driven.mongo_shard_router import (
    extract_unavailable_shard,
    is_shard_unavailable_error,
)

log = logging.getLogger(__name__)

MAJORITY = {"w": "majority", "wtimeout": 10000}        # write concern для запитів через ORM

# Поля, які потрібні таблиці каталогу (великі тексти не читаємо)
LIST_PROJECTION = {"name": 1, "release_date": 1, "price": 1, "genres": 1, "developers": 1,
                   "platforms": 1, "positive": 1, "negative": 1}

SORTS = {
    "release_desc": [("release_date", DESCENDING), ("_id", ASCENDING)],
    "release_asc": [("release_date", ASCENDING), ("_id", ASCENDING)],
    "price_asc": [("price", ASCENDING), ("_id", ASCENDING)],
    "price_desc": [("price", DESCENDING), ("_id", ASCENDING)],
    "positive_desc": [("positive", DESCENDING), ("_id", ASCENDING)],
    "ccu_desc": [("peak_ccu", DESCENDING), ("_id", ASCENDING)],
    "name_asc": [("name", ASCENDING), ("_id", ASCENDING)],
}

# Вторинні індекси під фільтри та сортування каталогу описано в meta моделі GameDocument (mongo_models.py).


def order_by(sort: list) -> List[str]:
    """[("price", DESCENDING), ("_id", ASCENDING)] -> ["-price", "game_id"] для MongoEngine."""
    return [("-" if direction == DESCENDING else "") + ("game_id" if name == "_id" else name)
            for name, direction in sort]


class MongoAdapter(GameDocumentRepositoryPort):
    """MongoDB (через маршрутизатор mongos): основне сховище документа гри.

    Запис - з write concern majority (підтвердження більшістю реплік шарду, CP).
    Читання - з Secondary, якщо вони доступні (AP), крім читання для синхронізації.
    Одиночні операції CRUD виконуються через ORM-модель GameDocument (MongoEngine),
    пакетні (save_many, find_by_ids, find_after) - через драйвер pymongo, бо так швидше.

    Якщо підключено shard_router і shard_queue, під час відключення одного шарду запис у решту
    шардів триває з тією самою швидкістю, а документи для недоступного шарду накопичуються в черзі.
    """

    def __init__(
        self,
        client,
        db_name: str = "steam",
        collection: str = "games",
        bind: bool = True,
        shard_router: Optional[ShardRoutingPort] = None,
        shard_queue: Optional[ShardWriteQueuePort] = None,
        cache: Optional[CachePort] = None,
    ):
        self.db = client[db_name]
        base = self.db[collection]
        self.writes = base.with_options(write_concern=WriteConcern(w="majority", wtimeout=10000))
        self.reads = base.with_options(read_preference=ReadPreference.SECONDARY_PREFERRED)
        self.primary_reads = base.with_options(read_preference=ReadPreference.PRIMARY)
        self.shard_router = shard_router
        self.shard_queue = shard_queue
        self.cache = cache
        if bind:                       # ORM працює через те саме з'єднання (mongos або mongomock у тестах)
            bind_orm(client, db_name)

    @property
    def _failover_enabled(self) -> bool:
        return bool(self.shard_router and self.shard_router.is_sharded and self.shard_queue)

    @staticmethod
    def _orm_reads():
        return GameDocument.objects.read_preference(ReadPreference.SECONDARY_PREFERRED)

    def ensure_indexes(self) -> None:
        GameDocument.ensure_indexes()              # індекси з meta моделі (таблиця 7.1)

    def _enqueue_single(self, shard: str, game: Game) -> None:
        enqueued, dropped, _ = self.shard_queue.enqueue(shard, [game_to_document(game)])
        if dropped > 0 and enqueued == 0:
            raise StorageUnavailableError(
                f"Шард {shard} тимчасово недоступний, а його черга переповнена. "
                "Перейдіть на сторінку «Шарди» та оберіть дію адміністратора."
            )
        raise GameQueuedError(
            game.game_id,
            shard,
            f"Шард {shard} тимчасово недоступний: гру #{game.game_id} поставлено в чергу очікування. "
            "Вона автоматично запишеться, коли шард повернеться в роботу.",
        )

    # ------------------------------------------------------------ Create
    def save(self, game: Game) -> Game:
        target_shard = None
        if self._failover_enabled:
            target_shard = self.shard_router.shard_for_id(game.game_id)
            if target_shard and not self.shard_router.is_shard_healthy(target_shard):
                self._enqueue_single(target_shard, game)
        try:
            game_to_model(game).save(force_insert=True, write_concern=MAJORITY)
        except (NotUniqueError, DuplicateKeyError):
            raise DuplicateGameError(f"Гра з id {game.game_id} вже існує")
        except Exception as error:
            if self._failover_enabled and is_shard_unavailable_error(error):
                err_shard = extract_unavailable_shard(error) or target_shard
                if err_shard:
                    self.shard_router.mark_unhealthy(err_shard, str(error)[:160])
                    self._enqueue_single(err_shard, game)
            raise
        if target_shard and self.cache:
            self.cache.increment(f"stats:shard:written:{target_shard}", 1)
        return game

    def _write_shard_slice(self, shard: str, docs: List[dict]) -> Tuple[List[int], Dict[str, List[dict]]]:
        """Запис зрізу документів, що належать одному здоровому шарду, з миттєвим перехопленням збою."""
        try:
            self.shard_router.write_to_shard(shard, docs)
            if self.cache:
                self.cache.increment(f"stats:shard:written:{shard}", len(docs))
            return [int(d["_id"]) for d in docs], {}
        except BulkWriteError as bwe:
            if not is_shard_unavailable_error(bwe):
                raise
            failed_by_shard: Dict[str, List[dict]] = {}
            failed_indices = set()
            for we in bwe.details.get("writeErrors", []):
                idx = we.get("index")
                if idx is not None and 0 <= idx < len(docs):
                    failed_indices.add(idx)
                    err_shard = extract_unavailable_shard(Exception(str(we.get("errmsg", "")))) or shard
                    failed_by_shard.setdefault(err_shard, []).append(docs[idx])
            if not failed_indices:
                err_shard = extract_unavailable_shard(bwe) or shard
                failed_by_shard[err_shard] = list(docs)
                failed_indices = set(range(len(docs)))
            for err_shard in failed_by_shard:
                self.shard_router.mark_unhealthy(err_shard, str(bwe)[:160])
                if err_shard != shard and hasattr(self.shard_router, "refresh_chunks"):
                    self.shard_router.refresh_chunks()
            saved_ids = [int(d["_id"]) for i, d in enumerate(docs) if i not in failed_indices]
            if saved_ids and self.cache:
                self.cache.increment(f"stats:shard:written:{shard}", len(saved_ids))
            return saved_ids, failed_by_shard
        except Exception as error:
            if not is_shard_unavailable_error(error):
                raise
            err_shard = extract_unavailable_shard(error) or shard
            self.shard_router.mark_unhealthy(err_shard, str(error)[:160])
            return [], {err_shard: list(docs)}

    def save_many_detailed(self, games: List[Game]) -> Tuple[List[int], int, int]:
        """Пакетний upsert з підтримкою відмови окремого шарду.

        Повертає (список_збережених_game_id, додано_в_чергу, відхилено_через_переповнення).
        Документи для активних шардів пишуться паралельно без затримок, а документи для
        недоступного шарду одразу накопичуються в його черзі.
        """
        if not games:
            return [], 0, 0
        if not self._failover_enabled:
            ops = [ReplaceOne({"_id": g.game_id}, game_to_document(g), upsert=True) for g in games]
            result = self.writes.bulk_write(ops, ordered=False)
            saved = int(result.upserted_count + result.matched_count)
            return [g.game_id for g in games[:saved]], 0, 0

        id_to_shard = (
            self.shard_router.shards_for_ids([g.game_id for g in games])
            if hasattr(self.shard_router, "shards_for_ids")
            else {int(g.game_id): self.shard_router.shard_for_id(g.game_id) for g in games}
        )
        grouped: Dict[str, List[dict]] = {}
        unmapped: List[dict] = []
        for g in games:
            doc = game_to_document(g)
            shard = id_to_shard.get(int(g.game_id))
            if shard:
                grouped.setdefault(shard, []).append(doc)
            else:
                unmapped.append(doc)

        if not grouped:
            ops = [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in unmapped]
            result = self.writes.bulk_write(ops, ordered=False)
            saved = int(result.upserted_count + result.matched_count)
            return [int(d["_id"]) for d in unmapped[:saved]], 0, 0

        healthy_groups: Dict[str, List[dict]] = {}
        offline_groups: Dict[str, List[dict]] = {}
        for shard, docs in grouped.items():
            if self.shard_router.is_shard_healthy(shard):
                healthy_groups[shard] = docs
            else:
                offline_groups[shard] = docs

        saved_ids: List[int] = []
        queued_total = 0
        dropped_total = 0

        # 1) Документи для вже відомих недоступних шардів одразу ставимо в чергу (без звернення до mongos)
        for shard, docs in offline_groups.items():
            enqueued, dropped, _ = self.shard_queue.enqueue(shard, docs)
            queued_total += enqueued
            dropped_total += dropped

        # 2) Документи для активних шардів пишемо паралельно (кожен шард отримує свій потік як і раніше)
        late_failures: Dict[str, List[dict]] = {}
        if healthy_groups:
            if len(healthy_groups) == 1:
                shard, docs = next(iter(healthy_groups.items()))
                ok_ids, failed = self._write_shard_slice(shard, docs)
                saved_ids.extend(ok_ids)
                for f_shard, f_docs in failed.items():
                    late_failures.setdefault(f_shard, []).extend(f_docs)
            else:
                with ThreadPoolExecutor(max_workers=len(healthy_groups)) as pool:
                    futures = [pool.submit(self._write_shard_slice, shard, docs)
                               for shard, docs in healthy_groups.items()]
                    for fut in futures:
                        ok_ids, failed = fut.result()
                        saved_ids.extend(ok_ids)
                        for f_shard, f_docs in failed.items():
                            late_failures.setdefault(f_shard, []).extend(f_docs)

        if unmapped:
            ops = [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in unmapped]
            self.writes.bulk_write(ops, ordered=False)
            saved_ids.extend(int(d["_id"]) for d in unmapped)

        # 3) Якщо якийсь шард відключився прямо під час поточного пакета — його документи теж ідуть у чергу
        for f_shard, f_docs in late_failures.items():
            enqueued, dropped, _ = self.shard_queue.enqueue(f_shard, f_docs)
            queued_total += enqueued
            dropped_total += dropped

        return saved_ids, queued_total, dropped_total

    def save_many(self, games: List[Game]) -> int:
        """Пакетний upsert: повторне завантаження датасету не створює дублікатів."""
        saved_ids, _, _ = self.save_many_detailed(games)
        return len(saved_ids)

    def next_game_id(self) -> int:
        """Новий id береться з атомарного лічильника в колекції counters (розділ 14.4),
        тому два одночасні запити отримають різні id. $max підтягує лічильник до найбільшого _id,
        якщо ігри з готовими id додав завантажувач датасету.
        Якщо primary-шард бази steam тимчасово недоступний — використовується резервний лічильник у Redis."""
        try:
            last = list(self.primary_reads.find({}, {"_id": 1}).sort("_id", DESCENDING).limit(1))
            counters = self.db["counters"].with_options(write_concern=WriteConcern(w="majority", wtimeout=10000))
            counters.update_one({"_id": "game_id"}, {"$max": {"value": last[0]["_id"] if last else 0}}, upsert=True)
            doc = counters.find_one_and_update({"_id": "game_id"}, {"$inc": {"value": 1}},
                                               return_document=ReturnDocument.AFTER)
            return int(doc["value"])
        except Exception as error:
            if not (self._failover_enabled and is_shard_unavailable_error(error)):
                raise
            # steam.counters лежить на primary-шарді бази steam, який міг бути відключений
            max_id = (
                self.shard_router.max_id_from_healthy_shards()
                if hasattr(self.shard_router, "max_id_from_healthy_shards")
                else 0
            )
            if self.cache:
                current = self.cache.get_json("counters:fallback_game_id") or 0
                next_val = max(int(current), max_id) + 1
                self.cache.set_json("counters:fallback_game_id", next_val, ttl=None)
                return next_val
            return max_id + 1

    # ------------------------------------------------------------ Read
    def is_id_readable(self, game_id: int) -> bool:
        if not self._failover_enabled:
            return True
        redist = self.shard_queue.get_redistributed_shards([int(game_id)])
        target = redist.get(int(game_id)) or self.shard_router.shard_for_id(int(game_id))
        return True if not target else self.shard_router.is_shard_healthy(target)

    def find_by_id(self, game_id: int) -> Optional[Game]:
        gid = int(game_id)
        if self._failover_enabled:
            redist = self.shard_queue.get_redistributed_shards([gid])
            if gid in redist:
                target = redist[gid]
                if not self.shard_router.is_shard_healthy(target):
                    raise StorageUnavailableError(f"Шард {target} тимчасово недоступний")
                docs = self.shard_router.read_from_shard(target, [gid], from_primary=False)
                return document_to_game(docs[0]) if docs else None
            home = self.shard_router.shard_for_id(gid)
            if home and not self.shard_router.is_shard_healthy(home):
                raise StorageUnavailableError(
                    f"Шард {home}, на якому зберігається гра #{gid}, тимчасово недоступний."
                )
        model = self._orm_reads()(game_id=gid).first()     # цільовий запит в один шард
        return model_to_game(model) if model else None

    def find_by_ids(self, game_ids: List[int], from_primary: bool = False) -> List[Game]:
        if not game_ids:
            return []
        int_ids = [int(i) for i in game_ids]
        if self._failover_enabled:
            redist = self.shard_queue.get_redistributed_shards(int_ids)
            has_offline = bool(
                hasattr(self.shard_router, "offline_shards") and self.shard_router.offline_shards()
            )
            if redist or has_offline:
                id_to_home = (
                    self.shard_router.shards_for_ids(int_ids)
                    if hasattr(self.shard_router, "shards_for_ids")
                    else {gid: self.shard_router.shard_for_id(gid) for gid in int_ids}
                )
                by_shard: Dict[str, List[int]] = {}
                for gid in int_ids:
                    target = redist.get(gid) or id_to_home.get(gid)
                    if target and self.shard_router.is_shard_healthy(target):
                        by_shard.setdefault(target, []).append(gid)
                found: List[Game] = []
                for shard, shard_ids in by_shard.items():
                    try:
                        docs = self.shard_router.read_from_shard(shard, shard_ids, from_primary=from_primary)
                        found.extend(document_to_game(d) for d in docs)
                    except Exception as error:
                        if is_shard_unavailable_error(error):
                            self.shard_router.mark_unhealthy(shard, str(error)[:160])
                        else:
                            raise
                return found
        coll = self.primary_reads if from_primary else self.reads
        return [document_to_game(d) for d in coll.find({"_id": {"$in": int_ids}})]

    def find_all(self, limit: int = 50, offset: int = 0) -> List[Game]:
        allow_partial = bool(
            self._failover_enabled
            and hasattr(self.shard_router, "offline_shards")
            and self.shard_router.offline_shards()
        )
        cursor = self.reads.find({}, LIST_PROJECTION, allow_partial_results=allow_partial)
        cursor = cursor.sort("_id", ASCENDING).skip(offset).limit(limit)
        return [document_to_game(d) for d in cursor]

    def find_after(self, last_id: Optional[int], limit: int = 1000) -> List[Game]:
        """Keyset-пагінація для міграції: наступний пакет починається після останнього прочитаного _id."""
        query = {"_id": {"$gt": int(last_id)}} if last_id is not None else {}
        return [document_to_game(d) for d in self.reads.find(query).sort("_id", ASCENDING).limit(limit)]

    def count_all(self) -> int:
        if self._failover_enabled and hasattr(self.shard_router, "offline_shards") and self.shard_router.offline_shards():
            est = self.shard_router.estimate_total_documents()
            if est is not None:
                return est
        try:
            return int(self.reads.estimated_document_count())      # швидко: з метаданих шардів через mongos
        except Exception as error:
            if self._failover_enabled and is_shard_unavailable_error(error):
                est = self.shard_router.estimate_total_documents()
                if est is not None:
                    return est
            raise

    @staticmethod
    def build_query(f: GameFilterDTO) -> dict:
        query = {}
        if f.genre:
            query["genres"] = f.genre                       # пошук елемента в масиві
        if f.platform:
            query["platforms"] = f.platform
        if f.year_from or f.year_to:
            date_range = {}
            if f.year_from:
                date_range["$gte"] = datetime(int(f.year_from), 1, 1)
            if f.year_to:
                date_range["$lt"] = datetime(int(f.year_to) + 1, 1, 1)
            query["release_date"] = date_range
        if f.max_price is not None:
            query["price"] = {"$lte": float(f.max_price)}
        if f.name_prefix:
            query["name"] = {"$regex": "^" + re.escape(f.name_prefix.strip()), "$options": "i"}
        return query

    def _find_page_partial(self, query: dict, sort: list, game_filter: GameFilterDTO) -> Tuple[List[Game], int]:
        """Часткове читання каталогу з активних шардів, якщо один із шардів відключено."""
        cursor = self.reads.find(query, LIST_PROJECTION, allow_partial_results=True)
        docs = list(cursor.sort(sort).skip(game_filter.offset).limit(game_filter.page_size))
        total = 0
        if hasattr(self.shard_router, "shard_clients"):
            for shard in self.shard_router.healthy_shards():
                client = self.shard_router.shard_clients().get(shard)
                if client is None:
                    continue
                try:
                    coll = client[self.db.name][self.reads.name].with_options(
                        read_preference=ReadPreference.SECONDARY_PREFERRED
                    )
                    total += int(coll.count_documents(query) if query else coll.estimated_document_count())
                except Exception:  # noqa: BLE001
                    continue
        if total == 0:
            total = len(docs)
        return [document_to_game(d) for d in docs], total

    def find_page(self, game_filter: GameFilterDTO) -> Tuple[List[Game], int]:
        query = self.build_query(game_filter)
        sort = SORTS.get(game_filter.sort, SORTS["release_desc"])
        log.debug("MongoDB find_page: фільтр %s, сортування %s, сторінка %d", query, sort, game_filter.page)
        if self._failover_enabled and hasattr(self.shard_router, "offline_shards") and self.shard_router.offline_shards():
            return self._find_page_partial(query, sort, game_filter)
        try:
            matched = self._orm_reads()(__raw__=query)
            models = (matched.only(*LIST_PROJECTION).order_by(*order_by(sort))
                      .skip(game_filter.offset).limit(game_filter.page_size))
            return [model_to_game(m) for m in models], matched.count()
        except Exception as error:
            if self._failover_enabled and is_shard_unavailable_error(error):
                err_shard = extract_unavailable_shard(error)
                if err_shard:
                    self.shard_router.mark_unhealthy(err_shard, str(error)[:160])
                return self._find_page_partial(query, sort, game_filter)
            raise

    def distinct_values(self, field_name: str) -> List[str]:
        if self._failover_enabled and hasattr(self.shard_router, "offline_shards") and self.shard_router.offline_shards():
            values = set()
            for shard in self.shard_router.healthy_shards():
                client = self.shard_router.shard_clients().get(shard)
                if client is None:
                    continue
                try:
                    coll = client[self.db.name][self.reads.name].with_options(
                        read_preference=ReadPreference.SECONDARY_PREFERRED
                    )
                    values.update(v for v in coll.distinct(field_name) if v)
                except Exception:  # noqa: BLE001
                    continue
            return sorted(values)
        try:
            values = self.reads.distinct(field_name)
            return sorted(v for v in values if v)
        except Exception as error:
            if self._failover_enabled and is_shard_unavailable_error(error):
                err_shard = extract_unavailable_shard(error)
                if err_shard:
                    self.shard_router.mark_unhealthy(err_shard, str(error)[:160])
                return self.distinct_values(field_name)
            raise

    # ------------------------------------------------------------ Update
    def update(self, game: Game) -> Game:
        model = game_to_model(game)
        model.validate()
        target_shard = None
        if self._failover_enabled:
            redist = self.shard_queue.get_redistributed_shards([int(game.game_id)])
            if int(game.game_id) in redist:
                target_shard = redist[int(game.game_id)]
                if not self.shard_router.is_shard_healthy(target_shard):
                    self._enqueue_single(target_shard, game)
                self.shard_router.write_direct_to_shard(target_shard, [game_to_document(game)])
                if self.cache:
                    self.cache.increment(f"stats:shard:written:{target_shard}", 1)
                return game
            target_shard = self.shard_router.shard_for_id(game.game_id)
            if target_shard and not self.shard_router.is_shard_healthy(target_shard):
                self._enqueue_single(target_shard, game)
        doc = model.to_mongo().to_dict()
        doc.pop("_id")
        try:
            updated = GameDocument.objects(game_id=game.game_id).update_one(__raw__={"$set": doc}, write_concern=MAJORITY)
        except Exception as error:
            if self._failover_enabled and is_shard_unavailable_error(error):
                err_shard = extract_unavailable_shard(error) or target_shard
                if err_shard:
                    self.shard_router.mark_unhealthy(err_shard, str(error)[:160])
                    self._enqueue_single(err_shard, game)
            raise
        if updated == 0:
            raise KeyError(f"Гру {game.game_id} не знайдено")
        if target_shard and self.cache:
            self.cache.increment(f"stats:shard:written:{target_shard}", 1)
        return game

    # ------------------------------------------------------------ Delete
    def delete_by_id(self, game_id: int) -> bool:
        gid = int(game_id)
        if self._failover_enabled:
            redist = self.shard_queue.get_redistributed_shards([gid])
            if gid in redist:
                target = redist[gid]
                client = self.shard_router.shard_clients().get(target)
                if client is not None:
                    coll = client[self.db.name][self.writes.name].with_options(
                        write_concern=WriteConcern(w="majority", wtimeout=10000)
                    )
                    res = coll.delete_one({"_id": gid})
                    return res.deleted_count == 1
        return GameDocument.objects(game_id=gid).delete(write_concern=MAJORITY) == 1


__all__ = ["MongoAdapter", "DuplicateKeyError"]
