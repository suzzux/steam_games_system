import logging
from typing import List

from src.ports.inbound import SyncGameProjectionPort
from src.ports.outbound import GameDocumentRepositoryPort, FullTextSearchPort, GraphQueryPort, CachePort

log = logging.getLogger(__name__)


class GameSyncService(SyncGameProjectionPort):
    """sync-worker: оновлює проєкції в Elasticsearch і Neo4j після подій з Kafka.

    Джерело істини - MongoDB, тому документ завжди перечитується з Primary
    (на Secondary він міг ще не з'явитися). Запис у проєкції ідемпотентний:
    в Elasticsearch за ключем game_id, у Neo4j через MERGE.
    """

    def __init__(self, document_repo: GameDocumentRepositoryPort, search: FullTextSearchPort,
                 graph_db: GraphQueryPort, cache: CachePort = None):
        self.document_repo = document_repo
        self.search = search
        self.graph_db = graph_db
        self.cache = cache

    def _invalidate_query_caches(self) -> None:
        """Скидає кеш фасетів, пошуку і графових фільтрів після оновлення проєкцій (розділ 14.2)."""
        if not self.cache:
            return
        self.cache.delete("facets:catalog")
        self.cache.delete_by_prefix("search:query:")
        self.cache.delete_by_prefix("filter:")

    def sync_games(self, game_ids: List[int]) -> int:
        unique_ids = list(dict.fromkeys(game_ids))
        if not unique_ids:
            return 0
        games = self.document_repo.find_by_ids(unique_ids, from_primary=True)
        found = {g.game_id for g in games}
        # Якщо шард тимчасово недоступний, не вважаємо його ігри видаленими з проєкцій ES/Neo4j
        missing = [i for i in unique_ids if i not in found and self.document_repo.is_id_readable(i)]
        if games:
            self.search.index_games(games)
            self.graph_db.upsert_games(games)
        if missing:                       # гру встигли видалити до обробки події
            self.remove_games(missing)
        if self.cache:
            self.cache.increment("stats:sync:processed", len(games))
            if games and not missing:
                self._invalidate_query_caches()
        return len(games)

    def remove_games(self, game_ids: List[int]) -> int:
        if not game_ids:
            return 0
        self.search.delete_games(game_ids)
        self.graph_db.delete_games(game_ids)
        if self.cache:
            self.cache.increment("stats:sync:deleted", len(game_ids))
            self._invalidate_query_caches()
        return len(game_ids)
