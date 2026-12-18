import logging
import time
from datetime import datetime
from typing import List

from src.domain.services import QueryNormalizer
from src.ports.outbound import GraphUnavailableError, SearchUnavailableError
from src.ports.inbound import (
    SearchGamesQueryPort, GetGameDetailsQueryPort, FilterGamesByRelationsQueryPort, ListGamesQueryPort,
)
from src.ports.outbound import CachePort, FullTextSearchPort, GraphQueryPort, GameDocumentRepositoryPort, \
    ShardedAnalyticsPort
from src.ports.dtos import GameResponseDTO, GameFilterDTO, PageDTO, FacetsDTO, SearchResultDTO
from src.services.mappers import game_to_response, game_to_list_item

SEARCH_TTL = 600        # 10 хв: пошуковий індекс оновлюється із затримкою, тому довше тримати немає сенсу
FILTER_TTL = 600
FACETS_TTL = 3600
RECENT_SEARCHES_KEY = "search:recent"
RECENT_SEARCHES_MAX = 20

log = logging.getLogger(__name__)


class GameQueryService(SearchGamesQueryPort, GetGameDetailsQueryPort, FilterGamesByRelationsQueryPort,
                       ListGamesQueryPort):
    """Обробка потоку запитів (Читання з кешуванням)"""

    def __init__(self, cache: CachePort, search: FullTextSearchPort,
                 graph_db: GraphQueryPort, document_repo: GameDocumentRepositoryPort,
                 shard_info: ShardedAnalyticsPort = None):
        self.cache = cache
        self.search = search
        self.graph_db = graph_db
        self.document_repo = document_repo
        self.shard_info = shard_info

    # ---------------------------------------------------------------- каталог (MongoDB)
    def list_games(self, game_filter: GameFilterDTO) -> PageDTO:
        games, total = self.document_repo.find_page(game_filter)
        return PageDTO(items=[game_to_list_item(g) for g in games], total=total,
                       page=game_filter.page, page_size=game_filter.page_size)

    def get_facets(self) -> FacetsDTO:
        cached = self.cache.get_json("facets:catalog")
        if cached:
            return FacetsDTO(**cached)
        facets = FacetsDTO(genres=self.document_repo.distinct_values("genres"),
                           platforms=self.document_repo.distinct_values("platforms"),
                           engines=self.document_repo.distinct_values("engine"))
        self.cache.set_json("facets:catalog", facets.__dict__, ttl=FACETS_TTL)
        return facets

    def get_details(self, game_id: int, from_primary: bool = False) -> GameResponseDTO:
        """from_primary=True - одразу після запису картка читається з Primary (read-your-writes, розділ 14.2)."""
        if from_primary:
            found = self.document_repo.find_by_ids([game_id], from_primary=True)
            game = found[0] if found else None
        else:
            game = self.document_repo.find_by_id(game_id)
        if game is None:
            raise KeyError(f"Гру {game_id} не знайдено")
        shard = self.shard_info.locate_shard(game_id) if self.shard_info else None
        return game_to_response(game, shard=shard)

    # ---------------------------------------------------------------- пошук (Redis -> Elasticsearch -> MongoDB)
    def search_games(self, query: str, remember: bool = True) -> SearchResultDTO:
        started = time.perf_counter()
        normalized = QueryNormalizer.normalize(query)     # ключ кешу: нижній регістр, основи слів, сортування
        if not normalized:
            return SearchResultDTO(query=query, items=[], source="-", elapsed_ms=0.0)
        hits = self.cache.get_search_cache(normalized)    # [[game_id, фрагмент], ...]
        source = "redis"
        if hits is None:                                  # Cache Miss
            source = "elasticsearch"
            self.cache.increment("stats:cache:misses")
            # в Elasticsearch іде сам текст запиту: аналізатор english сам зведе слова до основи
            try:
                hits = self.search.search_with_snippets(query.strip())
            except SearchUnavailableError:
                # результату в кеші немає, а Elasticsearch не відповідає: показуємо це користувачу (код 503)
                log.error("Пошук '%s' не виконано: Elasticsearch недоступний, у кеші результату немає", query)
                if remember:
                    self.cache.push_to_list(RECENT_SEARCHES_KEY, {
                        "query": query, "status": "Пошук недоступний", "found": 0, "source": "-",
                        "time": datetime.now().strftime("%H:%M:%S")}, max_len=RECENT_SEARCHES_MAX)
                raise
            if hits:
                # порожні результати не кешуємо: щойно додана гра може ще доіндексовуватися
                self.cache.set_search_cache(normalized, [list(h) for h in hits], ttl=SEARCH_TTL)
        else:
            self.cache.increment("stats:cache:hits")
        snippets = {int(game_id): snippet for game_id, snippet in hits}
        items = self._cards_in_order(list(snippets))
        result = SearchResultDTO(query=query, items=items, source=source,
                                 elapsed_ms=round((time.perf_counter() - started) * 1000, 1), snippets=snippets)
        status = "Знайдено" if items else "Пусто"
        if remember:                                      # фонове читання (load-reader) сюди не пишеться
            log.info("Пошук '%s': %s (%d), джерело %s, %.1f мс", query, status, len(items), source,
                     result.elapsed_ms)
            self.cache.push_to_list(RECENT_SEARCHES_KEY, {
                "query": query, "status": status, "found": len(items), "source": source,
                "time": datetime.now().strftime("%H:%M:%S")}, max_len=RECENT_SEARCHES_MAX)
        return result

    def autocomplete(self, prefix: str) -> List[str]:
        prefix = (prefix or "").strip()
        if len(prefix) < 2:
            return []
        try:
            return self.search.autocomplete(prefix)
        except SearchUnavailableError:
            return []                     # без підказок, але поле пошуку працює

    # ---------------------------------------------------------------- фільтр за зв'язками (Redis -> Neo4j -> MongoDB)
    def _fetch_graph_ids(self, label: str, fetch) -> List[int]:
        try:
            return fetch()
        except GraphUnavailableError:
            # результату в кеші немає, а Neo4j не відповідає: показуємо це користувачу (код 503)
            log.error("Фільтр '%s' не виконано: Neo4j недоступний, у кеші результату немає", label)
            raise

    def filter_by_relations(self, platform_name: str, designer_name: str) -> SearchResultDTO:
        started = time.perf_counter()
        query_label = f"{designer_name} @ {platform_name}"
        game_ids = self.cache.get_filter_cache(platform_name, designer_name)
        source = "redis"
        if game_ids is None:
            source = "neo4j"
            self.cache.increment("stats:cache:misses")
            game_ids = self._fetch_graph_ids(
                query_label,
                lambda: self.graph_db.find_games_by_platform_and_designer(platform_name, designer_name),
            )
            if game_ids:
                self.cache.set_filter_cache(platform_name, designer_name, game_ids, ttl=FILTER_TTL)
        else:
            self.cache.increment("stats:cache:hits")
        items = self._cards_in_order(game_ids)
        return SearchResultDTO(query=query_label, items=items, source=source,
                               elapsed_ms=round((time.perf_counter() - started) * 1000, 1))

    def filter_by_studio_and_engine(self, studio_name: str, engine_name: str,
                                    role: str = "any") -> SearchResultDTO:
        """Ігри студії на рушії: Redis -> Neo4j (DEVELOPED_BY / PUBLISHED_BY + USES_ENGINE) -> MongoDB."""
        started = time.perf_counter()
        role = (role or "any").strip().lower()
        if role not in ("any", "developer", "publisher"):
            raise ValueError("Роль студії має бути any, developer або publisher")
        studio_clean, engine_clean = studio_name.strip(), engine_name.strip()
        role_label = {"any": "", "developer": " [розробник]", "publisher": " [видавець]"}[role]
        query_label = f"{studio_name}{role_label} @ {engine_name}"
        # без переведення в нижній регістр: імена у Neo4j порівнюються з урахуванням регістру
        key = (f"filter:studio:{studio_clean}:{engine_clean}" if role == "any"
               else f"filter:studio:{role}:{studio_clean}:{engine_clean}")
        game_ids = self.cache.get_json(key)
        source = "redis"
        if game_ids is None:
            source = "neo4j"
            self.cache.increment("stats:cache:misses")
            game_ids = self._fetch_graph_ids(
                query_label,
                lambda: self.graph_db.find_games_by_studio_and_engine(studio_clean, engine_clean, role=role),
            )
            if game_ids:
                self.cache.set_json(key, game_ids, ttl=FILTER_TTL)
        else:
            self.cache.increment("stats:cache:hits")
        items = self._cards_in_order(game_ids)
        return SearchResultDTO(query=query_label, items=items, source=source,
                               elapsed_ms=round((time.perf_counter() - started) * 1000, 1))

    def filter_by_genre(self, genre_name: str, platform_name: str = "",
                        developer_name: str = "", publisher_name: str = "") -> SearchResultDTO:
        """Ігри за жанром (HAS_GENRE) та опційними зв'язками ON_PLATFORM, DEVELOPED_BY, PUBLISHED_BY."""
        started = time.perf_counter()
        genre = genre_name.strip()
        platform = (platform_name or "").strip()
        developer = (developer_name or "").strip()
        publisher = (publisher_name or "").strip()
        if not genre:
            raise ValueError("Оберіть жанр для фільтрації в Neo4j")
        parts = [f"жанр: {genre}"]
        if platform:
            parts.append(f"платформа: {platform}")
        if developer:
            parts.append(f"розробник: {developer}")
        if publisher:
            parts.append(f"видавець: {publisher}")
        query_label = ", ".join(parts)
        key = f"filter:genre:{genre}:{platform}:{developer}:{publisher}"
        game_ids = self.cache.get_json(key)
        source = "redis"
        if game_ids is None:
            source = "neo4j"
            self.cache.increment("stats:cache:misses")
            game_ids = self._fetch_graph_ids(
                query_label,
                lambda: self.graph_db.find_games_by_genre(genre, platform=platform,
                                                          developer=developer, publisher=publisher),
            )
            if game_ids:
                self.cache.set_json(key, game_ids, ttl=FILTER_TTL)
        else:
            self.cache.increment("stats:cache:hits")
        items = self._cards_in_order(game_ids)
        return SearchResultDTO(query=query_label, items=items, source=source,
                               elapsed_ms=round((time.perf_counter() - started) * 1000, 1))

    def _cards_in_order(self, game_ids: List[int]):
        """Картки читаються з MongoDB одним запитом ($in), порядок як у результаті пошуку."""
        games = {g.game_id: g for g in self.document_repo.find_by_ids(game_ids)}
        return [game_to_list_item(games[i]) for i in game_ids if i in games]
