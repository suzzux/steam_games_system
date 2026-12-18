from typing import Dict, List, Optional, Tuple
from abc import ABC, abstractmethod
from src.domain.entities import Game
from .dtos import GameFilterDTO, MapReduceQueryDTO, MapReduceResultDTO, ShardDistributionDTO


class DuplicateGameError(Exception):
    """Гра з таким game_id вже існує (веб-інтерфейс повертає код 409)."""


class GameQueuedError(Exception):
    """Шард для гри тимчасово недоступний: документ поставлено в чергу очікування."""

    def __init__(self, game_id: int, shard: str, message: str = ""):
        self.game_id = game_id
        self.shard = shard
        super().__init__(message or f"Шард {shard} недоступний: гру {game_id} поставлено в чергу очікування")


class StorageUnavailableError(Exception):
    """Сховище тимчасово недоступне, операцію не виконано (веб-інтерфейс повертає код 503)."""


class SearchUnavailableError(Exception):
    """Пошуковий рушій тимчасово недоступний (веб-інтерфейс показує повідомлення з кодом 503)."""


class GraphUnavailableError(Exception):
    """Графова БД тимчасово недоступна (веб-інтерфейс показує повідомлення з кодом 503)."""


# --- Вихідні Порти (Outbound Ports / Інтерфейси БД) ---
class GameDocumentRepositoryPort(ABC):
    """MongoDB: CRUD основної інформації про гру"""

    @abstractmethod
    def save(self, game: Game) -> Game: ...                                 # Create (DuplicateGameError, якщо id зайнятий)

    @abstractmethod
    def save_many(self, games: List[Game]) -> int: ...                      # Create (пакетно)

    def save_many_detailed(self, games: List[Game]) -> Tuple[List[int], int, int]:
        """Пакетний запис з деталізацією: (збережені_game_id, у_черзі, відхилено_через_переповнення).
        За замовчуванням делегує у save_many, щоб фейкові репозиторії в тестах не ламались."""
        saved = self.save_many(games)
        return [g.game_id for g in games[:saved]], 0, 0

    def is_id_readable(self, game_id: int) -> bool:
        """Чи доступний зараз шард, на якому має зберігатися документ (для безпечної синхронізації)."""
        return True

    @abstractmethod
    def find_by_id(self, game_id: int) -> Optional[Game]: ...               # Read

    @abstractmethod
    def find_by_ids(self, game_ids: List[int], from_primary: bool = False) -> List[Game]: ...  # Read (пакетно)

    @abstractmethod
    def find_all(self, limit: int = 50, offset: int = 0) -> List[Game]: ...

    @abstractmethod
    def find_page(self, game_filter: GameFilterDTO) -> Tuple[List[Game], int]: ...  # Read (фільтр + пагінація)

    @abstractmethod
    def distinct_values(self, field_name: str) -> List[str]: ...

    @abstractmethod
    def find_after(self, last_id: Optional[int], limit: int = 1000) -> List[Game]: ...  # keyset-пагінація (міграція)

    @abstractmethod
    def count_all(self) -> int: ...

    @abstractmethod
    def next_game_id(self) -> int: ...

    @abstractmethod
    def update(self, game: Game) -> Game: ...                               # Update

    @abstractmethod
    def delete_by_id(self, game_id: int) -> bool: ...                       # Delete


class FullTextSearchPort(ABC):
    """Elasticsearch: Повнотекстовий пошук"""

    @abstractmethod
    def index_games(self, games: List[Game]) -> int: pass

    @abstractmethod
    def delete_games(self, game_ids: List[int]) -> None: pass

    @abstractmethod
    def search_by_text(self, text_query: str, limit: int = 50) -> List[int]: pass

    def search_with_snippets(self, text_query: str, limit: int = 50) -> List[Tuple[int, str]]:
        """Пошук з підсвіченими фрагментами тексту [(game_id, snippet), ...].
        За замовчуванням - без фрагментів; ElasticAdapter перевизначає цей метод."""
        return [(game_id, "") for game_id in self.search_by_text(text_query, limit)]

    @abstractmethod
    def autocomplete(self, prefix: str, limit: int = 8) -> List[str]: pass


class GraphQueryPort(ABC):
    """Neo4j: Зв'язки сутностей у вигляді графа (вузли та ребра)"""

    @abstractmethod
    def upsert_games(self, games: List[Game]) -> int: pass

    @abstractmethod
    def delete_games(self, game_ids: List[int]) -> None: pass

    @abstractmethod
    def find_games_by_platform_and_designer(self, platform: str, designer: str, limit: int = 100) -> List[int]: pass

    @abstractmethod
    def find_games_by_studio_and_engine(self, studio: str, engine: str, limit: int = 100,
                                        role: str = "any") -> List[int]: pass

    @abstractmethod
    def find_games_by_genre(self, genre: str, platform: str = "", developer: str = "",
                            publisher: str = "", limit: int = 100) -> List[int]: pass


class CachePort(ABC):
    """Redis: In-Memory кеш та лічильники"""

    @abstractmethod
    def get_search_cache(self, normalized_query: str) -> Optional[list]: pass   # [[game_id, snippet], ...]

    @abstractmethod
    def set_search_cache(self, normalized_query: str, hits: list, ttl: int) -> None: pass

    @abstractmethod
    def get_filter_cache(self, platform: str, designer: str) -> Optional[List[int]]: pass

    @abstractmethod
    def set_filter_cache(self, platform: str, designer: str, game_ids: List[int], ttl: int) -> None: pass

    @abstractmethod
    def get_json(self, key: str): pass

    @abstractmethod
    def set_json(self, key: str, value, ttl: Optional[int]) -> None: pass     # ttl=None - без обмеження часу

    @abstractmethod
    def delete(self, key: str) -> None: pass

    @abstractmethod
    def delete_by_prefix(self, prefix: str) -> int: pass

    @abstractmethod
    def push_to_list(self, key: str, value, max_len: int) -> None: pass       # останні N записів (LPUSH + LTRIM)

    @abstractmethod
    def get_list(self, key: str) -> list: pass

    @abstractmethod
    def increment(self, counter: str, amount: int = 1) -> int: pass

    @abstractmethod
    def get_counters(self) -> Dict[str, int]: pass


class EventPublisherPort(ABC):
    """Опублікування подій для синхронізації сховищ"""

    @abstractmethod
    def publish_game_created_event(self, game_id: int) -> None: pass

    @abstractmethod
    def publish_game_deleted_event(self, game_id: int) -> None: pass

    @abstractmethod
    def flush(self) -> None: pass


class ShardedAnalyticsPort(ABC):
    """MongoDB (шардований кластер): map-reduce по шардах і статистика розподілу"""

    @abstractmethod
    def map_reduce(self, query: MapReduceQueryDTO) -> MapReduceResultDTO: pass

    @abstractmethod
    def aggregate_via_router(self, query: MapReduceQueryDTO) -> MapReduceResultDTO: pass

    @abstractmethod
    def shard_distribution(self) -> List[ShardDistributionDTO]: pass

    @abstractmethod
    def locate_shard(self, game_id: int) -> Optional[str]: pass


class ShardRoutingPort(ABC):
    """Маршрутизація документів за шардами MongoDB та контроль доступності шардів."""

    @property
    @abstractmethod
    def is_sharded(self) -> bool: ...

    @abstractmethod
    def all_shards(self) -> List[str]: ...

    @abstractmethod
    def healthy_shards(self) -> List[str]: ...

    @abstractmethod
    def is_shard_healthy(self, shard: str) -> bool: ...

    @abstractmethod
    def shard_error(self, shard: str) -> str: ...

    @abstractmethod
    def mark_unhealthy(self, shard: str, reason: str = "") -> None: ...

    @abstractmethod
    def shard_for_id(self, game_id: int) -> Optional[str]: ...

    @abstractmethod
    def write_to_shard(self, shard: str, docs: List[dict]) -> int: ...

    @abstractmethod
    def write_direct_to_shard(self, shard: str, docs: List[dict]) -> int: ...

    @abstractmethod
    def read_from_shard(self, shard: str, game_ids: List[int], from_primary: bool = False) -> List[dict]: ...


class ShardWriteQueuePort(ABC):
    """Спільна черга відкладених записів для тимчасово недоступних шардів (Redis)."""

    @abstractmethod
    def enqueue(self, shard: str, docs: List[dict], max_size: Optional[int] = None) -> Tuple[int, int, bool]:
        """Додає документи в чергу. Повертає (додано, не_вмістилось, чи_переповнена_черга)."""

    @abstractmethod
    def size(self, shard: str) -> int: ...

    @abstractmethod
    def peek_batch(self, shard: str, limit: int) -> List[dict]: ...

    @abstractmethod
    def peek_all(self, shard: str) -> List[dict]: ...

    @abstractmethod
    def ack_batch(self, shard: str, count: int) -> None: ...

    @abstractmethod
    def clear(self, shard: str) -> int: ...

    @abstractmethod
    def get_overflow(self, shard: str) -> Optional[dict]: ...

    @abstractmethod
    def clear_overflow(self, shard: str) -> None: ...

    @abstractmethod
    def get_dropped(self, shard: str) -> int: ...

    @abstractmethod
    def get_last_action(self, shard: str) -> str: ...

    @abstractmethod
    def set_last_action(self, shard: str, message: str) -> None: ...

    @abstractmethod
    def get_max_size(self) -> int: ...

    @abstractmethod
    def set_max_size(self, value: int) -> None: ...

    @abstractmethod
    def known_shards(self) -> List[str]: ...

    @abstractmethod
    def acquire_lock(self, shard: str, ttl_seconds: int = 30) -> Optional[str]: ...

    @abstractmethod
    def release_lock(self, shard: str, token: str) -> None: ...

    @abstractmethod
    def record_redistributed(self, game_ids: List[int], target_shard: str) -> None: ...

    @abstractmethod
    def get_redistributed_shards(self, game_ids: List[int]) -> Dict[int, str]: ...
