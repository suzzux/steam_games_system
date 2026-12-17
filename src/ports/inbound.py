from typing import Dict, List
from abc import ABC, abstractmethod
from .dtos import (
    GameCreateCommandDTO, GameResponseDTO, GameFilterDTO, PageDTO, FacetsDTO,
    SearchResultDTO, IngestReportDTO, MapReduceQueryDTO, MapReduceResultDTO,
    ShardDistributionDTO, MonitoringDTO, ShardQueueStatusDTO, ShardQueueActionResultDTO,
)


# --- Вхідні Порти (Inbound Ports / Use Cases - CQRS) ---

# ---------- команди
class IngestGameCommandPort(ABC):
    @abstractmethod
    def ingest_game(self, command: GameCreateCommandDTO) -> int: pass

    @abstractmethod
    def ingest_many(self, commands: List[GameCreateCommandDTO]) -> IngestReportDTO: pass


class UpdateGameCommandPort(ABC):
    @abstractmethod
    def update_game(self, command: GameCreateCommandDTO) -> int: pass


class DeleteGameCommandPort(ABC):
    @abstractmethod
    def delete_game(self, game_id: int) -> bool: pass


# ---------- запити
class SearchGamesQueryPort(ABC):
    @abstractmethod
    def search_games(self, query: str, remember: bool = True) -> SearchResultDTO: pass   # remember - у список останніх запитів

    @abstractmethod
    def autocomplete(self, prefix: str) -> List[str]: pass


class GetGameDetailsQueryPort(ABC):
    @abstractmethod
    def get_details(self, game_id: int, from_primary: bool = False) -> GameResponseDTO: pass


class FilterGamesByRelationsQueryPort(ABC):
    @abstractmethod
    def filter_by_relations(self, platform_name: str, designer_name: str) -> SearchResultDTO: pass

    @abstractmethod
    def filter_by_studio_and_engine(self, studio_name: str, engine_name: str,
                                    role: str = "any") -> SearchResultDTO: pass

    @abstractmethod
    def filter_by_genre(self, genre_name: str, platform_name: str = "",
                        developer_name: str = "", publisher_name: str = "") -> SearchResultDTO: pass


class ListGamesQueryPort(ABC):
    @abstractmethod
    def list_games(self, game_filter: GameFilterDTO) -> PageDTO: pass

    @abstractmethod
    def get_facets(self) -> FacetsDTO: pass


class ShardAnalyticsQueryPort(ABC):
    @abstractmethod
    def run_map_reduce(self, query: MapReduceQueryDTO) -> MapReduceResultDTO: pass

    @abstractmethod
    def shard_distribution(self) -> List[ShardDistributionDTO]: pass


class MonitoringQueryPort(ABC):
    @abstractmethod
    def get_counters(self) -> MonitoringDTO: pass


class RuntimeConfigPort(ABC):
    """Налаштування, які змінюються з інтерфейсу під час роботи (повзунки швидкості, рівні логування)."""

    @abstractmethod
    def get_config(self) -> Dict[str, object]: pass

    @abstractmethod
    def set_config(self, name: str, value) -> None: pass


# ---------- відмовостійкість шардів та черга відкладеного запису
class ShardFailoverPort(ABC):
    @abstractmethod
    def get_queue_statuses(self) -> List[ShardQueueStatusDTO]: pass

    @abstractmethod
    def clear_queue(self, shard: str) -> ShardQueueActionResultDTO: pass

    @abstractmethod
    def dump_queue_to_disk(self, shard: str) -> ShardQueueActionResultDTO: pass

    @abstractmethod
    def redistribute_queue(self, shard: str) -> ShardQueueActionResultDTO: pass

    @abstractmethod
    def drain_shard(self, shard: str) -> ShardQueueActionResultDTO: pass

    @abstractmethod
    def drain_recovered_shards(self) -> List[ShardQueueActionResultDTO]: pass

    @abstractmethod
    def list_dumps(self) -> List[dict]: pass

    @abstractmethod
    def dump_file_path(self, filename: str) -> str: pass

    @abstractmethod
    def restore_dump(self, filename: str) -> ShardQueueActionResultDTO: pass


# ---------- синхронізація проєкцій (викликається споживачем подій Kafka)
class SyncGameProjectionPort(ABC):
    @abstractmethod
    def sync_games(self, game_ids: List[int]) -> int: pass

    @abstractmethod
    def remove_games(self, game_ids: List[int]) -> int: pass
