from typing import List, Optional

from src.ports.inbound import (
    IngestGameCommandPort, UpdateGameCommandPort, DeleteGameCommandPort,
    SearchGamesQueryPort, GetGameDetailsQueryPort, FilterGamesByRelationsQueryPort, ListGamesQueryPort,
    ShardAnalyticsQueryPort, MonitoringQueryPort, RuntimeConfigPort, ShardFailoverPort,
)
from src.ports.dtos import (
    GameCreateCommandDTO, GameFilterDTO, PageDTO, FacetsDTO, GameResponseDTO, SearchResultDTO,
    MapReduceQueryDTO, MapReduceResultDTO, ShardDistributionDTO, MonitoringDTO,
    ShardQueueStatusDTO, ShardQueueActionResultDTO,
)

LIST_FIELDS = ("genres", "developers", "publishers", "designers", "platforms", "categories",
               "supported_languages", "full_audio_languages")


class GameAPIController:
    """Контролер приймає запити (з веб-сторінок або JSON API), перетворює їх у DTO
    і делегує вхідним портам. Від конкретних сервісів він не залежить."""

    def __init__(self, command_port: IngestGameCommandPort, update_port: UpdateGameCommandPort,
                 delete_port: DeleteGameCommandPort, list_port: ListGamesQueryPort,
                 details_port: GetGameDetailsQueryPort, search_port: SearchGamesQueryPort,
                 filter_port: FilterGamesByRelationsQueryPort,
                 analytics_port: Optional[ShardAnalyticsQueryPort] = None,
                 monitoring_port: Optional[MonitoringQueryPort] = None,
                 config_port: Optional[RuntimeConfigPort] = None,
                 failover_port: Optional[ShardFailoverPort] = None):
        self.command_port = command_port
        self.update_port = update_port
        self.delete_port = delete_port
        self.list_port = list_port
        self.details_port = details_port
        self.search_port = search_port
        self.filter_port = filter_port
        self.analytics_port = analytics_port
        self.monitoring_port = monitoring_port
        self.config_port = config_port
        self.failover_port = failover_port

    # ---------------------------------------------------------------- команди
    @staticmethod
    def _command(json_data) -> GameCreateCommandDTO:
        """JSON -> DTO. Зайве або відсутнє поле давало TypeError і код 500, тепер - ValueError і код 400."""
        if not isinstance(json_data, dict):
            raise ValueError("Тіло запиту має бути JSON-об'єктом з полями гри")
        for name in LIST_FIELDS:
            if name in json_data and not isinstance(json_data[name], list):
                # рядок "Action" інакше розбився б на жанри "A", "c", "t", ...
                raise ValueError(f"Поле {name} має бути списком, наприклад [\"Action\", \"Indie\"]")
        try:
            return GameCreateCommandDTO(**json_data)
        except TypeError as error:
            raise ValueError(f"Неправильні поля запиту: {error}") from error

    def post_game(self, json_data: dict) -> int:
        cmd = self._command(json_data)
        return self.command_port.ingest_game(cmd)

    def put_game(self, game_id: int, json_data: dict) -> int:
        if not isinstance(json_data, dict):
            raise ValueError("Тіло запиту має бути JSON-об'єктом з полями гри")
        cmd = self._command(dict(json_data, game_id=game_id))
        return self.update_port.update_game(cmd)

    def delete_game(self, game_id: int) -> bool:
        return self.delete_port.delete_game(game_id)

    # ---------------------------------------------------------------- запити
    def list_games(self, params: dict) -> PageDTO:
        return self.list_port.list_games(GameFilterDTO(**params))

    def facets(self) -> FacetsDTO:
        return self.list_port.get_facets()

    def get_game(self, game_id: int, fresh: bool = False) -> GameResponseDTO:
        return self.details_port.get_details(game_id, from_primary=fresh)

    def search(self, q: str) -> SearchResultDTO:
        return self.search_port.search_games(q)

    def autocomplete(self, prefix: str) -> List[str]:
        return self.search_port.autocomplete(prefix)

    def filter(self, platform: str, designer: str) -> SearchResultDTO:
        return self.filter_port.filter_by_relations(platform, designer)

    def filter_studio(self, studio: str, engine: str, role: str = "any") -> SearchResultDTO:
        return self.filter_port.filter_by_studio_and_engine(studio, engine, role=role)

    def filter_genre(self, genre: str, platform: str = "", developer: str = "",
                     publisher: str = "") -> SearchResultDTO:
        return self.filter_port.filter_by_genre(genre, platform_name=platform,
                                                developer_name=developer, publisher_name=publisher)

    def map_reduce(self, params: dict) -> MapReduceResultDTO:
        return self.analytics_port.run_map_reduce(MapReduceQueryDTO(**params))

    def shard_distribution(self) -> List[ShardDistributionDTO]:
        return self.analytics_port.shard_distribution()

    def monitoring(self) -> MonitoringDTO:
        return self.monitoring_port.get_counters()

    def get_config(self) -> dict:
        return self.config_port.get_config()

    def set_config(self, json_data: dict) -> dict:
        if not isinstance(json_data, dict):
            raise ValueError("Очікується JSON-об'єкт {\"назва\": значення}")
        for name, value in json_data.items():
            self.config_port.set_config(name, value)
        return self.config_port.get_config()

    # ---------------------------------------------------------------- черги недоступних шардів
    def shard_queues(self) -> List[ShardQueueStatusDTO]:
        return self.failover_port.get_queue_statuses() if self.failover_port else []

    def clear_shard_queue(self, shard: str) -> ShardQueueActionResultDTO:
        if not self.failover_port:
            raise ValueError("Керування чергами шардів не налаштовано")
        return self.failover_port.clear_queue(shard)

    def dump_shard_queue(self, shard: str) -> ShardQueueActionResultDTO:
        if not self.failover_port:
            raise ValueError("Керування чергами шардів не налаштовано")
        return self.failover_port.dump_queue_to_disk(shard)

    def redistribute_shard_queue(self, shard: str) -> ShardQueueActionResultDTO:
        if not self.failover_port:
            raise ValueError("Керування чергами шардів не налаштовано")
        return self.failover_port.redistribute_queue(shard)

    def drain_shard_queue(self, shard: str) -> ShardQueueActionResultDTO:
        if not self.failover_port:
            raise ValueError("Керування чергами шардів не налаштовано")
        return self.failover_port.drain_shard(shard)

    def list_shard_dumps(self) -> List[dict]:
        return self.failover_port.list_dumps() if self.failover_port else []

    def dump_file_path(self, filename: str) -> str:
        if not self.failover_port:
            raise KeyError("Керування дампами не налаштовано")
        return self.failover_port.dump_file_path(filename)

    def restore_shard_dump(self, filename: str) -> ShardQueueActionResultDTO:
        if not self.failover_port:
            raise ValueError("Керування дампами не налаштовано")
        return self.failover_port.restore_dump(filename)
