from typing import Dict, List, Optional

from src.ports.inbound import ShardAnalyticsQueryPort, MonitoringQueryPort, RuntimeConfigPort, ShardFailoverPort
from src.ports.outbound import ShardedAnalyticsPort, CachePort, GameDocumentRepositoryPort, StorageUnavailableError
from src.ports.dtos import MapReduceQueryDTO, MapReduceResultDTO, ShardDistributionDTO, MonitoringDTO

ALLOWED_GROUP_FIELDS = ("genres", "platforms", "engine", "developers", "publishers", "game_designers")


class ShardAnalyticsService(ShardAnalyticsQueryPort):
    """Збір даних з різних шардів MongoDB (map-reduce) і статистика розподілу документів."""

    def __init__(self, analytics: ShardedAnalyticsPort):
        self.analytics = analytics

    def run_map_reduce(self, query: MapReduceQueryDTO) -> MapReduceResultDTO:
        if query.group_by not in ALLOWED_GROUP_FIELDS:
            raise ValueError(f"Групування за полем {query.group_by} не підтримується")
        query.top_n = min(100, max(1, int(query.top_n)))
        result = self.analytics.map_reduce(query)
        if query.verify and not any("(offline)" in s.shard for s in result.shards):
            # Контроль: той самий запит через mongos, де MongoDB сама розбиває $group між шардами.
            reference = self.analytics.aggregate_via_router(query)
            ours = [(r.key, r.games) for r in result.rows]
            theirs = [(r.key, r.games) for r in reference.rows]
            result.verified = ours == theirs
        return result

    def shard_distribution(self) -> List[ShardDistributionDTO]:
        rows = self.analytics.shard_distribution()
        total = sum(r.documents for r in rows) or 1
        for r in rows:
            r.share = round(r.documents / total, 4)
        return rows


# Налаштування, які можна змінити з інтерфейсу: назва -> (ключ Redis, мінімум, максимум)
RATE_SETTINGS = {
    "loader_rate": ("config:loader:rate", 0, 5000),            # записів/с, 0 - пауза (розділ 16.1)
    "reader_rate": ("config:reader:rate", 0, 1000),            # запитів/с фонового читання (розділ 16.2)
    "queue_max_size": ("config:queue:max_size", 100, 50000),   # ліміт черги недоступного шарду
}
LOG_SERVICES = ("web", "sync-worker", "data-loader", "load-reader", "app-init")
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")


class MonitoringService(MonitoringQueryPort, RuntimeConfigPort):
    """Лічильники для сторінки «Моніторинг» і налаштування, які змінюються повзунками."""

    def __init__(self, cache: CachePort, document_repo: GameDocumentRepositoryPort = None,
                 failover_port: Optional[ShardFailoverPort] = None):
        self.cache = cache
        self.document_repo = document_repo
        self.failover_port = failover_port
        self._last_config: Dict[str, object] = {}

    def get_counters(self) -> MonitoringDTO:
        documents = None
        if self.document_repo is not None:
            try:                                   # швидкість запису видно і за даними самої БД
                documents = self.document_repo.count_all()
            except Exception:  # noqa: BLE001 - моніторинг не повинен падати, якщо MongoDB недоступна
                documents = None
        queued_total = 0
        overflow_alerts = []
        if self.failover_port is not None:
            try:
                statuses = self.failover_port.get_queue_statuses()
                queued_total = sum(s.queued for s in statuses)
                overflow_alerts = [s for s in statuses if s.overflow]
            except Exception:  # noqa: BLE001
                pass
        return MonitoringDTO(
            counters=self.cache.get_counters(),
            documents_in_db=documents,
            recent_searches=self.cache.get_list("search:recent"),
            config=self.get_config(),
            queued_total=queued_total,
            overflow_alerts=overflow_alerts,
        )

    def _read_setting(self, name: str, key: str):
        value = self.cache.get_json(key)
        if value is not None:
            self._last_config[name] = value
            return value
        return self._last_config.get(name)

    def get_config(self) -> Dict[str, object]:
        config = {name: self._read_setting(name, key) for name, (key, _, _) in RATE_SETTINGS.items()}
        for service in LOG_SERVICES:
            name = f"log_level:{service}"
            config[name] = self._read_setting(name, f"config:{name}")
        return config

    def set_config(self, name: str, value) -> None:
        if name in RATE_SETTINGS:
            key, low, high = RATE_SETTINGS[name]
            value = min(high, max(low, int(value)))
        elif name.startswith("log_level:") and name.split(":", 1)[1] in LOG_SERVICES:
            key, value = "config:" + name, str(value).upper()
            if value not in LOG_LEVELS:
                raise ValueError(f"Невідомий рівень логування {value}")
        else:
            raise ValueError(f"Невідоме налаштування {name}")
        self.cache.set_json(key, value, ttl=None)
        # кеш при збої Redis мовчки нічого не робить, але налаштування користувач має побачити збереженим,
        # тому значення перечитується: якщо його немає - повзунок нічого не змінив, і про це треба сказати
        if self.cache.get_json(key) != value:
            raise StorageUnavailableError("Redis недоступний: налаштування не збережено, спробуйте пізніше")
        self._last_config[name] = value
