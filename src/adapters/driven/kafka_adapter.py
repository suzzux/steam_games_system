import json
import logging
import time
from datetime import datetime, timezone

from src.ports.outbound import EventPublisherPort

log = logging.getLogger(__name__)

TOPIC = "game.events"
MAX_BLOCK_MS = 5000          # скільки чекати недоступний брокер (за замовчуванням у kafka-python - 60 с)
RETRY_AFTER = 30             # с: після тайм-ауту брокер стільки часу вважається недоступним
EVENT_UPSERTED = "game.upserted"
EVENT_DELETED = "game.deleted"


def make_event(event_type: str, game_id: int) -> dict:
    return {"type": event_type, "game_id": int(game_id),
            "occurred_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}


class KafkaEventPublisherAdapter(EventPublisherPort):
    """Публікація подій у топік game.events.

    Ключ повідомлення = game_id, тому всі події однієї гри потрапляють в одну
    партицію Kafka і обробляються sync-worker'ом по порядку.

    Подія публікується ПІСЛЯ запису в MongoDB. Якщо брокер недоступний, запит користувача
    не чекає 60 с і не падає: документ уже збережено, а в лог пишеться ERROR з game_id.
    Пропущені події виправляє перебудова проєкцій: python -m src.entrypoints.migrate --rebuild-projections.
    """

    def __init__(self, producer, topic: str = TOPIC):
        # producer = kafka.KafkaProducer(bootstrap_servers=..., acks="all", ...)
        self.producer = producer
        self.topic = topic
        self.down_until = 0.0        # до якого моменту брокер вважається недоступним

    @classmethod
    def create(cls, bootstrap_servers: str, topic: str = TOPIC):
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            acks="all",                       # подія вважається записаною, коли її підтвердили репліки
            linger_ms=20,                     # дрібні повідомлення збираються в пакети
            max_block_ms=MAX_BLOCK_MS,
            request_timeout_ms=10000,
            key_serializer=lambda k: str(k).encode(),
            value_serializer=lambda v: json.dumps(v).encode(),
        )
        return cls(producer, topic)

    def _send(self, event_type: str, game_id: int) -> None:
        # Кожна відправка до недоступного брокера чекає MAX_BLOCK_MS, тому пакет з 1000 ігор завантажувався б
        # понад годину. Після першого тайм-ауту події RETRY_AFTER секунд не відправляються, а лише пишуться в лог.
        if time.monotonic() < self.down_until:
            log.error("Подію %s для game_id=%s не відправлено: Kafka недоступна", event_type, game_id)
            return
        try:
            future = self.producer.send(self.topic, key=game_id, value=make_event(event_type, game_id))
            future.add_errback(lambda error: log.error("Подію %s для game_id=%s не доставлено в Kafka: %s",
                                                       event_type, game_id, error))
        except Exception as error:  # noqa: BLE001 - KafkaTimeoutError, коли брокер недоступний
            self.down_until = time.monotonic() + RETRY_AFTER
            log.error("Подію %s для game_id=%s не відправлено в Kafka: %s", event_type, game_id, error)

    def publish_game_created_event(self, game_id: int) -> None:
        self._send(EVENT_UPSERTED, game_id)

    def publish_game_deleted_event(self, game_id: int) -> None:
        self._send(EVENT_DELETED, game_id)

    def flush(self) -> None:
        if time.monotonic() < self.down_until:
            return                            # брокер недоступний - чекати підтвердження немає сенсу
        try:
            self.producer.flush(timeout=MAX_BLOCK_MS / 1000)
        except Exception as error:  # noqa: BLE001
            log.error("Kafka не підтвердила події за %d мс: %s", MAX_BLOCK_MS, error)
