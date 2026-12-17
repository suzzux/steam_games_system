"""Driving-адаптер sync-worker: читає події з Kafka і викликає SyncGameProjectionPort."""
import json
import logging
import time
from typing import Iterable, List, Tuple

from src.ports.inbound import SyncGameProjectionPort
from src.adapters.driven.kafka_adapter import TOPIC, EVENT_DELETED

log = logging.getLogger(__name__)


def parse_event(raw: bytes):
    """Повідомлення, яке не є JSON (наприклад, надіслане вручну з консолі), повертається як None.
    Інакше json.loads падав би всередині poll(), sync-worker перезапускався б і падав на тому самому
    повідомленні знову і знову, а всі наступні події не оброблялися б."""
    try:
        return json.loads(raw.decode())
    except (ValueError, UnicodeDecodeError):
        log.warning("Пропущено повідомлення, яке не є JSON: %r", raw[:200])
        return None


def split_events(events: Iterable[dict]) -> Tuple[List[int], List[int]]:
    """Для кожної гри важлива лише ОСТАННЯ подія в пакеті (upsert або delete).
    Подія без game_id або type пропускається з WARNING (з тієї самої причини, що й у parse_event)."""
    last = {}
    for event in events:
        try:
            last[int(event["game_id"])] = event["type"]
        except (KeyError, TypeError, ValueError):
            log.warning("Пропущено подію неправильного формату: %r", event)
    upserts = [gid for gid, t in last.items() if t != EVENT_DELETED]
    deletes = [gid for gid, t in last.items() if t == EVENT_DELETED]
    return upserts, deletes


class KafkaSyncConsumer:

    def __init__(self, sync_port: SyncGameProjectionPort, bootstrap_servers: str,
                 topic: str = TOPIC, group_id: str = "sync-worker", batch_size: int = 500):
        from kafka import KafkaConsumer
        self.sync_port = sync_port
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            enable_auto_commit=False,          # offset фіксуємо тільки після успішної обробки
            auto_offset_reset="earliest",
            value_deserializer=parse_event,
            max_poll_records=batch_size,
        )

    def run_forever(self) -> None:
        log.info("sync-worker слухає топік %s", TOPIC)
        while True:
            polled = self.consumer.poll(timeout_ms=1000)
            events = [msg.value for messages in polled.values() for msg in messages]
            if not events:
                continue
            upserts, deletes = split_events(events)
            try:
                synced = self.sync_port.sync_games(upserts)
                removed = self.sync_port.remove_games(deletes)
            except Exception as error:  # noqa: BLE001 - Elasticsearch/Neo4j/MongoDB тимчасово недоступні
                log.error("Пакет з %d подій не оброблено, повтор через 5 с: %s", len(events), error)
                for partition, messages in polled.items():
                    self.consumer.seek(partition, messages[0].offset)     # прочитати той самий пакет ще раз
                time.sleep(5)
                continue
            try:
                self.consumer.commit()         # at-least-once: при збої подія обробиться ще раз (запис ідемпотентний)
            except Exception as error:  # noqa: BLE001 - CommitFailedError після перерозподілу партицій тощо
                # дані вже записано в проєкції; без фіксації пакет просто обробиться ще раз, а worker не впаде
                log.warning("Позицію читання не зафіксовано, пакет буде оброблено повторно: %s", error)
                continue
            log.info("Оброблено подій: %d (оновлено %d, видалено %d)", len(events), synced, removed)
