"""load-reader: фонове читання з бази з регульованою швидкістю.

python -m src.entrypoints.load_reader
Швидкість (запитів/с) задається другим повзунком на сторінці «Моніторинг» (ключ Redis config:reader:rate),
0 - читання вимкнено.
"""
from src.bootstrap import build_adapters, setup_logging, watch_log_level
from src.config import Settings
from src.services.query_service import GameQueryService
from src.adapters.driving.background_reader import BackgroundReader


def main():
    settings = Settings()
    setup_logging(settings, "load-reader")
    c = build_adapters(settings, with_publisher=False)
    watch_log_level(settings, "load-reader", c.cache)
    queries = GameQueryService(c.cache, c.search, c.graph, c.repository)
    reader = BackgroundReader(details=queries, catalog=queries, search=queries, relations=queries, cache=c.cache,
                              get_rate=lambda: c.cache.get_json("config:reader:rate"))
    reader.run_forever()


if __name__ == "__main__":
    main()
