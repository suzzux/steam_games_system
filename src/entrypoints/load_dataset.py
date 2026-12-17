"""data-generator: завантаження обробленого датасету в MongoDB.

python -m src.entrypoints.load_dataset --csv data/steam_games_processed.csv [--limit 1000] [--batch 1000] [--loop]

Швидкість (записів/с) задається повзунком на сторінці «Моніторинг» (ключ Redis config:loader:rate).
--loop: після кінця файлу почати спочатку (повторні рядки = запити на модифікацію даних).
--max-speed: не обмежувати швидкість (як раніше).
"""
import argparse
import logging

from src.bootstrap import build_adapters, setup_logging, start_queue_drainer, watch_log_level
from src.config import Settings
from src.services.command_service import GameCommandService
from src.adapters.driving.dataset_loader import DatasetLoader

log = logging.getLogger("steam_app")


def main():
    parser = argparse.ArgumentParser(description="Завантаження датасету Steam у MongoDB")
    parser.add_argument("--csv", default="data/steam_games_processed.csv")
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--loop", action="store_true", help="після кінця файлу почати спочатку")
    parser.add_argument("--max-speed", action="store_true", help="не обмежувати швидкість")
    parser.add_argument("--rate", type=int, default=500, help="швидкість, поки повзунок ще не задано")
    args = parser.parse_args()

    settings = Settings()
    setup_logging(settings, "data-loader")
    c = build_adapters(settings)
    watch_log_level(settings, "data-loader", c.cache)
    start_queue_drainer(c, period=3.0)
    get_rate = None if args.max_speed else (lambda: c.cache.get_json("config:loader:rate"))
    loader = DatasetLoader(GameCommandService(c.repository, c.publisher, c.cache), batch_size=args.batch,
                           get_rate=get_rate, default_rate=args.rate)
    report = loader.load(args.csv, limit=args.limit, loop=args.loop)
    log.info("Готово: оброблено %d, збережено %d, у черзі %d, відхилено %d, з помилками %d",
             report.processed, report.saved, report.queued, report.dropped, report.failed)
    for error in report.errors:
        log.warning("Пропущено рядок: %s", error)


if __name__ == "__main__":
    main()
