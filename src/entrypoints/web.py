"""Запуск веб-інтерфейсу та JSON API: python -m src.entrypoints.web"""
import os

import uvicorn

from src.bootstrap import build_adapters, build_controller, setup_logging, start_queue_drainer, watch_log_level
from src.config import Settings
from src.adapters.driving.web.app import create_app


def main():
    settings = Settings()
    setup_logging(settings, "web")
    container = build_adapters(settings)
    watch_log_level(settings, "web", container.cache)
    start_queue_drainer(container, period=2.0)
    app = create_app(build_controller(container), log_dir=settings.log_dir)
    # log_config=None: повідомлення uvicorn (зокрема помилки 500) теж ідуть у logs/web.log
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", "8000")), log_config=None)


if __name__ == "__main__":
    main()
