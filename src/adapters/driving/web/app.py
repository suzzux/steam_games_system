"""Веб-інтерфейс і JSON API (driving-адаптер).

Повний флоу для кожної сторінки:
браузер -> маршрут FastAPI -> GameAPIController -> вхідний порт (сервіс) -> вихідний порт (репозиторій/адаптер) -> БД
і назад: документ -> доменна сутність -> DTO -> HTML-шаблон.
"""
import asyncio
import dataclasses
import json
import logging
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from src.adapters.driving.api_controller import GameAPIController
from src.adapters.driving.web.log_reader import LogReader
from src.ports.dtos import FacetsDTO
from src.ports.outbound import (
    DuplicateGameError, GameQueuedError, GraphUnavailableError, SearchUnavailableError, StorageUnavailableError,
)

log = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
GROUP_FIELDS = [("genres", "Жанр"), ("platforms", "Платформа"), ("engine", "Рушій"),
                ("developers", "Розробник"), ("publishers", "Видавець"), ("game_designers", "Гейм-дизайнер")]
SORT_OPTIONS = [("release_desc", "Новіші"), ("release_asc", "Старіші"), ("price_asc", "Дешевші"),
                ("price_desc", "Дорожчі"), ("positive_desc", "Більше позитивних відгуків"),
                ("ccu_desc", "Більший піковий онлайн"), ("name_asc", "За назвою")]


def _opt_int(value) -> Optional[int]:
    return int(value) if value not in (None, "") else None


def _opt_float(value) -> Optional[float]:
    return float(value) if value not in (None, "") else None


def _split(value: str):
    return [v.strip() for v in (value or "").split(",") if v.strip()]


def form_to_command(form) -> dict:
    """Поля HTML-форми -> словник для GameCreateCommandDTO (списки вводяться через кому)."""
    return {
        "name": form.get("name", ""),
        "price": float(form.get("price") or 0),
        "min_age": int(form.get("min_age") or 0),
        "release_date": form.get("release_date", ""),
        "short_description": form.get("short_description", ""),
        "detailed_description": form.get("detailed_description", ""),
        "engine": form.get("engine", ""),
        "genres": _split(form.get("genres")),
        "developers": _split(form.get("developers")),
        "publishers": _split(form.get("publishers")),
        "designers": _split(form.get("designers")),
        "platforms": _split(form.get("platforms")),
        "game_trailer": form.get("game_trailer", ""),
    }


# Помилки з'єднання бібліотек сховищ (назви базових класів, щоб веб-шар не імпортував самі бібліотеки):
# pymongo - ConnectionFailure (ServerSelectionTimeoutError, AutoReconnect, NotPrimaryError),
# neo4j - ServiceUnavailable, SessionExpired; elasticsearch - TransportError; стандартні ConnectionError, TimeoutError
CONNECTION_ERRORS = {"ConnectionFailure", "ServiceUnavailable", "SessionExpired", "TransportError",
                     "ConnectionError", "TimeoutError"}
STORAGE_NAMES = {"pymongo": "MongoDB", "mongoengine": "MongoDB", "neo4j": "Neo4j", "elasticsearch": "Elasticsearch",
                 "elastic_transport": "Elasticsearch", "redis": "Redis", "kafka": "Kafka"}


def describe_error(exc: Exception):
    """(код, повідомлення) для помилки, яку не обробив жоден інший обробник."""
    msg_low = str(exc).lower()
    if (
        any(cls.__name__ in CONNECTION_ERRORS for cls in type(exc).__mro__)
        or "failedtosatisfyreadpreference" in msg_low
        or "could not find host matching read preference" in msg_low
    ):
        storage = STORAGE_NAMES.get(type(exc).__module__.split(".")[0], "Одне зі сховищ")
        return 503, (f"{storage} тимчасово недоступний ({type(exc).__name__}), тому сторінку не вдалося показати. "
                     "Решта розділів, які не залежать від нього, працюють. Спробуйте пізніше.")
    return 500, f"Внутрішня помилка сервера ({type(exc).__name__}). Подробиці - на сторінці «Логи» (web.log)."


def _projection_unavailable_message(feature: str, storage: str) -> str:
    return (f"{feature} тимчасово недоступний: {storage} не відповідає. Дані не втрачено: гра є в MongoDB "
            f"і в каталозі, а подія про неї чекає в Kafka й буде оброблена після запуску {storage}. "
            "Запити, результат яких уже є в кеші Redis, працюють.")


def to_json(obj):
    return dataclasses.asdict(obj) if dataclasses.is_dataclass(obj) else obj


LOG_SERVICES = ["web", "sync-worker", "data-loader", "load-reader", "app-init"]
LOG_LEVELS = ["DEBUG", "INFO", "WARNING", "ERROR"]


def create_app(controller: GameAPIController, log_dir: str = "logs") -> FastAPI:
    app = FastAPI(title="Steam Games System")
    logs = LogReader(log_dir)
    templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))
    app.mount("/static", StaticFiles(directory=str(BASE_DIR / "static")), name="static")

    def render(request: Request, name: str, status_code: int = 200, **context):
        return templates.TemplateResponse(request, name, context, status_code=status_code)

    @app.exception_handler(KeyError)
    async def not_found(request: Request, exc: KeyError):
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": str(exc)}, status_code=404)
        return render(request, "error.html", 404, message=str(exc).strip("'\""))

    @app.exception_handler(ValueError)
    async def bad_request(request: Request, exc: ValueError):
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": str(exc)}, status_code=400)
        return render(request, "error.html", 400, message=str(exc))

    @app.exception_handler(SearchUnavailableError)
    async def search_unavailable(request: Request, exc: SearchUnavailableError):
        message = _projection_unavailable_message("Пошук", "Elasticsearch")
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": message}, status_code=503)
        return render(request, "search.html", 503, q=request.query_params.get("q", ""), result=None, error=message)

    @app.exception_handler(GraphUnavailableError)
    async def graph_unavailable(request: Request, exc: GraphUnavailableError):
        message = _projection_unavailable_message("Фільтр за зв'язками", "Neo4j")
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": message}, status_code=503)
        try:
            facets = controller.facets()
        except StorageUnavailableError:
            facets = FacetsDTO()
        qp = request.query_params
        return render(
            request, "filter.html", 503,
            platform=qp.get("platform", ""), designer=qp.get("designer", ""),
            studio=qp.get("studio", ""), engine=qp.get("engine", ""), role=qp.get("role", "any"),
            genre=qp.get("genre", ""), genre_platform=qp.get("genre_platform", ""),
            developer=qp.get("developer", ""), publisher=qp.get("publisher", ""),
            result=None, facets=facets, error=message,
        )

    @app.exception_handler(StorageUnavailableError)
    async def storage_unavailable(request: Request, exc: StorageUnavailableError):
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": str(exc)}, status_code=503)
        return render(request, "error.html", 503, message=str(exc))

    @app.exception_handler(Exception)
    async def server_error(request: Request, exc: Exception):
        # будь-яка інша помилка: замість голого «Internal Server Error» - сторінка з поясненням.
        # Traceback усе одно потрапляє в web.log (uvicorn записує його після цього обробника).
        status, message = describe_error(exc)
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": message}, status_code=status)
        return render(request, "error.html", status, message=message)

    @app.exception_handler(DuplicateGameError)
    async def conflict(request: Request, exc: DuplicateGameError):
        if request.url.path.startswith("/api/"):
            return JSONResponse({"detail": str(exc)}, status_code=409)
        return render(request, "error.html", 409, message=str(exc))

    @app.exception_handler(GameQueuedError)
    async def game_queued(request: Request, exc: GameQueuedError):
        if request.url.path.startswith("/api/"):
            return JSONResponse(
                {"game_id": exc.game_id, "queued": True, "shard": exc.shard, "detail": str(exc)},
                status_code=202,
            )
        return render(request, "error.html", 202, message=str(exc), title_label="Поставлено в чергу.")

    # ================================================================ HTML-сторінки
    @app.get("/", include_in_schema=False)
    def index():
        return RedirectResponse("/games")

    @app.get("/games", response_class=HTMLResponse)
    def games_page(request: Request, genre: str = "", platform: str = "", year_from: str = "", year_to: str = "",
                   max_price: str = "", name_prefix: str = "", sort: str = "release_desc", page: int = 1):
        params = dict(genre=genre or None, platform=platform or None, year_from=_opt_int(year_from),
                      year_to=_opt_int(year_to), max_price=_opt_float(max_price),
                      name_prefix=name_prefix or None, sort=sort, page=page)
        result = controller.list_games(params)
        query = {k: v for k, v in request.query_params.items() if k != "page" and v}
        return render(request, "games.html", page=result, facets=controller.facets(), filters=params,
                      raw=dict(request.query_params), query=query, sort_options=SORT_OPTIONS)

    @app.get("/games/new", response_class=HTMLResponse)
    def new_game_form(request: Request):
        return render(request, "game_form.html", game=None, action="/games/new")

    @app.post("/games/new")
    async def create_game(request: Request):
        game_id = controller.post_game(form_to_command(await request.form()))
        return RedirectResponse(f"/games/{game_id}?fresh=1", status_code=303)

    @app.get("/games/{game_id}", response_class=HTMLResponse)
    def game_page(request: Request, game_id: int, fresh: int = 0):
        # fresh=1 - гру щойно змінено, картка читається з Primary (read-your-writes, розділ 14.2)
        return render(request, "game.html", game=controller.get_game(game_id, fresh=bool(fresh)))

    @app.get("/games/{game_id}/edit", response_class=HTMLResponse)
    def edit_game_form(request: Request, game_id: int):
        return render(request, "game_form.html", game=controller.get_game(game_id),
                      action=f"/games/{game_id}/edit")

    @app.post("/games/{game_id}/edit")
    async def update_game(request: Request, game_id: int):
        controller.put_game(game_id, form_to_command(await request.form()))
        return RedirectResponse(f"/games/{game_id}?fresh=1", status_code=303)

    @app.post("/games/{game_id}/delete")
    def delete_game(game_id: int):
        controller.delete_game(game_id)
        return RedirectResponse("/games", status_code=303)

    @app.get("/search", response_class=HTMLResponse)
    def search_page(request: Request, q: str = ""):
        result = controller.search(q) if q.strip() else None
        return render(request, "search.html", q=q, result=result)

    @app.get("/filter", response_class=HTMLResponse)
    def filter_page(request: Request, platform: str = "", designer: str = "", studio: str = "", engine: str = "",
                    role: str = "any", genre: str = "", genre_platform: str = "", developer: str = "",
                    publisher: str = ""):
        # три фільтри Neo4j, що покривають усі 6 зв'язків:
        # DESIGNED_BY, ON_PLATFORM, DEVELOPED_BY, PUBLISHED_BY, USES_ENGINE, HAS_GENRE
        if genre.strip():
            result = controller.filter_genre(genre, platform=genre_platform,
                                             developer=developer, publisher=publisher)
        elif studio.strip() and engine:
            result = controller.filter_studio(studio, engine, role=role)
        elif designer.strip() and platform:
            result = controller.filter(platform, designer)
        else:
            result = None
        return render(request, "filter.html", platform=platform, designer=designer, studio=studio, engine=engine,
                      role=role, genre=genre, genre_platform=genre_platform, developer=developer,
                      publisher=publisher, result=result, facets=controller.facets())

    @app.get("/shards", response_class=HTMLResponse)
    def shards_page(request: Request):
        rows = controller.shard_distribution()
        queues = controller.shard_queues()
        dumps = controller.list_shard_dumps()
        cfg = controller.get_config() if controller.config_port else {}
        queue_max_size = cfg.get("queue_max_size") if cfg.get("queue_max_size") is not None else (
            queues[0].max_size if queues else 5000
        )
        return render(request, "shards.html", rows=rows, queues=queues, dumps=dumps, queue_max_size=queue_max_size)

    @app.get("/analytics", response_class=HTMLResponse)
    def analytics_page(request: Request, group_by: str = "genres", year_from: str = "", year_to: str = "",
                       platform: str = "", top_n: int = 15, run: str = ""):
        params = dict(group_by=group_by, year_from=_opt_int(year_from), year_to=_opt_int(year_to),
                      platform=platform or None, top_n=top_n)
        result = controller.map_reduce(params) if run else None
        return render(request, "analytics.html", params=params, result=result, group_fields=GROUP_FIELDS,
                      facets=controller.facets())

    @app.get("/monitoring", response_class=HTMLResponse)
    def monitoring_page(request: Request):
        return render(request, "monitoring.html", data=controller.monitoring())

    @app.get("/logs", response_class=HTMLResponse)
    def logs_page(request: Request):
        return render(request, "logs.html", services=LOG_SERVICES, levels=LOG_LEVELS, config=controller.get_config())

    # ================================================================ JSON API
    @app.get("/api/games")
    def api_list(genre: str = "", platform: str = "", year_from: str = "", year_to: str = "",
                 max_price: str = "", name_prefix: str = "", sort: str = "release_desc", page: int = 1,
                 page_size: int = 25):
        result = controller.list_games(dict(genre=genre or None, platform=platform or None,
                                            year_from=_opt_int(year_from), year_to=_opt_int(year_to),
                                            max_price=_opt_float(max_price), name_prefix=name_prefix or None,
                                            sort=sort, page=page, page_size=page_size))
        return dict(to_json(result), pages=result.pages)

    @app.post("/api/games", status_code=201)
    async def api_create(request: Request):
        return {"game_id": controller.post_game(await request.json())}

    @app.get("/api/games/{game_id}")
    def api_get(game_id: int):
        return to_json(controller.get_game(game_id))

    @app.put("/api/games/{game_id}")
    async def api_update(game_id: int, request: Request):
        return {"game_id": controller.put_game(game_id, await request.json())}

    @app.delete("/api/games/{game_id}")
    def api_delete(game_id: int):
        if not controller.delete_game(game_id):
            raise KeyError(f"Гру {game_id} не знайдено")
        return {"deleted": game_id}

    @app.get("/api/search")
    def api_search(q: str):
        return to_json(controller.search(q))

    @app.get("/api/autocomplete")
    def api_autocomplete(prefix: str):
        return controller.autocomplete(prefix)

    @app.get("/api/filter")
    def api_filter(platform: str, designer: str):
        return to_json(controller.filter(platform, designer))

    @app.get("/api/filter/studio")
    def api_filter_studio(studio: str, engine: str, role: str = "any"):
        return to_json(controller.filter_studio(studio, engine, role=role))

    @app.get("/api/filter/genre")
    def api_filter_genre(genre: str, platform: str = "", developer: str = "", publisher: str = ""):
        return to_json(controller.filter_genre(genre, platform=platform, developer=developer, publisher=publisher))

    @app.get("/api/analytics/map-reduce")
    def api_map_reduce(group_by: str = "genres", year_from: str = "", year_to: str = "", platform: str = "",
                       top_n: int = 20):
        return to_json(controller.map_reduce(dict(group_by=group_by, year_from=_opt_int(year_from),
                                                  year_to=_opt_int(year_to), platform=platform or None,
                                                  top_n=top_n)))

    @app.get("/api/shards")
    def api_shards():
        return [to_json(r) for r in controller.shard_distribution()]

    @app.get("/api/shards/live")
    def api_shards_live():
        rows = controller.shard_distribution() if controller.analytics_port else []
        queues = controller.shard_queues()
        alerts = [to_json(q) for q in queues if q.overflow]
        dumps = controller.list_shard_dumps()
        cfg = controller.get_config() if controller.config_port else {}
        queue_max_size = cfg.get("queue_max_size") if cfg.get("queue_max_size") is not None else (
            queues[0].max_size if queues else 5000
        )
        return {
            "shards": [to_json(r) for r in rows],
            "queues": [to_json(q) for q in queues],
            "alerts": alerts,
            "dumps": dumps,
            "queue_max_size": queue_max_size,
        }

    @app.get("/api/shards/queues")
    def api_shard_queues():
        queues = controller.shard_queues()
        return {
            "queues": [to_json(q) for q in queues],
            "alerts": [to_json(q) for q in queues if q.overflow],
        }

    @app.post("/api/shards/{shard}/queue/clear")
    def api_clear_shard_queue(shard: str):
        return to_json(controller.clear_shard_queue(shard))

    @app.post("/api/shards/{shard}/queue/dump")
    def api_dump_shard_queue(shard: str):
        return to_json(controller.dump_shard_queue(shard))

    @app.post("/api/shards/{shard}/queue/redistribute")
    def api_redistribute_shard_queue(shard: str):
        return to_json(controller.redistribute_shard_queue(shard))

    @app.post("/api/shards/{shard}/queue/drain")
    def api_drain_shard_queue(shard: str):
        return to_json(controller.drain_shard_queue(shard))

    @app.get("/api/shards/dumps")
    def api_list_dumps():
        return controller.list_shard_dumps()

    @app.get("/api/shards/dumps/{filename}")
    def api_download_dump(filename: str):
        path = controller.dump_file_path(filename)
        return FileResponse(path, media_type="application/x-ndjson", filename=filename)

    @app.post("/api/shards/dumps/{filename}/restore")
    def api_restore_dump(filename: str):
        return to_json(controller.restore_shard_dump(filename))

    @app.get("/api/monitoring")
    def api_monitoring():
        return to_json(controller.monitoring())

    # ---------------------------------------------------------------- повзунки і рівні логування (розділи 15, 16)
    @app.get("/api/config")
    def api_get_config():
        return controller.get_config()

    @app.post("/api/config")
    async def api_set_config(request: Request):
        data = await request.json()
        log.info("Змінено налаштування: %s", data)
        return controller.set_config(data)

    # ---------------------------------------------------------------- логи (розділ 15.3-15.4)
    @app.get("/api/logs/stream")
    async def api_logs_stream(request: Request):
        """Server-Sent Events: спочатку останні 500 рядків, потім кожен новий рядок, щойно він з'явився."""
        follower = logs.follower()

        async def events():
            for entry in logs.tail(500):
                yield f"data: {json.dumps(entry, ensure_ascii=False)}\n\n"
            while not await request.is_disconnected():
                for entry in follower.read_new():
                    yield f"data: {json.dumps(entry, ensure_ascii=False)}\n\n"
                await asyncio.sleep(0.5)

        return StreamingResponse(events(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})

    @app.get("/api/logs/search")
    def api_logs_search(q: str = "", level: str = "", service: str = "", since: str = "", until: str = "",
                        limit: int = 200):
        return logs.search(q, level, service, since, until, limit=min(200, max(1, limit)))

    return app
