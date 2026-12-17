import logging
from typing import List, Tuple

from elastic_transport import TransportError
from elasticsearch import ApiError

from src.ports.outbound import FullTextSearchPort, SearchUnavailableError
from src.domain.entities import Game

INDEX = "games_search"

# Налаштування індексу: 2 первинні шарди, англійський аналізатор (стемінг: shooting -> shoot),
# окреме поле name_suggest типу search_as_you_type для автодоповнення назви.
INDEX_SETTINGS = {"number_of_shards": 2, "number_of_replicas": 0}
INDEX_MAPPINGS = {
    "properties": {
        "game_id": {"type": "long"},
        "name": {"type": "text", "analyzer": "english", "fields": {"raw": {"type": "keyword"}}},
        "name_suggest": {"type": "search_as_you_type"},
        "detailed_description": {"type": "text", "analyzer": "english"},
        "reviews": {"type": "text", "analyzer": "english"},
    }
}

log = logging.getLogger(__name__)

# Підсвічування знайдених слів (snippets): фрагменти ~150 символів, слова запиту в тегах <mark>.
# encoder=html екранує сам текст, тому фрагмент безпечно вставляти в HTML-сторінку.
HIGHLIGHT = {
    "encoder": "html",
    "pre_tags": ["<mark>"], "post_tags": ["</mark>"],
    "fragment_size": 150, "number_of_fragments": 2,
    "fields": {"name": {"number_of_fragments": 0}, "detailed_description": {}, "reviews": {}},
}


def make_snippet(highlight: dict) -> str:
    """Спочатку фрагменти опису і відгуків, якщо їх немає - підсвічена назва."""
    parts = highlight.get("detailed_description", []) + highlight.get("reviews", [])
    return " … ".join(parts[:2]) if parts else " ".join(highlight.get("name", []))


def game_to_search_doc(game: Game) -> dict:
    """В Elasticsearch потрапляють лише поля для пошуку (розділ 1.4.2)."""
    return {"game_id": game.game_id, "name": game.name, "name_suggest": game.name,
            "detailed_description": game.detailed_description, "reviews": game.reviews}


class ElasticAdapter(FullTextSearchPort):

    def __init__(self, client, index: str = INDEX, replicas: int = 0):
        self.es = client
        self.index = index
        self.replicas = replicas

    def ensure_index(self) -> None:
        if not self.es.indices.exists(index=self.index):
            settings = dict(INDEX_SETTINGS, number_of_replicas=self.replicas)
            self.es.indices.create(index=self.index, settings=settings, mappings=INDEX_MAPPINGS)

    def index_games(self, games: List[Game]) -> int:
        from elasticsearch import helpers
        actions = ({"_op_type": "index", "_index": self.index, "_id": g.game_id, "_source": game_to_search_doc(g)}
                   for g in games)                       # _id = game_id: повторна індексація перезаписує документ
        # для невеликих пакетів (ручне додавання/редагування) одразу оновлюємо індекс, щоб пошук не чекав ~1 с
        refresh = "true" if len(games) <= 10 else "false"
        ok, errors = helpers.bulk(self.es, actions, raise_on_error=False, refresh=refresh)
        if errors:
            # sync-worker не зафіксує offset у Kafka і обробить пакет ще раз (розділ 18.2)
            log.error("Elasticsearch не проіндексував %d документів, перший: %s", len(errors), errors[0])
            raise RuntimeError(f"Elasticsearch не проіндексував {len(errors)} документів")
        return ok

    def delete_games(self, game_ids: List[int]) -> None:
        from elasticsearch import helpers
        actions = ({"_op_type": "delete", "_index": self.index, "_id": i} for i in game_ids)
        refresh = "true" if len(game_ids) <= 10 else "false"
        helpers.bulk(self.es, actions, raise_on_error=False, refresh=refresh)

    @staticmethod
    def _text_query(text_query: str) -> dict:
        return {"multi_match": {
            "query": text_query,
            "fields": ["name^3", "detailed_description", "reviews"],   # збіг у назві важить утричі більше
            "fuzziness": "AUTO",                                        # допускаємо дрібні описки
        }}

    def search_by_text(self, text_query: str, limit: int = 50) -> List[int]:
        return [game_id for game_id, _ in self.search_with_snippets(text_query, limit)]

    def _search(self, **kwargs) -> dict:
        """Помилки з'єднання (контейнер зупинено) і відповіді 5xx перетворюються на SearchUnavailableError,
        щоб сервіс не залежав від класів помилок бібліотеки elasticsearch."""
        try:
            return self.es.search(index=self.index, **kwargs)
        except TransportError as error:
            raise SearchUnavailableError(f"Elasticsearch недоступний ({type(error).__name__})") from error
        except ApiError as error:
            if error.meta.status < 500:
                raise
            raise SearchUnavailableError(f"Elasticsearch відповів помилкою {error.meta.status}") from error

    def search_with_snippets(self, text_query: str, limit: int = 50) -> List[Tuple[int, str]]:
        response = self._search(size=limit, source=False, query=self._text_query(text_query), highlight=HIGHLIGHT)
        log.debug("Elasticsearch: '%s' -> %d збігів за %s мс", text_query,
                  response["hits"]["total"]["value"], response.get("took"))
        return [(int(hit["_id"]), make_snippet(hit.get("highlight", {}))) for hit in response["hits"]["hits"]]

    def count(self) -> int:
        """Кількість документів в індексі (для перевірки, що дані не втрачено)."""
        self.es.indices.refresh(index=self.index)
        return int(self.es.count(index=self.index)["count"])

    def autocomplete(self, prefix: str, limit: int = 8) -> List[str]:
        response = self._search(
            size=limit,
            source=["name"],
            query={"multi_match": {
                "query": prefix,
                "type": "bool_prefix",
                "fields": ["name_suggest", "name_suggest._2gram", "name_suggest._3gram"],
            }},
        )
        return [hit["_source"]["name"] for hit in response["hits"]["hits"]]
