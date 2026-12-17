"""Доменні сервіси: логіка, яка не належить одній сутності."""
import math
import re

from nltk.stem.snowball import SnowballStemmer

from .entities import Game

_TOKEN_RE = re.compile(r"\w+", re.UNICODE)
# Стемер Snowball (Porter2) з NLTK - близький до стемера аналізатора english в Elasticsearch.
# Він не потребує завантаження словників і не звертається до зовнішніх систем.
_STEMMER = SnowballStemmer("english")


class QueryNormalizer:
    """Нормалізує пошуковий запит перед зверненням до кешу.

    Нижній регістр, видалення зайвих символів і пробілів, зведення слів до основи
    (стемінг: shooting -> shoot, games -> game) і сортування токенів за алфавітом.
    Завдяки цьому запити «Space Shooter», «shooter  space» і «space shooters»
    мають однаковий ключ у Redis.
    """

    @staticmethod
    def tokens(query: str):
        return sorted({_STEMMER.stem(t) for t in _TOKEN_RE.findall((query or "").lower())})

    @classmethod
    def normalize(cls, query: str) -> str:
        return " ".join(cls.tokens(query))


class EngagementCalculator:
    """Похідна метрика залученості гравців.

    engagement_score = log10(1 + peak_ccu) * log10(1 + average_playtime_forever)
    Логарифм потрібен, бо значення в датасеті відрізняються на кілька порядків.
    """

    @staticmethod
    def score(game: Game) -> float:
        return round(math.log10(1 + game.peak_ccu) * math.log10(1 + game.average_playtime_forever), 2)
