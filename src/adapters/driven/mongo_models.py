"""ORM (ODM) модель MongoEngine для колекції steam.games (розділ 13).

Модель живе тільки в шарі вихідних адаптерів: доменна сутність Game про неї не знає.
Поля - як у таблиці 1.2 звіту, індекси - як у таблиці 7.1.
"""
from mongoengine import (
    Document, IntField, FloatField, StringField, DateTimeField, ListField, connect, disconnect,
)


class GameDocument(Document):
    game_id = IntField(primary_key=True)                # зберігається як _id = ключ шардування
    name = StringField(required=True)
    release_date = DateTimeField(null=True)             # null - «ще не вийшла»
    price = FloatField(min_value=0, default=0)
    required_age = IntField(min_value=0, max_value=21, default=0)
    dlc_count = IntField(default=0)
    short_description = StringField(default="")
    detailed_description = StringField(default="")
    reviews = StringField(default="")
    estimated_owners = StringField(default="")
    peak_ccu = IntField(default=0)
    positive = IntField(default=0)
    negative = IntField(default=0)
    recommendations = IntField(default=0)
    achievements = IntField(default=0)
    average_playtime_forever = IntField(default=0)
    median_playtime_2weeks = IntField(default=0)
    supported_languages = ListField(StringField())
    full_audio_languages = ListField(StringField())
    genres = ListField(StringField())
    categories = ListField(StringField())
    developers = ListField(StringField())
    publishers = ListField(StringField())
    game_designers = ListField(StringField())
    platforms = ListField(StringField())
    engine = StringField(default="")
    game_trailer = StringField(default="")

    meta = {
        "collection": "games",
        # оновлення і видалення завжди містять ключ шардування, тому йдуть в один шард
        "shard_key": ("game_id",),
        # хешований індекс {_id: "hashed"} створює команда shardCollection (infra/mongo)
        "indexes": ["genres", "platforms", "engine", "developers", "-release_date", "price", "-positive", "-peak_ccu",
                    "name"],
        "auto_create_index": False,                     # індекси створює init_storage, а не кожен запит
    }


def bind_orm(client, db_name: str) -> None:
    """Підключає MongoEngine до вже створеного клієнта pymongo (mongos або mongomock у тестах),
    щоб ORM і пакетний запис працювали через одне з'єднання."""
    disconnect()
    connect(db=db_name, uuidRepresentation="standard", mongo_client_class=lambda **_: client)
