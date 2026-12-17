"""Міграція 001: у старих документах можуть бути відсутні поля, додані пізніше.
Підставляємо значення за замовчуванням, щоб усі документи мали однакову структуру.

Принцип «розширити - перенести - прибрати» (розділ 12.4): код уже вміє читати документи
без цих полів (document_to_game), тому міграцію можна виконувати під час роботи системи.
"""
import logging

log = logging.getLogger("steam_app")

DEFAULTS = {
    "categories": [],
    "full_audio_languages": [],
    "game_designers": [],
    "platforms": [],
    "engine": "",
    "game_trailer": "",
}


def up(db):
    for field, value in DEFAULTS.items():
        result = db["games"].update_many({field: {"$exists": False}}, {"$set": {field: value}})
        log.info("Міграція 001: поле %s додано в %d документів", field, result.modified_count)
