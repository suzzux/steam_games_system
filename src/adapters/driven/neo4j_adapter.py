from typing import List

from neo4j.exceptions import ServiceUnavailable, SessionExpired, TransientError

from src.ports.outbound import GraphQueryPort, GraphUnavailableError
from src.domain.entities import Game

CONSTRAINTS = [
    "CREATE CONSTRAINT game_id IF NOT EXISTS FOR (g:Game) REQUIRE g.game_id IS UNIQUE",
    "CREATE CONSTRAINT studio_name IF NOT EXISTS FOR (n:Studio) REQUIRE n.name IS UNIQUE",
    "CREATE CONSTRAINT designer_name IF NOT EXISTS FOR (n:Designer) REQUIRE n.name IS UNIQUE",
    "CREATE CONSTRAINT genre_name IF NOT EXISTS FOR (n:Genre) REQUIRE n.name IS UNIQUE",
    "CREATE CONSTRAINT platform_name IF NOT EXISTS FOR (n:Platform) REQUIRE n.name IS UNIQUE",
    "CREATE CONSTRAINT engine_name IF NOT EXISTS FOR (n:Engine) REQUIRE n.name IS UNIQUE",
]

# Пакетний upsert. FOREACH замість UNWIND, бо порожній список у UNWIND обриває решту запиту (див. розділ 3.2).
# Старі вихідні зв'язки гри видаляються, щоб після оновлення не лишалось зайвих ребер.
UPSERT_GAMES = """
UNWIND $rows AS row
MERGE (g:Game {game_id: row.game_id})
SET g.name = row.name
WITH g, row
OPTIONAL MATCH (g)-[old]->()
DELETE old
WITH DISTINCT g, row
FOREACH (x IN row.genres     | MERGE (n:Genre {name: x})    MERGE (g)-[:HAS_GENRE]->(n))
FOREACH (x IN row.developers | MERGE (n:Studio {name: x})   MERGE (g)-[:DEVELOPED_BY]->(n))
FOREACH (x IN row.publishers | MERGE (n:Studio {name: x})   MERGE (g)-[:PUBLISHED_BY]->(n))
FOREACH (x IN row.designers  | MERGE (n:Designer {name: x}) MERGE (g)-[:DESIGNED_BY]->(n))
FOREACH (x IN row.platforms  | MERGE (n:Platform {name: x}) MERGE (g)-[:ON_PLATFORM]->(n))
FOREACH (x IN row.engines    | MERGE (n:Engine {name: x})   MERGE (g)-[:USES_ENGINE]->(n))
"""

DELETE_GAMES = "UNWIND $ids AS id MATCH (g:Game {game_id: id}) DETACH DELETE g"

# Ігри студії X (як розробника, видавця або обох) на рушії Y
STUDIO_ROLE_RELS = {
    "any": "DEVELOPED_BY|PUBLISHED_BY",
    "developer": "DEVELOPED_BY",
    "publisher": "PUBLISHED_BY",
}

FIND_BY_STUDIO_AND_ENGINE = """
MATCH (s:Studio {name: $studio})<-[:DEVELOPED_BY|PUBLISHED_BY]-(g:Game)-[:USES_ENGINE]->(e:Engine {name: $engine})
RETURN DISTINCT g.game_id AS game_id, g.name AS name
ORDER BY name
LIMIT $limit
"""

# Ігри, які зробив дизайнер X і які вийшли на платформі Y (напрямки зв'язків як у розділі 1.4.3)
FIND_BY_PLATFORM_AND_DESIGNER = """
MATCH (d:Designer {name: $designer})<-[:DESIGNED_BY]-(g:Game)-[:ON_PLATFORM]->(p:Platform {name: $platform})
RETURN g.game_id AS game_id
ORDER BY g.name
LIMIT $limit
"""


def game_to_row(game: Game) -> dict:
    return {
        "game_id": game.game_id,
        "name": game.name,
        "genres": [g.name for g in game.genres],
        "developers": [s.name for s in game.developers],
        "publishers": [s.name for s in game.publishers],
        "designers": [d.name for d in game.designers],
        "platforms": [p.name for p in game.platforms],
        "engines": [game.engine.name] if game.engine.name else [],
    }


class Neo4jAdapter(GraphQueryPort):
    """Neo4j: графова БД для зв'язків між іграми, дизайнерами, платформами тощо"""

    def __init__(self, driver, database: str = "neo4j"):
        # driver = neo4j.GraphDatabase.driver(uri, auth=(user, password))
        self.driver = driver
        self.database = database

    def _call(self, fn):
        """Помилки з'єднання і DNS (контейнер зупинено) перетворюються на GraphUnavailableError,
        щоб сервіс не залежав від класів помилок драйвера neo4j."""
        try:
            with self.driver.session(database=self.database) as session:
                return fn(session)
        except (ServiceUnavailable, SessionExpired, TransientError, OSError) as error:
            raise GraphUnavailableError(f"Neo4j недоступний ({type(error).__name__})") from error
        except ValueError as error:
            # Коли контейнер neo4j зупинено в Docker Compose, DNS не резолвить хост і драйвер кидає ValueError.
            if "cannot resolve address" in str(error).lower() or isinstance(error.__cause__, OSError):
                raise GraphUnavailableError(f"Neo4j недоступний ({type(error).__name__})") from error
            raise

    def _query_game_ids(self, query: str, **params) -> List[int]:
        records = self._call(lambda session: session.execute_read(lambda tx: list(tx.run(query, **params))))
        return [r["game_id"] for r in records]

    def ensure_constraints(self) -> None:
        def run(session):
            for statement in CONSTRAINTS:
                session.run(statement).consume()
        self._call(run)

    def upsert_games(self, games: List[Game]) -> int:
        rows = [game_to_row(g) for g in games]
        self._call(lambda session: session.execute_write(lambda tx: tx.run(UPSERT_GAMES, rows=rows).consume()))
        return len(rows)

    def delete_games(self, game_ids: List[int]) -> None:
        ids = list(game_ids)
        self._call(lambda session: session.execute_write(lambda tx: tx.run(DELETE_GAMES, ids=ids).consume()))

    def find_games_by_platform_and_designer(self, platform: str, designer: str, limit: int = 100) -> List[int]:
        return self._query_game_ids(FIND_BY_PLATFORM_AND_DESIGNER, platform=platform,
                                    designer=designer, limit=limit)

    def find_games_by_studio_and_engine(self, studio: str, engine: str, limit: int = 100,
                                        role: str = "any") -> List[int]:
        rel = STUDIO_ROLE_RELS.get(role)
        if not rel:
            raise ValueError(f"Невідома роль студії: {role}")
        query = (
            f"MATCH (s:Studio {{name: $studio}})<-[:{rel}]-(g:Game)-[:USES_ENGINE]->(e:Engine {{name: $engine}}) "
            "RETURN DISTINCT g.game_id AS game_id, g.name AS name ORDER BY name LIMIT $limit"
        )
        return self._query_game_ids(query, studio=studio, engine=engine, limit=limit)

    def find_games_by_genre(self, genre: str, platform: str = "", developer: str = "",
                            publisher: str = "", limit: int = 100) -> List[int]:
        """Ігри жанру (HAS_GENRE) з опційними зв'язками ON_PLATFORM, DEVELOPED_BY, PUBLISHED_BY."""
        patterns = ["(g:Game)-[:HAS_GENRE]->(:Genre {name: $genre})"]
        params = {"genre": genre, "limit": limit}
        if platform:
            patterns.append("(g)-[:ON_PLATFORM]->(:Platform {name: $platform})")
            params["platform"] = platform
        if developer:
            patterns.append("(g)-[:DEVELOPED_BY]->(:Studio {name: $developer})")
            params["developer"] = developer
        if publisher:
            patterns.append("(g)-[:PUBLISHED_BY]->(:Studio {name: $publisher})")
            params["publisher"] = publisher
        query = (
            "MATCH " + ", ".join(patterns)
            + " RETURN DISTINCT g.game_id AS game_id, g.name AS name ORDER BY name LIMIT $limit"
        )
        return self._query_game_ids(query, **params)

    def count_games(self) -> int:
        """Кількість вузлів Game (для перевірки, що дані не втрачено)."""
        return self._call(lambda session: session.run("MATCH (g:Game) RETURN count(g) AS n").single()["n"])
