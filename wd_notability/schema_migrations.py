from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime


MIGRATION_LOCK_NAME = "wd_notability_main_cache_schema"
MIGRATION_LOCK_TIMEOUT_SECONDS = 30
CREATION_TABLES_MIGRATION = "0001_creation_tables"
NULLABLE_INLINKS_COUNT_MIGRATION = "0002_nullable_inlinks_count"
REVISION_MARKER_COPY_CURSOR_KEY = "legacy_revision_marker_copy_qid"
REVISION_MARKER_COPY_BATCH_SIZE = 10_000
REQUIRED_CREATION_TABLES = (
    "creation_metadata",
    "actors",
    "recent_modification",
    "lookup_state",
)


@dataclass(frozen=True, slots=True)
class Migration:
    migration_id: str
    statements: tuple[str, ...]


MIGRATIONS = (
    Migration(
        migration_id=CREATION_TABLES_MIGRATION,
        statements=(
            """
            CREATE TABLE IF NOT EXISTS creation_metadata (
                qid BIGINT UNSIGNED NOT NULL PRIMARY KEY,
                creation_time DATETIME(6) NULL,
                creator_actor_id BIGINT UNSIGNED NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS actors (
                actor_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
                actor_name VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL UNIQUE,
                last_updated DATETIME(6) NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS recent_modification (
                qid BIGINT UNSIGNED NOT NULL PRIMARY KEY,
                recent_changes_last_revid BIGINT UNSIGNED NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS lookup_state (
                `key` VARCHAR(255) NOT NULL PRIMARY KEY,
                value TEXT NOT NULL
            )
            """,
            "CREATE INDEX IF NOT EXISTS creation_metadata_creation_time ON creation_metadata(creation_time)",
            "CREATE INDEX IF NOT EXISTS creation_metadata_creator_actor_id ON creation_metadata(creator_actor_id)",
            "CREATE INDEX IF NOT EXISTS actors_last_updated ON actors(last_updated)",
            "CREATE INDEX IF NOT EXISTS recent_modification_recent_changes_last_revid ON recent_modification(recent_changes_last_revid)",
        ),
    ),
    Migration(
        migration_id=NULLABLE_INLINKS_COUNT_MIGRATION,
        statements=(
            """
            ALTER TABLE inlinks_cache
            MODIFY COLUMN inlinks_count BIGINT UNSIGNED NULL DEFAULT NULL
            """,
        ),
    ),
)


async def _fetchone(cursor):
    try:
        return await cursor.fetchone()
    finally:
        close = getattr(cursor, "close", None)
        if close is not None:
            result = close()
            if hasattr(result, "__await__"):
                await result


async def _acquire_migration_lock(db) -> None:
    cursor = await db.execute(
        "SELECT GET_LOCK(%s, %s)",
        (MIGRATION_LOCK_NAME, MIGRATION_LOCK_TIMEOUT_SECONDS),
    )
    row = await _fetchone(cursor)
    if row is None or int(row[0]) != 1:
        raise RuntimeError("Could not acquire the main-cache schema migration lock")


async def _release_migration_lock(db) -> None:
    cursor = await db.execute("SELECT RELEASE_LOCK(%s)", (MIGRATION_LOCK_NAME,))
    await _fetchone(cursor)


async def _ensure_migration_ledger(db) -> None:
    await db.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            migration_id VARCHAR(255) NOT NULL PRIMARY KEY,
            applied_at DATETIME(6) NOT NULL
        )
        """
    )


async def _migration_is_applied(db, migration_id: str) -> bool:
    cursor = await db.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_id = %s",
        (migration_id,),
    )
    return await _fetchone(cursor) is not None


async def apply_main_cache_migrations(cache) -> list[str]:
    applied: list[str] = []
    async with cache._connect() as db:
        await _acquire_migration_lock(db)
        try:
            await _ensure_migration_ledger(db)
            for migration in MIGRATIONS:
                if await _migration_is_applied(db, migration.migration_id):
                    continue
                for statement in migration.statements:
                    await db.execute(statement)
                await db.execute(
                    """
                    INSERT INTO schema_migrations (migration_id, applied_at)
                    VALUES (%s, %s)
                    """,
                    (
                        migration.migration_id,
                        datetime.now(UTC).replace(tzinfo=None),
                    ),
                )
                await db.commit()
                applied.append(migration.migration_id)
        finally:
            await _release_migration_lock(db)
    await validate_main_cache_schema(cache)
    return applied


async def copy_legacy_revision_markers(cache, *, restart: bool = False) -> int:
    """Copy revision markers while the legacy writer is stopped."""
    await cache.initialize()

    async with cache._connect() as db:
        # Closing this connection also releases the lock and rolls back any
        # uncommitted batch if the job is interrupted.
        await _acquire_migration_lock(db)
        last_qid = 0
        if restart:
            await db.execute(
                "DELETE FROM lookup_state WHERE `key` = %s",
                (REVISION_MARKER_COPY_CURSOR_KEY,),
            )
        else:
            cursor = await db.execute(
                "SELECT value FROM lookup_state WHERE `key` = %s",
                (REVISION_MARKER_COPY_CURSOR_KEY,),
            )
            row = await _fetchone(cursor)
            if row is not None:
                last_qid = int(row[0])

        while True:
            cursor = await db.execute(
                """
                SELECT MAX(qid)
                FROM (
                    SELECT qid
                    FROM recent_changes_cache
                    WHERE qid > %s
                    ORDER BY qid
                    LIMIT %s
                ) AS batch
                """,
                (last_qid, REVISION_MARKER_COPY_BATCH_SIZE),
            )
            (end_qid,) = await _fetchone(cursor)
            if end_qid is None:
                break

            await db.execute("START TRANSACTION")
            await db.execute(
                """
                INSERT INTO recent_modification (qid, recent_changes_last_revid)
                SELECT qid, recent_changes_last_revid
                FROM recent_changes_cache
                WHERE qid > %s AND qid <= %s AND recent_changes_last_revid IS NOT NULL
                ON DUPLICATE KEY UPDATE
                    recent_changes_last_revid = GREATEST(
                        COALESCE(recent_modification.recent_changes_last_revid, 0),
                        VALUES(recent_changes_last_revid)
                    )
                """,
                (last_qid, end_qid),
            )
            await db.execute(
                """
                INSERT INTO lookup_state (`key`, value)
                VALUES (%s, %s)
                ON DUPLICATE KEY UPDATE value = VALUES(value)
                """,
                (REVISION_MARKER_COPY_CURSOR_KEY, str(end_qid)),
            )
            await db.commit()
            last_qid = end_qid

        await _release_migration_lock(db)
    return last_qid


async def validate_main_cache_schema(cache) -> None:
    missing: list[str] = []
    async with cache._connect() as db:
        cursor = await db.execute("SHOW TABLES LIKE %s", ("schema_migrations",))
        has_ledger = await _fetchone(cursor) is not None
        if not has_ledger:
            missing.append("schema_migrations")
        else:
            for migration in MIGRATIONS:
                cursor = await db.execute(
                    "SELECT 1 FROM schema_migrations WHERE migration_id = %s",
                    (migration.migration_id,),
                )
                if await _fetchone(cursor) is None:
                    missing.append(f"migration {migration.migration_id}")
        for table_name in REQUIRED_CREATION_TABLES:
            cursor = await db.execute("SHOW TABLES LIKE %s", (table_name,))
            if await _fetchone(cursor) is None:
                missing.append(table_name)
    if missing:
        names = ", ".join(missing)
        raise RuntimeError(
            "Main cache schema is missing required table(s): "
            f"{names}. Run `main.py migrate-main-cache` explicitly."
        )


__all__ = [
    "CREATION_TABLES_MIGRATION",
    "NULLABLE_INLINKS_COUNT_MIGRATION",
    "MIGRATIONS",
    "REQUIRED_CREATION_TABLES",
    "apply_main_cache_migrations",
    "copy_legacy_revision_markers",
    "validate_main_cache_schema",
]
