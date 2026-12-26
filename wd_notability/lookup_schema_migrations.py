from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
import logging


MIGRATION_LOCK_NAME = "wd_notability_lookup_schema"
MIGRATION_LOCK_TIMEOUT_SECONDS = 30
LOOKUP_TABLES_MIGRATION = "0001_lookup_tables"
REQUIRED_LOOKUP_TABLES = (
    "namespace_prefixes",
    "site_api_urls",
    "property_instances",
    "osm_usage_v2",
    "sdc_usage",
    "wiki_subscribers",
    "lookup_state",
    "osm_usage_staging",
    "sdc_usage_staging",
    "wiki_subscribers_staging",
)


_logger = logging.getLogger(__name__)


def _warn_dropped_rows(context: str, dropped: int) -> None:
    if dropped > 0:
        _logger.warning(
            "Lookup cache %s dropped %d malformed row(s)", context, dropped
        )


def _acquire_migration_lock(cursor) -> None:
    cursor.execute(
        "SELECT GET_LOCK(%s, %s)",
        (MIGRATION_LOCK_NAME, MIGRATION_LOCK_TIMEOUT_SECONDS),
    )
    row = cursor.fetchone()
    if row is None or int(row[0]) != 1:
        raise RuntimeError("Could not acquire the lookup schema migration lock")


def _release_migration_lock(cursor) -> None:
    cursor.execute("SELECT RELEASE_LOCK(%s)", (MIGRATION_LOCK_NAME,))
    cursor.fetchone()


def _ensure_migration_ledger(cursor) -> None:
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            migration_id VARCHAR(255) NOT NULL PRIMARY KEY,
            applied_at DATETIME(6) NOT NULL
        )
        """
    )


def _migration_is_applied(cursor, migration_id: str) -> bool:
    cursor.execute(
        "SELECT 1 FROM schema_migrations WHERE migration_id = %s",
        (migration_id,),
    )
    return cursor.fetchone() is not None


def _create_lookup_tables(cursor) -> None:
    statements: Iterable[str] = (
        """
        CREATE TABLE IF NOT EXISTS namespace_prefixes (
            site_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
            prefix VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
            ns_id INT NOT NULL,
            PRIMARY KEY (site_key, prefix)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS site_api_urls (
            site_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
            api_url TEXT NOT NULL
        )
        """,
        """
        ALTER TABLE namespace_prefixes
            MODIFY site_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
            MODIFY prefix VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL
        """,
        """
        ALTER TABLE site_api_urls
            MODIFY site_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL
        """,
        """
        CREATE TABLE IF NOT EXISTS property_instances (
            class_qid VARCHAR(32) NOT NULL,
            property_qid VARCHAR(32) NOT NULL,
            PRIMARY KEY (class_qid, property_qid)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS osm_usage_v2 (
            qid BIGINT UNSIGNED NOT NULL,
            tag VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
            count BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY (qid, tag)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS sdc_usage (
            qid BIGINT UNSIGNED NOT NULL PRIMARY KEY,
            usage_count BIGINT NOT NULL DEFAULT 0
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS wiki_subscribers (
            qid BIGINT UNSIGNED NOT NULL PRIMARY KEY
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS lookup_state (
            `key` VARCHAR(255) NOT NULL PRIMARY KEY,
            value TEXT NOT NULL
        )
        """,
    )
    for statement in statements:
        cursor.execute(statement)


def _migrate_legacy_qids(cursor) -> None:
    for table_name in ("osm_usage_v2", "sdc_usage", "wiki_subscribers"):
        cursor.execute(f"SHOW COLUMNS FROM {table_name} LIKE 'qid'")
        row = cursor.fetchone()
        if row is None:
            continue
        column_type = str(row[1]).lower()
        staging_table = f"{table_name}_qid_migration"
        backup_table = f"{table_name}_qid_migration_old"
        cursor.execute(
            f"""
            SELECT COUNT(*)
            FROM {table_name}
            WHERE NOT (qid REGEXP '^[0-9]+$' OR qid REGEXP '^Q[0-9]+$')
            """
        )
        malformed_rows = int(cursor.fetchone()[0] or 0)
        _warn_dropped_rows(f"{table_name} qid migration", malformed_rows)
        cursor.execute(f"DROP TABLE IF EXISTS {staging_table}")

        if table_name == "osm_usage_v2":
            cursor.execute("SHOW COLUMNS FROM osm_usage_v2 LIKE 'tag'")
            tag_row = cursor.fetchone()
            if tag_row is not None:
                cursor.execute("SHOW COLUMNS FROM osm_usage_v2 LIKE 'count'")
                count_row = cursor.fetchone()
                if count_row is not None:
                    continue

                cursor.execute("SHOW COLUMNS FROM osm_usage_v2 LIKE 'count_all'")
                legacy_count_row = cursor.fetchone()
                if legacy_count_row is not None:
                    cursor.execute(
                        "ALTER TABLE osm_usage_v2 RENAME COLUMN count_all TO count"
                    )
                continue

            cursor.execute(
                f"""
                CREATE TABLE {staging_table} (
                    qid BIGINT UNSIGNED NOT NULL,
                    tag VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
                    count BIGINT NOT NULL DEFAULT 0,
                    PRIMARY KEY (qid, tag)
                )
                """
            )
            cursor.execute(
                f"""
                INSERT INTO {staging_table} (qid, tag, count)
                SELECT
                    CASE
                        WHEN qid REGEXP '^Q[0-9]+$' THEN CAST(SUBSTRING(qid, 2) AS UNSIGNED)
                        ELSE CAST(qid AS UNSIGNED)
                    END AS normalized_qid,
                    'wikidata',
                    MAX(count_all)
                FROM {table_name}
                WHERE qid REGEXP '^[0-9]+$' OR qid REGEXP '^Q[0-9]+$'
                GROUP BY normalized_qid
                """
            )
            cursor.execute(f"DROP TABLE IF EXISTS {backup_table}")
            cursor.execute(
                f"RENAME TABLE {table_name} TO {backup_table}, "
                f"{staging_table} TO {table_name}"
            )
            cursor.execute(f"DROP TABLE {backup_table}")
            continue

        if column_type.startswith("bigint"):
            continue

        if table_name == "sdc_usage":
            cursor.execute(
                f"""
                CREATE TABLE {staging_table} (
                    qid BIGINT UNSIGNED NOT NULL PRIMARY KEY,
                    usage_count BIGINT NOT NULL DEFAULT 0
                )
                """
            )
            cursor.execute(
                f"""
                INSERT INTO {staging_table} (qid, usage_count)
                SELECT
                    CASE
                        WHEN qid REGEXP '^Q[0-9]+$' THEN CAST(SUBSTRING(qid, 2) AS UNSIGNED)
                        ELSE CAST(qid AS UNSIGNED)
                    END AS normalized_qid,
                    MAX(usage_count)
                FROM {table_name}
                WHERE qid REGEXP '^[0-9]+$' OR qid REGEXP '^Q[0-9]+$'
                GROUP BY normalized_qid
                """
            )
        else:
            cursor.execute(
                f"""
                CREATE TABLE {staging_table} (
                    qid BIGINT UNSIGNED NOT NULL PRIMARY KEY
                )
                """
            )
            cursor.execute(
                f"""
                INSERT INTO {staging_table} (qid)
                SELECT DISTINCT
                    CASE
                        WHEN qid REGEXP '^Q[0-9]+$' THEN CAST(SUBSTRING(qid, 2) AS UNSIGNED)
                        ELSE CAST(qid AS UNSIGNED)
                    END AS normalized_qid
                FROM {table_name}
                WHERE qid REGEXP '^[0-9]+$' OR qid REGEXP '^Q[0-9]+$'
                """
            )
        cursor.execute(f"DROP TABLE IF EXISTS {backup_table}")
        cursor.execute(
            f"RENAME TABLE {table_name} TO {backup_table}, "
            f"{staging_table} TO {table_name}"
        )
        cursor.execute(f"DROP TABLE {backup_table}")


def _create_builder_staging_tables(cursor) -> None:
    statements: Iterable[str] = (
        """
        CREATE TABLE IF NOT EXISTS osm_usage_staging (
            qid BIGINT UNSIGNED NOT NULL,
            tag VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
            count BIGINT NOT NULL DEFAULT 0,
            PRIMARY KEY (qid, tag)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS sdc_usage_staging (
            qid BIGINT UNSIGNED NOT NULL PRIMARY KEY,
            usage_count BIGINT NOT NULL DEFAULT 0
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS wiki_subscribers_staging (
            qid BIGINT UNSIGNED NOT NULL PRIMARY KEY
        )
        """,
    )
    for statement in statements:
        cursor.execute(statement)


def apply_lookup_schema_migrations(backend) -> list[str]:
    applied: list[str] = []
    with backend._connect() as db:  # noqa: SLF001
        cursor = db.cursor()
        _acquire_migration_lock(cursor)
        try:
            _ensure_migration_ledger(cursor)
            if not _migration_is_applied(cursor, LOOKUP_TABLES_MIGRATION):
                _create_lookup_tables(cursor)
                _migrate_legacy_qids(cursor)
                _create_builder_staging_tables(cursor)
                cursor.execute(
                    """
                    INSERT INTO schema_migrations (migration_id, applied_at)
                    VALUES (%s, %s)
                    """,
                    (
                        LOOKUP_TABLES_MIGRATION,
                        datetime.now(UTC).replace(tzinfo=None),
                    ),
                )
                db.commit()
                applied.append(LOOKUP_TABLES_MIGRATION)
        finally:
            _release_migration_lock(cursor)
    validate_lookup_schema(backend)
    return applied


def validate_lookup_schema(backend) -> None:
    missing: list[str] = []
    with backend._connect() as db:  # noqa: SLF001
        cursor = db.cursor()
        cursor.execute("SHOW TABLES LIKE %s", ("schema_migrations",))
        if cursor.fetchone() is None:
            missing.append("schema_migrations")
        else:
            cursor.execute(
                "SELECT 1 FROM schema_migrations WHERE migration_id = %s",
                (LOOKUP_TABLES_MIGRATION,),
            )
            if cursor.fetchone() is None:
                missing.append(f"migration {LOOKUP_TABLES_MIGRATION}")
        for table_name in REQUIRED_LOOKUP_TABLES:
            cursor.execute("SHOW TABLES LIKE %s", (table_name,))
            if cursor.fetchone() is None:
                missing.append(table_name)
    if missing:
        raise RuntimeError(
            "Lookup cache schema is missing required table(s): "
            f"{', '.join(missing)}. Run `main.py migrate-lookup-cache` explicitly."
        )


__all__ = [
    "LOOKUP_TABLES_MIGRATION",
    "REQUIRED_LOOKUP_TABLES",
    "apply_lookup_schema_migrations",
    "validate_lookup_schema",
]
