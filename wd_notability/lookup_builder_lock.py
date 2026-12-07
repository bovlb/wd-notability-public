from __future__ import annotations


BUILDER_LOCK_TIMEOUT_SECONDS = 30
BUILDER_LOCK_PREFIX = "wd_notability_lookup_builder_"
WIKISUB_PUBLISH_LOCK = "wikisub-publish"


def acquire_lookup_builder_lock(cursor, builder_name: str) -> None:
    lock_name = f"{BUILDER_LOCK_PREFIX}{builder_name}"
    cursor.execute(
        "SELECT GET_LOCK(%s, %s)",
        (lock_name, BUILDER_LOCK_TIMEOUT_SECONDS),
    )
    row = cursor.fetchone()
    if row is None or int(row[0]) != 1:
        raise RuntimeError(f"Could not acquire the {builder_name} lookup builder lock")


def release_lookup_builder_lock(cursor, builder_name: str) -> None:
    lock_name = f"{BUILDER_LOCK_PREFIX}{builder_name}"
    cursor.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
    cursor.fetchone()


__all__ = ["acquire_lookup_builder_lock", "release_lookup_builder_lock"]
