from __future__ import annotations


def direct_source_kind(value: object) -> str | None:
    if (
        isinstance(value, str)
        and value.startswith(("L", "P"))
        and value[1:].isascii()
        and value[1:].isdigit()
        and value[1] != "0"
    ):
        return "lexeme" if value.startswith("L") else "property"
    return None


def content_dependencies(inlinks: tuple[str, ...]) -> tuple[str, ...]:
    # A lexeme or property settles N3 even if every linked item's N12 is unknown.
    return () if any(map(direct_source_kind, inlinks)) else inlinks
