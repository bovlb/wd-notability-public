from __future__ import annotations


def is_lexeme_id(value: object) -> bool:
    return (
        isinstance(value, str)
        and value.startswith("L")
        and value[1:].isascii()
        and value[1:].isdigit()
        and value[1] != "0"
    )


def content_dependencies(inlinks: tuple[str, ...]) -> tuple[str, ...]:
    # A lexeme settles N3 even if every linked item's N12 is unknown.
    return () if any(map(is_lexeme_id, inlinks)) else inlinks
