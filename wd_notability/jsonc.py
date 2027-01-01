from __future__ import annotations


def strip_jsonc_comments_and_trailing_commas(payload: str) -> str:
    """
    Accept a small JSONC subset with line comments, block comments, and trailing commas.

    The implementation intentionally stays conservative so it preserves normal JSON
    strings and escapes while removing only comment syntax and commas that would break
    the standard JSON parser.
    """

    cleaned: list[str] = []
    index = 0
    length = len(payload)
    in_string = False
    string_quote = ""

    while index < length:
        char = payload[index]
        next_char = payload[index + 1] if index + 1 < length else ""

        if in_string:
            cleaned.append(char)
            if char == "\\":
                if index + 1 < length:
                    cleaned.append(payload[index + 1])
                    index += 2
                    continue
            elif char == string_quote:
                in_string = False
            index += 1
            continue

        if char in {'"', "'"}:
            in_string = True
            string_quote = char
            cleaned.append(char)
            index += 1
            continue

        if char == "/" and next_char == "/":
            index += 2
            while index < length and payload[index] not in "\r\n":
                index += 1
            continue

        if char == "/" and next_char == "*":
            index += 2
            while index < length - 1:
                if payload[index] == "*" and payload[index + 1] == "/":
                    index += 2
                    break
                if payload[index] in "\r\n":
                    cleaned.append(payload[index])
                index += 1
            continue

        cleaned.append(char)
        index += 1

    stripped: list[str] = []
    index = 0
    length = len(cleaned)
    in_string = False
    string_quote = ""
    while index < length:
        char = cleaned[index]

        if in_string:
            stripped.append(char)
            if char == "\\":
                if index + 1 < length:
                    stripped.append(cleaned[index + 1])
                    index += 2
                    continue
            elif char == string_quote:
                in_string = False
            index += 1
            continue

        if char in {'"', "'"}:
            in_string = True
            string_quote = char
            stripped.append(char)
            index += 1
            continue

        if char == ",":
            lookahead = index + 1
            while lookahead < length and cleaned[lookahead] in " \t\r\n":
                lookahead += 1
            if lookahead < length and cleaned[lookahead] in "}]":
                index += 1
                continue

        stripped.append(char)
        index += 1

    return "".join(stripped)
