"""Lossless, deduplicable encoding of the entitlement plist XML.

Every stored plist is minified XML that one of a few serializers wrote. It is
kept as its top-level (key, value) pairs plus a style ``flags`` number, from
which ``regen`` rebuilds the original bytes; the frontend has a port of
``regen`` (src/lib/engine/plist-xml.ts in entdb) and the two must agree.

Values are JSON where that is unambiguous:

    <string>        str
    <true/false>    bool
    <integer>       int, when its text is canonical and fits a double exactly
    <array>         list
    <dict>          object; one whose only key is a tag name is {"dict": {...}}
    anything else   {"<tag>": "text"}, e.g. {"real": "1.5"}, {"data": "AAEC"}

Flags:
    1   empty elements as <x></x> instead of <x/>
    2   " and ' escaped as &quot; and &apos;
    4   trailing newline

``encode`` verifies the round trip, emulating how a browser orders the keys of
a parsed JSON object (array-index-like keys first), and returns None when the
XML can't be rebuilt exactly; the caller then stores the XML itself.
"""

import json
import re
import xml.etree.ElementTree as ET

HEAD = (
    '<?xml version="1.0" encoding="UTF-8"?><!DOCTYPE plist PUBLIC '
    '"-//Apple//DTD PLIST 1.0//EN" "https://www.apple.com/DTDs/PropertyList-1.0.dtd">'
    '<plist version="1.0">'
)
TAGS = frozenset(
    {"array", "data", "date", "dict", "false", "integer", "key", "real", "string", "true"}
)
CANONICAL_INT = re.compile(r"-?[1-9][0-9]*|0")
ARRAY_INDEX = re.compile(r"0|[1-9][0-9]{0,9}")

EMPTY_OPEN_CLOSE = 1
ESCAPE_QUOTES = 2
TRAILING_NEWLINE = 4


class Unsupported(ValueError):
    pass


def _value(el: ET.Element):
    tag, text = el.tag, el.text or ""
    if tag == "dict":
        return _dict(el)
    if tag == "array":
        return [_value(child) for child in el]
    if tag in ("true", "false"):
        return tag == "true"
    if tag == "string":
        return text
    if tag == "integer" and CANONICAL_INT.fullmatch(text) and abs(int(text)) < 2**53:
        return int(text)
    if tag not in TAGS or len(el):
        raise Unsupported(tag)
    return {tag: text}


def _dict(el: ET.Element) -> dict:
    children = list(el)
    keys, values = children[::2], children[1::2]
    if len(keys) != len(values) or any(k.tag != "key" or len(k) for k in keys):
        raise Unsupported("malformed dict")
    out = {}
    for k, v in zip(keys, values):
        name = k.text or ""
        if name in out:
            raise Unsupported("duplicate key")
        out[name] = _value(v)
    if len(out) == 1 and next(iter(out)) in TAGS:
        return {"dict": out}
    return out


def _js_keys(d: dict) -> list[str]:
    """Key order of a JSON object parsed by a browser."""
    index = sorted(
        (k for k in d if ARRAY_INDEX.fullmatch(k) and int(k) < 2**32 - 1), key=int
    )
    taken = set(index)
    return index + [k for k in d if k not in taken]


def _escape(text: str, flags: int) -> str:
    text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    if flags & ESCAPE_QUOTES:
        text = text.replace('"', "&quot;").replace("'", "&apos;")
    return text


def _empty(tag: str, flags: int) -> str:
    return f"<{tag}></{tag}>" if flags & EMPTY_OPEN_CLOSE else f"<{tag}/>"


def _entries(d: dict, flags: int) -> str:
    return "".join(
        f"<key>{_escape(k, flags)}</key>{_xml(d[k], flags)}" for k in _js_keys(d)
    )


def _xml(v, flags: int) -> str:
    if isinstance(v, bool):
        return "<true/>" if v else "<false/>"
    if isinstance(v, int):
        return f"<integer>{v}</integer>"
    if isinstance(v, str):
        return f"<string>{_escape(v, flags)}</string>" if v else "<string></string>"
    if isinstance(v, list):
        if not v:
            return _empty("array", flags)
        return "<array>" + "".join(_xml(x, flags) for x in v) + "</array>"
    if len(v) == 1:
        ((tag, inner),) = v.items()
        if tag == "dict" and isinstance(inner, dict):
            v = inner
        elif tag in TAGS and isinstance(inner, str):
            return f"<{tag}>{_escape(inner, flags)}</{tag}>" if inner else _empty(tag, flags)
    if not v:
        return _empty("dict", flags)
    return "<dict>" + _entries(v, flags) + "</dict>"


def regen(pairs: list, flags: int) -> str:
    """The XML for top-level [key, value] pairs, in order."""
    body = "".join(f"<key>{_escape(k, flags)}</key>{_xml(v, flags)}" for k, v in pairs)
    root = f"<dict>{body}</dict>" if pairs else _empty("dict", flags)
    return HEAD + root + "</plist>" + ("\n" if flags & TRAILING_NEWLINE else "")


def encode(xml: str) -> tuple[int, list] | None:
    """(flags, [[key, value], ...]) that regen() turns back into ``xml``, or None."""
    try:
        root = ET.fromstring(xml.encode("utf-8"))
        if root.tag != "plist" or len(root) != 1 or root[0].tag != "dict":
            return None
        _dict(root[0])  # validates; the top level is kept as ordered pairs
        children = list(root[0])
        pairs = [[k.text or "", _value(v)] for k, v in zip(children[::2], children[1::2])]
    except (ET.ParseError, Unsupported):
        return None
    # What the browser will hold after JSON.parse.
    pairs = json.loads(json.dumps(pairs, ensure_ascii=False))
    for flags in range(8):
        if regen(pairs, flags) == xml:
            return flags, pairs
    return None
