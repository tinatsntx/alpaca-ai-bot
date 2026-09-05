"""Shared fail-closed sensitive-content boundary for operator artifacts.

This module deliberately recognizes names and serialized shapes rather than
trying to identify whether a value is a real credential or broker identifier.
Provider output and dashboard artifacts are untrusted display data, so a
plausible secret/account/order label is enough to reject the artifact.
"""

from __future__ import annotations

from collections.abc import Mapping
import json
import math
import re
from typing import cast
import unicodedata
from urllib.parse import unquote


_SAFE_NON_SECRET_KEYS = frozenset(
    {
        "input_tokens",
        "output_tokens",
        "total_tokens",
    }
)

_SENSITIVE_COMPACT_KEYS = frozenset(
    {
        "accesskey",
        "accesskeyid",
        "accesskeyids",
        "accesskeys",
        "accesstoken",
        "accesstokens",
        "alpacaapikey",
        "alpacaapikeys",
        "alpacaapisecret",
        "alpacaapisecrets",
        "apikey",
        "apikeyid",
        "apikeyids",
        "apikeys",
        "apisecret",
        "apisecretkey",
        "apisecretkeys",
        "apisecrets",
        "auth",
        "authentication",
        "authorization",
        "authorizationheader",
        "bearer",
        "bearertoken",
        "bearertokens",
        "clientsecret",
        "clientsecrets",
        "credential",
        "credentials",
        "databasepassword",
        "databasepasswords",
        "encryptionkey",
        "encryptionkeys",
        "keyid",
        "password",
        "passwords",
        "privatekey",
        "privatekeys",
        "refreshtoken",
        "refreshtokens",
        "relaytoken",
        "relaytokens",
        "secret",
        "secretkey",
        "secretkeys",
        "secrets",
        "signingkey",
        "signingkeys",
        "token",
        "tokens",
    }
)
_SENSITIVE_COMPOUND_SUFFIXES = (
    "accesskey",
    "accesskeyid",
    "accesstoken",
    "accountid",
    "accountidentifier",
    "accountidentifiers",
    "accountidentity",
    "accountidentities",
    "accountnumber",
    "accountuuid",
    "acctid",
    "acctidentifier",
    "acctidentifiers",
    "acctidentity",
    "acctidentities",
    "acctuuid",
    "apikey",
    "apikeyid",
    "apisecret",
    "apisecretkey",
    "apitoken",
    "bearertoken",
    "brokerid",
    "brokeridentifier",
    "brokeridentifiers",
    "brokeridentity",
    "brokeridentities",
    "brokerorderid",
    "brokerorderidentifier",
    "brokerorderidentifiers",
    "brokerorderuuid",
    "brokeruuid",
    "clientorderid",
    "clientorderidentifier",
    "clientorderidentifiers",
    "clientorderuuid",
    "clientsecret",
    "encryptionkey",
    "orderid",
    "orderidentifier",
    "orderidentifiers",
    "orderuuid",
    "privatekey",
    "refreshtoken",
    "relaytoken",
    "secretkey",
    "signingkey",
)

_CREDENTIAL_URI_RE = re.compile(
    r"(?i)(?:\b[a-z][a-z0-9+.-]*:)?//[^\s/?#@]*:[^\s/?#@]*@"
)
_BEARER_RE = re.compile(
    r"(?i)\bbearer\s+(?:token\s*[:=]\s*)?"
    r"[\"']?[A-Za-z0-9._~+/-]+={0,2}(?=$|[\s\"',;}])"
)
_PRIVATE_KEY_RE = re.compile(
    r"(?i)-----BEGIN [A-Z0-9 -]*PRIVATE KEY[A-Z0-9 -]*-----"
)
# Only formats with provider-specific, credential-only prefixes belong here.
# Deliberately do not classify generic hashes, JWTs, UUIDs, base64 strings, or
# other unprefixed high-entropy material as credentials.
_RECOGNIZABLE_CREDENTIAL_RES = (
    re.compile(
        r"(?<![A-Za-z0-9_-])sk-(?:"
        r"(?:proj|svcacct|admin)-[A-Za-z0-9_-]{20,}|"
        r"(?!proj-|svcacct-|admin-|ant-)[A-Za-z0-9]{32,}"
        r")(?![A-Za-z0-9_-])"
    ),
    re.compile(
        r"(?<![A-Za-z0-9_-])sk-ant-[A-Za-z0-9_-]{20,}"
        r"(?![A-Za-z0-9_-])"
    ),
    re.compile(
        r"(?<![A-Za-z0-9_-])(?:gh[pousr]_[A-Za-z0-9]{20,}|"
        r"github_pat_[A-Za-z0-9_]{20,}|glpat-[A-Za-z0-9_-]{20,})"
        r"(?![A-Za-z0-9_-])"
    ),
    re.compile(r"(?<![A-Za-z0-9_-])AIza[A-Za-z0-9_-]{35}(?![A-Za-z0-9_-])"),
    re.compile(r"(?<![A-Za-z0-9_-])(?:AKIA|ASIA)[A-Z0-9]{16}(?![A-Za-z0-9_-])"),
    re.compile(r"(?<![A-Za-z0-9_-])xox[baprs]-[A-Za-z0-9-]{20,}(?![A-Za-z0-9_-])"),
    re.compile(
        r"(?<![A-Za-z0-9_-])(?:sk|rk)_(?:live|test)_[A-Za-z0-9]{16,}"
        r"(?![A-Za-z0-9_-])"
    ),
    re.compile(
        r"(?<![A-Za-z0-9_-])SG\.[A-Za-z0-9_-]{16,}\."
        r"[A-Za-z0-9_-]{16,}(?![A-Za-z0-9_-])"
    ),
    re.compile(r"(?<![A-Za-z0-9_-])npm_[A-Za-z0-9]{30,}(?![A-Za-z0-9_-])"),
    re.compile(
        r"(?<![A-Za-z0-9_-])pypi-AgEIcHlwaS5vcmc[A-Za-z0-9_-]{20,}"
        r"(?![A-Za-z0-9_-])"
    ),
)
_FILE_URI_RE = re.compile(r"(?i)\bfile:(?://|\\\\)")
_WINDOWS_ABSOLUTE_PATH_RE = re.compile(r"(?i)(?<![A-Za-z0-9])[A-Z]:[\\/]")
_UNC_PATH_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9:])(?:\\{2,}|//)[^\\/\s]+[\\/][^\\/\s]+"
)
_LABELLED_UNC_PATH_RE = re.compile(
    r"(?i)\b(?:cwd|path|root|source)[ \t]*[:=][ \t]*"
    r"(?:\\{2,}|//)[^\\/\s]+[\\/][^\\/\s]+"
)
_POSIX_ABSOLUTE_PATH_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9._/-])/(?!"
    r"api(?:/|$)"
    r")[A-Za-z0-9._-]+(?:/|$)"
)
_PARENT_TRAVERSAL_RE = re.compile(r"(?:^|[\\/\s\"'(=])\.\.[\\/]")
_GIT_NULL_SENTINEL_LINE_RE = re.compile(r"(?m)^(---|\+\+\+) /dev/null\r?$")
_ASSIGNMENT_RE = re.compile(
    r"(?i)(?:^|[^A-Za-z0-9])[\"']?"
    r"([A-Za-z][A-Za-z0-9]*(?:(?:[_. /-]+[A-Za-z][A-Za-z0-9]*)|"
    r"(?:\[\s*[\"']?[A-Za-z][A-Za-z0-9]*[\"']?\s*\])){0,7})"
    r"[\"']?\s*[:=]"
)
_COMMAND_ARGUMENT_RE = re.compile(
    r"(?i)(?:^|\s)--?([A-Za-z][A-Za-z0-9_.\-/\[\]]{0,95})(?:\s+|=)"
)
_LABEL_VALUE_RE = re.compile(
    r"(?i)(?:^|[^A-Za-z0-9_.-])[\"']?"
    r"([A-Za-z][A-Za-z0-9_.-]{0,95})[\"']?"
    r"[ \t\r\n]+[^\s,;}\])]+"
)
_LABELLED_IDENTIFIER_RE = re.compile(
    r"(?i)\b(?:"
    r"account[ _.\-]+(?:id|uuid|number|identifier|identity)|"
    r"acct[ _.\-]+(?:id|uuid|identifier|identity)|"
    r"broker[ _.\-]+(?:id|uuid|identifier|identity|"
    r"order[ _.\-]+(?:id|uuid|identifier))|"
    r"client[ _.\-]+order[ _.\-]+(?:id|uuid|identifier)|"
    r"order[ _.\-]+(?:id|uuid|identifier)"
    r")\s+(?:(?:is|[-:])\s+)?(?:"
    r"<[A-Za-z0-9._:-]{1,128}>|"
    r"(?!is\b|unavailable\b|unknown\b|none\b|null\b|redacted\b|withheld\b|"
    r"not[ \t]+reported\b)"
    r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}"
    r")(?=$|[\s,;}])"
)
_CAMEL_ACRONYM_RE = re.compile(r"([A-Z]+)([A-Z][a-z])")
_CAMEL_WORD_RE = re.compile(r"([a-z0-9])([A-Z])")
_JSON_ESCAPE_RE = re.compile(r"\\u([0-9a-f]{4})", re.IGNORECASE)
_HEX_ESCAPE_RE = re.compile(r"\\x([0-9a-f]{2})", re.IGNORECASE)
_HTML_HEX_RE = re.compile(r"&#x([0-9a-f]{1,6});", re.IGNORECASE)
_HTML_DECIMAL_RE = re.compile(r"&#([0-9]{1,7});")

_MAX_DEPTH = 64
_MAX_NODES = 100_000
_MAX_DECODE_PASSES = 8


class StrictJsonError(ValueError):
    """A sanitized strict-JSON rejection with no raw document attached."""


class _DuplicateKeyError(ValueError):
    pass


class _NonFiniteNumberError(ValueError):
    pass


def _key_words(key: str) -> tuple[str, ...]:
    stable, decoded = _normalize_encoded_text(unicodedata.normalize("NFKC", key))
    if not stable:
        return ("token",)
    separated = _CAMEL_ACRONYM_RE.sub(r"\1_\2", decoded)
    separated = _CAMEL_WORD_RE.sub(r"\1_\2", separated)
    normalized = re.sub(r"[^A-Za-z0-9]+", "_", separated).strip("_").casefold()
    return tuple(part for part in normalized.split("_") if part)


def is_sensitive_key(key: object) -> bool:
    """Return whether a key names secret, account, broker, or order identity."""

    words = _key_words(str(key))
    canonical = "_".join(words)
    if canonical in _SAFE_NON_SECRET_KEYS:
        return False
    compact = "".join(words)
    if compact in _SENSITIVE_COMPACT_KEYS:
        return True

    suffixes = (
        "accountid",
        "accountids",
        "accountidentifier",
        "accountidentifiers",
        "accountidentity",
        "accountidentities",
        "accountuuid",
        "accountuuids",
        "accountnumber",
        "accountnumbers",
        "acctid",
        "acctids",
        "acctidentifier",
        "acctidentifiers",
        "acctidentity",
        "acctidentities",
        "acctuuid",
        "acctuuids",
        "apikey",
        "apikeys",
        "apikeyid",
        "apikeyids",
        "apisecret",
        "apisecrets",
        "apisecretkey",
        "apisecretkeys",
        "brokerid",
        "brokerids",
        "brokeridentifier",
        "brokeridentifiers",
        "brokeridentity",
        "brokeridentities",
        "brokeruuid",
        "brokeruuids",
        "orderid",
        "orderids",
        "orderidentifier",
        "orderidentifiers",
        "orderuuid",
        "orderuuids",
        "brokerorderid",
        "brokerorderids",
        "clientorderid",
        "clientorderids",
        "clientorderidentifier",
        "clientorderidentifiers",
    )
    if any(compact.endswith(suffix) for suffix in suffixes):
        return True

    if any(
        word
        in {
            "auth",
            "authentication",
            "authorization",
            "bearer",
            "credential",
            "credentials",
            "password",
            "passwords",
            "secret",
            "secrets",
            "token",
            "tokens",
        }
        for word in words
    ):
        return True

    def next_is(index: int, expected: set[str]) -> bool:
        return index + 1 < len(words) and words[index + 1] in expected

    for index, word in enumerate(words):
        if word == "account" and next_is(
            index,
            {
                "id",
                "ids",
                "identifier",
                "identifiers",
                "identity",
                "identities",
                "uuid",
                "uuids",
                "number",
                "numbers",
            },
        ):
            return True
        if word == "acct" and next_is(
            index,
            {
                "id",
                "ids",
                "identifier",
                "identifiers",
                "identity",
                "identities",
                "uuid",
                "uuids",
            },
        ):
            return True
        if word == "broker" and next_is(
            index,
            {
                "id",
                "ids",
                "identifier",
                "identifiers",
                "identity",
                "identities",
                "uuid",
                "uuids",
            },
        ):
            return True
        if word == "order" and next_is(
            index, {"id", "ids", "identifier", "identifiers", "uuid", "uuids"}
        ):
            return True
        if word == "key" and next_is(index, {"id", "ids"}):
            return True
        if (
            word in {"broker", "client"}
            and index + 2 < len(words)
            and words[index + 1] == "order"
            and words[index + 2]
            in {"id", "ids", "identifier", "identifiers", "uuid", "uuids"}
        ):
            return True
        if word in {"access", "encryption", "private", "signing"} and next_is(
            index, {"key", "keys"}
        ):
            return True
        if word == "client" and next_is(index, {"secret", "secrets"}):
            return True
        if word in {"access", "bearer", "refresh", "relay"} and next_is(
            index, {"token", "tokens"}
        ):
            return True
        if word == "api" and next_is(
            index, {"key", "keys", "secret", "secrets", "token", "tokens"}
        ):
            return True
    return False


def _decode_one_layer(value: str) -> str:
    escaped = value.replace("+", " ")
    for entity, replacement in (
        ("&lowbar;", "_"),
        ("&colon;", ":"),
        ("&equals;", "="),
        ("&tab;", "\t"),
        ("&newline;", "\n"),
    ):
        escaped = re.sub(re.escape(entity), replacement, escaped, flags=re.IGNORECASE)
    escaped = escaped.replace(r'\"', '"').replace(r"\'", "'")
    escaped = _JSON_ESCAPE_RE.sub(
        lambda match: chr(int(match.group(1), 16)), escaped
    )
    escaped = _HEX_ESCAPE_RE.sub(
        lambda match: chr(int(match.group(1), 16)), escaped
    )
    escaped = _HTML_HEX_RE.sub(
        lambda match: _safe_code_point(int(match.group(1), 16), match.group(0)),
        escaped,
    )
    escaped = _HTML_DECIMAL_RE.sub(
        lambda match: _safe_code_point(int(match.group(1), 10), match.group(0)),
        escaped,
    )
    try:
        return unquote(escaped, errors="strict")
    except (UnicodeDecodeError, ValueError):
        return escaped


def _safe_code_point(code_point: int, fallback: str) -> str:
    try:
        return chr(code_point) if 0 <= code_point <= 0x10FFFF else fallback
    except ValueError:
        return fallback


def _normalize_encoded_text(value: str) -> tuple[bool, str]:
    normalized = value
    for _ in range(_MAX_DECODE_PASSES):
        decoded = unicodedata.normalize("NFKC", _decode_one_layer(normalized))
        if decoded == normalized:
            return True, normalized
        normalized = decoded
    return (
        unicodedata.normalize("NFKC", _decode_one_layer(normalized)) == normalized,
        normalized,
    )


def contains_sensitive_string(
    value: str, *, allow_git_dev_null_sentinel: bool = False
) -> bool:
    """Inspect raw and bounded decoded representations of one string."""

    inspected = value
    if allow_git_dev_null_sentinel:
        inspected = _GIT_NULL_SENTINEL_LINE_RE.sub(
            r"\1 GIT_NULL_SENTINEL", inspected
        )
    normalized = unicodedata.normalize("NFKC", inspected)
    for decode_pass in range(_MAX_DECODE_PASSES + 1):
        if (
            _CREDENTIAL_URI_RE.search(normalized)
            or _BEARER_RE.search(normalized)
            or any(
                pattern.search(normalized) for pattern in _RECOGNIZABLE_CREDENTIAL_RES
            )
            or _FILE_URI_RE.search(normalized)
            or _LABELLED_UNC_PATH_RE.search(normalized)
            or _LABELLED_IDENTIFIER_RE.search(normalized)
            or _PARENT_TRAVERSAL_RE.search(normalized)
            or _POSIX_ABSOLUTE_PATH_RE.search(normalized)
            or _PRIVATE_KEY_RE.search(normalized)
            or _UNC_PATH_RE.search(normalized)
            or _WINDOWS_ABSOLUTE_PATH_RE.search(normalized)
        ):
            return True
        if any(is_sensitive_key(match.group(1)) for match in _ASSIGNMENT_RE.finditer(normalized)):
            return True
        if any(is_sensitive_key(match.group(1)) for match in _LABEL_VALUE_RE.finditer(normalized)):
            return True
        if any(
            is_sensitive_key(match.group(1))
            for match in _COMMAND_ARGUMENT_RE.finditer(normalized)
        ):
            return True
        decoded = unicodedata.normalize("NFKC", _decode_one_layer(normalized))
        if decode_pass == _MAX_DECODE_PASSES:
            # If the value is still transforming after the inspection budget,
            # fail closed. Otherwise an attacker can bypass the boundary by
            # adding exactly one more encoding layer than we inspect.
            return decoded != normalized
        if decoded == normalized:
            return False
        normalized = decoded
    return False


def contains_sensitive_content(
    value: object, *, allow_git_dev_null_sentinel: bool = False
) -> bool:
    """Recursively reject sensitive content, cycles, or unsupported objects."""

    seen: set[int] = set()
    node_count = 0

    def inspect(item: object, depth: int, path_words: tuple[str, ...]) -> bool:
        nonlocal node_count
        node_count += 1
        if depth > _MAX_DEPTH or node_count > _MAX_NODES:
            return True
        if item is None or isinstance(item, bool):
            return False
        if isinstance(item, int):
            return False
        if isinstance(item, float):
            return not math.isfinite(item)
        if isinstance(item, str):
            return contains_sensitive_string(
                item,
                allow_git_dev_null_sentinel=allow_git_dev_null_sentinel,
            )
        if isinstance(item, Mapping):
            identity = id(item)
            if identity in seen:
                return True
            seen.add(identity)
            for key, nested in item.items():
                nested_path = (*path_words, *_key_words(str(key)))
                if (
                    is_sensitive_key(key)
                    or contains_sensitive_string(str(key))
                    or any(
                        "".join(nested_path).endswith(suffix)
                        for suffix in _SENSITIVE_COMPOUND_SUFFIXES
                    )
                    or inspect(nested, depth + 1, nested_path)
                ):
                    return True
            return False
        if isinstance(item, (list, tuple)):
            identity = id(item)
            if identity in seen:
                return True
            seen.add(identity)
            return any(inspect(nested, depth + 1, path_words) for nested in item)
        return True

    return inspect(value, 0, ())


def parse_strict_json(raw: str, *, max_bytes: int) -> object:
    """Parse bounded JSON while rejecting duplicate keys and non-finite values.

    The outward exception never retains ``raw`` in its cause or context. This
    is important because ``JSONDecodeError`` stores the complete source text.
    """

    if (
        not isinstance(raw, str)
        or not raw
        or max_bytes < 1
        or len(raw.encode("utf-8")) > max_bytes
    ):
        raise StrictJsonError("serialized JSON size is invalid")

    def object_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        normalized_keys: set[str] = set()
        for key, nested in pairs:
            stable, normalized_key = _normalize_encoded_text(
                unicodedata.normalize("NFKC", key)
            )
            if not stable or normalized_key in normalized_keys:
                raise _DuplicateKeyError
            normalized_keys.add(normalized_key)
            result[key] = nested
        return result

    def reject_constant(_: str) -> object:
        raise _NonFiniteNumberError

    parse_failed = False
    parsed: object = None
    try:
        parsed = json.loads(
            raw,
            object_pairs_hook=object_pairs,
            parse_constant=reject_constant,
        )
    except (json.JSONDecodeError, _DuplicateKeyError, _NonFiniteNumberError):
        # Raise after leaving the handler. JSONDecodeError retains the complete
        # raw document, and even ``raise ... from None`` would keep it in the
        # new exception's ``__context__`` attribute.
        parse_failed = True
    if parse_failed:
        raise StrictJsonError("serialized JSON is invalid")
    return cast(object, parsed)


__all__ = [
    "StrictJsonError",
    "contains_sensitive_content",
    "contains_sensitive_string",
    "is_sensitive_key",
    "parse_strict_json",
]
