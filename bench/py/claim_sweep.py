#!/usr/bin/env python3
"""Enumerate the one-time capability-vocabulary migration surface."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
import subprocess
import sys
import tokenize
from pathlib import Path

MAX_FILE = 4 * 1024 * 1024
MAX_OCCURRENCES_PER_FILE = 10_000
MAX_STANDING_SOURCES = 5_000
MAX_STANDING_RECORDS = 50_000
MAX_REVIEW_CANDIDATES = 10_000
MAX_CANDIDATE_SENTENCE_BYTES = 8 * 1024
MAX_STANDING_BYTES = 64 * 1024 * 1024
MAX_DECISIONS_BYTES = 64 * 1024 * 1024
MAX_MATRIX_STATUSES_BYTES = 64 * 1024
MAX_SEMANTIC_RATIONALE_BYTES = 1024
INVENTORY_PATH = "bench/claim-surface-inventory.json"
DECISIONS_PATH = "bench/claim-surface-decisions.json"
REGISTRY_PATH = "plan/v1/6b/benchmark-surface-schema.md"
CAPABILITY_TOKEN = re.compile(
    r"(?<![A-Za-z0-9_.-])(cap\.[A-Za-z0-9_.-]*[A-Za-z0-9])(?![A-Za-z0-9_-])")
PATTERNS = (
    ("index-seek", re.compile(r"index(?:\s+|-+)seek", re.IGNORECASE)),
    ("label-scan", re.compile(r"label\s+scan", re.IGNORECASE)),
    ("PatternNotConnected", re.compile(r"\bPatternNotConnected\b")),
    ("only-literal", re.compile(
        r"(?:\bonly\b(?:(?![.!?;]).)*?\bliteral\b|\bmandatory-literal\b)",
        re.IGNORECASE | re.DOTALL)),
    ("neo4j-only", re.compile(r"\bNeo4j\s+only\b", re.IGNORECASE)),
    ("unwind", re.compile(r"\bUNWIND\b", re.IGNORECASE)),
)
DECISIONS = {
    "citation-present", "citation-required", "authority", "generated-claim",
    "engine-syntax", "schema-definition", "test-fixture", "non-claim",
}
STATUS_TERM = re.compile(
    r"\b(?:supported|unsupported|shipped|available|unavailable|implemented|unimplemented|"
    r"absent|accepted|rejected|refused|admitted|allowed|disallowed|enabled|disabled|"
    r"support|shipment|availability|unavailability|implementation|absence|acceptance|"
    r"rejection|refusal|admission|supports?|implements?|ships?|accepts?|rejects?|"
    r"refuses?|admits?)\b",
    re.IGNORECASE,
)
STANDING_ROUTES = {
    "authority", "code_or_identifier", "executable_fixture", "generated_fixture",
    "external_reference", "test_fixture", "typed_error", "runtime_syntax", "review_required",
}
SEMANTIC_DECISIONS = {
    "non_claim", "runtime_term", "external_reference", "historical_evidence",
    "current_claim",
}
SEALED_NON_CLAIM_DECISIONS = {
    "engine-syntax", "schema-definition", "test-fixture", "non-claim",
}
MIGRATION_ENTRY_FIELDS = {
    "key", "path", "line", "offset", "ordinal", "phrase", "match", "tier1",
    "snippet", "context_sha256", "sentence", "sentence_start", "sentence_end",
    "sentence_sha256", "citation_tokens", "match_in_citation", "decision",
    "rationale", "citations",
}


class SweepError(ValueError):
    pass


def _tracked_files(root):
    result = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=root, check=True, capture_output=True,
    )
    skipped = {INVENTORY_PATH, DECISIONS_PATH}
    return sorted(path.decode("utf-8") for path in result.stdout.split(b"\0")
                  if path and path.decode("utf-8") not in skipped)


def _offsets(text):
    result = [0]
    for line in text.splitlines(keepends=True):
        result.append(result[-1] + len(line))
    return result


def _prose_unit(path, text, offset, regions=None, lines=None, starts=None):
    lines = text.splitlines(keepends=True) if lines is None else lines
    starts = _offsets(text) if starts is None else starts
    line_index = max(index for index, start in enumerate(starts[:-1]) if start <= offset)
    suffix = Path(path).suffix
    if suffix in {".md", ".txt"}:
        marker = re.compile(r"^\s*(?:#{1,6}\s|[-*+]\s|\d+\.\s|\|)")
        if lines[line_index].lstrip().startswith("|"):
            first = line_index
            last = line_index + 1
        elif marker.match(lines[line_index]):
            first = line_index
            last = first + 1
            while last < len(lines) and lines[last].strip() \
                    and not marker.match(lines[last]):
                last += 1
        else:
            first = line_index
            while first > 0 and lines[first - 1].strip() \
                    and not marker.match(lines[first - 1]):
                first -= 1
            if first > 0 and marker.match(lines[first - 1]) \
                    and not lines[first - 1].lstrip().startswith("|"):
                first -= 1
            last = line_index + 1
            while last < len(lines) and lines[last].strip() \
                    and not marker.match(lines[last]):
                last += 1
        start, end = starts[first], starts[last]
        return start, end, text[start:end]

    regions = _regions(path, text) if regions is None else regions
    containing = next(
        ((index, region) for index, region in enumerate(regions)
         if region[0] <= offset < region[1]), None)
    if containing is None:
        return starts[line_index], starts[line_index + 1], lines[line_index]
    index, region = containing
    first = last = index
    if region[2] == "comment":
        def substantive_comment(item):
            raw = text[item[0]:item[1]]
            cleaned = re.sub(r"^\s*(?://[/!]?|#)\s?", "", raw)
            cleaned = cleaned.replace("/*", "").replace("*/", "")
            return bool(cleaned.strip().strip("*").strip())

        def adjacent_comments(left, right):
            gap = text[left[1]:right[0]]
            return not gap.strip() and not re.search(r"\r?\n[ \t]*\r?\n", gap)

        while first > 0 and regions[first - 1][2] == "comment" \
                and substantive_comment(regions[first - 1]) \
                and substantive_comment(regions[first]) \
                and adjacent_comments(regions[first - 1], regions[first]):
            first -= 1
        while last + 1 < len(regions) and regions[last + 1][2] == "comment" \
                and substantive_comment(regions[last]) \
                and substantive_comment(regions[last + 1]) \
                and adjacent_comments(regions[last], regions[last + 1]):
            last += 1
    start, end = regions[first][0], regions[last][1]
    raw = text[start:end]
    cleaned = re.sub(
        r"(?m)^(\s*)(?://[/!]?|#)\s?",
        lambda match: " " * len(match.group()), raw)
    cleaned = cleaned.replace("/*", "  ").replace("*/", "  ")
    cleaned = re.sub(r"(?m)^(\s*)\*\s?", lambda match: " " * len(match.group()), cleaned)
    return start, end, cleaned


def _sentence_at(path, text, offset, regions=None, lines=None, starts=None):
    unit_start, _, unit = _prose_unit(
        path, text, offset, regions=regions, lines=lines, starts=starts)
    relative = offset - unit_start
    masked = re.sub(
        r"\b(?:e\.g|i\.e)\.",
        lambda match: match.group().replace(".", "\0"),
        unit,
        flags=re.IGNORECASE,
    )
    for match in re.finditer(
            r".*?(?:[.!?](?:[\"'`)\]]*)(?=\s|$)|$)", masked, re.DOTALL):
        if match.start() <= relative < match.end():
            sentence = " ".join(unit[match.start():match.end()].split())
            return sentence, unit_start + match.start(), unit_start + match.end()
    return "", offset, offset


# Python 3.12 (PEP 701) tokenizes an f-string as START/MIDDLE/END rather than one STRING, and 3.14
# does the same for template strings.
_SPLIT_STRING_STARTS = {getattr(tokenize, name) for name in ("FSTRING_START", "TSTRING_START")
                        if hasattr(tokenize, name)}
_SPLIT_STRING_ENDS = {getattr(tokenize, name) for name in ("FSTRING_END", "TSTRING_END")
                      if hasattr(tokenize, name)}


def _python_regions(text):
    modern = sys.version_info >= (3, 12)
    # 3.12+ ends a line at a lone carriage return; earlier tokenizers do not.
    if modern and re.search(r"\r(?!\n)", text):
        raise SweepError("Python source has a bare carriage return, which tokenizes differently "
                         "before Python 3.12")
    # 3.12+ reads any non-ASCII character as part of a name, so a BOM or similar swallows a
    # following string prefix. "$" keeps offsets and is a stray character, as it is to 3.9.
    source = re.sub(r"[^\x00-\x7f\w]", "$", text) if modern else text
    offsets = _offsets(text)
    regions = []
    opening = None
    depth = 0
    try:
        for token in tokenize.generate_tokens(io.StringIO(source).readline):
            first = token
            if token.type in _SPLIT_STRING_STARTS:
                if not depth:
                    opening = token
                depth += 1
                continue
            if token.type in _SPLIT_STRING_ENDS:
                depth -= 1
                if depth:
                    continue
                first = opening
            elif depth or token.type not in (tokenize.COMMENT, tokenize.STRING):
                continue
            start = offsets[first.start[0] - 1] + first.start[1]
            end = offsets[token.end[0] - 1] + token.end[1]
            if first.type == tokenize.COMMENT:
                kind = "comment"
            else:
                triple = first.string.lstrip("RUBF").startswith(("'''", '"""'))
                kind = "docstring" if triple else "string"
            regions.append((start, end, kind))
    except (SyntaxError, SystemError, tokenize.TokenError) as error:
        # 3.12+ stops at errors that earlier tokenizers read past, so partial regions would differ.
        if modern:
            raise SweepError(f"Python source does not tokenize: {error}") from error
        if not isinstance(error, (IndentationError, tokenize.TokenError)):
            raise
    return regions


def _quoted_region(text, start, quote):
    end = start + 1
    while end < len(text):
        if text[end] == "\\":
            end += 2
        elif text[end] == quote:
            return min(end + 1, len(text))
        else:
            end += 1
    return len(text)


def _string_occurrence_kind(text, start, end):
    if text[start:start + len("UNWIND")] != "UNWIND":
        return "string"
    statement = text[start:end]
    query = re.match(
        r"UNWIND\s+.+?\s+AS\s+[A-Za-z_][A-Za-z0-9_]*\b",
        statement,
        re.DOTALL,
    )
    return "executable-query" if query else "string"


def _rust_regions(text):
    regions = []
    index = 0
    while index < len(text):
        if text.startswith("//", index):
            end = text.find("\n", index)
            end = len(text) if end < 0 else end
            regions.append((index, end, "comment"))
            index = end
        elif text.startswith("/*", index):
            depth = 1
            end = index + 2
            while end < len(text) and depth:
                if text.startswith("/*", end):
                    depth += 1
                    end += 2
                elif text.startswith("*/", end):
                    depth -= 1
                    end += 2
                else:
                    end += 1
            regions.append((index, end, "comment"))
            index = end
        elif text[index] == "r" and index + 1 < len(text):
            raw = re.match(r'r(#{0,255})"', text[index:])
            if raw:
                marker = '"' + raw.group(1)
                end = text.find(marker, index + len(raw.group()))
                end = len(text) if end < 0 else end + len(marker)
                regions.append((index, end, "string"))
                index = end
                continue
            index += 1
        elif text[index] == '"':
            end = _quoted_region(text, index, '"')
            regions.append((index, end, "string"))
            index = end
        elif text[index] == "'":
            # Rust lifetimes are identifiers, not quoted regions. A character literal has a
            # closing apostrophe after one character or one escape sequence.
            candidate = re.match(r"'(?:\\.|[^\\'\n])'", text[index:])
            if candidate:
                end = index + len(candidate.group())
                regions.append((index, end, "string"))
                index = end
            else:
                index += 1
        else:
            index += 1
    return regions


def _javascript_regions(text):
    regions = []
    index = 0
    while index < len(text):
        if text.startswith("//", index):
            end = text.find("\n", index)
            end = len(text) if end < 0 else end
            regions.append((index, end, "comment"))
            index = end
        elif text.startswith("/*", index):
            end = text.find("*/", index + 2)
            end = len(text) if end < 0 else end + 2
            regions.append((index, end, "comment"))
            index = end
        elif text[index] in ('"', "'", "`"):
            end = _quoted_region(text, index, text[index])
            regions.append((index, end, "string"))
            index = end
        else:
            index += 1
    return regions


def _shell_regions(text):
    regions = []
    index = 0
    quote = None
    quote_start = None
    while index < len(text):
        if quote:
            if text[index] == "\\" and quote == '"':
                index += 2
            elif text[index] == quote:
                end = index + 1
                regions.append((quote_start, end, "string"))
                quote = quote_start = None
                index = end
            else:
                index += 1
        elif text[index] in ("'", '"'):
            quote, quote_start = text[index], index
            index += 1
        elif text[index] == "#" and (
                index == 0 or text[index - 1].isspace() or text[index - 1] in ";"):
            end = text.find("\n", index)
            end = len(text) if end < 0 else end
            regions.append((index, end, "comment"))
            index = end
        else:
            index += 1
    if quote:
        regions.append((quote_start, len(text), "string"))

    offsets = _offsets(text)
    lines = text.splitlines(keepends=True)
    for line_number, line in enumerate(lines):
        heredoc = re.search(r"<<-?\s*(['\"]?)([A-Za-z_][A-Za-z0-9_]*)\1", line)
        if not heredoc:
            continue
        body_start = offsets[line_number + 1]
        for end_line in range(line_number + 1, len(lines)):
            if lines[end_line].strip() == heredoc.group(2):
                body_end = offsets[end_line]
                regions.append((body_start, body_end, "string"))
                break
    return regions


def _regions(path, text):
    suffix = Path(path).suffix
    if suffix == ".py":
        try:
            return _python_regions(text)
        except SweepError as error:
            raise SweepError(f"{path}: {error}") from error
    elif suffix == ".rs":
        return _rust_regions(text)
    elif suffix in (".js", ".ts", ".tsx", ".jsx", ".c", ".h"):
        return _javascript_regions(text)
    elif suffix == ".sh":
        return _shell_regions(text)
    elif suffix in (".md", ".txt"):
        return [(0, len(text), "prose")]
    return []


def _tier1(path, text, start, end, regions=None):
    regions = _regions(path, text) if regions is None else regions
    for first, last, kind in regions:
        if first <= start < last:
            if kind == "string":
                return _string_occurrence_kind(text, start, last)
            return kind
    return "code"


def scan_text(path, text):
    entries = []
    starts = _offsets(text)
    lines = text.splitlines(keepends=True)
    regions = _regions(path, text)
    matched = []
    for phrase, pattern in PATTERNS:
        matches = list(pattern.finditer(text))
        matched.extend((phrase, match) for match in matches)
    if len(matched) > MAX_OCCURRENCES_PER_FILE:
        raise SweepError(f"aggregate per-file occurrence bound exceeded: {path}")
    for phrase, pattern in PATTERNS:
        matches = list(pattern.finditer(text))
        for ordinal, match in enumerate(matches, 1):
            lo, hi = 0, len(starts)
            while lo < hi:
                mid = (lo + hi) // 2
                if starts[mid] <= match.start():
                    lo = mid + 1
                else:
                    hi = mid
            line = lo
            before = text[:match.start()].split()
            after = text[match.end():].split()
            snippet = " ".join(before[-40:] + [" ".join(match.group().split())] + after[:40])
            normalized_match = " ".join(match.group().split()).lower()
            context_hash = hashlib.sha256(snippet.encode()).hexdigest()
            identity = f"{path}\0{phrase}\0{ordinal}\0{normalized_match}\0{context_hash}".encode()
            sentence, sentence_start, sentence_end = _sentence_at(
                path, text, match.start(), regions=regions, lines=lines, starts=starts)
            raw_sentence = text[sentence_start:sentence_end]
            relative_match = match.start() - sentence_start
            match_in_citation = any(
                token.start() <= relative_match < token.end()
                for token in CAPABILITY_TOKEN.finditer(raw_sentence)
            )
            entries.append({
                "key": hashlib.sha256(identity).hexdigest(),
                "context_sha256": context_hash,
                "snippet": snippet,
                "match": " ".join(match.group().split()),
                "path": path,
                "line": line,
                "phrase": phrase,
                "ordinal": ordinal,
                "tier1": _tier1(path, text, match.start(), match.end(), regions),
                "offset": match.start(),
                "sentence": sentence,
                "sentence_start": sentence_start,
                "sentence_end": sentence_end,
                "sentence_sha256": hashlib.sha256(sentence.encode()).hexdigest(),
                "citation_tokens": list(dict.fromkeys(CAPABILITY_TOKEN.findall(sentence))),
                "match_in_citation": match_in_citation,
            })
    return sorted(entries, key=lambda entry: (
        entry["path"], entry["line"], entry["phrase"], entry["ordinal"]))


def _standing_regions(path, text):
    suffix = Path(path).suffix
    if suffix in {".mjs", ".cjs", ".proto"}:
        return _javascript_regions(text), "code"
    regions = _regions(path, text)
    if suffix in {
            ".py", ".rs", ".js", ".ts", ".tsx", ".jsx", ".c", ".h", ".sh"}:
        return regions, "code"
    if suffix in {".md", ".txt"}:
        return regions, "prose"
    return regions, "unparsed"


def _standing_region_kind(regions, offset, default_kind):
    return next(
        (kind for begin, end, kind in regions if begin <= offset < end), default_kind)


def _rust_string_value(text, region):
    literal = text[region[0]:region[1]]
    raw = re.fullmatch(r'r(#{0,255})"(.*)"\1', literal, re.DOTALL)
    if raw:
        return raw.group(2)
    if len(literal) >= 2 and literal[0] == literal[-1] == '"':
        return literal[1:-1]
    return None


def _standing_route(path, text, offsets, tiers, region_kinds, regions):
    if path.startswith("third_party/"):
        return "external_reference"
    if path.startswith("frontend/packages/grax-wire-contract/src/generated/"):
        return "generated_fixture"
    if path.startswith("plan/") or path.startswith(".claude/commands/"):
        return "authority"
    if Path(path).suffix == ".snap":
        return "generated_fixture"
    if region_kinds == {"code"}:
        return "code_or_identifier"
    if tiers == {"executable-query"}:
        return "executable_fixture"
    if region_kinds == {"string"} \
            and any(part in {"test", "tests"} for part in Path(path).parts):
        return "test_fixture"
    if tiers == {"string"} and Path(path).suffix == ".rs":
        for offset in offsets:
            prefix = text[max(0, offset - 256):offset]
            if re.search(r"#\s*\[\s*error\s*\([^)]*$", prefix, re.DOTALL):
                return "typed_error"
        values = []
        for offset in offsets:
            region = next((item for item in regions
                           if item[0] <= offset < item[1] and item[2] == "string"), None)
            if region is not None:
                values.append(_rust_string_value(text, region))
        if values and all(value is not None and STATUS_TERM.fullmatch(value.strip())
                          for value in values):
            return "runtime_syntax"
    return "review_required"


def scan_standing_text(path, text):
    starts = _offsets(text)
    lines = text.splitlines(keepends=True)
    regions, default_region_kind = _standing_regions(path, text)
    triggers = []
    for phrase, pattern in PATTERNS:
        triggers.extend((match, f"phrase:{phrase}") for match in pattern.finditer(text))
    triggers.extend((match, f"capability:{match.group(1)}")
                    for match in CAPABILITY_TOKEN.finditer(text))
    triggers.extend((match, f"status:{match.group().lower()}")
                    for match in STATUS_TERM.finditer(text))
    if len(triggers) > MAX_STANDING_RECORDS:
        raise SweepError(f"standing trigger bound exceeded: {path}")

    grouped = {}
    for match, trigger in triggers:
        sentence, first, last = _sentence_at(
            path, text, match.start(), regions=regions, lines=lines, starts=starts)
        group = grouped.setdefault((first, last), {
            "sentence": sentence, "offsets": [], "tiers": set(),
            "region_kinds": set(), "triggers": set()})
        group["offsets"].append(match.start())
        region_kind = _standing_region_kind(regions, match.start(), default_region_kind)
        tier = ("unparsed" if region_kind == "unparsed" else
                _tier1(path, text, match.start(), match.end(), regions))
        group["tiers"].add(tier)
        group["region_kinds"].add(region_kind)
        group["triggers"].add(trigger)

    duplicate_ordinals = {}
    records = []
    for (first, last), group in sorted(grouped.items()):
        sentence = group["sentence"]
        sentence_hash = hashlib.sha256(sentence.encode()).hexdigest()
        duplicate_ordinals[sentence_hash] = duplicate_ordinals.get(sentence_hash, 0) + 1
        ordinal = duplicate_ordinals[sentence_hash]
        route = _standing_route(
            path, text, group["offsets"], group["tiers"], group["region_kinds"], regions)
        if route not in STANDING_ROUTES:
            raise SweepError("standing discovery produced an unknown route")
        candidate_sentence = sentence if route == "review_required" else None
        if candidate_sentence is not None \
                and len(candidate_sentence.encode()) > MAX_CANDIDATE_SENTENCE_BYTES:
            raise SweepError(f"standing review candidate sentence is oversized: {path}")
        offset = min(group["offsets"])
        line = next(index for index, start in enumerate(starts[1:], 1) if start > offset)
        identity = f"{path}\0{sentence_hash}\0{ordinal}".encode()
        records.append({
            "key": hashlib.sha256(identity).hexdigest(),
            "path": path,
            "line": line,
            "tier1": next(iter(group["tiers"])) if len(group["tiers"]) == 1 else "ambiguous",
            "route": route,
            "sentence_start": first,
            "sentence_end": last,
            "sentence_sha256": sentence_hash,
            "sentence_ordinal": ordinal,
            "triggers": sorted(group["triggers"]),
            "candidate_sentence": candidate_sentence,
        })
    return records


def validate_standing_discovery(surface):
    expected_bounds = {
        "max_sources": MAX_STANDING_SOURCES,
        "max_records": MAX_STANDING_RECORDS,
        "max_review_candidates": MAX_REVIEW_CANDIDATES,
        "max_candidate_sentence_bytes": MAX_CANDIDATE_SENTENCE_BYTES,
        "max_artifact_bytes": MAX_STANDING_BYTES,
    }
    if not isinstance(surface, dict) or set(surface) != {
            "schema_version", "kind", "bounds", "sources", "records"} \
            or surface["schema_version"] != 1 \
            or surface["kind"] != "standing_status_discovery" \
            or surface["bounds"] != expected_bounds \
            or not isinstance(surface["sources"], list) \
            or not isinstance(surface["records"], list):
        raise SweepError("standing discovery is malformed")
    if len(surface["sources"]) > MAX_STANDING_SOURCES \
            or len(surface["records"]) > MAX_STANDING_RECORDS:
        raise SweepError("standing discovery exceeds its structural bounds")
    keys = []
    by_path = {}
    candidates = 0
    hex_digest = re.compile(r"[0-9a-f]{64}")
    for record in surface["records"]:
        if not isinstance(record, dict) or set(record) != {
                "key", "path", "line", "tier1", "route", "sentence_start", "sentence_end",
                "sentence_sha256", "sentence_ordinal", "triggers", "candidate_sentence"} \
                or record["route"] not in STANDING_ROUTES \
                or not isinstance(record["key"], str) \
                or not hex_digest.fullmatch(record["key"]) \
                or not isinstance(record["path"], str) or not record["path"] \
                or type(record["line"]) is not int or record["line"] < 1 \
                or not isinstance(record["tier1"], str) or not record["tier1"] \
                or type(record["sentence_start"]) is not int \
                or type(record["sentence_end"]) is not int \
                or record["sentence_start"] < 0 \
                or record["sentence_end"] <= record["sentence_start"] \
                or type(record["sentence_ordinal"]) is not int \
                or record["sentence_ordinal"] < 1 \
                or not isinstance(record["triggers"], list) or not record["triggers"] \
                or any(not isinstance(trigger, str) or not trigger
                       for trigger in record["triggers"]) \
                or record["triggers"] != sorted(set(record["triggers"])):
            raise SweepError("standing discovery record is malformed")
        if not isinstance(record["sentence_sha256"], str) \
                or not hex_digest.fullmatch(record["sentence_sha256"]):
            raise SweepError("standing discovery sentence identity is malformed")
        identity = (f'{record["path"]}\0{record["sentence_sha256"]}\0'
                    f'{record["sentence_ordinal"]}').encode()
        if record["key"] != hashlib.sha256(identity).hexdigest():
            raise SweepError("standing discovery record identity is stale")
        if record["route"] == "review_required":
            candidates += 1
            if not isinstance(record["candidate_sentence"], str) \
                    or not record["candidate_sentence"].strip() \
                    or len(record["candidate_sentence"].encode()) > MAX_CANDIDATE_SENTENCE_BYTES:
                raise SweepError("standing review candidate is malformed")
            if hashlib.sha256(record["candidate_sentence"].encode()).hexdigest() \
                    != record["sentence_sha256"]:
                raise SweepError("standing review candidate identity is stale")
        elif record["candidate_sentence"] is not None:
            raise SweepError("deterministic standing record carries semantic review text")
        keys.append(record["key"])
        by_path.setdefault(record["path"], []).append(record)
    if len(keys) != len(set(keys)) or candidates > MAX_REVIEW_CANDIDATES:
        raise SweepError("standing discovery identity or candidate bound failed")
    if list(by_path) != sorted(by_path):
        raise SweepError("standing discovery records are not path ordered")

    source_paths = []
    for source in surface["sources"]:
        if not isinstance(source, dict) or set(source) != {
                "path", "source_sha256", "record_count", "review_candidate_count",
                "records_sha256"} \
                or not isinstance(source["path"], str) or not source["path"] \
                or source["path"] in source_paths \
                or not isinstance(source["source_sha256"], str) \
                or not hex_digest.fullmatch(source["source_sha256"]) \
                or type(source["record_count"]) is not int \
                or type(source["review_candidate_count"]) is not int \
                or not isinstance(source["records_sha256"], str) \
                or not hex_digest.fullmatch(source["records_sha256"]):
            raise SweepError("standing discovery source is malformed")
        source_records = by_path.get(source["path"])
        if not source_records or source["record_count"] != len(source_records) \
                or source["review_candidate_count"] != sum(
                    record["route"] == "review_required" for record in source_records):
            raise SweepError("standing discovery source enrollment is incomplete")
        digest = hashlib.sha256(json.dumps(
            source_records, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        if source["records_sha256"] != digest:
            raise SweepError("standing discovery source digest is stale")
        source_paths.append(source["path"])
    if source_paths != sorted(by_path) or source_paths != sorted(source_paths):
        raise SweepError("standing discovery source set is stale")
    if len(json.dumps(surface, sort_keys=True, separators=(",", ":")).encode()) \
            > MAX_STANDING_BYTES:
        raise SweepError("standing discovery artifact exceeds its byte bound")
    return surface


def standing_discovery(root):
    sources = []
    records = []
    review_candidates = 0
    for relative in _tracked_files(root):
        path = root / relative
        try:
            with path.open("rb") as handle:
                raw = handle.read(MAX_FILE + 1)
            if len(raw) > MAX_FILE:
                raise SweepError(f"tracked text candidate is oversized: {relative}")
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            continue
        current = scan_standing_text(relative, text)
        if not current:
            continue
        current_candidates = sum(
            record["route"] == "review_required" for record in current)
        if len(sources) + 1 > MAX_STANDING_SOURCES:
            raise SweepError("standing discovery source bound exceeded")
        if len(records) + len(current) > MAX_STANDING_RECORDS:
            raise SweepError("standing discovery record bound exceeded")
        if review_candidates + current_candidates > MAX_REVIEW_CANDIDATES:
            raise SweepError("standing discovery candidate bound exceeded")
        records.extend(current)
        review_candidates += current_candidates
        sources.append({
            "path": relative,
            "source_sha256": hashlib.sha256(raw).hexdigest(),
            "record_count": len(current),
            "review_candidate_count": current_candidates,
            "records_sha256": hashlib.sha256(json.dumps(
                current, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
        })
    surface = {
        "schema_version": 1,
        "kind": "standing_status_discovery",
        "bounds": {
            "max_sources": MAX_STANDING_SOURCES,
            "max_records": MAX_STANDING_RECORDS,
            "max_review_candidates": MAX_REVIEW_CANDIDATES,
            "max_candidate_sentence_bytes": MAX_CANDIDATE_SENTENCE_BYTES,
            "max_artifact_bytes": MAX_STANDING_BYTES,
        },
        "sources": sources,
        "records": records,
    }
    validate_standing_discovery(surface)
    if len(json.dumps(surface, sort_keys=True, separators=(",", ":")).encode()) \
            > MAX_STANDING_BYTES:
        raise SweepError("standing discovery artifact exceeds its byte bound")
    return surface


def _status_clauses(text):
    normalized = " ".join(text.split())
    return [match.group().lower() for match in STATUS_TERM.finditer(normalized)]


def _authors_capability_status(text):
    """Conservatively recognize a status assertion, never its semantic decision."""
    normalized = " ".join(re.sub(r"\\\s+", " ", text).split())
    status = (
        r"(?:supported|unsupported|shipped|available|unavailable|implemented|unimplemented|"
        r"absent|accepted|rejected|refused|admitted|allowed|disallowed|enabled|disabled)"
    )
    capability_verb = r"(?:supports?|implements?|ships?)"
    subject = (
        r"(?:capability|feature|operation|query\s+form|statement\s+form|language\s+feature|"
        r"query\s+language|grax|engine|parser|unwind|merge|aggregate|"
        r"independently\s+anchored\s+execution|hard-linked\s+(?:database\s+)?files?|"
        r"bulk\s+update|"
        r"shutdown\s+(?:function|entry\s+point)|query\s+feature|"
        r"query\s+syntax|statement|cap\.[a-z0-9_.-]+|session::[a-z_][a-z0-9_]*|readtxn|"
        r"writetxn(?:::(?:run|run_controlled))?|tls|remote\s+transactions?|explain/profile|"
        r"(?:explain/profile\s+)?modifier|explain/profile\s+prefix|clause|ddl|"
        r"index(?:\s+|-)seek|label\s+scan|patternnotconnected|literal)"
    )
    active_subject = (
        r"(?:grax|engine|parser|(?:this\s+)?api|(?:this\s+)?connection|"
        r"(?:a\s+)?map\s+value|operators?\s+v\d+|v\d+\s+operators?|"
        r"session::[a-z_][a-z0-9_]*|readtxn|writetxn|query\s+language|statement\s+form)"
    )
    admission_subject = (
        r"(?:grax|engine|parser|(?:this\s+)?api|session::[a-z_][a-z0-9_]*|"
        r"query\s+language|statement\s+form)"
    )
    qualifiers = (
        r"(?:(?:currently|now|not|partially|conditionally|categorically|explicitly|"
        r"still|yet|only)\s+){0,4}"
    )
    active_qualifiers = r"(?:(?:currently|now|partially|conditionally|still|explicitly)\s+){0,3}"
    patterns = (
        rf"\b{subject}(?:\W+\w+){{0,2}}\W+(?:is|are|was|were|remains?|became|be)\s+"
        rf"{qualifiers}{status}\b",
        rf"\b{active_subject}\s+{active_qualifiers}{capability_verb}\b",
        rf"\b{admission_subject}\s+{active_qualifiers}"
        rf"(?:accepts?|rejects?|refuses?|admits?)\b",
        rf"\b{subject}(?:\W+\w+){{0,5}}\W+(?:does|do|did)\s+not\s+support\b",
        rf"\b{subject}(?:\W+\w+){{0,5}}\W+(?:cannot|can't)\s+express\b",
        rf"\b{subject}(?:\W+\w+){{0,5}}\W+has\s+not\s+been\s+implemented\b",
        rf"\b(?:support|availability|implementation|admission|refusal|rejection)\s+"
        rf"(?:for|of)\s+{subject}\b(?:\W+\w+){{0,3}}\W+(?:is|was|remains?)\s+"
        rf"{qualifiers}{status}\b",
        rf"\b{subject}\W+(?:support|availability|implementation|admission|refusal|rejection)"
        rf"(?:\W+\w+){{0,3}}\W+(?:is|was|remains?)\s+{qualifiers}{status}\b",
        r"`Unsupported[^`]*`[^.;]*\bnames?\b[^.;]*\bas\s+an?\s+unsupported\s+feature\b",
        r"\b(?:the\s+)?(?:only|sole)\s+supported\s+"
        r"(?:shutdown\s+entry\s+point|wire\s+version|version|wire\s+format)\b",
        r"\bversion\s+\d+\s+is\s+(?:(?:the|current|and|only)\s+){0,5}supported\s+version\b",
        r"\b(?:single\s+)?supported\s+(?:wire\s+fact|product\s+configurations?|readiness|"
        r"(?:read|mutation)[-\s]+consumer\s+coverage)\b",
        r"\b(?:this\s+)?(?:grammar|query\s+language)(?:\W+\w+){0,3}\W+has\s+no\b"
        r"[^.;]*(?:syntax|surface)\b",
        rf"\|[^\n]*\*\*(?:explicitly\s+)?{status}\*\*",
    )
    return any(re.search(pattern, normalized, re.IGNORECASE) for pattern in patterns)


def _revision_scope_count(text):
    return len(re.findall(
        r"\b(?:at (?:the )?(?:pinned|recorded|baseline) revision|"
        r"pinned revision [0-9a-f]{7,40}|recorded benchmark revision|pinned baseline)\b",
        " ".join(text.split()), re.IGNORECASE))


def _current_scoped(text):
    return bool(re.search(r"\b(?:current|currently|now|today|shipped)\b", text,
                          re.IGNORECASE))


def validate_standing_semantics(discovery, document, registry, matrix_ids):
    validate_standing_discovery(discovery)
    decisions = document.get("standing_semantic_decisions")
    if not isinstance(decisions, list) or len(decisions) > MAX_REVIEW_CANDIDATES:
        raise SweepError("standing semantic decisions are missing, malformed, or oversized")
    candidates = {
        record["key"]: record for record in discovery["records"]
        if record["route"] == "review_required"
    }
    if len(candidates) != sum(
            record["route"] == "review_required" for record in discovery["records"]):
        raise SweepError("standing semantic candidate identity is duplicated")
    indexed = {}
    for decision in decisions:
        if not isinstance(decision, dict) or set(decision) != {
                "key", "path", "sentence_sha256", "decision", "rationale",
                "expected_citations"} \
                or decision.get("decision") not in SEMANTIC_DECISIONS \
                or not isinstance(decision.get("rationale"), str) \
                or not decision["rationale"].strip() \
                or len(decision["rationale"].encode()) > MAX_SEMANTIC_RATIONALE_BYTES \
                or not isinstance(decision.get("expected_citations"), list) \
                or any(not isinstance(citation, str)
                       for citation in decision["expected_citations"]) \
                or len(decision["expected_citations"]) \
                != len(set(decision["expected_citations"])) \
                or decision.get("key") in indexed:
            raise SweepError("standing semantic decision is missing, duplicate, or malformed")
        candidate = candidates.get(decision["key"])
        if candidate is None or decision["path"] != candidate["path"] \
                or decision["sentence_sha256"] != candidate["sentence_sha256"]:
            raise SweepError("standing semantic decision is extra, stale, or escaped")
        kind = decision["decision"]
        sentence = candidate["candidate_sentence"]
        citations = list(dict.fromkeys(CAPABILITY_TOKEN.findall(sentence)))
        expected = decision["expected_citations"]
        if any(citation not in registry for citation in expected):
            raise SweepError("standing semantic decision expects an unknown capability id")
        if kind in {"external_reference", "historical_evidence"}:
            if citations != expected:
                raise SweepError("standing source citations disagree with semantic review")
        elif expected:
            raise SweepError("standing non-claim decision carries ornamental citations")
        if kind == "current_claim":
            raise SweepError(
                f"standing source independently authors current capability status: "
                f"{candidate['path']}:{candidate['line']}")
        if kind in {"non_claim", "runtime_term", "external_reference"} \
                and _authors_capability_status(sentence):
            raise SweepError(
                f"standing capability status is falsely classified: "
                f"{candidate['path']}:{candidate['line']}")
        if kind == "historical_evidence":
            historical = candidate["path"] == "docs/neo4j-comparison-findings.md" \
                and len(citations) == 1 \
                and citations[0] in registry \
                and citations[0] in matrix_ids \
                and _revision_scope_count(sentence) == 1 \
                and not _current_scoped(sentence) \
                and len(_status_clauses(sentence)) == 1
            if not historical:
                raise SweepError(
                    "historical semantic decision lacks exact revision, id, or status scope")
        indexed[decision["key"]] = decision
    if set(indexed) != set(candidates):
        raise SweepError("standing semantic decisions are missing, extra, or stale")
    return indexed


def _matrix_status_projection(matrix_statuses, matrix_ids=None):
    if not isinstance(matrix_statuses, dict) or not matrix_statuses:
        raise SweepError("live capability matrix status projection is empty or malformed")
    if matrix_ids is not None and set(matrix_statuses) != set(matrix_ids):
        raise SweepError("live capability matrix id and status projections disagree")
    for capability_id, status in matrix_statuses.items():
        if CAPABILITY_TOKEN.fullmatch(capability_id) is None \
                or not isinstance(status, str) \
                or status not in {"supported", "unsupported"}:
            raise SweepError("live capability matrix status projection is malformed")
    return matrix_statuses


def _canonical_explicit_status(sentence):
    matches = re.findall(
        r"\b(?:supported|unsupported|shipped|available|unavailable|implemented|"
        r"unimplemented|absent|accepted|rejected|refused|admitted|allowed|disallowed|"
        r"enabled|disabled)\b",
        " ".join(sentence.split()), re.IGNORECASE)
    if len(matches) != 1:
        return None
    status = matches[0].lower()
    if status in {
            "supported", "shipped", "available", "implemented", "accepted", "admitted",
            "allowed", "enabled"}:
        return "supported"
    return "unsupported"


def _sealed_migration_entries(inventory, document, registry):
    if not isinstance(inventory, dict) or set(inventory) != {
            "schema_version", "kind", "reviewer", "entries", "standing_discovery"} \
            or inventory["schema_version"] != 1 \
            or inventory["kind"] != "claim_vocabulary_inventory" \
            or not isinstance(inventory["entries"], list):
        raise SweepError("sealed claim inventory is malformed")
    found = []
    for entry in inventory["entries"]:
        if not isinstance(entry, dict) or set(entry) != MIGRATION_ENTRY_FIELDS:
            raise SweepError("sealed migration entry is malformed")
        found.append({key: value for key, value in entry.items()
                      if key not in {"decision", "rationale", "citations"}})
    reviewer, decisions = validate_decisions(found, document, registry)
    if inventory["reviewer"] != reviewer:
        raise SweepError("sealed migration reviewer is stale")
    for entry in inventory["entries"]:
        decision = decisions[entry["key"]]
        if any(entry[field] != decision[field]
               for field in ("decision", "rationale", "citations")):
            raise SweepError("sealed migration decision projection is stale")
    return inventory["entries"]


def validate_standing_claims(inventory, document, registry, matrix_statuses):
    """Validate claims from sealed review artifacts without rerunning migration."""
    matrix_statuses = _matrix_status_projection(matrix_statuses)
    if any(capability_id not in registry for capability_id in matrix_statuses):
        raise SweepError("live capability matrix contains an unregistered capability id")
    discovery = inventory.get("standing_discovery") if isinstance(inventory, dict) else None
    validate_standing_discovery(discovery)
    semantics = validate_standing_semantics(
        discovery, document, registry, set(matrix_statuses))
    migration = _sealed_migration_entries(inventory, document, registry)
    migration_by_path = {}
    for entry in migration:
        migration_by_path.setdefault(entry["path"], []).append(entry)

    for record in discovery["records"]:
        decision = semantics.get(record["key"])
        if decision is None:
            continue
        sentence = record["candidate_sentence"]
        citations = CAPABILITY_TOKEN.findall(sentence)
        kind = decision["decision"]
        if kind == "historical_evidence":
            if any(citation not in registry for citation in citations):
                raise SweepError("standing claim cites an unknown capability id")
            status = _canonical_explicit_status(sentence)
            if status is None or matrix_statuses.get(citations[0]) != status:
                raise SweepError("historical status disagrees with the live capability matrix")
            continue
        if kind != "external_reference":
            continue
        if any(citation not in registry for citation in citations):
            raise SweepError("standing claim cites an unknown capability id")
        if citations and not any(citation in matrix_statuses for citation in citations) \
                and _authors_capability_status(sentence):
            raise SweepError("registry-only capability reference independently authors status")
        if _authors_capability_status(sentence):
            raise SweepError("unauthorized standing location independently authors status")
        if citations:
            continue
        overlapping = [entry for entry in migration_by_path.get(record["path"], [])
                       if entry["sentence_start"] < record["sentence_end"]
                       and record["sentence_start"] < entry["sentence_end"]]
        if not overlapping or any(
                entry["decision"] not in SEALED_NON_CLAIM_DECISIONS
                for entry in overlapping):
            raise SweepError("standing external claim lacks a registered source citation")
    return True


def validate_standing_gate(root, inventory, document, matrix_statuses):
    """Check the current bounded standing surface against its sealed artifact."""
    sealed = inventory.get("standing_discovery") if isinstance(inventory, dict) else None
    validate_standing_discovery(sealed)
    if standing_discovery(root) != sealed:
        raise SweepError("sealed standing discovery is stale")
    return validate_standing_claims(
        inventory, document, capability_registry(root), matrix_statuses)


def capability_registry(root):
    path = root / REGISTRY_PATH
    with path.open("rb") as handle:
        raw = handle.read(MAX_FILE + 1)
    if not raw or len(raw) > MAX_FILE:
        raise SweepError("capability registry is empty or oversized")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as error:
        raise SweepError("capability registry is not UTF-8") from error
    start = text.index("## 4. Capability-id namespace")
    end = text.index("## 5. Metrics", start)
    registry = set()
    for line in text[start:end].splitlines():
        match = re.match(r"\|\s*`(cap\.[A-Za-z0-9_.-]+)`\s*\|", line)
        if match:
            registry.add(match.group(1))
    if len(registry) != 33:
        raise SweepError("frozen capability registry is malformed")
    return registry


def occurrences(root):
    entries = []
    for relative in _tracked_files(root):
        path = root / relative
        try:
            with path.open("rb") as handle:
                raw = handle.read(MAX_FILE + 1)
            if len(raw) > MAX_FILE:
                raise SweepError(f"tracked text candidate is oversized: {relative}")
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            continue
        entries.extend(scan_text(relative, text))
    keys = [entry["key"] for entry in entries]
    if len(keys) != len(set(keys)):
        raise SweepError("duplicate occurrence identity")
    return sorted(entries, key=lambda entry: (
        entry["path"], entry["line"], entry["phrase"], entry["ordinal"]))


def validate_decisions(found, document, registry=None):
    if not isinstance(document, dict) or not {
        "schema_version", "kind", "reviewer", "decisions",
    }.issubset(document) or set(document) - {
        "schema_version", "kind", "reviewer", "decisions", "standing_semantic_decisions",
    } or type(document["schema_version"]) is not int or document["schema_version"] != 1 \
            or document["kind"] != "claim_vocabulary_decisions" \
            or not isinstance(document["reviewer"], str) or not document["reviewer"].strip() \
            or not isinstance(document["decisions"], list):
        raise SweepError("reviewed decisions are malformed")
    found_by_key = {entry["key"]: entry for entry in found}
    if len(found_by_key) != len(found):
        raise SweepError("occurrence identity is duplicated")
    indexed = {}
    for decision in document["decisions"]:
        if not isinstance(decision, dict) or set(decision) != {
            "key", "context_sha256", "snippet", "sentence", "sentence_start", "sentence_end",
            "sentence_sha256", "decision", "rationale", "citations",
        } or decision["decision"] not in DECISIONS \
                or not isinstance(decision["rationale"], str) or not decision["rationale"].strip() \
                or not isinstance(decision["citations"], list) \
                or any(not isinstance(citation, str) or not citation.startswith("cap.")
                       for citation in decision["citations"]) \
                or len(decision["citations"]) != len(set(decision["citations"])) \
                or decision["key"] in indexed:
            raise SweepError("reviewed decision is missing, duplicate, or malformed")
        if decision["decision"] == "citation-present" and not decision["citations"]:
            raise SweepError("citation-present decision has no exact capability id")
        if decision["decision"] != "citation-present" and decision["citations"]:
            raise SweepError("non-claim decision carries ornamental citations")
        if registry is not None and any(citation not in registry
                                        for citation in decision["citations"]):
            raise SweepError("reviewed decision cites an unknown capability id")
        entry = found_by_key.get(decision["key"])
        source_tokens = set() if entry is None else set(entry["citation_tokens"])
        if decision["decision"] == "citation-present" \
                and (not set(decision["citations"]) <= source_tokens
                     or entry["path"].startswith("crates/grax-query/")
                     and (set(decision["citations"]) != source_tokens
                          or entry["match_in_citation"])):
            raise SweepError("reviewed claim citations do not match its source scope")
        indexed[decision["key"]] = decision
    if set(indexed) != {entry["key"] for entry in found}:
        raise SweepError("reviewed decisions are missing, extra, or stale")
    for entry in found:
        decision = indexed[entry["key"]]
        if decision["context_sha256"] != entry["context_sha256"] \
                or decision["snippet"] != entry["snippet"] \
                or any(decision[field] != entry[field] for field in (
                    "sentence", "sentence_start", "sentence_end", "sentence_sha256")):
            raise SweepError("reviewed decision context is stale")
    return document["reviewer"], indexed


def load_decisions(path, found, registry):
    return validate_decisions(found, _bounded_json(path, MAX_DECISIONS_BYTES), registry)


def _bounded_json(path, maximum):
    with path.open("rb") as handle:
        raw = handle.read(maximum + 1)
    if not raw or len(raw) > maximum:
        raise SweepError(f"bounded JSON input is empty or oversized: {path}")
    return json.loads(raw)


def check_inventory(path, current):
    if _bounded_json(path, MAX_STANDING_BYTES) != current:
        raise SweepError("claim inventory is stale")


def inventory(root, decisions_path, matrix_ids):
    found = occurrences(root)
    registry = capability_registry(root)
    decisions_document = _bounded_json(decisions_path, MAX_DECISIONS_BYTES)
    reviewer, decisions = validate_decisions(found, decisions_document, registry)
    merged = []
    for entry in found:
        decision = decisions[entry["key"]]
        merged.append({**entry, "decision": decision["decision"],
                       "rationale": decision["rationale"], "citations": decision["citations"]})
    discovery = standing_discovery(root)
    validate_standing_semantics(discovery, decisions_document, registry, matrix_ids)
    return {"schema_version": 1, "kind": "claim_vocabulary_inventory",
            "reviewer": reviewer, "entries": merged,
            "standing_discovery": discovery}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--decisions", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--matrix-ids", required=True,
                        help="comma-separated IDs from production_capability_matrix()")
    parser.add_argument("--matrix-statuses", required=True,
                        help="JSON id-to-status projection from production_capability_matrix()")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--standing-check", action="store_true")
    args = parser.parse_args()
    try:
        matrix_ids = {item for item in args.matrix_ids.split(",") if item}
        if not matrix_ids:
            raise SweepError("live capability matrix ID set is empty")
        if len(args.matrix_statuses.encode()) > MAX_MATRIX_STATUSES_BYTES:
            raise SweepError("live capability matrix status projection is oversized")
        matrix_statuses = _matrix_status_projection(
            json.loads(args.matrix_statuses), matrix_ids)
        if args.standing_check:
            inventory_document = _bounded_json(args.out, MAX_STANDING_BYTES)
            decisions_document = _bounded_json(args.decisions, MAX_DECISIONS_BYTES)
            validate_standing_gate(
                args.root.resolve(), inventory_document, decisions_document, matrix_statuses)
            return 0
        current = inventory(args.root.resolve(), args.decisions, matrix_ids)
        validate_standing_claims(
            current, _bounded_json(args.decisions, MAX_DECISIONS_BYTES),
            capability_registry(args.root.resolve()), matrix_statuses)
        if args.check:
            check_inventory(args.out, current)
        else:
            args.out.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n")
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"claim vocabulary sweep failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
