#!/usr/bin/env python3
"""Style checks for folders, prefixes, names, comments, file headers, item order and golden layouts.
EXTERNAL_NAMES, SMALL_DOMAINS, ORDER_EXCEPTIONS and the HEADER_* tables hold the reviewed exceptions."""
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0
import argparse
import bisect
import hashlib
import io
import json
import keyword
import os
import re
import subprocess
import sys
import tokenize

SKIP_PARTS = frozenset(
    {"target", "vendor", "node_modules", ".git", ".github", ".cargo", ".config", ".claude"}
)
ASSET_PARTS = frozenset({"fixtures", "snapshots", "testdata"})
LICENSE_MARKS = ("spdx-license-identifier", "copyright", "licensed under", "license")
STRUCT_NAMES = frozenset({"bin", "benches", "examples"})
GENERIC_PREFIXES = frozenset({("get",), ("set",), ("test",), ("tests",)})
EXTERNAL_NAMES = {}
SMALL_DOMAINS = {
    "frontends/api-core/src/https": "grouped shared-prefix domain",
    "frontends/api-core/src/metadata": "grouped shared-prefix domain",
    "frontends/api-core/src/routes": "coherent ownership scope",
    "frontends/api-access/src/routes/access/credentials": "grouped shared-prefix domain",
    "frontends/api-access/src/routes/access/users": "grouped shared-prefix domain",
    "frontends/api-access/src/routes/device/folders": "grouped shared-prefix domain",
    "frontends/api-work/src/routes/execution/job": "grouped shared-prefix domain",
    "frontends/api-storage/src/routes/placement": "grouped shared-prefix domain",
    "frontends/api-metadata/src/routes/repository": "grouped shared-prefix domain",
    "frontends/api-work/src/routes/shares": "coherent ownership scope",
    "frontends/api-storage/src/routes/storage/abe": "grouped shared-prefix domain",
    "frontends/api-storage/src/routes/storage/bucket": "grouped shared-prefix domain",
    "frontends/api-storage/src/routes/sync": "grouped shared-prefix domain",
    "frontends/api-core/src/server": "grouped shared-prefix domain",
    "frontends/api-core/src/tests": "coherent ownership scope",
    "apps/doctor/src/explorer": "grouped shared-prefix domain",
    "apps/doctor/src/repair": "grouped shared-prefix domain",
    "apps/node/src/compute_setup": "coherent ownership scope",
    "runtime/blob/src/blob/pithos": "grouped shared-prefix domain",
    "runtime/compute/src/executor/apptainer": "grouped shared-prefix domain",
    "runtime/compute/src/executor/docker": "grouped shared-prefix domain",
    "runtime/compute/src/executor/kubernetes": "grouped shared-prefix domain",
    "runtime/compute/src/session": "grouped shared-prefix domain",
    "domain/core/src/compute": "grouped shared-prefix domain",
    "domain/core/src/metadata": "grouped shared-prefix domain",
    "domain/core/src/node": "grouped shared-prefix domain",
    "domain/core/src/structs/identity": "identity record scope; hoisting recreates identity_*",
    "domain/core/src/structs/identity/user": "grouped shared-prefix domain",
    "domain/core/src/structs/placement/policy": "grouped shared-prefix domain",
    "domain/core/src/structs/storage/data": "grouped shared-prefix domain",
    "domain/core/src/structured_id": "grouped shared-prefix domain",
    "domain/core/src/user": "grouped shared-prefix domain",
    "runtime/runner/src/jobs": "coherent ownership scope",
    "domain/ops-work/src/assistant": "coherent ownership scope",
    "domain/ops-data/src/blob/migration": "grouped shared-prefix domain",
    "domain/ops-data/src/blob/rewrite": "grouped shared-prefix domain",
    "domain/ops-work/src/harvest": "harvest operation scope; hoisting recreates harvest_*",
    "domain/ops-work/src/harvest/oai_pmh": "grouped shared-prefix domain",
    "domain/ops-work/src/jobs/lifecycle/admit": "grouped shared-prefix domain",
    "domain/ops-work/src/jobs/lifecycle/outbox": "grouped shared-prefix domain",
    "domain/ops-work/src/jobs/export": "grouped shared-prefix domain",
    "domain/ops-work/src/jobs/lifecycle/witness": "grouped shared-prefix domain",
    "domain/ops-work/src/jobs/staging": "grouped shared-prefix domain",
    "domain/ops-work/src/jobs/store": "coherent ownership scope",
    "domain/ops-work/src/jobs/submit": "grouped shared-prefix domain",
    "domain/ops-data/src/metadata/provenance": "grouped shared-prefix domain",
    "domain/ops-data/src/metadata/api/links": "grouped shared-prefix domain",
    "domain/ops-data/src/metadata/forward": "grouped shared-prefix domain",
    "domain/ops-data/src/metadata/profile": "grouped shared-prefix domain",
    "domain/ops-work/src/notifications/email": "grouped shared-prefix domain",
    "domain/ops-work/src/notifications/webhook": "grouped shared-prefix domain",
    "domain/ops-identity/src/placement": "coherent ownership scope",
    "domain/ops-work/src/plugins": "coherent ownership scope",
    "domain/ops-work/src/plugins/copy": "grouped shared-prefix domain",
    "domain/ops-work/src/plugins/host": "grouped shared-prefix domain",
    "domain/ops-work/src/plugins/work": "grouped shared-prefix domain",
    "domain/ops-work/src/relay/tool": "grouped shared-prefix domain",
    "domain/ops-data/src/replication/incoming": "grouped shared-prefix domain",
    "domain/ops-data/src/s3": "coherent ownership scope",
    "domain/ops-data/src/s3/object/member": "grouped shared-prefix domain",
    "domain/ops-identity/src/shard/restore": "grouped shared-prefix domain",
    "domain/ops-identity/src/sync/outbox": "grouped shared-prefix domain",
    "domain/ops-data/src/transfer/release": "grouped shared-prefix domain",
    "domain/ops-data/src/s3/bucket/rotate": "grouped shared-prefix domain",
    "domain/ops-data/src/s3/imports": "grouped shared-prefix domain",
    "domain/ops-data/src/transfer/copy/sealed": "grouped shared-prefix domain",
    "domain/ops-data/src/s3/object/delete": "grouped shared-prefix domain",
    "domain/ops-data/src/s3/object/put": "grouped shared-prefix domain",
    "domain/ops-data/src/s3/object/source": "grouped shared-prefix domain",
    "domain/ops-data/src/s3/policy": "coherent ownership scope",
    "domain/ops-identity/src/session": "coherent ownership scope",
    "domain/ops-identity/src/shard": "coherent ownership scope",
    "domain/ops-data/src/staging/page": "grouped shared-prefix domain",
    "domain/ops-identity/src/users/service_account": "grouped shared-prefix domain",
    "domain/ops-identity/src/users/vault": "grouped shared-prefix domain",
}
FOLDER_MIN = 5
TERM_MAX = 3
COMMENT_MAX = 3
HEADER_MAX = 2
HEADER_NOTICES = (
    "Copyright (c) 2026 The Aruna Contributors",
    "SPDX-License-Identifier: MIT or Apache-2.0",
)
HEADER_SKIP = frozenset({"target", "vendor", "node_modules", ".git", ".claude"})
HEADER_HASH_NAMES = frozenset({".dockerignore", ".gitignore", "Dockerfile", "justfile"})
HEADER_HASH_SUFFIXES = (".env", ".example", ".sh", ".toml", ".ttl", ".yaml", ".yml")
HEADER_EXCEPTIONS = {
    "CODE_OF_CONDUCT.md": "Contributor Covenant text with its own attribution",
    "Cargo.lock": "generated lockfile; Cargo rewrites it",
    "frontends/api-mcp/src/mcp/dataset_authoring.md": "resource text served verbatim to MCP clients",
    "frontends/api-mcp/src/mcp/metadata_profiles.md": "resource text served verbatim to MCP clients",
    "runtime/blob/tests/fixtures/apache_pre.html": "copied index page; the parser test needs its bytes",
    "runtime/blob/tests/fixtures/apache_table.html": "copied index page; the parser test needs its bytes",
    "runtime/blob/tests/fixtures/autoindex_nginx.html": "copied index page; the parser test needs its bytes",
    "runtime/blob/tests/fixtures/non_index.html": "copied page; the rejection test needs its bytes",
    "domain/ops-work/tests/fixtures/ELN_README.md": "copied fixture; its bytes must stay unchanged",
    "apps/applet-builder/starter/.gitignore": "scaffold copied into each applet's own source; no Aruna copyright",
    "apps/applet-builder/starter/APPLET_GUIDE.md": "scaffold copied into each applet's own source; no Aruna copyright",
    "apps/applet-builder/starter/THIRD_PARTY.md": "scaffold copied into each applet's own source; no Aruna copyright",
}

# Folders whose files carry no repository header, each with its reason.
HEADER_FOLDERS = {
    "plugins/templates": "scaffold copied into plugin authors' own projects; no Aruna copyright",
}

# Files that keep a different top-level item order, each with its reason.
ORDER_EXCEPTIONS = {
    "domain/kpabe/src/adversarial.rs": "test-only module included under #[cfg(test)] in lib.rs",
    "domain/ops-data/src/metadata/queue_calls.rs": "test-only module included under #[cfg(test)] in materialization_queue.rs",
}

# The golden layout file keeps the SHA-256 digest recorded for it in LAYOUT_DIGESTS. Until the
# first beta the file may be written again; a changed digest is an explicit edit a reviewer sees.
LAYOUT_FOLDER = "domain/core/tests/layouts"
LAYOUT_DIGESTS = "scripts/dev/layout_digests.json"
LAYOUT_NAME_RE = re.compile(r"[1-9][0-9]*\.json")

OVERVIEW_MAX = 80
ITEM_MODIFIERS = frozenset({"default", "unsafe", "async", "extern", "const"})
TYPE_ITEMS = frozenset({"struct", "enum", "union"})
MAIN_PRELUDE = frozenset({"use", "mod", "macro_rules", "const", "static", "type"})
CONSTRUCTOR_TERMS = frozenset({"new", "with", "from", "for", "open", "build", "default"})
TEST_ITEM_RE = re.compile(r"#\[(?:cfg\((?:all\()?test\b|(?:\w+::)*test\b|rstest\b)")

WORD_RE = re.compile(r"[A-Z]+(?=[A-Z][a-z])|[A-Z]?[a-z]+|[A-Z]+|[0-9]+")
CHAR_RE = re.compile(r"'(?:\\.|\\u\{[0-9A-Fa-f_]+\}|[^'\\])'")
SCAN_RE = re.compile(r"//|/\*|\"|'|[A-Za-z_]|[()[\]{}]")
IDENT_RE = re.compile(r"[A-Za-z_]\w*")
BLANK_RE = re.compile(r"[^\n]")
TEST_ATTR_RE = re.compile(r"\b(?:test|rstest)\b")
MARK_RE = re.compile(r"^\s*(///|//!|/\*+|//|\*+/|\*)\s?")
PREFIXES = ("b", "c", "r", "br", "rb", "cr")
DECL_KEYWORDS = frozenset(
    {"fn", "struct", "enum", "trait", "type", "mod", "const", "static", "union", "macro_rules"}
)
PATTERN_SKIP = frozenset(
    {"mut", "ref", "self", "crate", "super", "dyn", "impl", "const", "in", "move", "as", "true", "false"}
)
CLOSURE_PUNCT = frozenset("=([{,;:&?>")
CLOSURE_WORDS = frozenset({"move", "async", "return"})
TYPE_KEYWORDS = frozenset({"struct", "enum", "trait", "type", "union"})
RESTATE_KEYWORDS = frozenset({"fn", "struct", "enum", "trait", "type", "union", "mod"})
PAIR_OPEN = {"(": ")", "[": "]", "{": "}"}


def string_prefix(text, start, end):
    return end - start <= 2 and text[start:end].lower() in PREFIXES and text[end : end + 1] in ('"', "#")


def split_terms(name):
    # Underscores and CamelCase boundaries split terms; an acronym counts once.
    terms = []
    for part in name.split("_"):
        terms.extend(WORD_RE.findall(part))
    merged = []
    for term in terms:
        if merged:
            prev, low = merged[-1].lower(), term.lower()
            if (prev == "ro" and low == "crate") or (prev.isalpha() and low.isdigit()):
                merged[-1] = merged[-1] + term
                continue
        merged.append(term)
    return merged


def scan_block(text, start):
    depth, i, n = 1, start + 2, len(text)
    while i < n:
        if text.startswith("/*", i):
            depth, i = depth + 1, i + 2
        elif text.startswith("*/", i):
            depth, i = depth - 1, i + 2
            if depth == 0:
                return i
        else:
            i += 1
    return n


def string_end(text, start):
    i, n, prefix = start, len(text), ""
    while i < n and text[i] in "rbcu":
        prefix, i = prefix + text[i], i + 1
    if "r" in prefix:
        hashes = 0
        while i < n and text[i] == "#":
            hashes, i = hashes + 1, i + 1
        if i >= n or text[i] != '"':
            return None
        close = '"' + "#" * hashes
        end = text.find(close, i + 1)
        return n if end < 0 else end + len(close)
    if i >= n or text[i] != '"':
        return None
    i += 1
    while i < n:
        if text[i] == "\\":
            i += 2
        elif text[i] == '"':
            return i + 1
        else:
            i += 1
    return n


def record_comment(text, start, end, comments):
    block = text.startswith("/*", start)
    body = text[start + 2 : max(start + 2, end - 2)] if block else text[start + 2 : end]
    comments.append({"kind": "block" if block else "line", "start": start, "end": end, "body": body})


def balanced_end(text, start, open_ch, close_ch, comments=None):
    depth, i, n = 0, start, len(text)
    while i < n:
        match = SCAN_RE.search(text, i)
        if not match:
            return n
        i = match.start()
        ch = text[i]
        if ch in "()[]{}":
            if ch == open_ch:
                depth += 1
            elif ch == close_ch:
                depth -= 1
                if depth == 0:
                    return i + 1
            i += 1
            continue
        if text.startswith("//", i):
            end = text.find("\n", i)
            end = n if end < 0 else end
            if comments is not None:
                record_comment(text, i, end, comments)
            i = end
        elif text.startswith("/*", i):
            end = scan_block(text, i)
            if comments is not None:
                record_comment(text, i, end, comments)
            i = end
        elif ch == '"':
            i = string_end(text, i)
        elif ch == "'":
            match = CHAR_RE.match(text, i)
            i = match.end() if match else i + 1
        else:
            end = IDENT_RE.match(text, i).end()
            if string_prefix(text, i, end):
                skip = string_end(text, i)
                i = skip if skip is not None else end
            else:
                i = end
    return n


def macro_body_start(text, start):
    i, n = start, len(text)
    while i < n and text[i] in " \t\r\n":
        i += 1
    if text[i : i + 1] != "!":
        return None
    i += 1
    while i < n and text[i] in " \t\r\n":
        i += 1
    named = IDENT_RE.match(text, i)
    if not named:
        return None
    name_end = named.end()
    j = name_end
    while j < n and text[j] in " \t\r\n":
        j += 1
    if text[j : j + 1] not in "([{":
        return None
    return named.group(0), named.start(), name_end, j


def mask_source(text):
    """Return (masked, comments, attrs, tokens); strings, chars, comments and
    attributes are blanked, macro_rules bodies are skipped after their name, other
    macro token trees keep their tokens so handwritten declarations are seen."""
    n = len(text)
    masked = list(text)
    comments, attrs, tokens = [], [], []

    def blank(start, end):
        masked[start:end] = BLANK_RE.sub(" ", text[start:end])

    i = 0
    while i < n:
        ch = text[i]
        if ch in " \t\r\n":
            i += 1
        elif text.startswith("//", i):
            end = text.find("\n", i)
            end = n if end < 0 else end
            record_comment(text, i, end, comments)
            blank(i, end)
            i = end
        elif text.startswith("/*", i):
            end = scan_block(text, i)
            record_comment(text, i, end, comments)
            blank(i, end)
            i = end
        elif ch == '"':
            end = string_end(text, i)
            blank(i, end)
            i = end
        elif ch == "'":
            match = CHAR_RE.match(text, i)
            if match:
                end = match.end()
            else:
                end = i + 1
                while end < n and (text[end].isalnum() or text[end] == "_"):
                    end += 1
            blank(i, end)
            i = end
        elif ch == "#" and (
            text[i + 1 : i + 2] == "[" or (text[i + 1 : i + 2] == "!" and text[i + 2 : i + 3] == "[")
        ):
            start = i + 1 if text[i + 1 : i + 2] == "[" else i + 2
            end = balanced_end(text, start, "[", "]", comments)
            attrs.append({"start": i, "end": end, "body": text[i:end]})
            blank(i, end)
            i = end
        elif ch.isalpha() or ch == "_":
            j = IDENT_RE.match(text, i).end()
            if string_prefix(text, i, j):
                end = string_end(text, i)
                if end is not None:
                    blank(i, end)
                    i = end
                    continue
            if text[i:j] == "macro_rules":
                info = macro_body_start(text, j)
                if info is not None:
                    name, name_start, name_end, d = info
                    tokens.append(("ident", text[i:j], i, j))
                    tokens.append(("ident", name, name_start, name_end))
                    end = balanced_end(text, d, text[d], PAIR_OPEN[text[d]], comments)
                    blank(i, end)
                    i = end
                    continue
            tokens.append(("ident", text[i:j], i, j))
            i = j
        else:
            tokens.append(("punct", ch, i, i + 1))
            i += 1
    return "".join(masked), comments, attrs, tokens


def matching_punct(tokens, open_index):
    depth = 0
    for index in range(open_index, len(tokens)):
        if tokens[index][0] == "punct":
            if tokens[index][1] in PAIR_OPEN:
                depth += 1
            elif tokens[index][1] in ")]}":
                depth -= 1
                if depth == 0:
                    return index
    return len(tokens) - 1


def member_fields(tokens, open_index):
    close = matching_punct(tokens, open_index)
    depth, members = 0, []
    for index in range(open_index + 1, close):
        kind, word, start, _end = tokens[index]
        if kind == "punct":
            if word in PAIR_OPEN:
                depth += 1
            elif word in ")]}":
                depth -= 1
            continue
        if depth != 0 or index + 1 >= len(tokens):
            continue
        nxt = tokens[index + 1]
        prev = tokens[index - 1]
        if nxt[0] != "punct" or nxt[1] != ":" or prev[1] == ":":
            continue
        if index + 2 < len(tokens) and tokens[index + 2][0] == "punct" and tokens[index + 2][1] == ":":
            continue
        members.append((word, start))
    return members


def member_variants(tokens, open_index):
    close = matching_punct(tokens, open_index)
    depth, expect, members = 0, True, []
    index = open_index + 1
    while index < close:
        kind, word, start, _end = tokens[index]
        if kind == "punct":
            if word in PAIR_OPEN:
                if word == "{" and depth == 0 and not expect:
                    members.extend(("field", name, offset) for name, offset in member_fields(tokens, index))
                    index = matching_punct(tokens, index) + 1
                    continue
                depth += 1
            elif word in ")]}":
                depth -= 1
            elif word == "," and depth == 0:
                expect = True
            index += 1
            continue
        if depth == 0 and expect:
            members.append(("variant", word, start))
            expect = False
        index += 1
    return members


def find_body(tokens, start):
    depth = 0
    for index in range(start, len(tokens)):
        kind, word, _start, _end = tokens[index]
        if kind != "punct":
            continue
        if word in "([":
            depth += 1
        elif word in ")]":
            depth = max(0, depth - 1)
        elif word == "<":
            depth += 1
        elif word == ">" and depth > 0 and tokens[index - 1][1] != "-":
            depth -= 1
        elif depth == 0 and word in "{;":
            return index if word == "{" else None
    return None


def param_open(tokens, start):
    angle = 0
    for index in range(start, len(tokens)):
        kind, word, _start, _end = tokens[index]
        if kind != "punct":
            continue
        if word == "<":
            angle += 1
        elif word == ">" and angle > 0 and tokens[index - 1][1] != "-":
            angle -= 1
        elif angle == 0 and word == "(":
            return index
        elif angle == 0 and word in ")]};{":
            return None
    return None


def pattern_names(tokens, start, stop):
    names = []
    for index in range(start, stop):
        kind, word, offset, _end = tokens[index]
        if kind != "ident" or word in PATTERN_SKIP:
            continue
        prev = tokens[index - 1] if index else None
        nxt = tokens[index + 1] if index + 1 < len(tokens) else None
        if nxt and index + 1 < stop and nxt[1] == ":":
            continue
        if prev and prev[1] == ":" and index - 2 >= 0 and tokens[index - 2][1] == ":":
            continue
        stripped = word.lstrip("_")
        if not stripped or stripped[0].isupper():
            continue
        names.append((word, offset))
    return names


def segment_names(tokens, start, stop):
    names = []
    depth, angle = 0, 0
    in_pattern, seg_start = True, start
    for index in range(start, stop):
        kind, word, _start, _end = tokens[index]
        if kind != "punct":
            continue
        if word in PAIR_OPEN:
            depth += 1
        elif word in ")]}":
            depth -= 1
        elif word == "<":
            angle += 1
        elif word == ">" and angle > 0 and tokens[index - 1][1] != "-":
            angle -= 1
        elif depth == 0 and angle == 0 and word in ",:=":
            if in_pattern:
                names.extend(pattern_names(tokens, seg_start, index))
            in_pattern = word == ","
            seg_start = index + 1
    if in_pattern:
        names.extend(pattern_names(tokens, seg_start, stop))
    return names


def param_names(tokens, open_index):
    return segment_names(tokens, open_index + 1, matching_punct(tokens, open_index))


def pattern_join(tokens, start, stop_words):
    depth = 0
    for index in range(start, len(tokens)):
        kind, word, _start, _end = tokens[index]
        if kind == "punct":
            if word in PAIR_OPEN:
                depth += 1
            elif word in ")]}":
                if depth == 0:
                    return None
                depth -= 1
        elif depth == 0 and word in stop_words:
            return index
    return None


def match_names(tokens, open_index):
    close = matching_punct(tokens, open_index)
    names = []
    depth = 0
    seg_start = open_index + 1
    guard = None
    after_arrow = False
    for index in range(open_index + 1, close):
        kind, word, _start, _end = tokens[index]
        if kind == "punct":
            if word in PAIR_OPEN:
                depth += 1
            elif word in ")]}":
                depth -= 1
                if depth == 0 and word == "}" and after_arrow:
                    seg_start, guard, after_arrow = index + 1, None, False
            elif depth == 0 and word == "=" and index + 1 < close and tokens[index + 1][1] == ">":
                stop = guard if guard is not None else index
                names.extend(pattern_names(tokens, seg_start, stop))
                after_arrow = True
            elif depth == 0 and word == ",":
                seg_start, guard, after_arrow = index + 1, None, False
        elif depth == 0 and not after_arrow and word == "if" and guard is None:
            guard = index
    return names


def closure_start(tokens, index, closes):
    if index == 0:
        return True
    kind, word, _start, _end = tokens[index - 1]
    if kind == "punct":
        if word in CLOSURE_PUNCT:
            return True
        if word == "|":
            return index - 1 in closes
        return False
    return word in CLOSURE_WORDS


def closure_end(tokens, start):
    depth = 0
    for index in range(start + 1, len(tokens)):
        kind, word, _start, _end = tokens[index]
        if kind != "punct":
            continue
        if word in PAIR_OPEN:
            depth += 1
        elif word in ")]}":
            if depth == 0:
                return None
            depth -= 1
        elif depth == 0 and word == "|":
            return index
        elif depth == 0 and word in ";{":
            return None
        elif depth == 0 and word == "=" and index + 1 < len(tokens) and tokens[index + 1][1] == ">":
            return None
    return None


def local_names(tokens, index):
    names = []
    depth = 0
    seg_start = index + 1
    for position in range(index + 1, len(tokens)):
        kind, word, _start, _end = tokens[position]
        if kind != "punct":
            continue
        if word in PAIR_OPEN:
            depth += 1
        elif word in ")]}":
            if depth == 0:
                break
            depth -= 1
        elif depth == 0 and word in ":;=":
            names.extend(pattern_names(tokens, seg_start, position))
            return names
    return names


def iter_declarations(tokens, masked, attrs):
    total = len(tokens)
    closure_closes = set()
    for index in range(total):
        kind, word, start, _end = tokens[index]
        if kind == "punct" and word == "|":
            if closure_start(tokens, index, closure_closes):
                close = closure_end(tokens, index)
                if close is not None:
                    closure_closes.add(close)
                    for name, offset in segment_names(tokens, index + 1, close):
                        yield ("closure", name, "closure param", offset)
            continue
        if kind != "ident":
            continue
        if word == "let":
            for name, offset in local_names(tokens, index):
                yield ("let", name, "let", offset)
            continue
        if word == "for":
            nxt = tokens[index + 1] if index + 1 < total else None
            if nxt is None or nxt[0] != "punct" or nxt[1] != "<":
                stop = pattern_join(tokens, index + 1, ("in",))
                if stop is not None:
                    for name, offset in pattern_names(tokens, index + 1, stop):
                        yield ("for", name, "for", offset)
            continue
        if word == "match":
            open_index = find_body(tokens, index + 1)
            if open_index is not None:
                for name, offset in match_names(tokens, open_index):
                    yield ("match", name, "match arm", offset)
            continue
        if word not in DECL_KEYWORDS:
            continue
        nxt = tokens[index + 1] if index + 1 < total else None
        if word == "const" and nxt and nxt[0] == "ident" and nxt[1] == "fn":
            continue
        if word == "static":
            offset = index + 1
            while offset < total and tokens[offset][0] == "ident" and tokens[offset][1] in ("mut", "ref"):
                offset += 1
            nxt = tokens[offset] if offset < total else None
        if not nxt or nxt[0] != "ident":
            continue
        name, name_start = nxt[1], nxt[2]
        if word == "fn":
            chain = attrs_before(attrs, start, masked)
            category = "testfn" if any(TEST_ATTR_RE.search(attr["body"]) for attr in chain) else "fn"
            open_index = param_open(tokens, index + 2)
            if open_index is not None:
                for param_name, offset in param_names(tokens, open_index):
                    yield ("param", param_name, "param", offset)
        elif word in TYPE_KEYWORDS:
            category = "type"
            body = find_body(tokens, index + 2)
            if body is not None and tokens[body][1] == "{" and word in ("struct", "enum"):
                if word == "struct":
                    for member, offset in member_fields(tokens, body):
                        yield ("field", member, "field", offset)
                else:
                    for member_kind, member, offset in member_variants(tokens, body):
                        yield (member_kind, member, member_kind, offset)
        elif word == "mod":
            category = "mod"
        elif word == "macro_rules":
            category = "macro"
        else:
            category = "const"
        yield (category, name, word, name_start)


def top_items(tokens, masked, attrs, lo=0, hi=None):
    """Yield one record per item between tokens lo and hi at one brace depth.
    A record holds kind, name, visibility, attributes, offsets, token span and impl parts."""
    hi = len(tokens) if hi is None else hi
    index = lo
    while index < hi:
        first = index
        vis = "private"
        if tokens[index][:2] == ("ident", "pub"):
            vis, index = "pub", index + 1
            if index < hi and tokens[index][1] == "(":
                close = matching_punct(tokens, index)
                vis = "pub(" + " ".join(token[1] for token in tokens[index + 1 : close]) + ")"
                index = close + 1
        while index + 1 < hi and tokens[index][1] in ITEM_MODIFIERS and tokens[index + 1][0] == "ident":
            following = tokens[index + 1][1]
            if (tokens[index][1], following) == ("extern", "crate"):
                break
            if tokens[index][1] == "const" and following not in ("fn", "unsafe", "async", "extern"):
                break
            index += 1
        if index >= hi:
            break
        kind, word, _start, _end = tokens[index]
        nxt = tokens[index + 1][1] if index + 1 < hi else ""
        record = {"kind": word, "name": "", "vis": vis, "key": index, "trait": None, "target": None}
        if kind != "ident":
            stop = item_stop(tokens, index, hi, ";")
            record["kind"] = "other"
        elif word == "use" or (word == "extern" and nxt == "crate"):
            stop = item_stop(tokens, index, hi, ";")
            record["kind"] = "use"
        elif word in ("mod", "fn", "struct", "enum", "union", "trait", "impl", "extern"):
            body = item_stop(tokens, index + 1, hi, "{;")
            stop = matching_punct(tokens, body) if tokens[body][1] == "{" else body
            named = index + 1 < hi and tokens[index + 1][0] == "ident"
            record.update(name=nxt if named else "", body=body, inline=tokens[body][1] == "{")
            if word == "impl":
                trait, target = impl_parts(tokens, index, body)
                header = " ".join(masked[tokens[index][2] : tokens[body][2]].split())
                members = list(top_items(tokens, masked, attrs, body + 1, stop))
                record.update(name=target, trait=trait, target=target, header=header, members=members)
        elif word in ("type", "const", "static"):
            stop = item_stop(tokens, index, hi, ";")
            names = [token[1] for token in tokens[index + 1 : stop] if token[1] not in ("mut", "ref")]
            record["name"] = names[0] if names else ""
        elif word == "macro_rules":
            stop = min(index + 1, hi - 1)
            if stop + 1 < hi and tokens[stop + 1][1] == ";":
                stop += 1
            record["name"] = nxt
        else:
            stop = macro_stop(tokens, index, hi)
            record.update(kind="macro" if stop is not None else "other", name=word)
            if stop is None:
                stop = item_stop(tokens, index, hi, ";")
        stop = max(stop, index)
        chain = [attr for attr in attrs_before(attrs, tokens[first][2], masked) if attr["body"][:2] != "#!"]
        bodies = [re.sub(r"\s+", "", attr["body"]) for attr in reversed(chain)]
        record.update(
            attrs=bodies,
            test=any(TEST_ITEM_RE.match(body) for body in bodies),
            offset=tokens[first][2],
            start=min([tokens[first][2]] + [attr["start"] for attr in chain]),
            end=tokens[stop][3],
        )
        yield record
        index = stop + 1


def item_stop(tokens, start, hi, stops):
    """Index of the first punct in stops at bracket depth zero, or the last token of the range."""
    depth = 0
    for index in range(start, hi):
        kind, word, _start, _end = tokens[index]
        if kind != "punct":
            continue
        if depth == 0 and word in stops:
            return index
        if word in PAIR_OPEN:
            depth += 1
        elif word in ")]}":
            if depth == 0:
                return max(start, index - 1)
            depth -= 1
    return hi - 1


def macro_stop(tokens, index, hi):
    """Last token index of a macro call item such as `path::name! { ... }`, or None."""
    while index + 3 < hi and tokens[index + 1][1] == ":" and tokens[index + 2][1] == ":":
        index += 3
    if index + 2 >= hi or tokens[index + 1][1] != "!":
        return None
    opener = index + 2
    if tokens[opener][0] == "ident" and opener + 1 < hi:
        opener += 1
    if tokens[opener][1] not in PAIR_OPEN:
        return None
    close = matching_punct(tokens, opener)
    if tokens[opener][1] != "{" and close + 1 < hi and tokens[close + 1][1] == ";":
        close += 1
    return close


def impl_parts(tokens, start, body):
    """(trait, target) names of the impl whose keyword is at start; trait is None when inherent."""
    index = start + 1
    if index < body and tokens[index][1] == "<":
        depth = 0
        while index < body:
            word = tokens[index][1]
            if word == "<":
                depth += 1
            elif word == ">" and tokens[index - 1][1] != "-":
                depth -= 1
                if depth == 0:
                    break
            index += 1
        index += 1
    depth, split, cut = 0, None, body
    for position in range(index, body):
        kind, word, _start, _end = tokens[position]
        if kind == "punct":
            if word in "<([":
                depth += 1
            elif word in ")]" or (word == ">" and tokens[position - 1][1] != "-"):
                depth -= 1
        elif depth == 0 and word == "where":
            cut = position
            break
        elif depth == 0 and word == "for" and split is None and tokens[position + 1][1] != "<":
            split = position
    if split is None:
        return None, last_name(tokens, index, cut)
    return last_name(tokens, index, split), last_name(tokens, split + 1, cut)


def last_name(tokens, start, stop):
    """The last path segment of a type at angle depth zero, such as `Foo` in `a::Foo<T>`."""
    depth, name = 0, None
    for index in range(start, stop):
        kind, word, _start, _end = tokens[index]
        if kind == "punct":
            if word == "<" and depth == 0 and name:
                return name
            if word in "<([":
                depth += 1
            elif word in ")]" or (word == ">" and tokens[index - 1][1] != "-"):
                depth -= 1
        elif depth == 0 and word not in PATTERN_SKIP:
            name = word
    return name


def read_source(path):
    with open(path, "r", encoding="utf-8", errors="replace") as handle:
        return handle.read()


def iter_rust_files(root):
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in SKIP_PARTS]
        for name in sorted(filenames):
            if name.endswith(".rs"):
                yield os.path.join(dirpath, name)


def src_roots(root):
    for base, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in SKIP_PARTS]
        if "Cargo.toml" in filenames:
            src = os.path.join(base, "src")
            if os.path.isdir(src):
                yield src


def direct_files(files):
    return [f for f in files if not f.startswith(".") and f != "mod.rs"]


def direct_stems(files):
    return [f[:-3] for f in direct_files(files) if f.endswith(".rs")]


def shared_prefix(stems):
    counts = {}
    for stem in stems:
        terms = split_terms(stem)
        for size in range(1, len(terms) + 1):
            prefix = tuple(terms[:size])
            counts[prefix] = counts.get(prefix, 0) + 1
    best, best_count = None, 0
    for prefix, count in counts.items():
        if count < 3 or prefix in GENERIC_PREFIXES:
            continue
        if best is None or len(prefix) > len(best):
            best, best_count = prefix, count
    return (best, best_count) if best else None


def prefix_findings(rel, dirpath, files):
    stems = direct_stems(files)
    found = shared_prefix(stems)
    if found is None:
        return
    prefix, count = found
    text = "_".join(prefix)
    if tuple(split_terms(os.path.basename(dirpath))) == prefix:
        continuing = 0
        for stem in stems:
            terms = split_terms(stem)
            if tuple(terms[: len(prefix)]) == prefix and len(terms) > len(prefix):
                continuing += 1
        if continuing >= 3:
            yield ("prefix", rel, 0, f"{continuing} children repeat prefix '{text}'; drop it from their names")
        return
    yield ("prefix", rel, 0, f"{count} siblings share prefix '{text}'; group them into '{text}/'")


def check_folders(root):
    seen = set()
    for src in src_roots(root):
        pkg = os.path.dirname(src)
        for dirpath, dirs, files in os.walk(src):
            dirs[:] = [d for d in dirs if d not in SKIP_PARTS]
            rel = os.path.relpath(dirpath, root)
            if os.path.basename(dirpath) in STRUCT_NAMES and os.path.dirname(dirpath) == src:
                dirs[:] = []
                continue
            if os.path.basename(dirpath) == "tests" and os.path.dirname(dirpath) == pkg:
                dirs[:] = []
                continue
            if (
                os.path.basename(dirpath) in ASSET_PARTS
                and rel not in SMALL_DOMAINS
                and not any(f.endswith(".rs") for f in files)
            ):
                dirs[:] = []
                continue
            yield from prefix_findings(rel, dirpath, files)
            if dirpath == src:
                continue
            real = direct_files(files)
            if (
                os.path.basename(dirpath) == "tests"
                and os.path.dirname(dirpath) == src
                and "mod.rs" in files
                and len(real) >= 2
            ):
                seen.add(rel)
                continue
            if not real and not any(f.endswith(".rs") for f in files):
                continue
            if rel in SMALL_DOMAINS:
                seen.add(rel)
                if len(real) >= 2:
                    continue
                yield ("folder", rel, 0, f"{len(real)} of {FOLDER_MIN} direct files besides mod.rs; the SMALL_DOMAINS entry no longer qualifies")
                continue
            if len(real) < FOLDER_MIN:
                yield ("folder", rel, 0, f"{len(real)} of {FOLDER_MIN} direct files besides mod.rs")
    for rel in sorted(set(SMALL_DOMAINS) - seen):
        yield ("folder", rel, 0, "SMALL_DOMAINS entry does not exist; remove it")


def decl_terms(name):
    return len(split_terms(name))


def attrs_before(attrs, offset, masked):
    chain = []
    for attr in reversed(attrs):
        if attr["end"] > offset:
            continue
        gap = offset if not chain else chain[-1]["start"]
        if masked[attr["end"] : gap].strip():
            break
        chain.append(attr)
    return chain


PATH_ATTR_RE = re.compile(r'\bpath\s*=\s*"([^"]+)"')
INCLUDE_RE = re.compile(r'\binclude!\s*\(\s*"([^"]+)"\s*\)')


def crate_roots(src):
    roots = []
    for name in ("lib.rs", "main.rs"):
        candidate = os.path.join(src, name)
        if os.path.isfile(candidate):
            roots.append(candidate)
    bin_dir = os.path.join(src, "bin")
    if os.path.isdir(bin_dir):
        for entry in sorted(os.listdir(bin_dir)):
            full = os.path.join(bin_dir, entry)
            if entry.endswith(".rs") and os.path.isfile(full):
                roots.append(full)
            elif os.path.isdir(full) and os.path.isfile(os.path.join(full, "main.rs")):
                roots.append(os.path.join(full, "main.rs"))
    pkg = os.path.dirname(src)
    manifest = os.path.join(pkg, "Cargo.toml")
    if os.path.isfile(manifest):
        for hit in PATH_ATTR_RE.finditer(read_source(manifest)):
            candidate = os.path.normpath(os.path.join(pkg, hit.group(1)))
            if os.path.isfile(candidate):
                roots.append(candidate)
    return roots


def mod_offset(tokens, index):
    start = tokens[index][2]
    prev = index - 1
    if prev >= 0 and tokens[prev][0] == "punct" and tokens[prev][1] == ")":
        depth = 0
        while prev >= 0:
            if tokens[prev][0] == "punct":
                depth += 1 if tokens[prev][1] == ")" else -1 if tokens[prev][1] == "(" else 0
                if depth == 0:
                    prev -= 1
                    break
            prev -= 1
    if prev >= 0 and tokens[prev][0] == "ident" and tokens[prev][1] == "pub":
        return tokens[prev][2]
    return start


def attr_path(attrs, offset, masked):
    for attr in attrs_before(attrs, offset, masked):
        hit = PATH_ATTR_RE.search(attr["body"])
        if hit:
            return hit.group(1)
    return None


def mod_targets(path, text):
    masked, _comments, attrs, tokens = mask_source(text)
    file_dir = os.path.dirname(path)
    stem = os.path.basename(path)[:-3]
    base_dir = file_dir if stem in ("lib", "main", "mod") else os.path.join(file_dir, stem)
    stack = [(len(tokens), base_dir, file_dir)]
    found = []
    for index, (kind, word, _start, _end) in enumerate(tokens):
        while len(stack) > 1 and index > stack[-1][0]:
            stack.pop()
        if kind != "ident" or word != "mod" or index + 2 >= len(tokens):
            continue
        nxt, after = tokens[index + 1], tokens[index + 2]
        if nxt[0] != "ident" or after[0] != "punct" or after[1] not in (";", "{"):
            continue
        explicit = attr_path(attrs, mod_offset(tokens, index), masked)
        mod_dir, rel_dir = stack[-1][1], stack[-1][2]
        if after[1] == "{":
            close = matching_punct(tokens, index + 2)
            inner = os.path.normpath(os.path.join(rel_dir, explicit)) if explicit else os.path.join(mod_dir, nxt[1])
            stack.append((close, inner, inner))
            continue
        if explicit:
            for base in (rel_dir, mod_dir):
                candidate = os.path.normpath(os.path.join(base, explicit))
                if os.path.isfile(candidate):
                    found.append(candidate)
            continue
        for candidate in (os.path.join(mod_dir, f"{nxt[1]}.rs"), os.path.join(mod_dir, nxt[1], "mod.rs")):
            if os.path.isfile(candidate):
                found.append(candidate)
    for hit in INCLUDE_RE.finditer(text):
        candidate = os.path.normpath(os.path.join(file_dir, hit.group(1)))
        if os.path.isfile(candidate):
            found.append(candidate)
    return found


def check_orphans(root):
    for src in src_roots(root):
        queue = [os.path.normpath(path) for path in crate_roots(src)]
        seen = set(queue)
        while queue:
            current = queue.pop()
            for target in mod_targets(current, read_source(current)):
                norm = os.path.normpath(target)
                if norm not in seen:
                    seen.add(norm)
                    queue.append(norm)
        for dirpath, dirs, files in os.walk(src):
            dirs[:] = [d for d in dirs if d not in SKIP_PARTS and d not in ASSET_PARTS]
            for name in sorted(files):
                if not name.endswith(".rs"):
                    continue
                full = os.path.normpath(os.path.join(dirpath, name))
                if full not in seen:
                    rel = os.path.relpath(full, root)
                    yield ("file", rel, 0, "unreferenced Rust source file under src/")


def check_sources(root):
    seen = set()
    for path in iter_rust_files(root):
        rel = os.path.relpath(path, root)
        text = read_source(path)
        masked, comments, attrs, tokens = mask_source(text)
        yield from name_findings(rel, path, text, masked, attrs, tokens)
        yield from comment_findings(rel, text, masked, comments, tokens)
        key = rel.replace(os.sep, "/")
        seen.add(key)
        if test_source(key) or key in ORDER_EXCEPTIONS:
            continue
        yield from order_findings(rel, text, masked, attrs, tokens)
    for key in sorted(set(ORDER_EXCEPTIONS) - seen):
        yield ("order", key, 0, "ORDER_EXCEPTIONS entry does not exist; remove it")


def name_findings(rel, path, text, masked, attrs, tokens):
    stem = os.path.basename(path)[:-3]
    if stem not in EXTERNAL_NAMES and decl_terms(stem) > TERM_MAX:
        yield ("file", rel, 0, f"filename '{stem}' has {decl_terms(stem)} terms")
    for category, name, keyword, offset in iter_declarations(tokens, masked, attrs):
        if name in EXTERNAL_NAMES:
            continue
        terms = decl_terms(name)
        if terms <= TERM_MAX:
            continue
        line = 1 + text.count("\n", 0, offset)
        yield (category, rel, line, f"{keyword} '{name}' has {terms} terms")


def clean_comment(body):
    parts = [MARK_RE.sub("", line) for line in body.splitlines()]
    return re.sub(r"[^a-z0-9]", "", " ".join(parts).lower())


def notice_parts(group):
    """Split a comment run around the header notices so each part counts alone."""
    if group["kind"] != "line":
        return None
    lines = group["body"].split("\n")
    present = {line.strip() for line in lines}
    if not all(notice in present for notice in HEADER_NOTICES):
        return None
    parts, span, first = [], 0, group["start_line"]
    for offset, line in enumerate(lines):
        if line.strip() in HEADER_NOTICES:
            if span:
                parts.append((first, span))
            span, first = 0, group["start_line"] + offset + 1
            continue
        if not span:
            first = group["start_line"] + offset
        span += 1
    if span:
        parts.append((first, span))
    return parts


def comment_findings(rel, text, masked, comments, tokens):
    if not comments:
        return
    line_starts = [0] + [i + 1 for i, ch in enumerate(text) if ch == "\n"]
    groups = []
    for comment in comments:
        comment["start_line"] = bisect.bisect_right(line_starts, comment["start"])
        comment["end_line"] = bisect.bisect_right(line_starts, max(comment["start"], comment["end"] - 1))
        last = groups[-1] if groups else None
        if last and last["kind"] == "line" and comment["kind"] == "line" and comment["start_line"] == last["end_line"] + 1:
            last["end_line"] = comment["end_line"]
            last["body"] += "\n" + comment["body"]
        else:
            groups.append(dict(comment))
    decls = {}
    for index, (kind, word, start, _end) in enumerate(tokens):
        if kind != "ident" or word not in RESTATE_KEYWORDS:
            continue
        nxt = tokens[index + 1] if index + 1 < len(tokens) else None
        if nxt and nxt[0] == "ident":
            decls.setdefault(1 + text.count("\n", 0, start), nxt[1])
    lines = masked.split("\n")
    for group in groups:
        parts = notice_parts(group)
        if parts is not None:
            for start_line, span in parts:
                if span > COMMENT_MAX:
                    yield ("comment", rel, start_line, f"comment spans {span} lines")
        elif not any(mark in group["body"].lower() for mark in LICENSE_MARKS):
            span = group["end_line"] - group["start_line"] + 1
            if span > COMMENT_MAX:
                yield ("comment", rel, group["start_line"], f"comment spans {span} lines")
        row = group["end_line"]
        while row < len(lines) and not lines[row].strip():
            row += 1
        name = decls.get(row + 1)
        if name and clean_comment(group["body"]) == re.sub(r"[^a-z0-9]", "", name.lower()):
            yield ("restates", rel, group["start_line"], f"comment repeats '{name}'")


def test_source(rel):
    """True for integration tests, test modules and test support files, by path."""
    parts = rel.split("/")
    stem = parts[-1][:-3]
    if any(part == "tests" or part.endswith("_tests") for part in parts[:-1]):
        return True
    if stem in ("tests", "testing", "fixtures") or stem.endswith("_tests"):
        return True
    return stem.startswith(("test_", "tests_"))


def order_findings(rel, text, masked, attrs, tokens):
    """Yield top-level order findings of one Rust source; each message starts with its rule."""
    items = list(top_items(tokens, masked, attrs))
    line_starts = [0] + [match.end() for match in re.finditer("\n", text)]
    rows = text.split("\n")

    def span(item):
        first = bisect.bisect_right(line_starts, item["start"])
        last = bisect.bisect_right(line_starts, max(item["start"], item["end"] - 1))
        while first > 1 and rows[first - 2].lstrip().startswith("///"):
            first -= 1
        return last - first + 1

    checks = (
        declaration_order(items),
        test_order(items),
        main_order(items),
        router_order(items),
        overview_order(items, tokens, span),
        operation_order(items),
        impl_order(items),
    )
    for check in checks:
        for rule, item, message in check:
            yield ("order", rel, bisect.bisect_right(line_starts, item["offset"]), f"{rule}: {message}")


def declaration_order(items):
    other = False
    for item in items:
        if item["test"] and item["kind"] in ("use", "mod"):
            continue
        declared = item["kind"] == "use" or (item["kind"] == "mod" and not item["inline"])
        if declared and other:
            yield ("declarations_first", item, f"'{item['kind']}' below other items; move it to the top")
            return
        if not declared and item["kind"] != "macro_rules":
            other = True


def test_order(items):
    """A test `mod x;` among the leading declarations may stay there, like a test `use`.
    A test twin of a production item, such as a `#[cfg(test)]` constant, stays beside it."""
    found, body = False, False
    twins = {item["name"] for item in items if not item["test"] and item["name"]}
    for item in items:
        declared = item["kind"] in ("use", "macro_rules") or (item["kind"] == "mod" and not item["inline"])
        if item["test"] and item["name"] in twins and item["kind"] not in ("impl", "mod"):
            continue
        if item["test"]:
            found = found or not (item["kind"] == "use" or (declared and not body))
        elif found:
            yield ("tests_last", item, f"{item_label(item)} below test code; move the tests last")
            return
        else:
            body = body or not declared


def main_order(items):
    for index, item in enumerate(items):
        if item["kind"] != "fn" or item["name"] != "main" or item["test"]:
            continue
        for earlier in items[:index]:
            if earlier["kind"] in MAIN_PRELUDE and not earlier.get("inline"):
                continue
            yield ("main_first", item, f"{item_label(earlier)} stands above main")
            return
        return


def router_order(items):
    for item in items:
        if item["kind"] != "fn" or item["test"]:
            continue
        if item["name"] == "router":
            return
        if any(body.startswith("#[utoipa::path") for body in item["attrs"]):
            if any(other["kind"] == "fn" and other["name"] == "router" for other in items):
                yield ("router_first", item, f"handler '{item['name']}' stands above router")
            return


def overview_order(items, tokens, span):
    """Helper lines between an operation struct and its `impl Operation`."""
    private = {item["name"] for item in items if item["kind"] in TYPE_ITEMS and item["vis"] == "private"}
    for index, item in enumerate(items):
        if item["kind"] not in TYPE_ITEMS or item["test"]:
            continue
        name = item["name"]
        trait = next((j for j in range(index + 1, len(items)) if operation_impl(items[j], name)), None)
        if trait is None:
            continue
        lines = 0
        for between in items[index + 1 : trait]:
            if between["test"]:
                continue
            if between["kind"] == "impl" and between["target"] == name and between["trait"] is None:
                methods = [m for m in between["members"] if m["kind"] == "fn" and not constructor(tokens, m)]
                lines += sum(span(method) for method in methods)
            elif between["kind"] == "fn" and between["vis"] == "private":
                lines += span(between)
            elif between["kind"] == "impl" and between["target"] in private and between["target"] != name:
                lines += span(between)
        if lines >= OVERVIEW_MAX:
            message = f"{lines} helper lines between '{name}' and its impl Operation; move them below it"
            yield ("operation_overview", item, message)


def operation_order(items):
    targets = {item["target"] for item in items if item["kind"] == "impl" and item["trait"] == "Operation"}
    operations = [
        item for item in items if item["kind"] in TYPE_ITEMS and item["name"] in targets and not item["test"]
    ]
    if not operations:
        return
    widest = max(visibility_rank(item["vis"]) for item in operations)
    for item in operations:
        if visibility_rank(item["vis"]) == widest:
            return
        yield ("public_operation_first", item, f"operation '{item['name']}' stands above a wider one")
        return


def impl_order(items):
    last = {}
    for index, item in enumerate(items):
        if item["kind"] != "impl" or item["trait"] is not None:
            continue
        key = (item["header"], tuple(item["attrs"]))
        if key in last:
            between = items[last[key] + 1 : index]
            if any(other["kind"] != "impl" or other["target"] != item["target"] for other in between):
                message = f"second inherent impl of '{item['target']}' apart from the first; join them"
                yield ("single_inherent_impl", item, message)
                return
        last[key] = index


def item_label(item):
    return f"{item['kind']} '{item['name']}'" if item["name"] else item["kind"]


def operation_impl(item, name):
    return item["kind"] == "impl" and item["trait"] == "Operation" and item["target"] == name


def visibility_rank(vis):
    if vis == "pub":
        return 3
    if vis == "pub(crate)":
        return 2
    return 0 if vis in ("private", "pub(self)") else 1


def constructor(tokens, item):
    """True for a constructor name or an associated function without receiver returning Self."""
    terms = split_terms(item["name"])
    if terms and terms[0].lower() in CONSTRUCTOR_TERMS:
        return True
    open_index = param_open(tokens, item["key"] + 2)
    if open_index is None or open_index > item["body"]:
        return False
    close = matching_punct(tokens, open_index)
    depth = 0
    for index in range(open_index + 1, close):
        word = tokens[index][1]
        if tokens[index][0] == "punct":
            depth += 1 if word in PAIR_OPEN else -1 if word in ")]}" else 0
        elif depth == 0 and word == "self" and [t[1] for t in tokens[index + 1 : index + 3]] != [":", ":"]:
            return False
    for index in range(close + 1, item["body"]):
        if tokens[index][1] == "where":
            break
        if tokens[index][1] == "Self" and tokens[index + 1][1] != ":":
            return True
    return False


def header_marks(kind):
    """The description marker and the two notice lines of the file header."""
    if kind == "rust":
        return "//!", tuple(f"// {notice}" for notice in HEADER_NOTICES)
    if kind == "markdown":
        return "<!--", tuple(f"<!-- {notice} -->" for notice in HEADER_NOTICES)
    return "#", tuple(f"# {notice}" for notice in HEADER_NOTICES)


def header_kind(rel, path):
    name = os.path.basename(rel)
    for suffix, kind in ((".rs", "rust"), (".py", "python"), (".md", "markdown")):
        if name.endswith(suffix):
            return kind
    if name in HEADER_HASH_NAMES or name.endswith(HEADER_HASH_SUFFIXES):
        return "hash"
    if "." in name.lstrip("."):
        return None
    with open(path, "rb") as handle:
        first = handle.readline().decode("utf-8", "replace")
    if not first.startswith("#!"):
        return None
    return "python" if "python" in first else "hash"


def header_text(kind, line):
    """The comment text of a header line, or None when the line is not one."""
    mark = header_marks(kind)[0]
    stripped = line.strip()
    if not stripped.startswith(mark):
        return None
    body = stripped[len(mark) :]
    if kind == "markdown":
        if not body.endswith("-->"):
            return None
        body = body[:-3]
    return body.strip()


def notice_findings(rel, lines, index, notices):
    for offset, notice in enumerate(notices):
        row = index + offset
        found = lines[row].rstrip() if row < len(lines) else ""
        if found != notice:
            yield ("header", rel, row + 1, f"line must read '{notice}'")


def comment_header(rel, kind, lines, start):
    mark, notices = header_marks(kind)
    index, described = start, []
    while index < len(lines) and lines[index].rstrip() not in notices:
        body = header_text(kind, lines[index])
        if not body:
            break
        described.append((index, body))
        index += 1
    if not described:
        first = lines[start].strip() if start < len(lines) else ""
        if first in notices:
            yield ("header", rel, start + 1, "the description must come before the notices")
        elif header_text(kind, first) == "":
            yield ("header", rel, start + 1, "the description line is empty")
        elif kind == "rust" and first.startswith("//"):
            yield ("header", rel, start + 1, f"the description must use '{mark}', not a plain comment")
        else:
            yield ("header", rel, start + 1, "missing file header")
            return
    for row, body in described:
        if body.startswith(HEADER_NOTICES):
            yield ("header", rel, row + 1, f"the notices must not use '{mark}'")
    if len(described) > HEADER_MAX:
        yield ("header", rel, start + 1, f"description spans {len(described)} lines")
    yield from notice_findings(rel, lines, index, notices)


def docstring_end(lines, start):
    quote = lines[start].lstrip()[:3]
    rest = lines[start].lstrip()[3:]
    row = start
    while quote not in rest:
        row += 1
        if row >= len(lines):
            return None
        rest = lines[row]
    return row


def python_header(rel, lines, start):
    notices = header_marks("python")[1]
    if start >= len(lines) or not lines[start].lstrip().startswith(('"""', "'''")):
        yield ("header", rel, start + 1, "missing module docstring above the notices")
        yield from notice_findings(rel, lines, start, notices)
        return
    end = docstring_end(lines, start)
    if end is None:
        yield ("header", rel, start + 1, "unterminated module docstring")
        return
    span = end - start + 1
    if span > HEADER_MAX:
        yield ("header", rel, start + 1, f"description spans {span} lines")
    yield from notice_findings(rel, lines, end + 1, notices)


def repo_files(root):
    """Repository-owned paths: the tracked files, or a plain walk without Git."""
    try:
        listed = subprocess.run(
            ["git", "-C", root, "ls-files", "-z"], capture_output=True, text=True, check=True
        ).stdout
        names = [name for name in listed.split("\0") if name]
        if names:
            return names
    except (OSError, subprocess.SubprocessError):
        pass
    names = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in HEADER_SKIP]
        for name in sorted(filenames):
            names.append(os.path.relpath(os.path.join(dirpath, name), root))
    return sorted(names)


def check_headers(root):
    excused = set()
    for rel in repo_files(root):
        if any(part in HEADER_SKIP for part in rel.split("/")):
            continue
        path = os.path.join(root, rel)
        if not os.path.isfile(path):
            continue
        if rel in HEADER_EXCEPTIONS:
            excused.add(rel)
            continue
        folder = next((f for f in HEADER_FOLDERS if rel.startswith(f + "/")), None)
        if folder is not None:
            excused.add(folder)
            continue
        kind = header_kind(rel, path)
        if kind is None:
            continue
        text = read_source(path)
        if not text.strip():
            continue
        lines = text.split("\n")
        start = 1 if kind in ("python", "hash") and lines[0].startswith("#!") else 0
        if kind == "hash" and start < len(lines) and lines[start].lower().startswith("# syntax="):
            start += 1
        if kind == "python":
            yield from python_header(rel, lines, start)
        else:
            yield from comment_header(rel, kind, lines, start)
    for rel in sorted(set(HEADER_EXCEPTIONS) - excused):
        yield ("header", rel, 0, "HEADER_EXCEPTIONS entry does not exist; remove it")
    for rel in sorted(set(HEADER_FOLDERS) - excused):
        yield ("header", rel, 0, "HEADER_FOLDERS entry has no files; remove it")


def check_layouts(root):
    recorded = {}
    manifest = os.path.join(root, LAYOUT_DIGESTS)
    if os.path.isfile(manifest):
        try:
            with open(manifest, encoding="utf-8") as handle:
                recorded = json.load(handle)
        except ValueError:
            recorded = None
        if not isinstance(recorded, dict):
            yield ("layout", LAYOUT_DIGESTS, 0, "must be a JSON object of golden file digests")
            return
    folder = os.path.join(root, LAYOUT_FOLDER)
    present = sorted(os.listdir(folder)) if os.path.isdir(folder) else []
    for name in present:
        rel = f"{LAYOUT_FOLDER}/{name}"
        path = os.path.join(folder, name)
        if not LAYOUT_NAME_RE.fullmatch(name) or not os.path.isfile(path):
            yield ("layout", rel, 0, "a golden layout file is named after its layout number, such as 1.json")
            continue
        with open(path, "rb") as handle:
            digest = hashlib.sha256(handle.read()).hexdigest()
        if rel not in recorded:
            yield ("layout", rel, 0, f'no recorded digest; add "{rel}": "{digest}" to {LAYOUT_DIGESTS}')
        elif recorded[rel] != digest:
            yield ("layout", rel, 0, f'changed after its digest was recorded; until the first beta, record its new digest "{digest}" in {LAYOUT_DIGESTS}')
    for rel in sorted(set(recorded) - {f"{LAYOUT_FOLDER}/{name}" for name in present}):
        yield ("layout", rel, 0, f"deleted, but its digest is recorded; write the file again or remove the digest from {LAYOUT_DIGESTS}")


def iter_python_files(root):
    base = os.path.join(root, "scripts")
    for dirpath, dirnames, filenames in os.walk(base):
        dirnames[:] = [d for d in dirnames if d not in SKIP_PARTS and d != "__pycache__"]
        for name in sorted(filenames):
            if name.endswith(".py"):
                yield os.path.join(dirpath, name)


def python_findings(root):
    for path in iter_python_files(root):
        rel = os.path.relpath(path, root)
        text = read_source(path)
        try:
            tokens = list(tokenize.generate_tokens(io.StringIO(text).readline))
        except (tokenize.TokenError, SyntaxError):
            continue
        yield from python_file_findings(rel, path)
        yield from python_name_findings(rel, tokens)
        yield from python_param_findings(rel, tokens)
        yield from python_binding_findings(rel, tokens)
        yield from python_comment_findings(rel, text, tokens)
        yield from python_docstring_findings(rel, tokens)


def python_file_findings(rel, path):
    stem = os.path.basename(path)[:-3]
    if stem not in EXTERNAL_NAMES and decl_terms(stem) > TERM_MAX:
        yield ("pyfile", rel, 0, f"filename '{stem}' has {decl_terms(stem)} terms")


def python_lines(tokens):
    line = []
    for token in tokens:
        if token.type in (tokenize.NEWLINE, tokenize.ENDMARKER):
            if line:
                yield line
            line = []
        else:
            line.append(token)
    if line:
        yield line


def python_statements(line):
    statements = []
    current = []
    depth = 0
    for token in line:
        if token.type == tokenize.OP:
            if token.string in "([{":
                depth += 1
            elif token.string in ")]}":
                depth -= 1
            elif token.string == ";" and depth == 0:
                statements.append(current)
                current = []
                continue
        current.append(token)
    statements.append(current)
    return statements


def python_significant(statement):
    return [
        token
        for token in statement
        if token.type not in (tokenize.COMMENT, tokenize.NL, tokenize.INDENT, tokenize.DEDENT)
    ]


def python_param_open(tokens, index):
    depth = 0
    for position in range(index + 1, len(tokens)):
        token = tokens[position]
        if token.type != tokenize.OP:
            continue
        if token.string in "([{":
            if token.string == "(" and depth == 0:
                return position
            depth += 1
        elif token.string in ")]}":
            depth -= 1
    return None


def python_param_close(tokens, open_index):
    depth = 0
    for position in range(open_index, len(tokens)):
        token = tokens[position]
        if token.type != tokenize.OP:
            continue
        if token.string in "([{":
            depth += 1
        elif token.string in ")]}":
            depth -= 1
            if depth == 0:
                return position
    return None


def python_lambda_stop(tokens, index):
    depth = 0
    for position in range(index + 1, len(tokens)):
        token = tokens[position]
        if token.type != tokenize.OP:
            continue
        if token.string in "([{":
            depth += 1
        elif token.string in ")]}":
            depth -= 1
        elif token.string == ":" and depth == 0:
            return position
    return None


def python_param_names(tokens, start, stop):
    names = []
    segments, seg_start, depth = [], start, 0
    for position in range(start, stop):
        token = tokens[position]
        if token.type == tokenize.OP:
            if token.string in "([{":
                depth += 1
            elif token.string in ")]}":
                depth -= 1
            elif token.string == "," and depth == 0:
                segments.append(tokens[seg_start:position])
                seg_start = position + 1
    segments.append(tokens[seg_start:stop])
    for segment in segments:
        for token in segment:
            if token.type == tokenize.OP and token.string in (":", "="):
                break
            if token.type == tokenize.NAME and not keyword.iskeyword(token.string):
                names.append((token.string, token.start[0]))
                break
    return names


def python_param_findings(rel, tokens):
    for index, token in enumerate(tokens):
        if token.type != tokenize.NAME or token.string not in ("def", "lambda"):
            continue
        if token.string == "def":
            open_index = python_param_open(tokens, index)
            if open_index is None:
                continue
            stop = python_param_close(tokens, open_index)
            start = open_index + 1
        else:
            start = index + 1
            stop = python_lambda_stop(tokens, index)
        if stop is None:
            continue
        for name, row in python_param_names(tokens, start, stop):
            terms = decl_terms(name)
            if terms > TERM_MAX:
                yield ("pyparam", rel, row, f"param '{name}' has {terms} terms")


def python_target_names(region):
    cut, brackets = len(region), []
    for index, token in enumerate(region):
        if token.type != tokenize.OP:
            continue
        if token.string in "([{":
            brackets.append(token.string)
        elif token.string in ")]}":
            if brackets:
                brackets.pop()
        elif token.string == ":" and not brackets:
            cut = min(cut, index)
    names, brackets = [], []
    for index, token in enumerate(region[:cut]):
        if token.type == tokenize.OP:
            if token.string in "([{":
                brackets.append(token.string)
            elif token.string in ")]}":
                if brackets:
                    brackets.pop()
            continue
        if token.type != tokenize.NAME or keyword.iskeyword(token.string):
            continue
        if "[" in brackets:
            continue
        prev = region[index - 1] if index else None
        nxt = region[index + 1] if index + 1 < len(region) else None
        if prev is not None and prev.type == tokenize.OP and prev.string == ".":
            continue
        if nxt is not None and nxt.type == tokenize.OP and nxt.string in ".([":
            continue
        names.append((token.string, token.start[0]))
    return names


def python_separators(tokens):
    separators, depth = [], 0
    for index, token in enumerate(tokens):
        if token.type != tokenize.OP:
            continue
        if token.string in "([{":
            depth += 1
        elif token.string in ")]}":
            depth -= 1
        elif token.string == "=" and depth == 0:
            separators.append(index)
    return separators


def python_binding(rel, name, row):
    terms = decl_terms(name)
    if terms <= TERM_MAX:
        return None
    core = name.strip("_")
    if core and core.upper() == core:
        return ("pyconst", rel, row, f"constant '{name}' has {terms} terms")
    return ("pylet", rel, row, f"binding '{name}' has {terms} terms")


def python_binding_findings(rel, tokens):
    for line in python_lines(tokens):
        for statement in python_statements(line):
            tokens_in = python_significant(statement)
            if not tokens_in:
                continue
            first = tokens_in[0]
            if first.type == tokenize.NAME and (
                keyword.iskeyword(first.string) or first.string in ("match", "case")
            ):
                continue
            separators = python_separators(tokens_in)
            if separators:
                previous = 0
                for index in separators:
                    for name, row in python_target_names(tokens_in[previous:index]):
                        finding = python_binding(rel, name, row)
                        if finding:
                            yield finding
                    previous = index + 1
                continue
            colon = None
            depth = 0
            for index, token in enumerate(tokens_in):
                if token.type != tokenize.OP:
                    continue
                if token.string in "([{":
                    depth += 1
                elif token.string in ")]}":
                    depth -= 1
                elif token.string == ":" and depth == 0:
                    colon = index
                    break
            if colon is None:
                continue
            for name, row in python_target_names(tokens_in[:colon]):
                finding = python_binding(rel, name, row)
                if finding:
                    yield finding


def python_docstring_findings(rel, tokens):
    last = None
    at_start = True
    for token in tokens:
        if token.type in (
            tokenize.COMMENT,
            tokenize.NL,
            tokenize.NEWLINE,
            tokenize.INDENT,
            tokenize.DEDENT,
            tokenize.ENCODING,
        ):
            if token.type in (tokenize.NEWLINE, tokenize.INDENT):
                at_start = True
            continue
        if at_start and token.type == tokenize.STRING and (
            last is None or (last.type == tokenize.OP and last.string == ":")
        ):
            span = token.end[0] - token.start[0] + 1
            if span > COMMENT_MAX:
                yield ("pycomment", rel, token.start[0], f"docstring spans {span} lines")
        last = token
        at_start = False


def python_name_findings(rel, tokens):
    for index, token in enumerate(tokens):
        if token.type != tokenize.NAME or token.string not in ("def", "class"):
            continue
        for following in tokens[index + 1 : index + 3]:
            if following.type != tokenize.NAME:
                continue
            terms = decl_terms(following.string)
            if terms > TERM_MAX:
                yield ("pydecl", rel, following.start[0], f"{token.string} '{following.string}' has {terms} terms")
            break


def python_comment_findings(rel, text, tokens):
    lines = text.split("\n")
    groups = []
    for token in tokens:
        if token.type != tokenize.COMMENT:
            continue
        row, column = token.start
        if lines[row - 1][:column].strip():
            continue
        if groups and groups[-1][1] + 1 == row:
            groups[-1] = (groups[-1][0], row)
        else:
            groups.append((row, row))
    for start_row, end_row in groups:
        span = end_row - start_row + 1
        if span > COMMENT_MAX:
            yield ("pycomment", rel, start_row, f"comment spans {span} lines")


def report(findings, limit):
    order = [
        "folder",
        "prefix",
        "file",
        "fn",
        "testfn",
        "param",
        "closure",
        "let",
        "for",
        "match",
        "type",
        "mod",
        "const",
        "macro",
        "field",
        "variant",
        "comment",
        "header",
        "layout",
        "pyfile",
        "pydecl",
        "pyparam",
        "pylet",
        "pyconst",
        "pycomment",
        "order",
        "restates",
    ]
    labels = {
        "folder": "folder",
        "prefix": "prefix",
        "file": "file",
        "fn": "fn",
        "testfn": "test fn",
        "param": "param",
        "closure": "closure param",
        "let": "let",
        "for": "for",
        "match": "match arm",
        "type": "type",
        "mod": "mod",
        "const": "const",
        "macro": "macro",
        "field": "field",
        "variant": "variant",
        "comment": "comment",
        "header": "header",
        "layout": "golden layout",
        "pyfile": "python file",
        "pydecl": "python decl",
        "pyparam": "python param",
        "pylet": "python binding",
        "pyconst": "python const",
        "pycomment": "python comment",
        "order": "order",
        "restates": "warning",
    }
    counts = {key: 0 for key in order}
    shown = {key: 0 for key in order}
    for category, path, line, message in findings:
        counts[category] += 1
        if limit and shown[category] >= limit:
            continue
        shown[category] += 1
        where = path if not line else f"{path}:{line}"
        print(f"{labels[category]}: {where}: {message}")
    for category in order:
        if limit and counts[category] > shown[category]:
            print(f"{labels[category]}: ... {counts[category] - shown[category]} more")
    print("-- summary --")
    for category in order:
        print(f"{labels[category]}: {counts[category]}")
    errors = sum(counts[key] for key in order if key != "restates")
    print(f"errors: {errors}, warnings: {counts['restates']}")
    return 1 if errors else 0


def without_reason(table):
    return [name for name, reason in table.items() if not isinstance(reason, str) or not reason.strip()]


def external_without_reason():
    return without_reason(EXTERNAL_NAMES)


def main(argv):
    parser = argparse.ArgumentParser(description="Aruna development style checks")
    parser.add_argument("--root", default=os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    parser.add_argument("--limit", type=int, default=0, help="max entries per category (0 = all)")
    args = parser.parse_args(argv)
    root = os.path.abspath(args.root)
    missing = external_without_reason()
    if missing:
        print(f"EXTERNAL_NAMES needs a reason for: {', '.join(sorted(missing))}", file=sys.stderr)
        return 2
    missing = without_reason(HEADER_EXCEPTIONS)
    if missing:
        print(f"HEADER_EXCEPTIONS needs a reason for: {', '.join(sorted(missing))}", file=sys.stderr)
        return 2
    missing = without_reason(HEADER_FOLDERS)
    if missing:
        print(f"HEADER_FOLDERS needs a reason for: {', '.join(sorted(missing))}", file=sys.stderr)
        return 2
    missing = without_reason(ORDER_EXCEPTIONS)
    if missing:
        print(f"ORDER_EXCEPTIONS needs a reason for: {', '.join(sorted(missing))}", file=sys.stderr)
        return 2
    findings = []
    findings.extend(check_folders(root))
    findings.extend(check_orphans(root))
    findings.extend(check_sources(root))
    findings.extend(check_headers(root))
    findings.extend(check_layouts(root))
    findings.extend(python_findings(root))
    return report(findings, args.limit)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
