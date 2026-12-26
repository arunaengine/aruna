"""Converts ISA RO-Crate metadata through the pinned DataPLANT ARCtrl library."""
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

import base64
import importlib.metadata
import io
import json
import re
import resource
import sys
import tempfile
import zipfile
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

from arctrl import ARC
# ARCtrl 3.2.1 exposes graph JSON decoding through this generated extension name.
from arctrl.py.JsonIO.ldobject import ARCtrl_ROCrate_LDGraph__LDGraph_fromROCrateJsonString_Static_Z721C83C5 as read_graph
from arctrl.py.ROCrate.LDTypes.dataset import LDDataset
from openpyxl import load_workbook

LIMIT = 64 * 1024 * 1024


def confined(value):
    path = PurePosixPath(value)
    if (not value or path.is_absolute() or "\\" in value or "\0" in value
            or any(part in ("..", ".git") for part in path.parts)):
        raise ValueError("unsafe ARC path")
    return path


def remap(value, before):
    if isinstance(value, list):
        return [remap(item, before) for item in value]
    if isinstance(value, dict):
        if "@value" in value:
            return value
        return {key: "./" if key == "@id" and item == before else remap(item, before)
                for key, item in value.items()}
    return value


def adapt(value):
    if isinstance(value, list):
        return [adapt(item) for item in value]
    if not isinstance(value, dict) or "@value" in value:
        return value
    result = {}
    for key, item in value.items():
        if key == "@context":
            entries = item if isinstance(item, list) else [item]
            # ARCtrl searches arrays from the front; JSON-LD gives later contexts precedence.
            result[key] = ["https://w3id.org/ro/crate/1.2/context"
                           if entry == "https://w3id.org/ro/crate/1.3/context" else adapt(entry)
                           for entry in reversed(entries)]
        else:
            result[key] = adapt(item)
    return result


def prepare(source, identifier):
    document = adapt(json.loads(source))
    if not isinstance(document.get("@graph"), list):
        raise ValueError("RO-Crate @graph is required")
    graph = read_graph(json.dumps(document))
    context = graph.TryGetContext()
    descriptor = graph.TryGetNode("ro-crate-metadata.json")
    if descriptor is None:
        raise ValueError("RO-Crate metadata descriptor is required")
    root = descriptor.TryGetPropertyAsSingleNode("http://schema.org/about", graph, context)
    if root is None:
        raise ValueError("one RO-Crate root Dataset is required")
    if not LDDataset.try_get_identifier_as_string(root, context):
        entity = next(item for item in document["@graph"] if item.get("@id") == root.Id)
        entity["http://schema.org/identifier"] = identifier
    document = remap(document, root.Id)
    arc = ARC.from_rocrate_json_string(json.dumps(document))
    if not all(isinstance(value, str) and value.strip() for value in [arc.Title, arc.Description]):
        raise ValueError("ISA investigation requires a textual name and description")
    licenses = root.GetPropertyValues("http://schema.org/license", context=context)
    if len(licenses) > 1:
        raise ValueError("multiple licenses require an explicit ARC license document")
    license_value = licenses[0] if licenses else None
    if license_value is not None and (arc.License is None or not arc.License.Content):
        content = license_value if isinstance(license_value, str) else getattr(license_value, "Id", None)
        if not isinstance(content, str) or not content:
            raise ValueError("RO-Crate license cannot be represented")
        arc.SetLicenseFulltext(content)
    if arc.License is not None:
        arc.License.Path = "LICENSE"
    return arc


def workbook(path):
    with zipfile.ZipFile(path) as archive:
        entries = archive.infolist()
        if len(entries) > 2000 or sum(item.file_size for item in entries) > LIMIT:
            raise ValueError("expanded ISA workbook exceeds the limit")
    names = {"isa.investigation.xlsx": "isa_investigation", "isa.study.xlsx": "isa_study",
             "isa.assay.xlsx": "isa_assay"}
    sheet = names.get(path.name)
    if sheet:
        book = load_workbook(path, read_only=True, data_only=False)
        try:
            if sheet not in book.sheetnames:
                raise ValueError("ISA workbook is missing its metadata sheet")
            if path.name == "isa.investigation.xlsx":
                labels = {row[0] for row in book[sheet].iter_rows(values_only=True) if row}
                required = {"ONTOLOGY SOURCE REFERENCE", "INVESTIGATION", "INVESTIGATION PUBLICATIONS",
                            "INVESTIGATION CONTACTS", "Investigation Identifier", "Investigation Title",
                            "Investigation Description", "Investigation Submission Date",
                            "Investigation Public Release Date"}
                if not required <= labels:
                    raise ValueError("ISA investigation is missing required sections or labels")
        finally:
            book.close()


def data_paths(document):
    paths = []
    for entity in document["@graph"]:
        types = entity.get("@type", [])
        if "File" not in (types if isinstance(types, list) else [types]):
            continue
        value = entity["@id"]
        url = urlsplit(value)
        if url.scheme in ("http", "https"):
            continue
        if url.scheme or url.netloc:
            raise ValueError("unsupported ARC data reference")
        path = str(confined(unquote(url.path)))
        paths.append(path)
    return paths


def cwl(root):
    paths = list(root.rglob("*.cwl"))
    if not paths:
        return
    from cwltool.context import LoadingContext
    from cwltool.load_tool import fetch_document, resolve_and_validate_document
    from schema_salad.fetcher import DefaultFetcher

    class LocalFetcher(DefaultFetcher):
        def fetch_text(self, url, content_types=None):
            if isinstance(self.cache.get(url), str):
                return self.cache[url]
            parsed = urlsplit(url)
            if parsed.scheme != "file" or parsed.netloc:
                raise ValueError("CWL imports must stay inside the ARC")
            path = Path(unquote(parsed.path)).resolve()
            if not path.is_relative_to(root) or path.stat().st_size > LIMIT:
                raise ValueError("CWL import is outside the ARC or exceeds its limit")
            return super().fetch_text(url, content_types)

        def check_exists(self, url):
            parsed = urlsplit(url)
            if parsed.scheme != "file" or parsed.netloc:
                return url in self.cache
            path = Path(unquote(parsed.path)).resolve()
            return path.is_relative_to(root) and path.exists()

    for path in paths:
        try:
            context = LoadingContext({"fetcher_constructor": LocalFetcher, "do_update": False})
            context, document, uri = fetch_document(path.as_uri(), context)
            if document.get("cwlVersion") != "v1.2" or document.get("class") not in ("Workflow", "CommandLineTool"):
                raise ValueError("ARC workflows require CWL v1.2 Workflow or CommandLineTool")
            resolve_and_validate_document(context, document, uri)
        except Exception as error:
            raise ValueError("invalid or non-local CWL v1.2 description") from error


def inspect(root, require_data=True):
    if not (root / "isa.investigation.xlsx").is_file():
        raise ValueError("missing ISA investigation")
    for path in root.rglob("*.xlsx"):
        if path.name.startswith("isa."):
            workbook(path)
    cwl(root)
    arc = ARC.load(str(root))
    if not all(isinstance(value, str) and value.strip() for value in [arc.Identifier, arc.Title, arc.Description]):
        raise ValueError("ISA investigation identifier, title and description are required")
    studies = {item.Identifier: item for item in arc.Studies}
    assays = {item.Identifier: item for item in arc.Assays}
    for identifier in arc.RegisteredStudyIdentifiers:
        confined(identifier)
        if identifier not in studies or not (root / "studies" / identifier / "isa.study.xlsx").is_file():
            raise ValueError("registered ISA study is missing")
    for study in studies.values():
        for identifier in study.RegisteredAssayIdentifiers:
            confined(identifier)
            if identifier not in assays or not (root / "assays" / identifier / "isa.assay.xlsx").is_file():
                raise ValueError("registered ISA assay is missing")
    document = json.loads(arc.ToROCrateJsonString())
    root_entity = next(item for item in document["@graph"] if item.get("@id") == "./")
    # ARCtrl adds wall-clock export time, which cannot define a stable Git object.
    root_entity.pop("sdDatePublished", None)
    if not (root / "LICENSE").is_file() and root_entity.pop("license", None) is not None:
        # Without a LICENSE file ARCtrl reports its own default text, which nobody stated.
        document["@graph"] = [item for item in document["@graph"] if item.get("@id") != "#LICENSE"]
    elif arc.License is not None:
        content = arc.License.Content.strip()
        url = urlsplit(content)
        if url.scheme in ("http", "https") and url.netloc and not any(char.isspace() for char in content):
            root_entity["license"] = {"@id": content}
    if require_data and any(not (root / path).is_file() for path in data_paths(document)):
        raise ValueError("referenced ARC data is missing")
    return document


def canonical_workbook(path):
    output = io.BytesIO()
    with zipfile.ZipFile(path) as source, zipfile.ZipFile(output, "w") as target:
        for name in sorted(source.namelist()):
            content = source.read(name)
            if name == "docProps/core.xml":
                # Re-serializing renames namespace prefixes, which ARCitect's reader rejects.
                content = re.sub(rb"(<(\w+):(created|modified)\b[^>]*>)[^<]*(</\2:\3>)",
                                 rb"\g<1>1980-01-01T00:00:00Z\g<4>", content)
            entry = zipfile.ZipInfo(name, (1980, 1, 1, 0, 0, 0))
            entry.create_system = 3
            entry.external_attr = 0o600 << 16
            target.writestr(entry, content)
    path.write_bytes(output.getvalue())


# Every file goes through Git LFS except the metadata files; kept equal to LFS_RULES in rocrate.rs.
LFS_RULES = ("* filter=lfs diff=lfs merge=lfs -text",
             ".gitattributes -filter -diff -merge text",
             ".gitignore -filter -diff -merge text",
             "/ro-crate-metadata.json -filter -diff -merge text",
             "/aruna-metadata.json -filter -diff -merge text",
             "isa.*.xlsx -filter -diff -merge -text")


def generate(request, root):
    source = request["jsonld"]
    arc = prepare(source, request["document_id"])
    contracts = arc.GetWriteContracts()
    if len(contracts) > 10000:
        raise ValueError("generated ARC exceeds the path limit")
    for contract in contracts:
        confined(contract.path)
    arc.Write(str(root))
    document = inspect(root, require_data=False)
    for workbook in root.rglob("*.xlsx"):
        canonical_workbook(workbook)
    (root / "ro-crate-metadata.json").write_text(json.dumps(document, indent=2) + "\n")
    (root / "aruna-metadata.json").write_text(source)
    pointers = link(root, json.loads(source), request.get("objects", {}))
    attributes = list(LFS_RULES)
    attributes += ["/" + path.replace(" ", "[[:space:]]") + " filter=lfs diff=lfs merge=lfs -text"
                   for path in sorted(pointers)]
    (root / ".gitattributes").write_text("\n".join(attributes) + "\n")
    paths = sorted(path for path in root.rglob("*") if path.is_file())
    if len(paths) > 10000 or sum(path.stat().st_size for path in paths) > LIMIT // 2:
        raise ValueError("generated ARC exceeds the repository limit")
    return {"files": {str(path.relative_to(root)): base64.b64encode(path.read_bytes()).decode() for path in paths},
            "required": data_paths(document), "pointers": pointers}


def link(root, source, objects):
    """Writes LFS pointers for Aruna objects next to the assay or study that lists them."""
    graph = entities(source)
    parents = {}
    for entity in graph.values():
        for part in listed(entity.get("hasPart")):
            if isinstance(part, dict) and part.get("@id") in objects:
                kinds = {term(kind) for kind in listed(entity.get("additionalType"))}
                identifier = next((value for value in listed(entity.get("identifier"))
                                   if isinstance(value, str)), None)
                if identifier and kinds & {"Assay", "Study"}:
                    parents.setdefault(part["@id"], (kinds, identifier))
    pointers = {}
    for identifier in sorted(objects):
        target = objects[identifier]
        kinds, owner = parents.get(identifier, (set(), None))
        folder = (f"assays/{owner}/dataset" if "Assay" in kinds else
                  f"studies/{owner}/resources" if "Study" in kinds else "dataset")
        names = [value for value in listed(graph.get(identifier, {}).get("name")) if isinstance(value, str)]
        name = PurePosixPath(names[0] if names else target["key"]).name or "data"
        path = str(confined(f"{folder}/{name}"))
        stem, suffix, count = PurePosixPath(path).stem, PurePosixPath(path).suffix, 1
        while (root / path).exists() or path in pointers:
            count += 1
            path = str(PurePosixPath(folder) / f"{stem}-{count}{suffix}")
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(f"version https://git-lfs.github.com/spec/v1\noid sha256:{target['oid']}\n"
                                 f"size {target['size']}\n")
        pointers[path] = identifier
    return pointers


def listed(value):
    return [] if value is None else value if isinstance(value, list) else [value]


def canon(value):
    return json.dumps(value, sort_keys=True)


TERMS = {}


def term(key):
    if not isinstance(key, str):
        return key
    key = TERMS.get(key, key)
    for prefix in ("http://schema.org/", "https://schema.org/", "schema:"):
        if key.startswith(prefix):
            return key[len(prefix):]
    return key


def entities(document):
    return {item["@id"]: item for item in (document or {}).get("@graph", [])
            if isinstance(item, dict) and isinstance(item.get("@id"), str)}


def properties(entity):
    return {term(key): [term(item) for item in listed(value)] if key == "@type" else listed(value)
            for key, value in (entity or {}).items() if key != "@id"}


def literals(entity):
    return {(key, canon(value)) for key, values in properties(entity).items() if key != "@type"
            for value in values if not (isinstance(value, dict) and "@id" in value)}


def identities(graph, root, wanted):
    """Maps ISA-derived ids to graph ids: same id, the root, or one best unique literal match."""
    mapping, claimed = {"./": root}, {root}
    for identifier, _ in wanted:
        # Stored crates may spell relative ids with a leading "./".
        for candidate in (identifier, "./" + identifier):
            if identifier not in mapping and candidate in graph:
                mapping[identifier] = candidate
                claimed.add(candidate)
    candidates = {key: (set(properties(entity).get("@type", [])), literals(entity))
                  for key, entity in graph.items()}
    for identifier, entity in wanted:
        if identifier in mapping:
            continue
        types, values = set(properties(entity).get("@type", [])), literals(entity)
        scores = sorted(((len(values & known), key) for key, (kinds, known) in candidates.items()
                         if key not in claimed and types & kinds), reverse=True)
        if scores and scores[0][0] > 0 and (len(scores) == 1 or scores[1][0] < scores[0][0]):
            mapping[identifier] = scores[0][1]
            claimed.add(scores[0][1])
        else:
            mapping[identifier] = identifier
    return mapping


# What only the live graph holds, since the crate in the repository leaves it out.
STORED = {"contentUrl", "localPath", "https://w3id.org/ro/terms#localPath"}


def edited(graph, known):
    """The ids that graph changed since the known crates: a value of theirs or a reference to them."""
    found, spelled = set(), lambda key: key if key in graph or "./" + key not in graph else "./" + key
    crates = [{spelled(key): entity for key, entity in entities(crate).items()} for crate in known]
    for key, entity in graph.items():
        values = {(name, canon({**value, "@id": spelled(value["@id"])} if isinstance(value, dict)
                               and isinstance(value.get("@id"), str) else value))
                  for crate in crates for name, listing in properties(crate.get(key)).items()
                  for value in listing}
        for name, listing in properties(entity).items():
            for value in listing:
                if name not in STORED and (name, canon(value)) not in values:
                    found.add(key)
                    if isinstance(value, dict) and isinstance(value.get("@id"), str):
                        found.add(value["@id"])
    return found


def apply(graph, root, base, new, kept_ids=None):
    """Applies the values changed from base to new onto graph; without base, new values win.
    Entities in kept_ids are not removed; without it, those that differ from base."""
    before, after = entities(base), entities(new)
    for source in (before, after):
        about = source.get("ro-crate-metadata.json", {}).get("about")
        identifier = about.get("@id") if isinstance(about, dict) else about
        if isinstance(identifier, str) and identifier in source and identifier != "./":
            source["./"] = {**source.pop(identifier), "@id": "./"}
    # The order within a property is no change.
    held = lambda entity: entity and {key: {canon(value) for value in values}
                                      for key, values in properties(entity).items()}
    changed = [identifier for identifier in sorted(set(before) | set(after))
               if identifier != "ro-crate-metadata.json"
               and held(before.get(identifier)) != held(after.get(identifier))]
    referenced = {value["@id"] for identifier in changed
                  for entity in (before.get(identifier), after.get(identifier))
                  for values in properties(entity).values() for value in values
                  if isinstance(value, dict) and isinstance(value.get("@id"), str)}
    wanted = [(identifier, source[identifier]) for source in (before, after)
              for identifier in sorted(set(changed) | referenced) if identifier in source]
    mapping = identities(graph, root, wanted)

    def local(value):
        if isinstance(value, dict) and isinstance(value.get("@id"), str):
            return {**value, "@id": mapping.get(value["@id"], value["@id"])}
        return value

    def differs(identifier):
        """Whether the graph holds a value of a removed entity that base does not have."""
        known = {(name, canon(term(local(value)) if name == "@type" else local(value)))
                 for name, values in properties(before[identifier]).items() for value in values}
        live = properties(graph.get(mapping[identifier]))
        return any(name not in STORED and (name, canon(value)) not in known
                   for name, values in live.items() for value in values)

    if kept_ids is None:
        # A new link keeps the removed entity too; the parts of the root only list the files.
        def links(source, name_of):
            return {(name_of(key), name, name_of(value["@id"])) for key, entity in source.items()
                    for name, values in properties(entity).items() if name not in STORED | {"hasPart"}
                    for value in values if isinstance(value, dict) and isinstance(value.get("@id"), str)}
        known = links(before, lambda key: mapping.get(key, root if key == "./" else key))
        linked = {target for _, _, target in links(graph, lambda key: key) - known}
    gone = [identifier for identifier in changed if identifier not in after]
    stays = {mapping[identifier] for identifier in gone
             if (differs(identifier) or mapping[identifier] in linked if kept_ids is None
                 else mapping[identifier] in kept_ids)}
    removed = set()
    for identifier in changed:
        target, current = mapping[identifier], after.get(identifier)
        if current is None:
            if target != root and target not in stays and graph.pop(target, None) is not None:
                removed.add(target)
            continue
        # An entity that the graph lost meanwhile comes back whole, not only its changed values.
        old = properties(before.get(identifier)) if target in graph else {}
        entity, current = graph.setdefault(target, {"@id": target}), properties(current)
        for name in sorted(set(old) | set(current)):
            key = next((key for key in entity if key != "@id" and term(key) == name), name)
            same = (lambda value: canon(term(value))) if name == "@type" else canon
            previous = {same(local(value)) for value in old.get(name, [])}
            if base is None and name in current:
                previous = {same(value) for value in listed(entity.get(key))}
            values = [local(value) for value in current.get(name, [])]
            if previous == {same(value) for value in values}:
                continue
            live = {same(value) for value in listed(entity.get(key))}
            kept = [value for value in listed(entity.get(key)) if same(value) not in previous
                    or isinstance(value, dict) and value.get("@id") in stays]
            for value in values:
                # A value that the graph removed since the base does not come back.
                if same(value) in previous and same(value) not in live:
                    continue
                if same(value) not in {same(item) for item in kept}:
                    kept.append(value)
            if kept:
                entity[key] = kept if len(kept) > 1 or isinstance(entity.get(key), list) else kept[0]
            else:
                entity.pop(key, None)
    for entity in graph.values():
        for key in [key for key in entity if key != "@id"]:
            values = listed(entity[key])
            kept = [value for value in values if not (isinstance(value, dict) and value.get("@id") in removed)]
            if len(kept) != len(values):
                if kept:
                    entity[key] = kept if isinstance(entity[key], list) else kept[0]
                else:
                    del entity[key]


def merge(request):
    document = json.loads(request["graph"])
    graph = entities(document)
    about = graph.get("ro-crate-metadata.json", {}).get("about")
    root = about.get("@id") if isinstance(about, dict) else about
    if root not in graph:
        raise ValueError("RO-Crate root Dataset is required")
    before = canon(document)
    TERMS.clear()
    TERMS.update({key: value for entry in listed((request["new"] or {}).get("@context"))
                  if isinstance(entry, dict) for key, value in entry.items() if isinstance(value, str)})
    stays = None
    if None not in (request.get("json_base"), request.get("json_new")):
        pushed = [json.loads(request["json_base"]), json.loads(request["json_new"])]
        stays = edited(graph, pushed)
        apply(graph, root, *pushed, stays)
    apply(graph, root, request.get("base"), request["new"], stays)
    # RO-Crate links every data entity from the root; Aruna exports only those files.
    parts = listed(graph[root].get("hasPart"))
    for identifier, entity in entities(request["new"]).items():
        target = next((key for key in (identifier, "./" + identifier) if key in graph), None)
        if target and "File" in properties(entity).get("@type", []) \
                and {"@id": target} not in parts:
            parts.append({"@id": target})
    if parts:
        graph[root]["hasPart"] = parts
    document["@graph"] = list(graph.values())
    if canon(document) != before:
        # ISA terms such as LabProcess need the definitions ARCtrl ships in its own context.
        contexts = listed(document.get("@context"))
        known = {key for entry in contexts if isinstance(entry, dict) for key in entry}
        missing = {key: value for entry in listed((request["new"] or {}).get("@context"))
                   if isinstance(entry, dict) for key, value in entry.items() if key not in known}
        if missing:
            document["@context"] = contexts + [missing]
    return {"jsonld": None if canon(document) == before else json.dumps(document)}


def convert(request):
    if request["mode"] == "merge":
        return merge(request)
    with tempfile.TemporaryDirectory(prefix="aruna-isa-") as directory:
        root = Path(directory)
        if request["mode"] == "generate":
            return generate(request, root)
        if request["mode"] != "inspect":
            raise ValueError("unsupported ARC conversion")
        files = request["files"]
        if len(files) > 10000:
            raise ValueError("ARC tree exceeds the path limit")
        for name, content in files.items():
            path = root / confined(name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(base64.b64decode(content, validate=True) if content else b"")
        return {"rocrate": inspect(root)}


if __name__ == "__main__":
    resource.setrlimit(resource.RLIMIT_AS, (768 * 1024 * 1024, 768 * 1024 * 1024))
    resource.setrlimit(resource.RLIMIT_CPU, (120, 120))
    if importlib.metadata.version("arctrl") != "3.2.1":
        raise RuntimeError("ARCtrl 3.2.1 is required")
    data = sys.stdin.buffer.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise RuntimeError("ARC conversion input exceeds limit")
    try:
        result = convert(json.loads(data))
    except Exception:
        result = {"error": "ISA/ARC conversion failed: check required metadata, registrations and paths"}
    sys.stdout.write(json.dumps(result))
