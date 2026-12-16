#!/usr/bin/env bash
# Contract test for scripts/upgrade_check.sh; stub docker and curl binaries stand in for both nodes.
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

set -uo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/aruna-upgrade-check.XXXXXX")" || exit 1
FAKE_BIN="$WORK_DIR/bin"
# The script keeps its runs under <repository>/target, so it runs from a copy in WORK_DIR.
REPO="$WORK_DIR/repo"
SCRIPT="$REPO/scripts/upgrade_check.sh"
STATE="$WORK_DIR/state"
TRACE="$WORK_DIR/trace.log"
CALLS="$WORK_DIR/calls.log"
# Requests of every run that a proxy of the host could take.
PROXIED="$WORK_DIR/proxied.log"
RUNS="$WORK_DIR/runs.log"
OLD=registry.test/aruna:old
NEW=aruna:new
SECRETS=(stub-bootstrap-secret stub-admin-token stub-session-token stub-s3-secret)
FAILED=0

cleanup() {
  local code=$?
  rm -rf "$WORK_DIR"
  exit "$code"
}

trap cleanup EXIT

pass() {
  printf 'ok   %s\n' "$1"
}

fail() {
  printf 'FAIL %s\n' "$1" >&2
  if (($# > 1)); then
    printf '     %s\n' "$2" >&2
  fi
  FAILED=$((FAILED + 1))
}

check_has() {
  if [[ "$2" == *"$3"* ]]; then pass "$1"; else fail "$1" "expected to find: $3"; fi
}

check_lacks() {
  if [[ "$2" == *"$3"* ]]; then fail "$1" "expected not to find: $3"; else pass "$1"; fi
}

check_eq() {
  if [[ "$2" == "$3" ]]; then pass "$1"; else fail "$1" "expected [$2], got [$3]"; fi
}

write_stubs() {
  mkdir -p "$FAKE_BIN" "$REPO/scripts"
  cp "$ROOT_DIR/scripts/upgrade_check.sh" "$SCRIPT"
  cat >"$FAKE_BIN/docker" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
role() { case "$1" in "$STUB_NEW_IMAGE") echo new ;; *) echo old ;; esac; }
# Gives container <suffix> the next address on the run network; each start gets a new one.
address() {
  count="$(cat "$STATE/addresses" 2>/dev/null || echo 1)"
  echo $((count + 1)) >"$STATE/addresses"
  echo "10.89.0.$((count + 1))" | tee "$STATE/ip-$1" >"$STATE/serving-ip"
}
# Containers are named <run>-<suffix>; the trace and the state files keep the suffix. A node
# container is up while up-<suffix> exists, and `serving` names the role that answers requests.
# The node database is the data directory: rows-node holds its rows and `layout` its number.
last="${*: -1}"
suffix="${last##*-}"
[[ ! -f "$STATE/containers/$last" ]] || suffix="$(cat "$STATE/containers/$last")"
case "$1" in
  pull)
    echo "pull $last" >>"$TRACE"
    [[ "$last" != "${STUB_PULL_FAIL:-}" ]]
    ;;
  image)
    if [[ "$3" == "-f" ]]; then echo "sha256:stub"; elif [[ "${STUB_NO_LOCAL:-0}" == "1" ]]; then exit 1; fi
    ;;
  ps)
    # Lists the names, or with an id filter that id while its container exists.
    [[ -z "${STUB_PS_FAIL:-}" ]] || exit 1
    if [[ "$last" == id=* ]]; then
      [[ ! -f "$STATE/containers/${last#id=}" ]] || echo "${last#id=}"
    else
      cat "$STATE/names" 2>/dev/null || true
    fi
    ;;
  inspect)
    # STUB_INSPECT_HANG holds the state query for that many seconds, as a hung daemon would.
    if [[ -n "${STUB_INSPECT_HANG:-}" && "$3" == *Running* ]]; then
      exec sleep "$STUB_INSPECT_HANG"
    elif [[ "$3" == *IPAddress* ]]; then
      cat "$STATE/ip-$suffix"
    elif [[ "$3" != *Running* ]]; then
      cat "$STATE/exit-$suffix"
    elif [[ -f "$STATE/up-$suffix" ]]; then
      echo true
    else
      echo false
    fi
    ;;
  logs)
    if [[ "$suffix" == refused ]]; then
      echo 'ERROR The database at /data has no storage layout number. Run `aruna-doctor migrate /data`'
    elif [[ -f "$STATE/minted" ]]; then
      # A node log can hold the admin token only once it exists.
      printf 'stub %s log with stub-admin-token\n' "$suffix"
    else
      printf 'stub %s log\n' "$suffix"
    fi
    ;;
  stop)
    # Stops take their exit codes from STUB_STOP_CODES in order; a stopped container keeps its code.
    echo "stop $suffix" >>"$TRACE"
    [[ "${STUB_CLEANUP_FAIL:-}" != "$suffix" ]] || exit 1
    read -ra codes <<<"${STUB_STOP_CODES:-0}"
    count="$(cat "$STATE/stops" 2>/dev/null || echo 0)"
    echo $((count + 1)) >"$STATE/stops"
    if [[ -f "$STATE/up-$suffix" ]]; then
      echo "${codes[count]:-0}" >"$STATE/exit-$suffix"
      rm -f "$STATE/up-$suffix" "$STATE/serving" "$STATE/serving-ip"
    fi
    ;;
  start)
    echo "start $suffix" >>"$TRACE"
    cp "$STATE/role-$suffix" "$STATE/up-$suffix"
    cp "$STATE/role-$suffix" "$STATE/serving"
    address "$suffix"
    ;;
  wait)
    # A container that still runs never ends the wait; its hang cap gives up with 124.
    echo "wait $suffix" >>"$TRACE"
    [[ ! -f "$STATE/up-$suffix" ]] || exit 124
    cat "$STATE/exit-$suffix"
    ;;
  network)
    # The run creates one network, named after itself, and removes it by its id.
    echo "network $2" >>"$TRACE"
    if [[ "$2" == create ]]; then
      echo "network $last options=${*:3:$#-3}" >>"$RUNS"
      echo stub-network
    else
      [[ "$last" == stub-network && -z "${STUB_NETWORK_RM_FAIL:-}" ]]
    fi
    ;;
  rm)
    echo "rm $suffix" >>"$TRACE"
    [[ "${STUB_CLEANUP_FAIL:-}" != "$suffix" ]] || exit 1
    rm -f "$STATE/containers/$last"
    ;;
  run)
    shift
    detach=0 name="" doctor=0 user="" mounts=() data="" digest="" cidfile="" id="" network=""
    ports=()
    while [[ "$1" == -* ]]; do
      case "$1" in
        -d) detach=1; shift ;;
        --rm) shift ;;
        --name) name=$2; shift 2 ;;
        --cidfile) cidfile=$2; shift 2 ;;
        --entrypoint) doctor=1; shift 2 ;;
        --user) user=$2; shift 2 ;;
        -v) mounts+=("$2"); shift 2 ;;
        --network) network=$2; shift 2 ;;
        -p) ports+=("$2"); shift 2 ;;
        -e) shift 2 ;;
        *) echo "unexpected docker run option $1" >&2; exit 1 ;;
      esac
    done
    for mount in ${mounts[@]+"${mounts[@]}"}; do
      case "$mount" in
        *:/data) data="${mount%:/data}" ;;
        *:/digest) digest="${mount%:/digest}" ;;
      esac
    done
    image=$1
    shift
    suffix="${name##*-}"
    if [[ -n "$cidfile" ]]; then
      # The id is cid<n>, and containers/<id> holds the suffix while the container exists.
      # Docker refuses an id file that exists.
      [[ ! -e "$cidfile" ]] || { echo "container ID file found" >&2; exit 125; }
      id="cid$(cat "$STATE/cids" 2>/dev/null || echo 0)"
      echo $((${id#cid} + 1)) >"$STATE/cids"
      echo "$id" >"$cidfile"
    fi
    if ((detach)); then
      echo "run-node $image" >>"$TRACE"
      mkdir -p "$STATE/containers"
      [[ -z "$id" ]] || echo "$suffix" >"$STATE/containers/$id"
      # STUB_FOREIGN adds a container of another run under this run's name prefix.
      if [[ -n "${STUB_FOREIGN:-}" && ! -f "$STATE/containers/foreign" ]]; then
        echo "${name%-*}-foreign" >>"$STATE/names"
        echo foreign >"$STATE/containers/foreign"
      fi
      echo "node $image user=$user mounts=${mounts[*]} network=$network ports=$(IFS=,; echo "${ports[*]}")" \
        >>"$RUNS"
      echo "$name" >>"$STATE/names"
      role "$image" >"$STATE/role-$suffix"
      if [[ "$(role "$image")" == old ]]; then
        # The old release writes its database, a sync store and a blob outside both.
        mkdir -p "$data/keyspaces" "$data/document-sync" "$data/blobstore"
        touch "$data/version" "$data/document-sync/version" "$data/0.jnl"
        [[ -f "$data/blobstore/blob" ]] || echo blob >"$data/blobstore/blob"
        # The old release wrote the previous layout number unless the case names another.
        [[ -f "$STATE/layout" ]] || echo "${STUB_OLD_LAYOUT:-$((STUB_LAYOUT - 1))}" >"$STATE/layout"
        echo "rows of the old release" >"$STATE/rows-node"
      elif [[ "$(cat "$STATE/layout")" != "$STUB_LAYOUT" && -z "${STUB_NO_REFUSAL:-}" ]]; then
        # A refused start may rotate Fjall files at the database root, which hold no rows.
        echo rotated >>"$data/0.jnl"
        [[ -z "${STUB_REFUSED_WRITES:-}" ]] || echo "row of a refused start" >>"$STATE/rows-node"
        echo "${STUB_REFUSE_CODE:-81}" >"$STATE/exit-$suffix"
        exit 0
      fi
      cp "$STATE/role-$suffix" "$STATE/up-$suffix"
      cp "$STATE/role-$suffix" "$STATE/serving"
      address "$suffix"
      exit 0
    fi
    ((doctor)) || exit 1
    echo "doctor $image $*" >>"$TRACE"
    echo "doctor $image $1 user=$user mounts=${mounts[*]} network=$network" >>"$RUNS"
    case "$1" in
      recover-admin) printf 'minted\nstub-bootstrap-secret\n' ;;
      create-token)
        [[ "$*" == *"--bootstrap-secret stub-bootstrap-secret"* ]] || exit 1
        touch "$STATE/minted"
        echo stub-admin-token
        ;;
      info)
        # Only a doctor in the network of the new node reaches it at the loopback address.
        if [[ "${ARUNA_TOKEN:-}" == stub-admin-token && -f "$STATE/serving" \
          && "$network" == "container:${name%-*}-new" ]]; then
          printf '{"config": {}, "layout": {"expected": %s, "stored": null, "unread": "running"}, "endpoint_info": {}}\n' \
            "$STUB_LAYOUT"
          exit 0
        fi
        # No node answers: the layout of the mounted data, then the failed request.
        if [[ -n "$data" && -z "${STUB_INFO_BLIND:-}" ]]; then
          printf '{"layout": {"expected": %s, "stored": %s}}\n' "$STUB_LAYOUT" "$(cat "$STATE/layout")"
        else
          printf '{"layout": {"expected": %s, "stored": null, "unread": "no database at /data"}}\n' \
            "$STUB_LAYOUT"
        fi
        echo "error: request to http://127.0.0.1/api/v1/system/info failed" >&2
        exit 1
        ;;
      migrate)
        [[ "$2" == /data && -n "$data" ]] || exit 2
        before="$(cat "$STATE/layout")"
        runs="$(cat "$STATE/migrations" 2>/dev/null || echo 0)"
        echo $((runs + 1)) >"$STATE/migrations"
        if [[ -n "${STUB_UNKNOWN_ROWS:-}" ]]; then
          printf '{"layout_before": %s, "layout_after": %s, "unknown_rows": ["audit/00: no shape"]}\n' \
            "$before" "$before"
          echo "error: 1 rows match no known shape" >&2
          exit 1
        fi
        if ((runs == 0)); then
          echo "rows rewritten by migrate" >>"$STATE/rows-node"
        elif [[ -n "${STUB_REMIGRATE_TOUCH:-}" ]]; then
          echo changed >>"$data/blobstore/blob"
        fi
        echo "$STUB_LAYOUT" >"$STATE/layout"
        printf '{"layout_before": %s, "layout_after": %s, "unknown_rows": []}\n' \
          "$before" "${STUB_LAYOUT_AFTER:-$STUB_LAYOUT}"
        ;;
      snapshot)
        # A counter stands in for the creation time in the 27 byte header, so headers differ.
        count="$(cat "$STATE/snapshots" 2>/dev/null || echo 0)"
        echo $((count + 1)) >"$STATE/snapshots"
        store=node
        [[ "$2" == /data ]] || store="${2#/data/}"
        {
          printf '%027d' "$count"
          cat "$STATE/rows-$store" 2>/dev/null || true
          [[ "$store" != node ]] || cat "$STATE/layout"
        } >"$digest/${3#/digest/}"
        echo "Snapshot created"
        ;;
    esac
    ;;
  *) echo "unexpected docker command $*" >&2; exit 1 ;;
esac
STUB
  cat >"$FAKE_BIN/curl" <<'STUB'
#!/usr/bin/env python3
import hashlib, json, os, sys, urllib.parse

state = os.environ["STATE"]
args = sys.argv[1:]
method, headers, body, dump, out, url, user = "GET", {}, b"", None, None, None, None
fail, write_out, max_time, noproxy = False, None, None, None
while args:
    arg = args.pop(0)
    if arg in ("-X", "-H", "-d", "--data-binary", "-D", "-o", "-m", "--aws-sigv4", "--user", "-w",
               "--noproxy"):
        value = args.pop(0)
        if arg == "-X": method = value
        elif arg == "-m": max_time = value
        elif arg == "-w": write_out = value
        elif arg == "-H":
            name, _, text = value.partition(":")
            headers[name.strip().lower()] = text.strip()
        elif arg == "-d": body = value.encode()
        elif arg == "--data-binary": body = open(value[1:], "rb").read()
        elif arg == "-D": dump = value
        elif arg == "-o": out = value
        elif arg == "--user": user = value
        elif arg == "--noproxy": noproxy = value
    elif arg == "-I": method = "HEAD"
    elif arg == "--version":
        print("curl 0.0.0 (stub)")
        sys.exit(0)
    elif arg.startswith("-"): fail = fail or (not arg.startswith("--") and "f" in arg)
    else: url = arg
parsed = urllib.parse.urlsplit(url)
query = dict(urllib.parse.unquote(p).partition("=")[::2] for p in parsed.query.split("&") if p)
role = open(os.path.join(state, "serving")).read().strip() if os.path.exists(os.path.join(state, "serving")) else None
with open(os.environ["CALLS"], "a") as log:
    log.write(f"{method} {url} {role}\n")
if noproxy != "*":
    with open(os.environ["PROXIED"], "a") as log:
        log.write(f"{method} {url}\n")
if role is None:
    sys.exit(7)
# A node answers only at the address its last start gave it on the run network.
if parsed.hostname != open(os.path.join(state, "serving-ip")).read().strip():
    sys.exit(7)
# Waits ask with -w; `limits` keeps the time each got, and STUB_METADATA_HANG makes each run out.
if write_out:
    with open(os.path.join(state, "limits"), "a") as log:
        log.write(f"{parsed.path}?{parsed.query} {max_time}\n")
    if os.environ.get("STUB_METADATA_HANG"):
        sys.exit(28)
db_path = os.path.join(state, "db.json")
db = json.load(open(db_path)) if os.path.exists(db_path) else {"groups": [], "sessions": [], "objects": {}, "parts": {}}

def reply(code, payload=b"", head=None):
    json.dump(db, open(db_path, "w"))
    if code >= 400 and fail:
        sys.stderr.write(f"curl: (22) The requested URL returned error: {code}\n")
        sys.exit(22)
    lines = [f"HTTP/1.1 {code} OK"] + [f"{k}: {v}" for k, v in (head or {}).items()]
    if dump == "-" or method == "HEAD":
        sys.stdout.write("\r\n".join(lines) + "\r\n\r\n")
    data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    if method != "HEAD":
        if out: open(out, "wb").write(data)
        else: sys.stdout.buffer.write(data)
    if write_out:
        sys.stdout.write(write_out.replace("\\n", "\n").replace("%{http_code}", str(code)))
    sys.exit(0)

# Counts the reads `name` on this node; true for the first ones that the variable `limit` names.
def late(name, limit):
    seen = db.setdefault("late", {})
    seen[name + "-" + role] = seen.get(name + "-" + role, 0) + 1
    return seen[name + "-" + role] <= int(os.environ.get(limit, "0"))

# The new node may lose one object or change one fact, so each comparison can be shown to fail.
lost = os.environ.get("STUB_LOSE_KEY") if role == "new" else None
change = os.environ.get("STUB_CHANGE") if role == "new" else None
# `ready-limits` keeps the time each probe got; one granted less than STUB_READY_DELAY runs out.
if parsed.path == "/readyz":
    with open(os.path.join(state, "ready-limits"), "a") as log:
        log.write(f"{max_time}\n")
    if float(os.environ.get("STUB_READY_DELAY", "0")) > float(max_time):
        sys.exit(28)
    reply(503 if os.environ.get("STUB_NOT_READY") else 200)
if parsed.path.startswith("/api/v1/"):
    route = parsed.path[len("/api/v1"):]
    tokens = {"Bearer stub-admin-token": "admin", "Bearer stub-session-token": "session"}
    if headers.get("authorization") not in tokens:
        reply(401)
    if route == "/system/info":
        reply(200, {"node": {"peer_id": "stub-peer"}})
    if route == "/access/users/me":
        groups = [] if change == "member" else [{"group_id": g} for g in db["groups"]]
        reply(200, {"user": {"user_id": "stub-user"}, "groups": groups})
    if route == "/access/groups" and method == "POST":
        db["groups"].append("stub-group")
        reply(201, {"group_id": "stub-group"})
    if route == "/access/groups":
        reply(200, {"groups": [{"group_id": g, "display_name": "upgrade-check", "realm_id": "r"} for g in db["groups"]]})
    if route == "/access/credentials" and method == "POST":
        reply(201, {"access_key_id": "stub-access", "access_secret": "stub-s3-secret"})
    if route == "/access/sessions" and method == "POST":
        request = json.loads(body)
        db["sessions"].append({"session_id": "stub-session", "kind": request["kind"], "label": request["label"],
                               "created_at": "t0", "expires_at": "t1", "revoked": False, "current": False})
        reply(201, {"session_id": "stub-session", "token": "stub-session-token"})
    if route == "/access/sessions":
        sessions = [dict(s, expires_at="t9") if change == "session" else s for s in db["sessions"]]
        reply(200, {"sessions": sessions})
    if route == "/metadata" and method == "POST":
        request = json.loads(body)
        db["metadata"] = {"document_id": "stub-document", "group_id": request["group_id"],
                          "document_path": request["path"], "graph_iri": "https://w3id.org/aruna/stub-document",
                          "public": False, "replicas": 1, "created_at": "t2", "updated_at": "t2",
                          "revision": "e1", "polls": 0}
        # Like the release, only a document created from an RO-Crate has a raw view; one created
        # from scaffold fields answers 404 there. STUB_RAW_MISSING names a node that loses it.
        db["crate"] = request.get("rocrate")
        reply(201, {k: v for k, v in db["metadata"].items() if k != "polls"})
    # A just accepted document reads back late: the first reads on each node that STUB_RAW_LATE
    # and STUB_SUMMARY_LATE count answer 404 and 503.
    if route == "/metadata/stub-document" and "metadata" in db:
        if late("summary", "STUB_SUMMARY_LATE"):
            reply(503)
        summary = {k: v for k, v in db["metadata"].items() if k != "polls"}
        if change == "metadata": summary["updated_at"] = "t3"
        reply(200, summary)
    if route == "/metadata/stub-document/rocrate" and query.get("view") == "raw" and db.get("crate") \
            and os.environ.get("STUB_RAW_MISSING") != role:
        if late("raw", "STUB_RAW_LATE"):
            reply(404)
        db["metadata"]["polls"] += 1
        pending = os.environ.get("STUB_METADATA_PENDING") and db["metadata"]["polls"] < 2
        projection = "pending" if pending else os.environ.get("STUB_METADATA_STATE", "materialized")
        graph = [dict(e, name="changed") if change == "entity" and e["@id"] == "./" else e
                 for e in db["crate"]["@graph"]]
        raw = {"raw": {"@context": db["crate"]["@context"], "@graph": graph},
               "winning_event_id": "e1", "projection_state": projection,
               "context_digest": "c1", "dataset_digest": "d1"}
        # A projection at other digests, as after a damaging upgrade, has no projected event id.
        if projection == "materialized" and os.environ.get("STUB_UNPROJECTED") != role:
            raw["projected_event_id"] = "e1"
        reply(200, raw)
    # The full view renders the projected graph: the root under the graph IRI, and on the new node
    # in another entity order. STUB_ROCRATE_MISSING names a node whose projection does not answer.
    if route == "/metadata/stub-document/rocrate" and query.get("view", "full") == "full" \
            and db.get("crate"):
        if os.environ.get("STUB_ROCRATE_MISSING") == role:
            reply(503)
        iri = db["metadata"]["graph_iri"]
        rooted = lambda v: iri if v == "./" else {"@id": iri} if v == {"@id": "./"} else v
        graph = [{k: rooted(v) for k, v in e.items()} for e in db["crate"]["@graph"]]
        if change == "projection":
            graph = [{k: v for k, v in e.items() if k != "description"} for e in graph]
        if role == "new":
            graph.reverse()
        reply(200, {"rocrate": {"@context": db["crate"]["@context"], "@graph": graph},
                    "total_data_entities": None, "returned_data_entities": None,
                    "next_offset": None, "next_cursor": None, "revision": "e1"})
    reply(404)
if user != "stub-access:stub-s3-secret":
    reply(403)
bucket, _, key = parsed.path[1:].partition("/")
objects = db["objects"]
if not key and method == "PUT":
    reply(200)
if not key:
    listed = sorted(objects.items(), reverse=change == "order")
    rows = ""
    for k, o in listed:
        if k == lost: continue
        size = o["size"] + 1 if change == "size" and k == "data/sequence.txt" else o["size"]
        etag = '"changed"' if change == "etag" and k == "notes/readme.txt" else o["etag"]
        rows += f"<Contents><Key>{k}</Key><Size>{size}</Size><ETag>{etag}</ETag></Contents>"
    reply(200, f'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{rows}</ListBucketResult>'.encode())
if method == "POST" and "uploads" in query:
    reply(200, b"<InitiateMultipartUploadResult><UploadId>stub upload+1</UploadId></InitiateMultipartUploadResult>")
if method == "PUT" and "partNumber" in query:
    etag = '"%s"' % hashlib.md5(body).hexdigest()
    open(os.path.join(state, "part-" + query["partNumber"]), "wb").write(body)
    db["parts"][query["partNumber"]] = [etag, query["uploadId"]]
    reply(200, head={"ETag": etag})
blob = os.path.join(state, hashlib.sha256(key.encode()).hexdigest())
if method == "POST" and "uploadId" in query:
    joined = b"".join(open(os.path.join(state, "part-" + n), "rb").read()
                      for n in sorted(db["parts"], key=int)
                      if db["parts"][n][1] == query["uploadId"] and db["parts"][n][0] in body.decode())
    open(blob, "wb").write(joined)
    objects[key] = {"size": len(joined), "etag": '"stub-%d"' % len(db["parts"]), "headers": {}}
    reply(200, b"<CompleteMultipartUploadResult/>")
if method == "PUT":
    open(blob, "wb").write(body)
    kept = {k: v for k, v in headers.items() if k == "content-type" or k.startswith("x-amz-meta-")}
    objects[key] = {"size": len(body), "etag": '"%s"' % hashlib.md5(body).hexdigest(), "headers": kept}
    reply(200)
if key not in objects or key == lost:
    reply(404)
content = open(blob, "rb").read()
if change == "body" and key == "data/sequence.txt":
    content += b"x"
head = dict(objects[key]["headers"])
if change == "type" and key == "notes/readme.txt":
    head["content-type"] = "application/octet-stream"
if change == "meta" and key == "notes/readme.txt":
    head.pop("x-amz-meta-written-by", None)
reply(200, content, head)
STUB
  chmod +x "$FAKE_BIN/docker" "$FAKE_BIN/curl"
}

# Runs the script against fresh stub state; extra environment comes before `--`.
run_check() {
  rm -rf "$STATE" "$REPO/target"
  mkdir -p "$STATE"
  : >"$TRACE"
  : >"$CALLS"
  : >"$RUNS"
  local -a extra=()
  while (($# > 0)) && [[ "$1" != "--" ]]; do
    extra+=("$1")
    shift
  done
  shift
  OUT="$(env PATH="$FAKE_BIN:$PATH" STATE="$STATE" TRACE="$TRACE" CALLS="$CALLS" RUNS="$RUNS" \
    PROXIED="$PROXIED" STUB_NEW_IMAGE="$NEW" STUB_LAYOUT="$LAYOUT" ${extra[@]+"${extra[@]}"} \
    bash "$SCRIPT" "$@" 2>&1)"
  RC=$?
}

check_no_secrets() {
  local secret
  for secret in "${SECRETS[@]}"; do
    check_lacks "$1 prints no $secret" "$OUT" "$secret"
  done
}

# The evidence folder a failed run kept.
evidence() {
  find "$REPO/target/upgrade-check" -mindepth 1 -maxdepth 1 -name 'evidence-*'
}

write_stubs
: >"$PROXIED"
# The new image expects the layout number of this build; the old release wrote the one before.
LAYOUT="$(sed -n 's/^pub const LAYOUT_NUMBER: u32 = \([0-9]*\);$/\1/p' \
  "$ROOT_DIR/domain/core/src/structs/identity/node_layout.rs")"
[[ "$LAYOUT" =~ ^[0-9]+$ ]] || { echo "no layout number in node_layout.rs" >&2; exit 1; }
SNAPSHOTS="doctor $NEW snapshot /data /digest/node
doctor $NEW snapshot /data/document-sync /digest/document-sync"
DOCTOR_USER="user=$(id -u):$(id -g) "

# Case 1: help and argument errors run nothing.
run_check -- --help
check_eq "help exits 0" 0 "$RC"
check_has "help names the migrate step" "$OUT" "aruna-doctor migrate /data"
run_check -- --bogus
check_eq "unknown argument fails" 1 "$RC"
check_has "unknown argument is named" "$OUT" "unknown argument: --bogus"
run_check -- --old-image "$OLD"
check_eq "missing new image fails" 1 "$RC"
check_has "missing new image is named" "$OUT" "--new-image or ARUNA_UPGRADE_NEW_IMAGE is required"
check_eq "argument errors run no docker command" "" "$(cat "$TRACE")"

# Case 2: a full upgrade from the release of the previous layout runs every step in order.
run_check ARUNA_UPGRADE_OLD_IMAGE="$OLD" ARUNA_UPGRADE_NEW_IMAGE="$NEW" --
check_eq "upgrade passes" 0 "$RC"
check_has "upgrade prints the pass line" "$OUT" "PASS upgrade check from $OLD to $NEW"
expected_trace="pull $OLD
network create
run-node $OLD
stop old
doctor $OLD recover-admin
doctor $OLD create-token --oidc-username upgrade-admin --oidc-password unused --bootstrap-secret stub-bootstrap-secret
start old
stop old
doctor $NEW info
$SNAPSHOTS
run-node $NEW
wait refused
$SNAPSHOTS
doctor $NEW migrate /data
doctor $NEW info
$SNAPSHOTS
doctor $NEW migrate /data
$SNAPSHOTS
run-node $NEW
doctor $NEW info
rm old
rm refused
rm new
network rm"
check_eq "steps run in the documented order" "$expected_trace" "$(cat "$TRACE")"
check_has "the refusal names the layout numbers" "$OUT" \
  "the old data holds layout $((LAYOUT - 1)); the new image expects layout $LAYOUT"
check_has "the refusal is checked" "$OUT" "refused the old data with exit code 81 and changed nothing"
check_has "the second migrate is checked" "$OUT" "a second run changed nothing"
check_eq "every write goes to the old node" "" \
  "$(grep -E '^(PUT|POST) ' "$CALLS" | grep -v ' old$')"
check_eq "every request goes to a node address on the run network" "" \
  "$(grep -v ' http://10\.89\.0\.[0-9]*:[0-9]*/' "$CALLS")"
check_has "the restarted old node is asked at its new address" "$(grep ' old$' "$CALLS")" \
  " http://10.89.0.3:"
check_eq "the new node is asked at its own address" "" \
  "$(grep ' new$' "$CALLS" | grep -v ' http://10\.89\.0\.4:')"
check_has "objects are read from the new node" "$(grep ' new$' "$CALLS")" "/upgrade-check/multipart/parts.bin"
check_has "metadata is read from the new node" "$(grep ' new$' "$CALLS")" "/metadata/stub-document/rocrate?view=raw"
check_has "the projected RO-Crate is read from the new node" "$(grep ' new$' "$CALLS")" \
  "/metadata/stub-document/rocrate new"
check_eq "the document is created from an RO-Crate, the kind the release shows raw" "yes" \
  "$(python3 -c 'import json, sys; print("yes" if json.load(open(sys.argv[1])).get("crate") else "no")' \
    "$STATE/db.json")"
check_eq "every doctor run mounts the data directory" "" "$(grep '^doctor ' "$RUNS" | grep -v '/data:/data')"
check_eq "every doctor run uses the host user" "" "$(grep '^doctor ' "$RUNS" | grep -v "$DOCTOR_USER")"
check_eq "migrate, info and snapshot run with the new image" "" \
  "$(grep -E '^doctor [^ ]+ (migrate|info|snapshot) ' "$RUNS" | grep -v "^doctor $NEW ")"
check_eq "the old doctor mints the admin" "" \
  "$(grep -E '^doctor [^ ]+ (recover-admin|create-token) ' "$RUNS" | grep -v "^doctor $OLD ")"
check_eq "migrate and info read the node configuration" "" \
  "$(grep -E '^doctor [^ ]+ (migrate|info) ' "$RUNS" | grep -v '/run/.env:ro')"
check_eq "both starts of the new image mount the data directory" "2" \
  "$(grep -c "^node $NEW ${DOCTOR_USER}mounts=.*/data:/data" "$RUNS")"
check_has "the run makes a network named after itself" "$(cat "$RUNS")" "network aruna-upgrade-run-"
check_eq "every node runs on the network of the run" "" \
  "$(grep '^node ' "$RUNS" | grep -v ' network=stub-network ')"
check_eq "no node publishes a port" "" "$(grep '^node ' "$RUNS" | grep -v ' ports=$')"
check_has "the network of the run is internal" "$(cat "$RUNS")" " options=--internal"
check_eq "the doctor runs without a network until the last info" "" \
  "$(grep '^doctor ' "$RUNS" | sed '$d' | grep -v ' network=none$')"
last_doctor="$(grep '^doctor ' "$RUNS" | tail -n 1)"
check_has "the last doctor run is info" "$last_doctor" "doctor $NEW info "
check_eq "the last info shares the network of the new node" "yes" \
  "$([[ "$last_doctor" == *" network=container:aruna-upgrade-run-"*"-new" ]] && echo yes)"
check_eq "the run directory is removed" "" "$(ls "$REPO/target/upgrade-check")"
check_no_secrets "upgrade"
script_code="$(sed -n 's/^REFUSED_EXIT_CODE=//p' "$SCRIPT")"
node_code="$(sed -n 's/^pub const REFUSED_EXIT_CODE: i32 = \([0-9]*\);$/\1/p' \
  "$ROOT_DIR/domain/core/src/structs/identity/node_layout.rs")"
check_eq "the refusal exit code is the node's" "$node_code" "$script_code"

# Case 3: flags win over the environment; --keep keeps the stopped containers, their network and
# the directory.
run_check ARUNA_UPGRADE_OLD_IMAGE=registry.test/aruna:ignored STUB_NO_LOCAL=1 STUB_METADATA_PENDING=1 -- \
  --old-image "$OLD" --new-image "$NEW" --keep
check_eq "kept upgrade passes" 0 "$RC"
check_has "flags choose the old image" "$(head -n 1 "$TRACE")" "pull $OLD"
check_has "a missing new image is pulled" "$(cat "$TRACE")" "pull $NEW"
check_lacks "keep removes no container" "$(cat "$TRACE")" "rm "
check_eq "keep stops the new node" "stop new" "$(tail -n 1 "$TRACE")"
kept="$(find "$REPO/target/upgrade-check" -mindepth 1 -maxdepth 1)"
check_has "keep leaves the read-back files" "$(ls "$kept")" "after.txt"
check_lacks "keep keeps the network" "$(cat "$TRACE")" "network rm"
check_eq "the node listens on every address of its container" "" \
  "$(grep -E '^(SOCKET|OPS_SOCKET|S3)_ADDRESS=' "$kept/.env" | grep -v '=0\.0\.0\.0:')"
check_has "the peer endpoint stays on the container loopback" "$(cat "$kept/.env")" \
  "P2P_SOCKET_ADDRESS=127.0.0.1:"
check_eq "the node has three public addresses" 3 \
  "$(grep -cE '^(API_PUBLIC_URL|S3_PUBLIC_URL|S3_HOST)=' "$kept/.env")"
check_eq "the public addresses name the container loopback" "" \
  "$(grep -E '^(API_PUBLIC_URL|S3_PUBLIC_URL|S3_HOST)=' "$kept/.env" | grep -vE '=(http://)?127\.0\.0\.1:')"
check_has "the node gets a long drain" "$(cat "$kept/.env")" "ARUNA_SHUTDOWN_GRACE_SECS=60"
check_eq "both nodes saw the same facts" "$(cat "$kept/before.txt")" "$(cat "$kept/after.txt")"
check_eq "a pending projection is awaited" "materialized" \
  "$(sed -n 's/^metadata stub-document projection_state "\(.*\)"$/\1/p' "$kept/before.txt")"
# Each fact kind of the comparison: dropping one from the snapshot fails here.
for fact in "node stub-peer" "user stub-user" "member stub-group" 'group stub-group name "upgrade-check"' \
  'session stub-session kind "api"' 'session stub-session created_at "t0"' \
  'session stub-session expires_at "t1"' 'session stub-session revoked false' \
  "session-user stub-user" 'metadata stub-document group_id "stub-group"' \
  'metadata stub-document document_path "upgrade-check/record"' \
  'metadata stub-document updated_at "t2"' 'metadata stub-document winning_event_id "e1"' \
  'metadata stub-document entity {"@id": "./", "@type": "Dataset", "datePublished": "2026-12-15", "description": "Written by the old release", "name": "Upgrade check"}' \
  'metadata stub-document projected_event_id equals winning_event_id' \
  'metadata stub-document rocrate revision "e1"' \
  'metadata stub-document rocrate @context "https://w3id.org/ro/crate/1.2/context"' \
  'metadata stub-document rocrate entity {"@id": "https://w3id.org/aruna/stub-document", "@type": "Dataset", "datePublished": "2026-12-15", "description": "Written by the old release", "name": "Upgrade check"}' \
  'metadata stub-document rocrate entity {"@id": "ro-crate-metadata.json", "@type": "CreativeWork", "about": {"@id": "https://w3id.org/aruna/stub-document"}' \
  "listing data/sequence.txt empty.txt multipart/parts.bin notes/readme.txt" \
  "object data/sequence.txt size 108894" "object data/sequence.txt sha256 " \
  "object notes/readme.txt etag " "object multipart/parts.bin size 6291457" \
  "object notes/readme.txt header content-type text/plain" \
  "object notes/readme.txt header x-amz-meta-purpose upgrade-check" \
  "object notes/readme.txt header x-amz-meta-written-by old-release"; do
  check_has "the comparison holds: $fact" "$(cat "$kept/before.txt")" "$fact"
done

# Case 4: the default old image is the floating tag of the newest release; a kill fails the stop.
run_check STUB_STOP_CODES=137 -- --new-image "$NEW"
check_has "the default old image is v3" "$(head -n 1 "$TRACE")" "pull ghcr.io/arunaengine/aruna:v3"
check_eq "a node killed on stop fails the check" 1 "$RC"
check_has "the stop failure is named" "$OUT" "exited with code 137 when it was stopped"
check_has "a failure prints the fail line" "$OUT" "FAIL upgrade check"

# Case 5: the stop before migrate is checked as strictly, and its failure runs no migration.
run_check STUB_STOP_CODES="0 75" -- --old-image "$OLD" --new-image "$NEW"
check_eq "a forced exit before migrate fails" 1 "$RC"
check_has "the forced exit is named" "$OUT" "exited with code 75 when it was stopped"
check_eq "the forced exit comes from the second stop" 2 "$(grep -c '^stop old$' "$TRACE")"
check_lacks "a failed stop runs no migration" "$(cat "$TRACE")" "migrate"

# Case 6: the documented incomplete drain (exit code 1) is logged, and the data decides.
run_check STUB_STOP_CODES="1 1" -- --old-image "$OLD" --new-image "$NEW"
check_eq "an incomplete drain passes when the data reads back" 0 "$RC"
check_has "the incomplete drain is logged" "$OUT" "reported an incomplete drain (exit code 1)"
check_no_secrets "incomplete drain"

# Case 7: an object the new node no longer shows fails the comparison and keeps the evidence.
run_check STUB_LOSE_KEY=notes/readme.txt -- --old-image "$OLD" --new-image "$NEW"
check_eq "a lost object fails the check" 1 "$RC"
check_has "the comparison names the object" "$OUT" "-object notes/readme.txt"
check_has "the failure prints the fail line" "$OUT" "FAIL upgrade check from $OLD to $NEW"
check_has "the failure prints the migrate report" "$OUT" "\"layout_after\": $LAYOUT"
check_has "the failure prints the log of the new node" "$OUT" "Last log lines of"
check_eq "a failed run removes every container" "rm old
rm refused
rm new" "$(grep '^rm ' "$TRACE")"
kept="$(evidence)"
check_eq "a failed run removes its directory" "$(basename "$kept")" "$(ls "$REPO/target/upgrade-check")"
for file in before.txt after.txt expected.txt migrate.json migrate-again.json layout-old.json \
  old.log refused.log new.log; do
  check_eq "the evidence keeps $file" "yes" "$([[ -s "$kept/$file" ]] && echo yes)"
done
for secret in "${SECRETS[@]}"; do
  check_eq "the evidence holds no $secret" "" "$(grep -rlF "$secret" "$kept")"
done
check_has "the evidence redacts the logs" "$(cat "$kept/old.log")" "[redacted]"
check_eq "the evidence holds no data" "" "$(find "$kept" -mindepth 1 -type d)"
check_no_secrets "failed upgrade"

# Case 8: a changed fact of any kind on the new node fails the comparison and names the fact.
for change in "body:-object data/sequence.txt sha256" "size:-object data/sequence.txt size" \
  "etag:-object notes/readme.txt etag" "type:-object notes/readme.txt header content-type" \
  "meta:-object notes/readme.txt header x-amz-meta-written-by" "order:-listing data/sequence.txt" \
  "member:-member stub-group" "session:-session stub-session expires_at" \
  "metadata:-metadata stub-document updated_at" "entity:-metadata stub-document entity" \
  "projection:-metadata stub-document rocrate entity"; do
  run_check STUB_CHANGE="${change%%:*}" -- --old-image "$OLD" --new-image "$NEW"
  check_eq "a changed ${change%%:*} fails the check" 1 "$RC"
  check_has "the comparison names the changed ${change%%:*}" "$OUT" "${change#*:}"
done

# Case 9: when both images expect one layout number, the new image starts without a refusal.
run_check STUB_OLD_LAYOUT="$LAYOUT" -- --old-image "$OLD" --new-image "$NEW"
check_eq "an upgrade within one layout passes" 0 "$RC"
check_lacks "no refusal is started" "$(cat "$TRACE")" "wait refused"
check_has "the shared layout is logged" "$OUT" "both images expect one layout number"
# Data of a release before layout numbers is refused and migrated the same way.
run_check STUB_OLD_LAYOUT=null -- --old-image "$OLD" --new-image "$NEW"
check_eq "an upgrade from before layout numbers passes" 0 "$RC"
check_has "the missing number is named" "$OUT" \
  "the old data holds layout null; the new image expects layout $LAYOUT"

# Case 10: every way the layout gate can break fails the check before the new node serves.
run_check STUB_NO_REFUSAL=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a new image that starts on old data fails" 1 "$RC"
check_has "the missing refusal is named" "$OUT" "did not stop on the old data"
check_lacks "no migration follows a missing refusal" "$(cat "$TRACE")" "migrate"
run_check STUB_REFUSE_CODE=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a refusal with the crash code fails" 1 "$RC"
check_has "the wrong code is named" "$OUT" "exited with code 1 on the old data, not with 81"
run_check STUB_REFUSED_WRITES=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a refused start that writes a row fails" 1 "$RC"
check_has "the written row is named" "$OUT" "the refused start changed the data directory"
run_check STUB_INFO_BLIND=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "an unread layout fails" 1 "$RC"
check_has "the unread layout is named" "$OUT" "could not read the layout: no database at /data"
run_check STUB_LAYOUT_AFTER=$((LAYOUT + 1)) -- --old-image "$OLD" --new-image "$NEW"
check_eq "a migrate report with another layout fails" 1 "$RC"
check_has "the reported layout is named" "$OUT" \
  "layout_after is $((LAYOUT + 1)) instead of $LAYOUT"
run_check STUB_REMIGRATE_TOUCH=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a second migrate that changes data fails" 1 "$RC"
check_has "the second migrate change is named" "$OUT" "a second aruna-doctor migrate changed the data"

# Case 11: a migrate that leaves unknown rows fails with its report and keeps it as evidence.
run_check STUB_UNKNOWN_ROWS=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "unknown rows fail the check" 1 "$RC"
check_has "the migrate failure is named" "$OUT" "aruna-doctor migrate failed (its report is above)"
check_has "the unknown rows are printed" "$OUT" "audit/00: no shape"
check_has "the evidence keeps the migrate report" "$(cat "$(evidence)/migrate.json")" "unknown_rows"
check_lacks "no node starts on unmigrated data" "$(tail -n 4 "$TRACE")" "run-node $NEW"

# Case 12: a metadata document that fails to materialize stops the workload.
run_check STUB_METADATA_STATE=failed -- --old-image "$OLD" --new-image "$NEW"
check_eq "a failed projection fails the check" 1 "$RC"
check_has "the failed projection is named" "$OUT" "the metadata document stub-document failed to materialize"
check_eq "a failed projection is asked once" 1 \
  "$(grep -c "/metadata/stub-document/rocrate?view=raw old$" "$CALLS")"

# Case 13: the release accepts a create before its raw view reads back, so a 404 is waited out on
# either node; a raw view that answers 404 until the cap fails with that answer.
run_check STUB_RAW_LATE=2 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a raw view that answers 404 at first passes" 0 "$RC"
for node in old new; do
  check_eq "the raw view on the $node node is asked again after a 404" 4 \
    "$(grep -c "/metadata/stub-document/rocrate?view=raw $node$" "$CALLS")"
done
for node in old new; do
  run_check STUB_RAW_MISSING="$node" ARUNA_UPGRADE_METADATA_TIMEOUT_SECS=2 -- \
    --old-image "$OLD" --new-image "$NEW"
  check_eq "a raw view missing on the $node node fails the check" 1 "$RC"
  check_has "the missing raw view on the $node node is named with its answer" "$OUT" \
    "the raw view of the metadata document stub-document still answers 404 after 2s"
done

# Case 14: the summary of a just accepted document may answer 503 for a moment; the wait outlasts
# it on either node, and a summary that answers 503 until the cap fails with that answer.
run_check STUB_SUMMARY_LATE=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a summary that answers 503 at first passes" 0 "$RC"
for node in old new; do
  check_eq "the summary on the $node node is asked again after a 503" 3 \
    "$(grep -c "/metadata/stub-document $node$" "$CALLS")"
done
run_check STUB_SUMMARY_LATE=1000 ARUNA_UPGRADE_METADATA_TIMEOUT_SECS=2 -- \
  --old-image "$OLD" --new-image "$NEW"
check_eq "a summary that keeps answering 503 fails the check" 1 "$RC"
check_has "the unanswered summary is named with its answer" "$OUT" \
  "the summary of the metadata document stub-document still answers 503 after 2s"
check_has "the summary is asked with a time limit" "$(cat "$STATE/limits")" "/metadata/stub-document? "
check_eq "no summary request may outlast the cap" "" "$(awk '$2 < 1 || $2 > 2' "$STATE/limits")"

# Case 15: the projected RO-Crate must read back on the old node, at its winning event, and stay
# the same on the new node; raw and summary reads alone do not show a damaged projection.
run_check STUB_CHANGE=projection -- --old-image "$OLD" --new-image "$NEW"
check_eq "a damaged projection fails the check" 1 "$RC"
check_lacks "a damaged projection keeps the raw view" "$OUT" "-metadata stub-document entity"
for node in old new; do
  run_check STUB_UNPROJECTED="$node" -- --old-image "$OLD" --new-image "$NEW"
  check_eq "a projection behind the winning event on the $node node fails the check" 1 "$RC"
  check_has "the projected event id on the $node node is named" "$OUT" \
    "metadata stub-document projected_event_id equals winning_event_id"
  run_check STUB_ROCRATE_MISSING="$node" -- --old-image "$OLD" --new-image "$NEW"
  check_eq "a projection missing on the $node node fails the check" 1 "$RC"
  check_has "the missing projection on the $node node is named" "$OUT" \
    'metadata stub-document rocrate @context "https://w3id.org/ro/crate/1.2/context"'
done
check_has "a projection missing on the new node is a failed read" "$OUT" "+rocrate unreadable"
run_check STUB_UNPROJECTED=new -- --old-image "$OLD" --new-image "$NEW"
check_has "the projected event id is named with both ids" "$OUT" \
  '+metadata stub-document projected_event_id null is not winning_event_id "e1"'

# Case 16: no wait outlasts its cap. Each metadata request and readiness probe gets only the time
# left, an answer the cap would not wait for fails, and a hanging state query ends the wait.
run_check STUB_METADATA_HANG=1 ARUNA_UPGRADE_METADATA_TIMEOUT_SECS=2 -- \
  --old-image "$OLD" --new-image "$NEW"
check_eq "metadata requests that run out fail the check" 1 "$RC"
check_has "the requests that ran out are named" "$OUT" \
  "the raw view of the metadata document stub-document still gives no answer after 2s"
check_has "the raw view is asked with a time limit" "$(cat "$STATE/limits")" "/rocrate?view=raw "
check_eq "no raw view request may outlast the cap" "" "$(awk '$2 < 1 || $2 > 2' "$STATE/limits")"
run_check STUB_NOT_READY=1 ARUNA_UPGRADE_READY_TIMEOUT_SECS=2 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a node that never gets ready fails the check" 1 "$RC"
check_has "the readiness cap is named" "$OUT" "-old was not ready after 2s"
check_eq "no readiness probe may outlast the cap" "" "$(awk '$1 < 1 || $1 > 2' "$STATE/ready-limits")"
run_check STUB_READY_DELAY=4 ARUNA_UPGRADE_READY_TIMEOUT_SECS=2 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a readiness answer later than the cap fails the check" 1 "$RC"
check_has "the late readiness answer is named" "$OUT" "-old was not ready after 2s"
check_eq "no late readiness probe may outlast the cap" "" \
  "$(awk '$1 < 1 || $1 > 2' "$STATE/ready-limits")"
run_check STUB_NOT_READY=1 STUB_INSPECT_HANG=30 ARUNA_UPGRADE_READY_TIMEOUT_SECS=2 -- \
  --old-image "$OLD" --new-image "$NEW"
check_eq "a hanging state query fails the check" 1 "$RC"
check_has "the hanging state query is named" "$OUT" "docker inspect gave no state of"
check_has "the hanging state query ends at the cap" "$OUT" "-old within 2s"

# Case 17: the cleanup touches only the containers this run made. One it cannot stop or remove, or
# a Docker that cannot list them, fails an otherwise passing run and keeps the run directory.
run_check STUB_FOREIGN=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a run beside another run's container passes" 0 "$RC"
check_lacks "the cleanup leaves another run's container" "$(cat "$TRACE")" " foreign"
run_check STUB_CLEANUP_FAIL=new -- --old-image "$OLD" --new-image "$NEW"
check_eq "a container that cannot be removed fails the check" 1 "$RC"
check_lacks "a failed removal prints no pass line" "$OUT" "PASS upgrade check"
check_has "a failed removal prints the fail line" "$OUT" "FAIL upgrade check from $OLD to $NEW"
kept="$(find "$REPO/target/upgrade-check" -mindepth 1 -maxdepth 1 -name 'run-*')"
check_has "a failed removal names the kept directory" "$OUT" "kept $kept"
check_eq "a failed removal keeps the run directory" "yes" "$([[ -d "$kept/data" ]] && echo yes)"
check_eq "a failed removal still removes the other containers" "rm old
rm refused
rm new" "$(grep '^rm ' "$TRACE")"
kept="$(evidence)"
for file in before.txt after.txt migrate.json new.log; do
  check_eq "a failed removal keeps $file as evidence" "yes" "$([[ -s "$kept/$file" ]] && echo yes)"
done
for secret in "${SECRETS[@]}"; do
  check_eq "the evidence of a failed removal holds no $secret" "" "$(grep -rlF "$secret" "$kept")"
done
check_eq "the evidence of a failed removal holds no data" "" "$(find "$kept" -mindepth 1 -type d)"
run_check STUB_CLEANUP_FAIL=new -- --old-image "$OLD" --new-image "$NEW" --keep
check_eq "a container that cannot be stopped fails a kept run" 1 "$RC"
check_has "the failed stop is named" "$OUT" \
  "Could not stop or remove every container or network of this run"
run_check STUB_NETWORK_RM_FAIL=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "a network that cannot be removed fails the check" 1 "$RC"
check_has "the failed network removal is named" "$OUT" \
  "Could not stop or remove every container or network of this run"
run_check STUB_PS_FAIL=1 -- --old-image "$OLD" --new-image "$NEW"
check_eq "containers that cannot be listed fail the check" 1 "$RC"
check_lacks "unlisted containers print no pass line" "$OUT" "PASS upgrade check"
check_eq "unlisted containers keep the run directory" "1" \
  "$(find "$REPO/target/upgrade-check" -mindepth 1 -maxdepth 1 -name 'run-*' | wc -l)"

check_eq "no request of any run can go through a proxy of the host" "" "$(cat "$PROXIED")"

if ((FAILED > 0)); then
  printf '%d test(s) failed\n' "$FAILED" >&2
  exit 1
fi
