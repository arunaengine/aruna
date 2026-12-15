#!/usr/bin/env bash
# Contract test for scripts/upgrade_check.sh; stub docker and curl binaries stand in for both nodes.
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

set -uo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/aruna-upgrade-check.XXXXXX")"
FAKE_BIN="$WORK_DIR/bin"
# The script keeps its runs under <repository>/target, so it runs from a copy in WORK_DIR.
REPO="$WORK_DIR/repo"
SCRIPT="$REPO/scripts/upgrade_check.sh"
STATE="$WORK_DIR/state"
TRACE="$WORK_DIR/trace.log"
CALLS="$WORK_DIR/calls.log"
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
# Containers are named <run>-old and <run>-new; the trace keeps the suffix.
last="${*: -1}"
case "$1" in
  pull) echo "pull $last" >>"$TRACE" ;;
  image)
    if [[ "$3" == "-f" ]]; then echo "sha256:stub"; elif [[ "${STUB_NO_LOCAL:-0}" == "1" ]]; then exit 1; fi
    ;;
  inspect) [[ "$3" == *ExitCode* ]] && echo "${STUB_EXIT_CODE:-0}" || echo true ;;
  logs) echo "stub node log" ;;
  stop) echo "stop ${last##*-}" >>"$TRACE"; rm -f "$STATE/running" ;;
  start) echo "start ${last##*-}" >>"$TRACE"; cp "$STATE/container-${last##*-}" "$STATE/running" ;;
  rm) echo "rm ${last##*-}" >>"$TRACE" ;;
  run)
    shift
    detach=0 name="" doctor=0
    while [[ "$1" == -* ]]; do
      case "$1" in
        -d) detach=1; shift ;;
        --rm) shift ;;
        --name) name=$2; shift 2 ;;
        --entrypoint) doctor=1; shift 2 ;;
        --network | --user | -v | -e) shift 2 ;;
        *) echo "unexpected docker run option $1" >&2; exit 1 ;;
      esac
    done
    image=$1
    shift
    if ((detach)); then
      echo "run-node $image" >>"$TRACE"
      role "$image" >"$STATE/container-${name##*-}"
      cp "$STATE/container-${name##*-}" "$STATE/running"
      exit 0
    fi
    ((doctor)) || exit 1
    echo "doctor $image $*" >>"$TRACE"
    case "$1" in
      recover-admin) printf 'minted\nstub-bootstrap-secret\n' ;;
      create-token) [[ "$*" == *"--bootstrap-secret stub-bootstrap-secret"* ]] && echo stub-admin-token ;;
      migrate) echo '{"rewritten": 0}' ;;
      info) [[ "${ARUNA_TOKEN:-}" == stub-admin-token ]] && echo '{"config": {}, "endpoint_info": {}}' ;;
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
while args:
    arg = args.pop(0)
    if arg in ("-X", "-H", "-d", "--data-binary", "-D", "-o", "-m", "--aws-sigv4", "--user"):
        value = args.pop(0)
        if arg == "-X": method = value
        elif arg == "-H":
            name, _, text = value.partition(":")
            headers[name.strip().lower()] = text.strip()
        elif arg == "-d": body = value.encode()
        elif arg == "--data-binary": body = open(value[1:], "rb").read()
        elif arg == "-D": dump = value
        elif arg == "-o": out = value
        elif arg == "--user": user = value
    elif arg == "-I": method = "HEAD"
    elif arg.startswith("-"): pass
    else: url = arg
parsed = urllib.parse.urlsplit(url)
query = dict(urllib.parse.unquote(p).partition("=")[::2] for p in parsed.query.split("&") if p)
role = open(os.path.join(state, "running")).read().strip() if os.path.exists(os.path.join(state, "running")) else None
with open(os.environ["CALLS"], "a") as log:
    log.write(f"{method} {url} {role}\n")
if role is None:
    sys.exit(7)
db_path = os.path.join(state, "db.json")
db = json.load(open(db_path)) if os.path.exists(db_path) else {"groups": [], "sessions": [], "objects": {}, "parts": {}}

def reply(code, payload=b"", head=None):
    json.dump(db, open(db_path, "w"))
    if code >= 400:
        sys.stderr.write(f"curl: (22) The requested URL returned error: {code}\n")
        sys.exit(22)
    lines = [f"HTTP/1.1 {code} OK"] + [f"{k}: {v}" for k, v in (head or {}).items()]
    if dump == "-" or method == "HEAD":
        sys.stdout.write("\r\n".join(lines) + "\r\n\r\n")
    data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    if method != "HEAD":
        if out: open(out, "wb").write(data)
        else: sys.stdout.buffer.write(data)
    sys.exit(0)

lost = os.environ.get("STUB_LOSE_KEY") if role == "new" else None
if parsed.path == "/readyz":
    reply(200)
if parsed.path.startswith("/api/v1/"):
    route = parsed.path[len("/api/v1"):]
    tokens = {"Bearer stub-admin-token": "admin", "Bearer stub-session-token": "session"}
    if headers.get("authorization") not in tokens:
        reply(401)
    if route == "/system/info":
        reply(200, {"node": {"peer_id": "stub-peer"}})
    if route == "/access/users/me":
        reply(200, {"user": {"user_id": "stub-user"}, "groups": [{"group_id": g} for g in db["groups"]]})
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
        reply(200, {"sessions": db["sessions"]})
    reply(404)
if user != "stub-access:stub-s3-secret":
    reply(403)
bucket, _, key = parsed.path[1:].partition("/")
objects = db["objects"]
if not key and method == "PUT":
    reply(200)
if not key:
    rows = "".join(f"<Contents><Key>{k}</Key><Size>{o['size']}</Size><ETag>{o['etag']}</ETag></Contents>"
                   for k, o in sorted(objects.items()) if k != lost)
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
reply(200, open(blob, "rb").read(), objects[key]["headers"])
STUB
  chmod +x "$FAKE_BIN/docker" "$FAKE_BIN/curl"
}

# Runs the script against fresh stub state; extra environment comes before `--`.
run_check() {
  rm -rf "$STATE" "$REPO/target"
  mkdir -p "$STATE"
  : >"$TRACE"
  : >"$CALLS"
  local -a extra=()
  while (($# > 0)) && [[ "$1" != "--" ]]; do
    extra+=("$1")
    shift
  done
  shift
  OUT="$(env PATH="$FAKE_BIN:$PATH" STATE="$STATE" TRACE="$TRACE" CALLS="$CALLS" \
    STUB_NEW_IMAGE="$NEW" "${extra[@]}" bash "$SCRIPT" "$@" 2>&1)"
  RC=$?
}

check_no_secrets() {
  local secret
  for secret in "${SECRETS[@]}"; do
    check_lacks "$1 prints no $secret" "$OUT" "$secret"
  done
}

write_stubs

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

# Case 2: a full upgrade with images from the environment runs every step in order.
run_check ARUNA_UPGRADE_OLD_IMAGE="$OLD" ARUNA_UPGRADE_NEW_IMAGE="$NEW" --
check_eq "upgrade passes" 0 "$RC"
check_has "upgrade prints the pass line" "$OUT" "PASS upgrade check from $OLD to $NEW"
expected_trace="pull $OLD
run-node $OLD
stop old
doctor $OLD recover-admin
doctor $OLD create-token --oidc-username upgrade-admin --oidc-password unused --bootstrap-secret stub-bootstrap-secret
start old
stop old
doctor $NEW migrate /data
run-node $NEW
doctor $NEW info
rm old
rm new"
check_eq "steps run in the documented order" "$expected_trace" "$(cat "$TRACE")"
check_eq "every write goes to the old node" "" \
  "$(grep -E '^(PUT|POST) ' "$CALLS" | grep -v ' old$')"
check_eq "every request goes to the loopback address" "" \
  "$(grep -v ' http://127\.0\.0\.1:[0-9]*/' "$CALLS")"
check_has "objects are read from the new node" "$(grep ' new$' "$CALLS")" "/upgrade-check/multipart/parts.bin"
check_eq "the run directory is removed" "" "$(ls "$REPO/target/upgrade-check")"
check_no_secrets "upgrade"

# Case 3: flags win over the environment; --keep keeps the stopped containers and the directory.
run_check ARUNA_UPGRADE_OLD_IMAGE=registry.test/aruna:ignored STUB_NO_LOCAL=1 -- \
  --old-image "$OLD" --new-image "$NEW" --keep
check_eq "kept upgrade passes" 0 "$RC"
check_has "flags choose the old image" "$(head -n 1 "$TRACE")" "pull $OLD"
check_has "a missing new image is pulled" "$(cat "$TRACE")" "pull $NEW"
check_lacks "keep removes no container" "$(cat "$TRACE")" "rm "
check_eq "keep stops the new node" "stop new" "$(tail -n 1 "$TRACE")"
kept="$(find "$REPO/target/upgrade-check" -mindepth 1 -maxdepth 1)"
check_has "keep leaves the read-back files" "$(ls "$kept")" "after.txt"
check_eq "the node listens on loopback only" "" \
  "$(grep -E '^(SOCKET|P2P_SOCKET|OPS_SOCKET|S3)_ADDRESS=' "$kept/.env" | grep -v '=127\.0\.0\.1:')"
check_eq "both nodes saw the same facts" "$(cat "$kept/before.txt")" "$(cat "$kept/after.txt")"

# Case 4: the default old image is the floating tag of the newest release.
run_check STUB_EXIT_CODE=137 -- --new-image "$NEW"
check_has "the default old image is v3" "$(head -n 1 "$TRACE")" "pull ghcr.io/arunaengine/aruna:v3"
check_eq "a node killed on stop fails the check" 1 "$RC"
check_has "the stop failure is named" "$OUT" "exited with code 137 when it was stopped"
check_lacks "a failed stop runs no migration" "$(cat "$TRACE")" "migrate"
check_has "a failure prints the fail line" "$OUT" "FAIL upgrade check"

# Case 5: an object the new node no longer shows fails the comparison and still cleans up.
run_check STUB_LOSE_KEY=notes/readme.txt -- --old-image "$OLD" --new-image "$NEW"
check_eq "a lost object fails the check" 1 "$RC"
check_has "the comparison names the object" "$OUT" "-object notes/readme.txt"
check_has "the failure prints the fail line" "$OUT" "FAIL upgrade check from $OLD to $NEW"
check_eq "a failed run removes both containers" "rm old
rm new" "$(grep '^rm ' "$TRACE")"
check_eq "a failed run removes its directory" "" "$(ls "$REPO/target/upgrade-check")"
check_no_secrets "failed upgrade"

if ((FAILED > 0)); then
  printf '%d test(s) failed\n' "$FAILED" >&2
  exit 1
fi
