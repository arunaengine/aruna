#!/usr/bin/env bash
# Writes a fixed workload with a released node image, upgrades its stopped data directory with
# `aruna-doctor migrate` of a new image, starts the new image on it and reads everything back.
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

set -euo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
OLD_IMAGE="${ARUNA_UPGRADE_OLD_IMAGE:-ghcr.io/arunaengine/aruna:v3}"
NEW_IMAGE="${ARUNA_UPGRADE_NEW_IMAGE:-}"
WORK_DIR=""
KEEP=0
READY_TIMEOUT_SECS="${ARUNA_UPGRADE_READY_TIMEOUT_SECS:-180}"
STOP_TIMEOUT_SECS=60
REQUEST_TIMEOUT_SECS=120
BUCKET="upgrade-check"
SESSION_LABEL="upgrade-check"
CONTAINERS=()

usage() {
  cat <<'EOF'
Usage: bash scripts/upgrade_check.sh --new-image IMAGE [--old-image IMAGE] [--keep] [--help]

Upgrades one node on this host with Docker (host network, loopback ports only) the way
docs/deployment.md describes for a new pinned release:
  1. start the old image on a fresh data directory and create the first administrator
  2. write a fixed workload: a group, an S3 credential, a second user session, and a bucket with
     an empty, a small, a larger and a multipart object, one of them with object metadata
  3. read the workload back from the old node and check it against what was written
  4. stop the old node cleanly and run `aruna-doctor migrate /data` of the new image
  5. start the new image on the same data directory, read everything back, compare it exactly
     with step 3, and run `aruna-doctor info`

  --old-image IMAGE  Released image to upgrade from (default: ARUNA_UPGRADE_OLD_IMAGE, else
                     ghcr.io/arunaengine/aruna:v3, which the release workflow moves to the
                     newest published release).
  --new-image IMAGE  Image to upgrade to, such as a local build (default:
                     ARUNA_UPGRADE_NEW_IMAGE; required).
  --keep             Keep the stopped containers and the work directory under
                     target/upgrade-check for inspection.

Prints a PASS or FAIL line and exits non-zero at the first failed step or on any difference.
EOF
}

log() {
  printf '==> %s\n' "$*" >&2
}

die() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}

cleanup() {
  local code=$?
  local container
  if ((code != 0)) && ((${#CONTAINERS[@]} > 0)); then
    docker logs --tail 40 "${CONTAINERS[${#CONTAINERS[@]} - 1]}" >&2 2>&1 || true
  fi
  for container in "${CONTAINERS[@]}"; do
    if [[ "$KEEP" == "1" ]]; then
      docker stop -t "$STOP_TIMEOUT_SECS" "$container" >/dev/null 2>&1 || true
    else
      docker rm -f "$container" >/dev/null 2>&1 || true
    fi
  done
  if [[ -n "$WORK_DIR" && "$KEEP" == "1" ]]; then
    log "Kept $WORK_DIR and the containers ${CONTAINERS[*]}"
  elif [[ -n "$WORK_DIR" ]]; then
    rm -rf "$WORK_DIR"
  fi
  if ((code == 0)); then
    printf 'PASS upgrade check from %s to %s\n' "$OLD_IMAGE" "$NEW_IMAGE"
  else
    printf 'FAIL upgrade check from %s to %s\n' "$OLD_IMAGE" "$NEW_IMAGE" >&2
  fi
  exit "$code"
}

free_port() {
  python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --old-image)
      OLD_IMAGE="${2:?--old-image needs a value}"
      shift 2
      ;;
    --new-image)
      NEW_IMAGE="${2:?--new-image needs a value}"
      shift 2
      ;;
    --keep)
      KEEP=1
      shift
      ;;
    --help | -h)
      usage
      exit 0
      ;;
    *) die "unknown argument: $1" ;;
  esac
done

[[ -n "$NEW_IMAGE" ]] || die "--new-image or ARUNA_UPGRADE_NEW_IMAGE is required"
command -v docker >/dev/null || die "docker is required"
command -v curl >/dev/null || die "curl is required"
command -v python3 >/dev/null || die "python3 is required"
mkdir -p "$ROOT_DIR/target/upgrade-check"
WORK_DIR="$(mktemp -d "$ROOT_DIR/target/upgrade-check/run-XXXXXX")"
trap cleanup EXIT
# The image has no shell or coreutils; running as this user keeps the data directory ours.
USER_ID="$(id -u):$(id -g)"
RUN_NAME="aruna-upgrade-$(basename "$WORK_DIR" | tr '[:upper:]' '[:lower:]')"
DATA_DIR="$WORK_DIR/data"
FILES_DIR="$WORK_DIR/files"
EXPECTED="$WORK_DIR/expected.txt"
mkdir -p "$DATA_DIR" "$FILES_DIR"

HTTP_PORT="$(free_port)"
P2P_PORT="$(free_port)"
S3_PORT="$(free_port)"
OPS_PORT="$(free_port)"
API="http://127.0.0.1:$HTTP_PORT/api/v1"
S3="http://127.0.0.1:$S3_PORT"

cat >"$WORK_DIR/.env" <<EOF
DATABASE_DIR=/data
SOCKET_ADDRESS=127.0.0.1:$HTTP_PORT
P2P_SOCKET_ADDRESS=127.0.0.1:$P2P_PORT
OPS_SOCKET_ADDRESS=127.0.0.1:$OPS_PORT
API_PUBLIC_URL=http://127.0.0.1:$HTTP_PORT
S3_HOST=127.0.0.1:$S3_PORT
S3_PUBLIC_URL=$S3
S3_ADDRESS=127.0.0.1:$S3_PORT
REALM_DESCRIPTION=Upgrade_Check_Realm
FEDERATION_REGISTRY_URL=
RUST_LOG=info
EOF

# Runs image `$2` as container `$1` on the data directory and waits until it is ready.
start_node() {
  local name=$1
  local image=$2
  docker run -d --name "$name" --network host --user "$USER_ID" \
    -v "$DATA_DIR:/data" -v "$WORK_DIR/.env:/run/.env:ro" "$image" >/dev/null
  CONTAINERS+=("$name")
  wait_ready "$name"
}

# Waits until container `$1` answers its readiness probe.
wait_ready() {
  local name=$1
  local deadline=$((SECONDS + READY_TIMEOUT_SECS))
  until curl -fsS -m 6 "http://127.0.0.1:$OPS_PORT/readyz" >/dev/null 2>&1; do
    if [[ "$(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null)" != "true" ]]; then
      die "$name exited before it was ready"
    fi
    ((SECONDS < deadline)) || die "$name was not ready after ${READY_TIMEOUT_SECS}s"
    sleep 1
  done
}

# A node that drains on SIGTERM exits 0; Docker's kill after the timeout gives 137.
stop_node() {
  local name=$1
  local code
  docker stop -t "$STOP_TIMEOUT_SECS" "$name" >/dev/null
  code="$(docker inspect -f '{{.State.ExitCode}}' "$name")"
  [[ "$code" == "0" ]] || die "$name exited with code $code when it was stopped"
}

# Runs aruna-doctor of image `$1` on the stopped data directory.
doctor() {
  local image=$1
  shift
  docker run --rm --network host --user "$USER_ID" -v "$DATA_DIR:/data" \
    -v "$WORK_DIR/.env:/run/.env:ro" --entrypoint /run/aruna-doctor "$image" "$@"
}

api() {
  curl -fsS -m "$REQUEST_TIMEOUT_SECS" -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' "$@"
}

s3() {
  curl -fsS -m "$REQUEST_TIMEOUT_SECS" --aws-sigv4 "aws:amz:us-east-1:s3" \
    --user "$ACCESS_KEY:$SECRET_KEY" "$@"
}

json_field() {
  python3 -c 'import json, sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"
}

# Pulls image `$1`, so a stale local copy of a moving release tag is never used; with `local`
# as `$2` a local image is taken as it is.
pull_image() {
  if [[ "${2:-}" == "local" ]]; then
    docker image inspect "$1" >/dev/null 2>&1 || docker pull -q "$1" >/dev/null
  else
    docker pull -q "$1" >/dev/null
  fi
  log "   $1 is $(docker image inspect -f '{{.Id}} {{join .RepoDigests " "}}' "$1")"
}

# Writes `$2` bytes of seeded pseudo-random data to file `$1`.
make_file() {
  python3 -c 'import random, sys; sys.stdout.buffer.write(random.Random(sys.argv[1]).randbytes(int(sys.argv[2])))' \
    "$1" "$2" >"$FILES_DIR/$1"
}

# Uploads file `$1` as key `$2` with content type `$3` and extra headers.
put_object() {
  local file=$1
  local key=$2
  local type=$3
  shift 3
  s3 -X PUT -H "Content-Type: $type" "$@" --data-binary "@$FILES_DIR/$file" "$S3/$BUCKET/$key" >/dev/null
  expect_object "$file" "$key"
}

# Uploads files `$3...` as the parts of one multipart object with key `$2`; `$1` gets their join.
put_multipart() {
  local joined=$1
  local key=$2
  shift 2
  local upload number etag file
  local parts=""
  upload="$(s3 -X POST "$S3/$BUCKET/$key?uploads" | xml_text UploadId)"
  [[ -n "$upload" ]] || die "no multipart upload id for $key"
  upload="$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$upload")"
  number=0
  for file in "$@"; do
    number=$((number + 1))
    etag="$(s3 -X PUT -D - -o /dev/null --data-binary "@$FILES_DIR/$file" \
      "$S3/$BUCKET/$key?partNumber=$number&uploadId=$upload" \
      | awk -F': ' 'tolower($1) == "etag" { sub(/\r$/, "", $2); print $2 }')"
    [[ -n "$etag" ]] || die "no ETag for part $number of $key"
    parts+="<Part><PartNumber>$number</PartNumber><ETag>$etag</ETag></Part>"
    cat "$FILES_DIR/$file" >>"$FILES_DIR/$joined"
  done
  printf '<CompleteMultipartUpload>%s</CompleteMultipartUpload>' "$parts" >"$FILES_DIR/complete.xml"
  s3 -X POST -H 'Content-Type: application/xml' --data-binary "@$FILES_DIR/complete.xml" \
    "$S3/$BUCKET/$key?uploadId=$upload" >/dev/null
  expect_object "$joined" "$key"
}

# Records the size and checksum a reader of key `$2` must see, taken from local file `$1`.
expect_object() {
  local file="$FILES_DIR/$1"
  printf 'object %s size %s\n' "$2" "$(wc -c <"$file" | tr -d ' ')" >>"$EXPECTED"
  printf 'object %s sha256 %s\n' "$2" "$(sha256sum "$file" | cut -d' ' -f1)" >>"$EXPECTED"
}

xml_text() {
  python3 -c '
import sys, xml.etree.ElementTree as ET
print(next((e.text or "" for e in ET.fromstring(sys.stdin.read()).iter() if e.tag.split("}")[-1] == sys.argv[1]), ""))
' "$1"
}

# Turns one API or S3 answer on stdin into sorted fact lines; `$1` names its kind.
facts() {
  python3 -c '
import json, sys, xml.etree.ElementTree as ET
kind = sys.argv[1]
text = sys.stdin.read()
lines = []
if kind == "me":
    body = json.loads(text)
    lines.append(sys.argv[2] + " " + body["user"]["user_id"])
    if sys.argv[2] == "user":
        lines += ["member " + group["group_id"] for group in body.get("groups", [])]
elif kind == "node":
    lines.append("node " + json.loads(text)["node"]["peer_id"])
elif kind == "groups":
    for group in json.loads(text)["groups"]:
        lines.append("group %s name %s" % (group["group_id"], json.dumps(group["display_name"])))
elif kind == "sessions":
    for session in json.loads(text)["sessions"]:
        for field in ("kind", "label", "created_at", "expires_at", "revoked"):
            lines.append("session %s %s %s" % (session["session_id"], field, json.dumps(session[field])))
elif kind == "listing":
    items = [e for e in ET.fromstring(text).iter() if e.tag.split("}")[-1] == "Contents"]
    print("listing " + " ".join(e.findtext("{*}Key") for e in items))
    for e in items:
        lines.append("object %s size %s" % (e.findtext("{*}Key"), e.findtext("{*}Size")))
        lines.append("object %s etag %s" % (e.findtext("{*}Key"), e.findtext("{*}ETag")))
elif kind == "head":
    for row in text.splitlines():
        name, sep, value = row.partition(":")
        name = name.strip().lower()
        if sep and (name == "content-type" or name.startswith("x-amz-meta-")):
            lines.append("object %s header %s %s" % (sys.argv[2], name, value.strip()))
print("\n".join(sorted(lines)))
' "$@"
}

# Reads everything the workload wrote through the public interfaces into file `$1`.
snapshot() {
  local key
  {
    read_facts node api_facts /system/info node
    read_facts user api_facts /access/users/me me user
    read_facts groups api_facts /access/groups groups
    read_facts sessions api_facts /access/sessions sessions
    read_facts session-user session_facts
    read_facts listing listing_facts
    for key in "${KEYS[@]}"; do
      read_facts "object $key" object_facts "$key"
    done
  } | sed '/^$/d' >"$1"
}

# Prints the facts of one read; a failed read becomes a fact of its own, so the diff names it.
read_facts() {
  local label=$1
  local text
  shift
  if text="$("$@")"; then
    printf '%s\n' "$text"
  else
    printf '%s unreadable\n' "$label"
  fi
}

api_facts() {
  api "$API$1" | facts "${@:2}"
}

session_facts() {
  curl -fsS -m "$REQUEST_TIMEOUT_SECS" -H "Authorization: Bearer $SESSION_TOKEN" \
    "$API/access/users/me" | facts me session-user
}

listing_facts() {
  s3 "$S3/$BUCKET?list-type=2" | facts listing
}

# Hashes through a variable, so a failed read is not taken for the empty object.
object_facts() {
  local sum
  sum="$(s3 "$S3/$BUCKET/$1" | sha256sum | cut -d' ' -f1)" || return 1
  printf 'object %s sha256 %s\n' "$1" "$sum"
  s3 -I "$S3/$BUCKET/$1" | facts head "$1"
}

log "Images"
pull_image "$OLD_IMAGE"
pull_image "$NEW_IMAGE" local

log "1. Start the old image on a fresh data directory"
start_node "$RUN_NAME-old" "$OLD_IMAGE"
stop_node "$RUN_NAME-old"
SECRET="$(doctor "$OLD_IMAGE" recover-admin | tail -n 1)"
TOKEN="$(doctor "$OLD_IMAGE" create-token --oidc-username upgrade-admin --oidc-password unused \
  --bootstrap-secret "$SECRET" | tail -n 1)"
[[ -n "$TOKEN" ]] || die "no admin token"
docker start "$RUN_NAME-old" >/dev/null
wait_ready "$RUN_NAME-old"
api "$API/system/info" | facts node >"$EXPECTED"
USER_ID_LINE="$(api "$API/access/users/me" | facts me user | grep '^user ')"
printf '%s\n' "$USER_ID_LINE" >>"$EXPECTED"
log "   $(head -n 1 "$EXPECTED") is ready"

log "2. Write the workload"
GROUP_ID="$(api -X POST "$API/access/groups" -d '{"name":"upgrade-check"}' | json_field group_id)"
printf 'group %s name "upgrade-check"\nmember %s\n' "$GROUP_ID" "$GROUP_ID" >>"$EXPECTED"
CREDENTIAL="$(api -X POST "$API/access/credentials" -d "{\"group_id\":\"$GROUP_ID\"}")"
ACCESS_KEY="$(json_field access_key_id <<<"$CREDENTIAL")"
SECRET_KEY="$(json_field access_secret <<<"$CREDENTIAL")"
unset CREDENTIAL
SESSION="$(api -X POST "$API/access/sessions" \
  -d "{\"kind\":\"api\",\"label\":\"$SESSION_LABEL\",\"expires_in_seconds\":7200}")"
SESSION_ID="$(json_field session_id <<<"$SESSION")"
SESSION_TOKEN="$(json_field token <<<"$SESSION")"
unset SESSION
printf 'session %s kind "api"\nsession %s label "%s"\nsession %s revoked false\n%s\n' \
  "$SESSION_ID" "$SESSION_ID" "$SESSION_LABEL" "$SESSION_ID" \
  "session-user ${USER_ID_LINE#user }" >>"$EXPECTED"

s3 -X PUT "$S3/$BUCKET" >/dev/null
: >"$FILES_DIR/empty"
printf 'upgrade check notes\n' >"$FILES_DIR/notes"
seq 1 20000 >"$FILES_DIR/sequence"
make_file part-1 5242880
make_file part-2 1048577
put_object empty empty.txt application/octet-stream
put_object notes notes/readme.txt text/plain \
  -H 'x-amz-meta-purpose: upgrade-check' -H 'x-amz-meta-written-by: old-release'
put_object sequence data/sequence.txt text/plain
put_multipart joined multipart/parts.bin part-1 part-2
KEYS=(data/sequence.txt empty.txt multipart/parts.bin notes/readme.txt)
{
  printf 'listing %s\n' "${KEYS[*]}"
  printf 'object notes/readme.txt header x-amz-meta-purpose upgrade-check\n'
  printf 'object notes/readme.txt header x-amz-meta-written-by old-release\n'
} >>"$EXPECTED"

log "3. Read the workload back from the old node"
snapshot "$WORK_DIR/before.txt"
MISSING="$(comm -23 <(sort -u "$EXPECTED") <(sort -u "$WORK_DIR/before.txt"))"
[[ -z "$MISSING" ]] || die "the old node does not show what was written:"$'\n'"$MISSING"
log "   $(wc -l <"$WORK_DIR/before.txt" | tr -d ' ') facts recorded"

log "4. Stop the old node and migrate its data directory with the new image"
stop_node "$RUN_NAME-old"
doctor "$NEW_IMAGE" migrate /data >"$WORK_DIR/migrate.json"
cat "$WORK_DIR/migrate.json" >&2

log "5. Start the new image on the same data directory and read everything back"
start_node "$RUN_NAME-new" "$NEW_IMAGE"
snapshot "$WORK_DIR/after.txt"
diff -u "$WORK_DIR/before.txt" "$WORK_DIR/after.txt" >&2 \
  || die "the upgraded node does not show what the old node showed (diff above)"
ARUNA_TOKEN="$TOKEN" docker run --rm --network host --user "$USER_ID" -e ARUNA_TOKEN \
  -v "$WORK_DIR/.env:/run/.env:ro" --entrypoint /run/aruna-doctor "$NEW_IMAGE" info \
  >"$WORK_DIR/info.json"
python3 -c 'import json, sys; json.load(open(sys.argv[1]))["endpoint_info"]' "$WORK_DIR/info.json" \
  || die "aruna-doctor info printed no endpoint info"
log "   aruna-doctor info answered"
