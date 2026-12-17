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
# One file per container this run made, holding the id Docker gave it.
ID_DIR=""
NETWORK_ID=""
RUN_NAME=""
KEEP=0
READY_TIMEOUT_SECS="${ARUNA_UPGRADE_READY_TIMEOUT_SECS:-180}"
# The node gets 60 s to drain and its watchdog exits 5 s later; Docker kills it only after this.
SHUTDOWN_GRACE_SECS=60
STOP_TIMEOUT_SECS=90
REQUEST_TIMEOUT_SECS=120
# Hang caps for one image pull, one aruna-doctor run and the metadata reads, not budgets.
PULL_TIMEOUT_SECS=900
DOCTOR_TIMEOUT_SECS=600
METADATA_TIMEOUT_SECS="${ARUNA_UPGRADE_METADATA_TIMEOUT_SECS:-180}"
# The exit code of a node that refuses data of another storage layout (docs/deployment.md).
REFUSED_EXIT_CODE=81
BUCKET="upgrade-check"
SESSION_LABEL="upgrade-check"
# The node whose log explains a failure: old, refused or new.
SUSPECT=""
SECRET=""
TOKEN=""
SESSION_TOKEN=""
SECRET_KEY=""
# Only the last `aruna-doctor info` joins a network: the one of the new node it asks.
DOCTOR_NETWORK=none

usage() {
  cat <<'EOF'
Usage: bash scripts/upgrade_check.sh --new-image IMAGE [--old-image IMAGE] [--keep] [--help]

Upgrades one node on this Linux host with Docker (on an internal network of its own, which
reaches nothing outside this host) the way docs/deployment.md describes for a new pinned release:
  1. start the old image on a fresh data directory and create the first administrator
  2. write a fixed workload: a group, an S3 credential, a second user session, a metadata
     document, and a bucket with an empty, a small, a larger and a multipart object, one of them
     with object metadata
  3. read the workload back from the old node and check it against what was written
  4. stop the old node; unless both images expect one storage layout number, check that the new
     image refuses the old data with exit code 81 and changes nothing; run
     `aruna-doctor migrate /data` of the new image, check the layout numbers it reports and the
     one `aruna-doctor info` reads, and check that a second run changes nothing
  5. start the new image on the same data directory, read everything back, compare it exactly
     with step 3, and run `aruna-doctor info`

  --old-image IMAGE  Released image to upgrade from (default: ARUNA_UPGRADE_OLD_IMAGE, else
                     ghcr.io/arunaengine/aruna:v3, which the release workflow moves to the
                     newest published release).
  --new-image IMAGE  Image to upgrade to, such as a local build (default:
                     ARUNA_UPGRADE_NEW_IMAGE; required).
  --keep             Keep the stopped containers, their network and the work directory under
                     target/upgrade-check for inspection.

ARUNA_UPGRADE_READY_TIMEOUT_SECS caps the wait for a node to become ready and
ARUNA_UPGRADE_METADATA_TIMEOUT_SECS the wait for the metadata document to read back, each 180
seconds by default.

Prints a PASS or FAIL line and exits non-zero at the first failed step or on any difference.
A failed run keeps its evidence (facts, reports and node logs, never a secret or the data) in
target/upgrade-check/evidence-*.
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
  local id name containers
  local failed=0
  set +e
  if ((code != 0)); then
    keep_evidence
  fi
  containers="$(run_containers)" || failed=1
  while read -r id name; do
    [[ -n "$id" ]] || continue
    if [[ "$KEEP" == "1" ]]; then
      docker stop -t "$STOP_TIMEOUT_SECS" "$id" >/dev/null 2>&1 || failed=1
    else
      docker rm -f "$id" >/dev/null 2>&1 || failed=1
    fi
  done <<<"$containers"
  if [[ -n "$NETWORK_ID" && "$KEEP" != "1" ]]; then
    docker network rm "$NETWORK_ID" >/dev/null 2>&1 || failed=1
  fi
  if ((failed)); then
    log "Could not stop or remove every container or network of this run; kept $WORK_DIR"
    if ((code == 0)); then
      # Only the cleanup failed, so no evidence was kept yet, and CI uploads only the evidence.
      keep_evidence
      code=1
    fi
  elif [[ -n "$WORK_DIR" && "$KEEP" == "1" ]]; then
    log "Kept $WORK_DIR, the stopped containers named $RUN_NAME-* and their network"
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

# Keeps what explains a failure: facts, reports and node logs, with every known secret redacted.
keep_evidence() {
  local file id name
  [[ -n "$WORK_DIR" && -d "$WORK_DIR" ]] || return 0
  EVIDENCE_DIR="$ROOT_DIR/target/upgrade-check/evidence-${WORK_DIR##*-}"
  mkdir -p "$EVIDENCE_DIR"
  for file in "$WORK_DIR"/*.txt "$WORK_DIR"/*.json; do
    if [[ -f "$file" ]]; then
      redact <"$file" >"$EVIDENCE_DIR/${file##*/}"
    fi
  done
  while read -r id name; do
    docker logs "$id" 2>&1 | redact >"$EVIDENCE_DIR/$name.log"
  done < <(run_containers)
  if [[ -n "$SUSPECT" && -f "$EVIDENCE_DIR/$SUSPECT.log" ]]; then
    log "Last log lines of $RUN_NAME-$SUSPECT:"
    tail -n 40 "$EVIDENCE_DIR/$SUSPECT.log" >&2
  fi
  log "Kept the evidence of this failure in $EVIDENCE_DIR"
}

# Lists the containers this run made that still exist, doctor runs included, as "<id> <name
# suffix>" lines. Fails when Docker cannot answer, since the cleanup then cannot account for them.
run_containers() {
  local file id found
  [[ -n "$ID_DIR" && -d "$ID_DIR" ]] || return 0
  for file in "$ID_DIR"/*; do
    [[ -s "$file" ]] || continue
    id="$(<"$file")"
    found="$(docker ps -aq --no-trunc --filter "id=$id")" || return 1
    [[ -z "$found" ]] || printf '%s %s\n' "$id" "${file##*-}"
  done
}

# Prints a new file for the id of container `<run>-$1`, numbered in the order of the runs.
id_file() {
  printf '%s/%03d-%s\n' "$ID_DIR" "$(find "$ID_DIR" -mindepth 1 | wc -l)" "$1"
}

# Prints stdin with every secret this run has seen replaced, so kept files never carry one.
redact() {
  REDACT="$SECRET $TOKEN $SESSION_TOKEN $SECRET_KEY" python3 -c '
import os, sys
text = sys.stdin.buffer.read().decode("utf-8", "replace")
for secret in os.environ["REDACT"].split():
    text = text.replace(secret, "[redacted]")
sys.stdout.write(text)
'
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
command -v sha256sum >/dev/null || die "sha256sum is required"
command -v timeout >/dev/null || die "timeout is required"
# Only the info call below hands a token to aruna-doctor.
unset ARUNA_TOKEN
mkdir -p "$ROOT_DIR/target/upgrade-check"
WORK_DIR="$(mktemp -d "$ROOT_DIR/target/upgrade-check/run-XXXXXX")"
trap cleanup EXIT
# The image has no shell or coreutils; running as this user keeps the data directory ours.
USER_ID="$(id -u):$(id -g)"
RUN_NAME="aruna-upgrade-$(basename "$WORK_DIR" | tr '[:upper:]' '[:lower:]')"
ID_DIR="$WORK_DIR/ids"
DATA_DIR="$WORK_DIR/data"
FILES_DIR="$WORK_DIR/files"
EXPECTED="$WORK_DIR/expected.txt"
mkdir -p "$ID_DIR" "$DATA_DIR" "$FILES_DIR"

HTTP_PORT="$(free_port)"
P2P_PORT="$(free_port)"
S3_PORT="$(free_port)"
OPS_PORT="$(free_port)"
# The node publishes no port: the script calls it at its address on the run network. The public
# URLs and the peer endpoint name the container loopback, where the last doctor run asks it.
API=""
S3=""
OPS=""

cat >"$WORK_DIR/.env" <<EOF
DATABASE_DIR=/data
SOCKET_ADDRESS=0.0.0.0:$HTTP_PORT
P2P_SOCKET_ADDRESS=127.0.0.1:$P2P_PORT
OPS_SOCKET_ADDRESS=0.0.0.0:$OPS_PORT
API_PUBLIC_URL=http://127.0.0.1:$HTTP_PORT
S3_HOST=127.0.0.1:$S3_PORT
S3_PUBLIC_URL=http://127.0.0.1:$S3_PORT
S3_ADDRESS=0.0.0.0:$S3_PORT
REALM_DESCRIPTION=Upgrade_Check_Realm
FEDERATION_REGISTRY_URL=
ARUNA_SHUTDOWN_GRACE_SECS=$SHUTDOWN_GRACE_SECS
RUST_LOG=info
EOF

# Runs image `$2` as container `$1` on the data directory and waits until it is ready.
start_node() {
  local name=$1
  local image=$2
  SUSPECT="${name##*-}"
  docker run -d --cidfile "$(id_file "${name##*-}")" --name "$name" --network "$NETWORK_ID" \
    --user "$USER_ID" -v "$DATA_DIR:/data" -v "$WORK_DIR/.env:/run/.env:ro" "$image" >/dev/null
  wait_ready "$name"
}

# Points the requests of the script at container `$1`, read within `$2` seconds. A container gets
# its address on the run network when it starts, so each start reads it again.
node_address() {
  local address
  address="$(timeout --foreground "$2" docker inspect \
    -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1")" \
    || die "docker inspect gave no address of $1 within ${READY_TIMEOUT_SECS}s"
  [[ "$address" =~ ^[0-9]+(\.[0-9]+){3}$ ]] || die "$1 has no address on the network of the run"
  API="http://$address:$HTTP_PORT/api/v1"
  S3="http://$address:$S3_PORT"
  OPS="http://$address:$OPS_PORT"
}

# Waits until container `$1` answers its readiness probe. Each probe and state query gets only the
# time left, at most 6 s for a probe, and an answer counts only while time is left.
wait_ready() {
  local name=$1
  local deadline=$((SECONDS + READY_TIMEOUT_SECS))
  local left running code
  node_address "$name" "$READY_TIMEOUT_SECS"
  while true; do
    left=$((deadline - SECONDS))
    ((left > 0)) || die "$name was not ready after ${READY_TIMEOUT_SECS}s"
    code=0
    curl --noproxy '*' -fsS -m "$((left < 6 ? left : 6))" "$OPS/readyz" >/dev/null 2>&1 \
      || code=$?
    left=$((deadline - SECONDS))
    ((left > 0)) || die "$name was not ready after ${READY_TIMEOUT_SECS}s"
    ((code != 0)) || return 0
    code=0
    running="$(timeout --foreground "$left" docker inspect -f '{{.State.Running}}' "$name" \
      2>/dev/null)" || code=$?
    ((code != 124)) || die "docker inspect gave no state of $name within ${READY_TIMEOUT_SECS}s"
    [[ "$running" == "true" ]] || die "$name exited before it was ready"
    sleep 1
  done
}

# Stops running container `$1`. Exit 0 is a complete drain and 1 the documented incomplete one;
# migrate and the new node then judge its data. A kill (137) or a forced exit (75) fails.
stop_node() {
  local name=$1
  local code
  [[ "$(docker inspect -f '{{.State.Running}}' "$name")" == "true" ]] \
    || die "$name exited before it was stopped (code $(docker inspect -f '{{.State.ExitCode}}' "$name"))"
  docker stop -t "$STOP_TIMEOUT_SECS" "$name" >/dev/null
  code="$(docker inspect -f '{{.State.ExitCode}}' "$name")"
  case "$code" in
    0) ;;
    1)
      log "   warning: $name reported an incomplete drain (exit code 1); its last log lines:"
      docker logs --tail 20 "$name" 2>&1 | redact >&2
      ;;
    *) die "$name exited with code $code when it was stopped" ;;
  esac
}

# Runs aruna-doctor of image `$2` on the stopped data directory as container `<run>-$1`, whose id
# the cleanup finds when the hang cap gave up on the run. Labels hold no dash.
doctor() {
  local label=$1
  local image=$2
  shift 2
  timeout --foreground "$DOCTOR_TIMEOUT_SECS" docker run --rm --name "$RUN_NAME-$label" \
    --cidfile "$(id_file "$label")" --network "$DOCTOR_NETWORK" \
    --user "$USER_ID" -v "$DATA_DIR:/data" -v "$WORK_DIR/.env:/run/.env:ro" \
    -e ARUNA_TOKEN --entrypoint /run/aruna-doctor "$image" "$@"
}

# Writes what `aruna-doctor info` of the new image shows for the stopped data to file `$1`. No
# node answers, so the command fails after it printed the layout; only the layout counts.
read_layout() {
  doctor layout "$NEW_IMAGE" info >"$1" 2>"$WORK_DIR/info-error.txt" || true
  python3 -c '
import json, sys
layout = json.load(open(sys.argv[1]))["layout"]
if "unread" in layout:
    sys.exit("aruna-doctor info could not read the layout: " + layout["unread"])
' "$1" || die "aruna-doctor info showed no stored layout: $(tail -n 5 "$WORK_DIR/info-error.txt")"
}

# Prints field `$1` of the layout in file `$2` as JSON, so a missing number prints as null.
layout_field() {
  python3 -c 'import json, sys; print(json.dumps(json.load(open(sys.argv[2]))["layout"][sys.argv[1]]))' \
    "$1" "$2"
}

# Checks that migrate report `$1` lists no unknown row and moved the layout from `$2` to `$3`.
check_migrate() {
  python3 -c '
import json, sys
report = json.load(open(sys.argv[1]))
problems = []
if report.get("unknown_rows"):
    problems.append("%d unknown rows" % len(report["unknown_rows"]))
for field, wanted in (("layout_before", sys.argv[2]), ("layout_after", sys.argv[3])):
    if json.dumps(report.get(field)) != wanted:
        problems.append("%s is %s instead of %s" % (field, json.dumps(report.get(field)), wanted))
if problems:
    sys.exit("aruna-doctor migrate: " + "; ".join(problems))
' "$1" "$2" "$3" || die "the migrate report in ${1##*/} does not fit the layout numbers"
}

# Prints one digest of the stopped data directory. Fjall stores count by their rows, read with
# the new image's `aruna-doctor snapshot`, since an open that writes no row may rotate files.
# Callers run it in a command substitution, where errexit is off, so each step checks itself.
data_digest() {
  local out="$WORK_DIR/digest"
  local sum
  rm -rf "$out"
  mkdir -p "$out"
  rows_digest node "$out" >"$out/digests" || return 1
  rows_digest document-sync "$out" >>"$out/digests" || return 1
  find "$DATA_DIR" -mindepth 2 -type f ! -path "$DATA_DIR/keyspaces/*" \
    ! -path "$DATA_DIR/document-sync/*" -print0 | sort -z | xargs -0 -r sha256sum \
    >>"$out/digests" || return 1
  sum="$(sha256sum <"$out/digests")" || return 1
  rm -rf "$out"
  printf '%s\n' "${sum%% *}"
}

# Prints the digest of every row of Fjall store `$1` below the data directory, via folder `$2`.
rows_digest() {
  local folder="/data"
  local sum
  [[ "$1" == "node" ]] || folder="/data/$1"
  [[ -f "$DATA_DIR${folder#/data}/version" ]] || return 0
  timeout --foreground "$DOCTOR_TIMEOUT_SECS" docker run --rm --name "$RUN_NAME-digest" \
    --cidfile "$(id_file digest)" \
    --network none --user "$USER_ID" -v "$DATA_DIR:/data" -v "$2:/digest" \
    --entrypoint /run/aruna-doctor "$NEW_IMAGE" snapshot "$folder" "/digest/$1" >/dev/null \
    || die "aruna-doctor snapshot of the $1 store failed"
  # Skips the 27 byte snapshot header (name, format version, creation time); rows follow in order.
  sum="$(tail -c +28 "$2/$1" | sha256sum)" || die "cannot read the snapshot of the $1 store"
  printf '%s %s\n' "$1" "${sum%% *}"
}

# Starts the new image on the old data before migrate: it must exit with the layout refusal,
# name `aruna-doctor migrate` and change nothing in the data directory.
check_refusal() {
  local name="$RUN_NAME-refused"
  local before after code
  before="$(data_digest)"
  SUSPECT=refused
  docker run -d --cidfile "$(id_file refused)" --name "$name" --network "$NETWORK_ID" \
    --user "$USER_ID" -v "$DATA_DIR:/data" -v "$WORK_DIR/.env:/run/.env:ro" "$NEW_IMAGE" >/dev/null
  code="$(timeout --foreground "$READY_TIMEOUT_SECS" docker wait "$name")" \
    || die "the new image did not stop on the old data within ${READY_TIMEOUT_SECS}s"
  [[ "$code" == "$REFUSED_EXIT_CODE" ]] \
    || die "the new image exited with code $code on the old data, not with $REFUSED_EXIT_CODE"
  grep -q 'aruna-doctor migrate' < <(docker logs "$name" 2>&1) \
    || die "the refusal of the new image does not name aruna-doctor migrate"
  after="$(data_digest)"
  [[ "$after" == "$before" ]] || die "the refused start changed the data directory"
  SUSPECT=""
  log "   the new image refused the old data with exit code $code and changed nothing"
}

# Waits until the raw view shows the metadata document's graph materialized and its summary
# answers. A create is accepted before both, so 404 and 503 answers are waited out too.
wait_metadata() {
  local deadline=$((SECONDS + METADATA_TIMEOUT_SECS))
  local answer left
  local last="the raw view of the metadata document $DOCUMENT_ID was not read"
  # The last summary answer is kept, so a wait that ends between the two reads still names it.
  local summary="the summary of the metadata document $DOCUMENT_ID was not read"
  while true; do
    left=$((deadline - SECONDS))
    ((left > 0)) || die "$last after ${METADATA_TIMEOUT_SECS}s"
    answer="$(metadata_answer "/rocrate?view=raw" "$left")"
    last="the raw view of the metadata document $DOCUMENT_ID still $answer"
    case "$answer" in
      *"projection state materialized")
        left=$((deadline - SECONDS))
        last="$summary"
        ((left > 0)) || die "$last after ${METADATA_TIMEOUT_SECS}s"
        answer="$(metadata_answer "" "$left")"
        summary="the summary of the metadata document $DOCUMENT_ID still $answer"
        last="$summary"
        [[ "$answer" != "answers 200" ]] || return 0
        ;;
      *"projection state failed") die "the metadata document $DOCUMENT_ID failed to materialize" ;;
    esac
    sleep 1
  done
}

# Describes the answer to `GET /metadata/<document>$1` within `$2` seconds, such as "answers 404"
# or "answers 200 with projection state pending".
metadata_answer() {
  local answer code state=""
  answer="$(curl --noproxy '*' -sS -m "$2" -H "Authorization: Bearer $TOKEN" \
    -w '\n%{http_code}' "$API/metadata/$DOCUMENT_ID$1" 2>/dev/null)" || answer=""
  code="${answer##*$'\n'}"
  if [[ -z "$code" || "$code" == 000 ]]; then
    printf 'gives no answer\n'
    return 0
  fi
  if [[ "$code" == 200 ]]; then
    state="$(json_field projection_state <<<"${answer%$'\n'*}" 2>/dev/null)" || state=""
  fi
  printf 'answers %s%s\n' "$code" "${state:+ with projection state $state}"
}

# Requests bypass any proxy of the host, which cannot reach the internal network of the run.
api() {
  curl --noproxy '*' -fsS -m "$REQUEST_TIMEOUT_SECS" -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' "$@"
}

s3() {
  curl --noproxy '*' -fsS -m "$REQUEST_TIMEOUT_SECS" --aws-sigv4 "aws:amz:us-east-1:s3" \
    --user "$ACCESS_KEY:$SECRET_KEY" "$@"
}

json_field() {
  python3 -c 'import json, sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"
}

# Pulls image `$1`, so a stale local copy of a moving release tag is never used, and falls back to
# a local image only when the pull fails. With `local` as `$2` a local image is taken first.
pull_image() {
  if [[ "${2:-}" == "local" ]] && docker image inspect "$1" >/dev/null 2>&1; then
    :
  elif ! timeout --foreground "$PULL_TIMEOUT_SECS" docker pull -q "$1" >/dev/null; then
    docker image inspect "$1" >/dev/null 2>&1 || die "cannot pull $1"
    log "   $1 could not be pulled; using the local image"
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
  # Queries are written in signing order with explicit values, so curl need not canonicalize them.
  upload="$(s3 -X POST "$S3/$BUCKET/$key?uploads=" | xml_text UploadId)"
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
if not text.strip():
    sys.exit(1)
sys.excepthook = lambda _, error, __: sys.stderr.write("unreadable %s answer: %r\n" % (kind, error))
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
elif kind == "metadata":
    body = json.loads(text)
    for field in ("group_id", "document_path", "graph_iri", "public", "created_at", "updated_at",
                  "revision"):
        lines.append("metadata %s %s %s" % (sys.argv[2], field, json.dumps(body.get(field))))
elif kind == "crate":
    body = json.loads(text)
    for field in ("projection_state", "winning_event_id", "context_digest", "dataset_digest"):
        lines.append("metadata %s %s %s" % (sys.argv[2], field, json.dumps(body.get(field))))
    projected, winning = body.get("projected_event_id"), body.get("winning_event_id")
    if projected is not None and projected == winning:
        lines.append("metadata %s projected_event_id equals winning_event_id" % sys.argv[2])
    else:
        lines.append("metadata %s projected_event_id %s is not winning_event_id %s"
                     % (sys.argv[2], json.dumps(projected), json.dumps(winning)))
    for entity in body["raw"]["@graph"]:
        lines.append("metadata %s entity %s" % (sys.argv[2], json.dumps(entity, sort_keys=True)))
elif kind == "rocrate":
    # JSON-LD arrays are unordered sets except @list values, so only those keep their order.
    def plain(value, ordered=False):
        if isinstance(value, dict):
            return {key: plain(item, key == "@list") for key, item in value.items()}
        if isinstance(value, list):
            items = [plain(item) for item in value]
            return items if ordered else sorted(items, key=lambda item: json.dumps(item, sort_keys=True))
        return value
    body = json.loads(text)
    crate = body["rocrate"]
    lines.append("metadata %s rocrate revision %s" % (sys.argv[2], json.dumps(body.get("revision"))))
    lines.append("metadata %s rocrate @context %s"
                 % (sys.argv[2], json.dumps(crate["@context"], sort_keys=True)))
    for entity in crate["@graph"]:
        lines.append("metadata %s rocrate entity %s"
                     % (sys.argv[2], json.dumps(plain(entity), sort_keys=True)))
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
    read_facts metadata api_facts "/metadata/$DOCUMENT_ID" metadata "$DOCUMENT_ID"
    read_facts crate api_facts "/metadata/$DOCUMENT_ID/rocrate?view=raw" crate "$DOCUMENT_ID"
    read_facts rocrate api_facts "/metadata/$DOCUMENT_ID/rocrate" rocrate "$DOCUMENT_ID"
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
  curl --noproxy '*' -fsS -m "$REQUEST_TIMEOUT_SECS" -H "Authorization: Bearer $SESSION_TOKEN" \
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
log "   $(curl --version | head -n 1)"
pull_image "$OLD_IMAGE"
pull_image "$NEW_IMAGE" local

log "1. Start the old image on a fresh data directory"
# An internal network has no route out of the host, so no relay or discovery service is reached.
NETWORK_ID="$(docker network create --internal "$RUN_NAME")" \
  || die "cannot create the Docker network $RUN_NAME"
start_node "$RUN_NAME-old" "$OLD_IMAGE"
stop_node "$RUN_NAME-old"
SECRET="$(doctor admin "$OLD_IMAGE" recover-admin | tail -n 1)" \
  || die "aruna-doctor recover-admin failed"
TOKEN="$(doctor token "$OLD_IMAGE" create-token --oidc-username upgrade-admin --oidc-password unused \
  --bootstrap-secret "$SECRET" | tail -n 1)" || die "aruna-doctor create-token failed"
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
# A document created from scaffold fields has no raw view until its first replacement (release
# v3.0.0-alpha.232 answers 404), so the workload creates it from an RO-Crate.
DOCUMENT="$(
  cat <<EOF
{"group_id": "$GROUP_ID", "path": "upgrade-check/record", "rocrate": {
  "@context": "https://w3id.org/ro/crate/1.2/context",
  "@graph": [
    {"@id": "ro-crate-metadata.json", "@type": "CreativeWork",
     "conformsTo": {"@id": "https://w3id.org/ro/crate/1.2"}, "about": {"@id": "./"}},
    {"@id": "./", "@type": "Dataset", "name": "Upgrade check",
     "description": "Written by the old release", "datePublished": "2026-12-15"}]}}
EOF
)"
DOCUMENT_ID="$(api -X POST "$API/metadata" -d "$DOCUMENT" | json_field document_id)"
wait_metadata
{
  printf 'metadata %s group_id "%s"\nmetadata %s projection_state "materialized"\n' \
    "$DOCUMENT_ID" "$GROUP_ID" "$DOCUMENT_ID"
  printf 'metadata %s projected_event_id equals winning_event_id\n' "$DOCUMENT_ID"
  printf 'metadata %s rocrate @context "https://w3id.org/ro/crate/1.2/context"\n' "$DOCUMENT_ID"
} >>"$EXPECTED"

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
SUSPECT=""
read_layout "$WORK_DIR/layout-old.json"
STORED_LAYOUT="$(layout_field stored "$WORK_DIR/layout-old.json")"
EXPECTED_LAYOUT="$(layout_field expected "$WORK_DIR/layout-old.json")"
log "   the old data holds layout $STORED_LAYOUT; the new image expects layout $EXPECTED_LAYOUT"
if [[ "$STORED_LAYOUT" == "$EXPECTED_LAYOUT" ]]; then
  log "   both images expect one layout number, so the new image starts without a refusal"
else
  check_refusal
fi
doctor migrate "$NEW_IMAGE" migrate /data | tee "$WORK_DIR/migrate.json" >&2 \
  || die "aruna-doctor migrate failed (its report is above)"
check_migrate "$WORK_DIR/migrate.json" "$STORED_LAYOUT" "$EXPECTED_LAYOUT"
read_layout "$WORK_DIR/layout-migrated.json"
[[ "$(layout_field stored "$WORK_DIR/layout-migrated.json")" == "$EXPECTED_LAYOUT" ]] \
  || die "aruna-doctor info does not show layout $EXPECTED_LAYOUT after migrate"
MIGRATED="$(data_digest)"
doctor remigrate "$NEW_IMAGE" migrate /data >"$WORK_DIR/migrate-again.json" \
  || die "a second aruna-doctor migrate failed"
check_migrate "$WORK_DIR/migrate-again.json" "$EXPECTED_LAYOUT" "$EXPECTED_LAYOUT"
REMIGRATED="$(data_digest)"
[[ "$REMIGRATED" == "$MIGRATED" ]] || die "a second aruna-doctor migrate changed the data"
log "   migrate wrote layout $EXPECTED_LAYOUT, and a second run changed nothing"

log "5. Start the new image on the same data directory and read everything back"
start_node "$RUN_NAME-new" "$NEW_IMAGE"
wait_metadata
snapshot "$WORK_DIR/after.txt"
diff -u "$WORK_DIR/before.txt" "$WORK_DIR/after.txt" >&2 \
  || die "the upgraded node does not show what the old node showed (diff above)"
ARUNA_TOKEN="$TOKEN" DOCTOR_NETWORK="container:$RUN_NAME-new" doctor info "$NEW_IMAGE" info \
  >"$WORK_DIR/info.json" \
  || die "aruna-doctor info failed"
python3 -c 'import json, sys; json.load(open(sys.argv[1]))["endpoint_info"]' "$WORK_DIR/info.json" \
  || die "aruna-doctor info printed no endpoint info"
log "   aruna-doctor info answered"
