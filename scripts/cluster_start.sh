#!/usr/bin/env bash
# Starts the local test cluster from release binaries and waits until the nodes are ready.
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

set -euo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
DEPLOY_ROOT="${ARUNA_TEST_DEPLOY_ROOT:-$ROOT_DIR/target/test-deploy}"
ARUNA_BIN="${ARUNA_TEST_DEPLOY_ARUNA_BIN:-$ROOT_DIR/target/release/aruna}"
ARUNA_DOCTOR_BIN="${ARUNA_TEST_DEPLOY_DOCTOR_BIN:-$ROOT_DIR/target/release/aruna-doctor}"
READY_TIMEOUT_SECS="${ARUNA_TEST_DEPLOY_READY_TIMEOUT_SECS:-90}"
# Strictly above the ops listener's five-second whole-request deadline, so a
# slow readiness probe answers instead of being cut off by the client.
READY_ATTEMPT_TIMEOUT_SECS="${ARUNA_TEST_DEPLOY_READY_ATTEMPT_TIMEOUT_SECS:-6}"
SKIP_BUILD="${ARUNA_TEST_DEPLOY_SKIP_BUILD:-0}"
LOG_TAIL_LINES=50
EXIT_AFTER_READY="${ARUNA_TEST_DEPLOY_EXIT_AFTER_READY:-0}"
BASE_PORT="${ARUNA_TEST_DEPLOY_BASE_PORT:-43000}"
NODE_COUNT="${ARUNA_TEST_DEPLOY_NODE_COUNT:-3}"
KEYCLOAK_HTTP_PORT="${ARUNA_TEST_DEPLOY_KEYCLOAK_PORT:-}"
KEYCLOAK_PROJECT_NAME="${ARUNA_TEST_DEPLOY_KEYCLOAK_PROJECT:-aruna-test-deploy-oidc}"
KEYCLOAK_ADMIN_USER="${ARUNA_TEST_DEPLOY_KEYCLOAK_ADMIN_USER:-admin}"
KEYCLOAK_ADMIN_PASSWORD="${ARUNA_TEST_DEPLOY_KEYCLOAK_ADMIN_PASSWORD:-admin}"
KEYCLOAK_REALM="${ARUNA_TEST_DEPLOY_KEYCLOAK_REALM:-aruna}"
KEYCLOAK_CLIENT_ID="${ARUNA_TEST_DEPLOY_KEYCLOAK_CLIENT_ID:-aruna-api}"
KEYCLOAK_OIDC_USERNAME="${ARUNA_TEST_DEPLOY_OIDC_USERNAME:-aruna-admin}"
KEYCLOAK_OIDC_PASSWORD="${ARUNA_TEST_DEPLOY_OIDC_PASSWORD:-aruna-admin}"
PORTAL_DIR="${ARUNA_TEST_DEPLOY_PORTAL_DIR:-}"
EXTRA_ORIGINS="${ARUNA_TEST_DEPLOY_EXTRA_ORIGINS:-}"
CA_FILE="${ARUNA_TEST_DEPLOY_CA_FILE:-}"
API_PUBLIC_URLS="${ARUNA_TEST_DEPLOY_API_PUBLIC_URLS:-}"
# Empty by default, so local nodes never register with the global registry.
REGISTRY_URL="${ARUNA_TEST_DEPLOY_REGISTRY_URL:-}"
PORTAL_CORS_ORIGINS=""
COMPUTE_EXECUTOR="${ARUNA_TEST_DEPLOY_COMPUTE_EXECUTOR:-docker}"
# Containers must reach the host's S3 listener; loopback endpoints are rejected
# by the docker executor, so advertise the primary host address instead.
HOST_IP="$(ip -4 route get 1.1.1.1 2>/dev/null | awk '{for (i = 1; i < NF; i++) if ($i == "src") { print $(i + 1); exit } }' || true)"
[[ -n "$HOST_IP" ]] || HOST_IP="172.17.0.1"
WITH_KEYCLOAK=0
AUTO_PORTAL_DIR=0
AUTO_PORTAL_DOWNLOAD=0
INTERRUPTED=0
PIDS=()
NODE_NAMES=()
NODE_DIRS=()
NODE_BASE_URLS=()
NODE_HTTP_PORTS=()
NODE_P2P_PORTS=()
NODE_S3_PORTS=()
NODE_OPS_PORTS=()
NODE_PORTAL_PORTS=()
NODE_PORTAL_URLS=()
STARTED_PID=""
LAST_READY_CODE=""
LAST_READY_BODY=""

log() {
  printf '==> %s\n' "$*"
}

die() {
  printf 'error: %s\n' "$*" >&2
  exit 1
}

usage() {
  cat <<'EOF'
Usage: bash scripts/cluster_start.sh [--with-keycloak] [--node-count N] [--portal-dir P]
                                           [--auto-portal-dir] [--help]

Behavior:
  default          Build aruna and aruna-doctor in release mode and launch 3 local Aruna nodes.
                   Ctrl-C, SIGTERM or a closed terminal stop them again; a deployment
                   left behind is stopped with scripts/cluster_stop.sh (just stop).
  --with-keycloak  Start a local Keycloak instance and configure every node for OIDC.
  --node-count N   Launch N total Aruna nodes. Defaults to 3. Also --node-count=N.
  --portal-dir P   Serve the portal dist at P on every node's own portal port,
                   separate from the REST port, and allow the portal origins via
                   CORS on REST and S3. Also --portal-dir=P.
  --auto-portal-dir
                   If no portal dir is set, download the latest portal prerelease
                   from arunaengine/website into the deployment temp directory.
                   An explicit --portal-dir always wins over the download.
  --help, -h       Print this help and exit.

  Values may arrive in the Just parameter form, so --node-count nodes=2 and
  --portal-dir portal_dir=P are accepted, and each flag also takes the other's
  named value: `just preview nodes=2 portal_dir=P` hands them over swapped.

Readiness:
  Every node is awaited on /readyz on its generated ops port. A 503 keeps
  waiting, and the last body is reported if the deadline expires.

Environment overrides:
  ARUNA_TEST_DEPLOY_BASE_PORT
  ARUNA_TEST_DEPLOY_EXIT_AFTER_READY
  ARUNA_TEST_DEPLOY_NODE_COUNT
  ARUNA_TEST_DEPLOY_READY_TIMEOUT_SECS
  ARUNA_TEST_DEPLOY_READY_ATTEMPT_TIMEOUT_SECS
  ARUNA_TEST_DEPLOY_ROOT               deployment directory, target/test-deploy by default
  ARUNA_TEST_DEPLOY_SKIP_BUILD         1 reuses already built release binaries
  ARUNA_TEST_DEPLOY_ARUNA_BIN
  ARUNA_TEST_DEPLOY_DOCTOR_BIN
  ARUNA_TEST_DEPLOY_KEYCLOAK_PORT
  ARUNA_TEST_DEPLOY_KEYCLOAK_PROJECT
  ARUNA_TEST_DEPLOY_KEYCLOAK_ADMIN_USER
  ARUNA_TEST_DEPLOY_KEYCLOAK_ADMIN_PASSWORD
  ARUNA_TEST_DEPLOY_KEYCLOAK_REALM
  ARUNA_TEST_DEPLOY_KEYCLOAK_CLIENT_ID
  ARUNA_TEST_DEPLOY_OIDC_USERNAME
  ARUNA_TEST_DEPLOY_OIDC_PASSWORD
  ARUNA_TEST_DEPLOY_PORTAL_DIR
  ARUNA_TEST_DEPLOY_EXTRA_ORIGINS      more comma-separated origins for CORS and the portal CSP
  ARUNA_TEST_DEPLOY_CA_FILE            PEM bundle the nodes trust for outgoing TLS
  ARUNA_TEST_DEPLOY_API_PUBLIC_URLS    comma-separated published API URLs in node order
  ARUNA_TEST_DEPLOY_REGISTRY_URL       registry of the nodes; empty by default, so none registers
  ARUNA_TEST_DEPLOY_COMPUTE_EXECUTOR   docker (default) | apptainer | kubernetes | none
                                       docker and none are turnkey; apptainer and
                                       kubernetes need the vars below.
  ARUNA_DATABASE                       database of the nodes: fjall (default) or sqlite

Compute passthrough:
  Every ARUNA_COMPUTE_* variable set in the caller's environment is copied into
  each node .env (the generated EXECUTOR, OPTIONAL and S3_URL win over inherited
  values). Required per backend:
    apptainer    ARUNA_COMPUTE_APPTAINER_CGROUP_ROOT
    kubernetes   ARUNA_COMPUTE_K8S_STORAGE_CLASS, ARUNA_COMPUTE_K8S_HELPER_IMAGE
EOF
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || die "missing required command: $1"
}

require_positive_int() {
  local name=$1
  local value=$2

  [[ "$value" =~ ^[1-9][0-9]*$ ]] || die "$name must be a positive integer, got: $value"
}

# Single-quote a generated .env value so paths with spaces stay one value;
# dotenvy treats single-quoted values literally.
env_quote() {
  local value=$1

  [[ "$value" != *"'"* ]] || die "env value must not contain a single quote: $value"
  printf "'%s'" "$value"
}

# Just forwards `nodes=2` and `portal_dir=P` verbatim as positional values, so
# unpack them instead of failing or silently keeping the default.
strip_named_value() {
  local key=$1
  local value=$2

  printf '%s\n' "${value#"$key"=}"
}

apply_portal_value() {
  local value=$1

  case "$value" in
    nodes=*) NODE_COUNT="${value#nodes=}" ;;
    *) PORTAL_DIR="$(strip_named_value portal_dir "$value")" ;;
  esac
}

apply_node_value() {
  local value=$1

  case "$value" in
    portal_dir=*) PORTAL_DIR="${value#portal_dir=}" ;;
    *) NODE_COUNT="$(strip_named_value nodes "$value")" ;;
  esac
}

require_flag() {
  local name=$1
  local value=$2

  [[ "$value" == "0" || "$value" == "1" ]] || die "$name must be 0 or 1, got: $value"
}

# Refuses to clear the filesystem root, the home directory, the repository, or
# any directory containing the repository.
assert_removable() {
  local dir=$1
  local base
  local parent
  local resolved

  parent="$(cd -- "$(dirname -- "$dir")" 2>/dev/null && pwd -P)" \
    || die "deployment root parent does not exist: $(dirname -- "$dir")"
  base="$(basename -- "$dir")"
  if [[ "$base" == "/" ]]; then
    resolved="/"
  else
    resolved="${parent%/}/$base"
  fi
  case "$resolved" in
    / | "${HOME:-}" | "$ROOT_DIR")
      die "refusing to remove $resolved; point ARUNA_TEST_DEPLOY_ROOT at a dedicated directory"
      ;;
  esac
  [[ "$resolved" == /*/* ]] || die "refusing to remove the top-level directory $resolved"
  case "$ROOT_DIR/" in
    "$resolved"/*)
      die "refusing to remove $resolved because it contains the repository root"
      ;;
  esac
}

log_tail() {
  local log_file=$1

  [[ -f "$log_file" ]] || return 0
  printf 'last %s log lines from %s:\n' "$LOG_TAIL_LINES" "$log_file" >&2
  tail -n "$LOG_TAIL_LINES" "$log_file" >&2 || true
}

cleanup() {
  local status=$?

  if ((${#PIDS[@]} > 0)); then
    for pid in "${PIDS[@]}"; do
      kill "$pid" >/dev/null 2>&1 || true
    done
    for pid in "${PIDS[@]}"; do
      wait "$pid" 2>/dev/null || true
    done
  fi

  if [[ "$WITH_KEYCLOAK" == "1" ]]; then
    ARUNA_TEST_DEPLOY_KEYCLOAK_PORT="$KEYCLOAK_HTTP_PORT" docker compose \
      --project-name "$KEYCLOAK_PROJECT_NAME" \
      --file "$ROOT_DIR/scripts/keycloak/docker-compose.yml" \
      down --volumes >/dev/null 2>&1 || true
  fi

  if [[ "$INTERRUPTED" == "1" ]]; then
    log "Stopped the deployment"
  elif [[ $status -ne 0 ]]; then
    printf 'Deployment failed. Inspect logs in %s\n' "$DEPLOY_ROOT" >&2
  fi

  exit "$status"
}

# A requested stop is the deployment's normal end, not a failure: exit 0 so
# `just preview` reports nothing after Ctrl-C.
handle_signal() {
  INTERRUPTED=1
  exit 0
}

assert_port_free() {
  local port=$1
  local listeners

  listeners="$(ss -ltnH "sport = :$port" || true)"
  [[ -z "$listeners" ]] || die "port $port is already in use; set ARUNA_TEST_DEPLOY_BASE_PORT to another range"
}

assert_udp_free() {
  local port=$1
  local listeners

  listeners="$(ss -lunH "sport = :$port" || true)"
  [[ -z "$listeners" ]] || die "port $port is already in use; set ARUNA_TEST_DEPLOY_BASE_PORT to another range"
}

compact_json() {
  local json=$1

  json=${json//$'\n'/}
  json=${json//$'\r'/}
  json=${json//$'\t'/}
  json=${json// /}
  printf '%s\n' "$json"
}

json_string_field() {
  local json
  local key=$2
  local marker

  json="$(compact_json "$1")"
  marker="\"$key\":\""
  [[ "$json" == *"$marker"* ]] || die "missing JSON field: $key"
  json="${json#*"$marker"}"
  printf '%s\n' "${json%%\"*}"
}

# The published API URL of the node at index $1: its ARUNA_TEST_DEPLOY_API_PUBLIC_URLS entry.
public_api_url() {
  local api_urls=()

  IFS=, read -ra api_urls <<<"$API_PUBLIC_URLS"
  printf '%s\n' "${api_urls[$1]:-${NODE_BASE_URLS[$1]}}"
}

write_node_env() {
  local node_dir=$1
  local http_port=$2
  local p2p_port=$3
  local s3_port=$4
  local ops_port=$5
  local portal_port=$6
  local onboarding_secret=${7:-}
  local max_concurrent_uni_streams="${MAX_CONCURRENT_UNI_STREAMS:-}"
  local max_concurrent_bidi_streams="${MAX_CONCURRENT_BIDI_STREAMS:-}"
  local compute_var
  local api_url="http://127.0.0.1:$http_port"
  local index

  for index in "${!NODE_HTTP_PORTS[@]}"; do
    [[ "${NODE_HTTP_PORTS[$index]}" != "$http_port" ]] || api_url="$(public_api_url "$index")"
  done
  mkdir -p "$node_dir/storage" "$node_dir/blob"
  {
    printf 'DATABASE_DIR=%s\n' "$(env_quote "$node_dir/storage")"
    printf 'CONTENT_DIR=%s\n' "$(env_quote "$node_dir/blob")"
    printf 'BLOB_MULTIPART_BUCKET=%s\n' "parts"
    printf 'BLOB_MAX_BUCKET_SIZE=10000\n'
    printf 'SOCKET_ADDRESS=127.0.0.1:%s\n' "$http_port"
    printf 'P2P_SOCKET_ADDRESS=127.0.0.1:%s\n' "$p2p_port"
    printf 'OPS_SOCKET_ADDRESS=127.0.0.1:%s\n' "$ops_port"
    printf 'API_PUBLIC_URL=%s\n' "$api_url"
    printf 'S3_HOST=127.0.0.1:%s\n' "$s3_port"
    printf 'S3_PUBLIC_URL=http://127.0.0.1:%s\n' "$s3_port"
    if [[ "$COMPUTE_EXECUTOR" != "none" ]]; then
      # Containers cannot reach loopback: bind all interfaces and hand the
      # executor its own host-reachable S3 url. The portal stays on loopback
      # so the strict CSP (http only for loopback) keeps working.
      printf 'S3_ADDRESS=0.0.0.0:%s\n' "$s3_port"
      printf 'ARUNA_COMPUTE_S3_URL=http://%s:%s\n' "$HOST_IP" "$s3_port"
      printf 'ARUNA_COMPUTE_EXECUTOR=%s\n' "$COMPUTE_EXECUTOR"
      printf 'ARUNA_COMPUTE_OPTIONAL=true\n'
      # Forward backend settings (apptainer cgroup root, K8s storage class and
      # helper image, ...) from the caller. The generated selector/S3/optional
      # above win, so those three keys are skipped to avoid duplicate entries.
      for compute_var in ${!ARUNA_COMPUTE_@}; do
        case "$compute_var" in
          ARUNA_COMPUTE_EXECUTOR | ARUNA_COMPUTE_OPTIONAL | ARUNA_COMPUTE_S3_URL) continue ;;
        esac
        printf '%s=%s\n' "$compute_var" "$(env_quote "${!compute_var}")"
      done
    else
      printf 'S3_ADDRESS=127.0.0.1:%s\n' "$s3_port"
    fi
    printf 'REALM_DESCRIPTION=Test_Deploy_Realm\n'
    printf 'FEDERATION_REGISTRY_URL=%s\n' "$(env_quote "$REGISTRY_URL")"
    printf 'METADATA_REPLICATION_FACTOR=3\n'
    if [[ -n "$PORTAL_DIR" ]]; then
      printf 'PORTAL_MODE=artifact\n'
      printf 'PORTAL_DIR=%s\n' "$(env_quote "$PORTAL_DIR")"
      printf 'PORTAL_SOCKET_ADDRESS=127.0.0.1:%s\n' "$portal_port"
      printf 'CORS_ALLOWED_ORIGINS=%s\n' "$(env_quote "$PORTAL_CORS_ORIGINS")"
      printf 'PORTAL_CSP_EXTRA_ORIGINS=%s\n' "$(env_quote "$PORTAL_CORS_ORIGINS")"
    fi
    if [[ "$WITH_KEYCLOAK" == "1" ]]; then
      printf 'OIDC_PROVIDER_IDS=main\n'
      printf 'OIDC_MAIN_ISSUER=%s\n' "$KEYCLOAK_ISSUER"
      printf 'OIDC_MAIN_AUDIENCE=%s\n' "$KEYCLOAK_CLIENT_ID"
      printf 'OIDC_MAIN_DISCOVERY_URL=%s\n' "$KEYCLOAK_DISCOVERY_URL"
    fi
    if [[ -n "$onboarding_secret" ]]; then
      printf 'ONBOARDING_SECRET=%s\n' "$onboarding_secret"
    fi
    if [[ -n "$CA_FILE" ]]; then
      printf 'SSL_CERT_FILE=%s\n' "$(env_quote "$CA_FILE")"
    fi

    if [[ -n "${ARUNA_DATABASE:-}" ]]; then
      printf 'ARUNA_DATABASE=%s\n' "$ARUNA_DATABASE"
    fi
    if [[ -n "$max_concurrent_uni_streams" ]]; then
      printf 'MAX_CONCURRENT_UNI_STREAMS=%s\n' "$max_concurrent_uni_streams"
    fi
    if [[ -n "$max_concurrent_bidi_streams" ]]; then
      printf 'MAX_CONCURRENT_BIDI_STREAMS=%s\n' "$max_concurrent_bidi_streams"
    fi
  } >"$node_dir/.env"
}

generate_test_token() {
  local node_dir=$1
  local bootstrap_secret=$2
  local raw_output

  raw_output="$(
    cd "$node_dir"
    env -i PATH="$PATH" "$ARUNA_DOCTOR_BIN" create-token \
      --oidc-username "$KEYCLOAK_OIDC_USERNAME" \
      --oidc-password "$KEYCLOAK_OIDC_PASSWORD" \
      --bootstrap-secret "$bootstrap_secret"
  )"

  raw_output="${raw_output%$'\n'}"
  local token="${raw_output##*$'\n'}"
  [[ -n "$token" ]] || {
    printf 'unexpected token output:\n%s\n' "$raw_output" >&2
    return 1
  }

  printf '%s\n' "$token"
}

# The node never reveals its initial secret, so mint a fresh one against the
# stopped node's storage. The caller owns the single-writer lock.
mint_onboarding_secret() {
  local node_dir=$1
  local raw_output

  raw_output="$(
    cd "$node_dir" || exit 1
    env -i PATH="$PATH" "$ARUNA_DOCTOR_BIN" recover-admin
  )" || die "aruna-doctor recover-admin failed in $node_dir"

  raw_output="${raw_output%$'\n'}"
  local secret="${raw_output##*$'\n'}"
  [[ -n "$secret" ]] || die "aruna-doctor recover-admin printed no secret"

  printf '%s\n' "$secret"
}

probe_readiness() {
  local url=$1
  local response

  response="$(
    curl --silent --max-time "$READY_ATTEMPT_TIMEOUT_SECS" \
      --write-out $'\n%{http_code}' "$url" 2>/dev/null || true
  )"
  LAST_READY_CODE="${response##*$'\n'}"
  LAST_READY_BODY="${response%$'\n'*}"

  [[ "$LAST_READY_CODE" == "200" ]]
}

wait_for_ready() {
  local name=$1
  local ops_port=$2
  local pid=$3
  local log_file="$DEPLOY_ROOT/$name/$name.log"
  local url="http://127.0.0.1:$ops_port/readyz"
  local deadline=$((SECONDS + READY_TIMEOUT_SECS))

  until probe_readiness "$url"; do
    if ! kill -0 "$pid" >/dev/null 2>&1; then
      log_tail "$log_file"
      die "$name exited before it became ready; inspect $log_file"
    fi
    if ((SECONDS >= deadline)); then
      log_tail "$log_file"
      die "timed out waiting for $name readiness at $url (last status ${LAST_READY_CODE:-none}: ${LAST_READY_BODY:-no body}); inspect $log_file"
    fi
    sleep 1
  done
}

# The portal is a separate contract from node readiness. Redirects are not
# followed, so a REST listener answering with the swagger redirect can never be
# mistaken for a served portal, and the config payload is checked as well.
verify_portal_route() {
  local name=$1
  local portal_url=$2
  local api_url=$3
  local code
  local config

  code="$(
    curl --silent --max-time "$READY_ATTEMPT_TIMEOUT_SECS" \
      --output /dev/null --write-out '%{http_code}' "$portal_url/" 2>/dev/null || true
  )"
  [[ "$code" == "200" ]] \
    || die "$name does not serve the portal at $portal_url/ (status ${code:-none}); check PORTAL_DIR=$PORTAL_DIR"

  config="$(
    curl --silent --max-time "$READY_ATTEMPT_TIMEOUT_SECS" \
      "$portal_url/portal-config.json" 2>/dev/null || true
  )"
  [[ "$(compact_json "$config")" == *"\"apiBaseUrl\":\"$api_url/api/v1\""* ]] \
    || die "$name serves an unexpected portal config at $portal_url/portal-config.json: ${config:-empty}"
}

wait_for_keycloak() {
  local discovery_url=$1
  local deadline=$((SECONDS + READY_TIMEOUT_SECS))

  until curl --silent --fail --max-time "$READY_ATTEMPT_TIMEOUT_SECS" \
    --output /dev/null "$discovery_url"
  do
    if ((SECONDS >= deadline)); then
      die "timed out waiting for Keycloak at $discovery_url"
    fi
    sleep 1
  done
}

# OIDC readiness is proven from the configured issuer, not from node readiness.
verify_oidc_issuer() {
  local document
  local issuer

  document="$(
    curl --silent --fail --max-time "$READY_ATTEMPT_TIMEOUT_SECS" "$KEYCLOAK_DISCOVERY_URL" 2>/dev/null
  )" || die "configured OIDC discovery document is not reachable at $KEYCLOAK_DISCOVERY_URL"

  issuer="$(json_string_field "$document" "issuer")"
  [[ "$issuer" == "$KEYCLOAK_ISSUER" ]] \
    || die "OIDC discovery reports issuer $issuer but nodes are configured for $KEYCLOAK_ISSUER"
}

start_keycloak() {
  log "Starting Keycloak with realm import"
  ARUNA_TEST_DEPLOY_KEYCLOAK_PORT="$KEYCLOAK_HTTP_PORT" docker compose \
    --project-name "$KEYCLOAK_PROJECT_NAME" \
    --file "$ROOT_DIR/scripts/keycloak/docker-compose.yml" \
    up --detach

  KEYCLOAK_BASE_URL="http://127.0.0.1:$KEYCLOAK_HTTP_PORT"
  KEYCLOAK_ISSUER="$KEYCLOAK_BASE_URL/realms/$KEYCLOAK_REALM"
  KEYCLOAK_DISCOVERY_URL="$KEYCLOAK_ISSUER/.well-known/openid-configuration"
  wait_for_keycloak "$KEYCLOAK_DISCOVERY_URL"
}

create_onboarding_secret() {
  local base_url=$1
  local token=$2
  local mode=$3
  local response

  response="$(
    curl \
      --silent \
      --show-error \
      --fail \
      --header "Authorization: Bearer $token" \
      --header "Content-Type: application/json" \
      --data "{\"seed_url\":\"$base_url\",\"mode\":\"$mode\",\"expires_in_seconds\":600}" \
      "$base_url/api/v1/access/onboarding/secrets"
  )"

  json_string_field "$response" "onboarding_secret"
}

create_server_secret() {
  create_onboarding_secret "$NODE_1_BASE_URL" "$INITIAL_ADMIN_TOKEN" "Server"
}

onboard_server_node() {
  local name=$1
  local node_dir=$2
  local http_port=$3
  local p2p_port=$4
  local s3_port=$5
  local ops_port=$6
  local portal_port=$7
  local secret

  secret="$(create_server_secret)"
  write_node_env "$node_dir" "$http_port" "$p2p_port" "$s3_port" "$ops_port" \
    "$portal_port" "$secret"
  start_node "$name" "$node_dir"
  wait_for_ready "$name" "$ops_port" "$STARTED_PID"
}

start_node() {
  local name=$1
  local node_dir=$2
  local log_file="$node_dir/$name.log"

  # Own session: a terminal Ctrl-C reaches the script alone, so the one
  # SIGTERM cleanup sends is the node's first signal and it drains gracefully.
  (
    cd "$node_dir"
    if [[ -n "${RUST_LOG:-}" ]]; then
      exec setsid env -i PATH="$PATH" RUST_LOG="$RUST_LOG" NO_COLOR=1 CLICOLOR=0 "$ARUNA_BIN"
    else
      exec setsid env -i PATH="$PATH" NO_COLOR=1 CLICOLOR=0 "$ARUNA_BIN"
    fi
  ) >"$log_file" 2>&1 &

  local pid=$!
  PIDS+=("$pid")
  STARTED_PID="$pid"
  printf '%s\n' "$pid" >"$node_dir/$name.pid"
  log "Started $name (pid $pid)"
}

prepare_nodes() {
  local node_index
  local offset
  local node_name
  local node_dir
  local http_port
  local p2p_port
  local s3_port
  local ops_port
  local portal_port

  for ((node_index = 1; node_index <= NODE_COUNT; node_index++)); do
    offset=$(((node_index - 1) * 10))
    node_name="node-$node_index"
    node_dir="$DEPLOY_ROOT/$node_name"
    http_port=$((BASE_PORT + offset + 1))
    p2p_port=$((BASE_PORT + offset + 2))
    s3_port=$((BASE_PORT + offset + 3))
    ops_port=$((BASE_PORT + offset + 4))
    portal_port=$((BASE_PORT + offset + 5))

    mkdir -p "$node_dir"
    NODE_NAMES+=("$node_name")
    NODE_DIRS+=("$node_dir")
    NODE_BASE_URLS+=("http://127.0.0.1:$http_port")
    NODE_HTTP_PORTS+=("$http_port")
    NODE_P2P_PORTS+=("$p2p_port")
    NODE_S3_PORTS+=("$s3_port")
    NODE_OPS_PORTS+=("$ops_port")
    NODE_PORTAL_PORTS+=("$portal_port")
    NODE_PORTAL_URLS+=("http://127.0.0.1:$portal_port")
  done
}

assert_node_ports() {
  local node_index

  for node_index in "${!NODE_NAMES[@]}"; do
    assert_port_free "${NODE_HTTP_PORTS[$node_index]}"
    assert_udp_free "${NODE_P2P_PORTS[$node_index]}"
    assert_port_free "${NODE_S3_PORTS[$node_index]}"
    assert_port_free "${NODE_OPS_PORTS[$node_index]}"
    # The portal port is only bound when a portal dist is deployed.
    [[ -z "$PORTAL_DIR" ]] || assert_port_free "${NODE_PORTAL_PORTS[$node_index]}"
  done
}

# One labelled value per line so anything here can be copied straight into a
# browser, a curl call or an .env file.
summary_entry() {
  printf '  %-22s %s\n' "$1" "$2"
}

write_summary_file() {
  local summary_file=$1
  local credentials_file=$2
  local node_index

  : >"$summary_file"
  {
    for node_index in "${!NODE_NAMES[@]}"; do
      printf '%s\n' "${NODE_NAMES[$node_index]}"
      summary_entry "API and Swagger UI" "${NODE_BASE_URLS[$node_index]}/"
      if [[ -n "$PORTAL_DIR" ]]; then
        summary_entry "Portal" "${NODE_PORTAL_URLS[$node_index]}/"
      fi
      summary_entry "S3" "http://127.0.0.1:${NODE_S3_PORTS[$node_index]}"
      summary_entry "Ops readiness" "http://127.0.0.1:${NODE_OPS_PORTS[$node_index]}/readyz"
      summary_entry "Ops metrics" "http://127.0.0.1:${NODE_OPS_PORTS[$node_index]}/metrics"
      summary_entry "Directory" "${NODE_DIRS[$node_index]}"
      summary_entry "Log" "${NODE_DIRS[$node_index]}/${NODE_NAMES[$node_index]}.log"
      printf '\n'
    done

    printf 'Credentials\n'
    summary_entry "File" "$credentials_file"

    if [[ -n "$PORTAL_DIR" ]]; then
      printf '\nPortal\n'
      summary_entry "Dist directory" "$PORTAL_DIR"
    fi
  } >>"$summary_file"
}

# The token and the OIDC logins stay out of the retained summary; a private file
# keeps them readable for the caller alone.
write_credentials_file() {
  local credentials_file=$1

  (
    umask 077
    rm -f "$credentials_file"
    {
      printf 'Test credentials\n'
      summary_entry "Aruna admin token" "$INITIAL_ADMIN_TOKEN"
      if [[ "$WITH_KEYCLOAK" == "1" ]]; then
        summary_entry "Keycloak admin" "$KEYCLOAK_ADMIN_USER / $KEYCLOAK_ADMIN_PASSWORD"
        summary_entry "Keycloak console" "http://127.0.0.1:$KEYCLOAK_HTTP_PORT/admin"
        summary_entry "OIDC test user" "$KEYCLOAK_OIDC_USERNAME / $KEYCLOAK_OIDC_PASSWORD"
        summary_entry "OIDC issuer" "$KEYCLOAK_ISSUER"
        summary_entry "OIDC discovery" "$KEYCLOAK_DISCOVERY_URL"
      else
        summary_entry "OIDC" "not configured, started without --with-keycloak"
      fi
    } >"$credentials_file"
  )
}

print_file() {
  local file=$1
  local line

  while IFS= read -r line; do
    printf '%s\n' "$line"
  done <"$file"
}

monitor_nodes() {
  local node_index

  while true; do
    for node_index in "${!PIDS[@]}"; do
      if ! kill -0 "${PIDS[$node_index]}" >/dev/null 2>&1; then
        die "${NODE_NAMES[$node_index]} exited unexpectedly; inspect $DEPLOY_ROOT/${NODE_NAMES[$node_index]}/${NODE_NAMES[$node_index]}.log"
      fi
    done
    sleep 2
  done
}

parse_arguments() {
  while (($# > 0)); do
    case "$1" in
      --with-keycloak)
        WITH_KEYCLOAK=1
        ;;
      --node-count)
        shift
        [[ $# -gt 0 ]] || die "missing value for --node-count"
        apply_node_value "$1"
        ;;
      --node-count=*)
        apply_node_value "${1#*=}"
        ;;
      --portal-dir)
        shift
        [[ $# -gt 0 ]] || die "missing value for --portal-dir"
        apply_portal_value "$1"
        ;;
      --portal-dir=*)
        apply_portal_value "${1#*=}"
        ;;
      --auto-portal-dir)
        AUTO_PORTAL_DIR=1
        ;;
      --help|-h)
        usage
        exit 0
        ;;
      *)
        die "unknown argument: $1"
        ;;
    esac
    shift
  done
}

validate_settings() {
  [[ "$NODE_COUNT" =~ ^[1-9][0-9]*$ ]] || die "--node-count must be a positive integer"
  require_positive_int ARUNA_TEST_DEPLOY_BASE_PORT "$BASE_PORT"
  require_positive_int ARUNA_TEST_DEPLOY_READY_TIMEOUT_SECS "$READY_TIMEOUT_SECS"
  require_positive_int ARUNA_TEST_DEPLOY_READY_ATTEMPT_TIMEOUT_SECS "$READY_ATTEMPT_TIMEOUT_SECS"
  ((READY_ATTEMPT_TIMEOUT_SECS >= 6)) \
    || die "ARUNA_TEST_DEPLOY_READY_ATTEMPT_TIMEOUT_SECS must be at least 6, above the ops request deadline"
  require_flag ARUNA_TEST_DEPLOY_EXIT_AFTER_READY "$EXIT_AFTER_READY"
  require_flag ARUNA_TEST_DEPLOY_SKIP_BUILD "$SKIP_BUILD"
  ((BASE_PORT >= 1024)) || die "ARUNA_TEST_DEPLOY_BASE_PORT must be at least 1024, got: $BASE_PORT"
  ((BASE_PORT + NODE_COUNT * 10 + 1 <= 65535)) \
    || die "ARUNA_TEST_DEPLOY_BASE_PORT $BASE_PORT leaves no port range for $NODE_COUNT nodes"
  if [[ -n "$KEYCLOAK_HTTP_PORT" ]]; then
    require_positive_int ARUNA_TEST_DEPLOY_KEYCLOAK_PORT "$KEYCLOAK_HTTP_PORT"
    ((KEYCLOAK_HTTP_PORT >= 1024 && KEYCLOAK_HTTP_PORT <= 65535)) \
      || die "ARUNA_TEST_DEPLOY_KEYCLOAK_PORT must be between 1024 and 65535, got: $KEYCLOAK_HTTP_PORT"
  fi

  if [[ "$AUTO_PORTAL_DIR" == "1" && -z "$PORTAL_DIR" ]]; then
    PORTAL_DIR="$DEPLOY_ROOT/portal"
    AUTO_PORTAL_DOWNLOAD=1
  fi

  if [[ -n "$PORTAL_DIR" && "$AUTO_PORTAL_DOWNLOAD" != "1" ]]; then
    portal_dir_arg=$PORTAL_DIR
    PORTAL_DIR="$(cd -- "$portal_dir_arg" 2>/dev/null && pwd)" \
      || die "portal dist directory not found: $portal_dir_arg"
    [[ -f "$PORTAL_DIR/index.html" ]] \
      || die "portal dist missing index.html: $PORTAL_DIR"
  fi

  if [[ -z "$KEYCLOAK_HTTP_PORT" ]]; then
    KEYCLOAK_HTTP_PORT=$((BASE_PORT + NODE_COUNT * 10 + 1))
  fi

  mkdir -p "$(dirname -- "$DEPLOY_ROOT")"
  assert_removable "$DEPLOY_ROOT"
}

# Both traps must be installed before any destructive step and before a node can
# start: EXIT tears down started nodes and Keycloak, and the signal trap turns a
# requested stop into a normal zero exit.
install_traps() {
  trap cleanup EXIT
  trap handle_signal INT TERM HUP
}

require_commands() {
  if [[ "$SKIP_BUILD" != "1" ]]; then
    require_command cargo
  fi
  require_command curl
  require_command ss

  if [[ "$WITH_KEYCLOAK" == "1" ]]; then
    require_command docker
  fi
}

prepare_deployment() {
  rm -rf "$DEPLOY_ROOT"
  mkdir -p "$DEPLOY_ROOT"
  printf '%s\n' "$$" >"$DEPLOY_ROOT/cluster_start.pid"

  prepare_nodes

  if [[ -n "$PORTAL_DIR" ]]; then
    # The browser now loads the SPA from the portal origins, so those are the
    # origins the REST and S3 listeners have to admit.
    PORTAL_CORS_ORIGINS="$(IFS=,; printf '%s' "${NODE_PORTAL_URLS[*]}"),$(IFS=,; printf '%s' "${NODE_BASE_URLS[*]}"),$(printf 'http://127.0.0.1:%s,' "${NODE_S3_PORTS[@]}")http://localhost:5173"
    [[ -z "$EXTRA_ORIGINS" ]] || PORTAL_CORS_ORIGINS="$PORTAL_CORS_ORIGINS,$EXTRA_ORIGINS"
  fi

  assert_node_ports
  if [[ "$WITH_KEYCLOAK" == "1" ]]; then
    assert_port_free "$KEYCLOAK_HTTP_PORT"
  fi
}

build_release() {
  if [[ "$SKIP_BUILD" == "1" ]]; then
    log "Reusing already built release binaries"
  else
    log "Building release binaries (aruna, aruna-doctor)"
    cargo build --release --locked -p aruna -p aruna-doctor
  fi

  [[ -x "$ARUNA_BIN" ]] || die "missing binary: $ARUNA_BIN"
  [[ -x "$ARUNA_DOCTOR_BIN" ]] || die "missing binary: $ARUNA_DOCTOR_BIN"

  if [[ "$AUTO_PORTAL_DOWNLOAD" == "1" ]]; then
    log "Downloading the latest arunaengine/website portal prerelease"
    "$ARUNA_DOCTOR_BIN" portal update \
      --portal-dir "$PORTAL_DIR" \
      --latest-website-prerelease
    [[ -f "$PORTAL_DIR/index.html" ]] \
      || die "downloaded portal dist missing index.html: $PORTAL_DIR"
  fi
}

# Bootstraps node-1 first: start, mint its initial onboarding secret against the
# stopped node's storage, create the admin token, then onboard every other node.
start_deployment() {
  NODE_1_BASE_URL="${NODE_BASE_URLS[0]}"

  if [[ "$WITH_KEYCLOAK" == "1" ]]; then
    start_keycloak
  fi

  write_node_env "${NODE_DIRS[0]}" "${NODE_HTTP_PORTS[0]}" "${NODE_P2P_PORTS[0]}" \
    "${NODE_S3_PORTS[0]}" "${NODE_OPS_PORTS[0]}" "${NODE_PORTAL_PORTS[0]}"

  start_node "${NODE_NAMES[0]}" "${NODE_DIRS[0]}"
  NODE_1_PID="$STARTED_PID"
  wait_for_ready "${NODE_NAMES[0]}" "${NODE_OPS_PORTS[0]}" "$NODE_1_PID"

  log "Stopping ${NODE_NAMES[0]} to unlock local storage for bootstrap"
  kill "$NODE_1_PID" >/dev/null 2>&1 || true
  wait "$NODE_1_PID" 2>/dev/null || true
  PIDS=()

  log "Minting the initial onboarding secret on ${NODE_NAMES[0]}"
  INITIAL_LOCAL_ONBOARDING_SECRET="$(mint_onboarding_secret "${NODE_DIRS[0]}")"

  # The OIDC token exchange runs against the live node; the direct path needs the
  # storage lock the stopped node just released.
  if [[ "$WITH_KEYCLOAK" == "1" ]]; then
    log "Restarting ${NODE_NAMES[0]} before the OIDC token exchange"
    start_node "${NODE_NAMES[0]}" "${NODE_DIRS[0]}"
    NODE_1_PID="$STARTED_PID"
    wait_for_ready "${NODE_NAMES[0]}" "${NODE_OPS_PORTS[0]}" "$NODE_1_PID"
  fi

  log "Generating the bootstrap admin token from ${NODE_NAMES[0]}"
  INITIAL_ADMIN_TOKEN="$(generate_test_token "${NODE_DIRS[0]}" "$INITIAL_LOCAL_ONBOARDING_SECRET")"
  printf 'ADMIN_TOKEN=%s\n' "$INITIAL_ADMIN_TOKEN"

  if [[ "$WITH_KEYCLOAK" != "1" ]]; then
    log "Restarting ${NODE_NAMES[0]} after bootstrap token creation"
    start_node "${NODE_NAMES[0]}" "${NODE_DIRS[0]}"
    NODE_1_PID="$STARTED_PID"
    wait_for_ready "${NODE_NAMES[0]}" "${NODE_OPS_PORTS[0]}" "$NODE_1_PID"
  fi

  for node_index in "${!NODE_NAMES[@]}"; do
    if [[ $node_index -eq 0 ]]; then
      continue
    fi

    log "Onboarding ${NODE_NAMES[$node_index]}"
    onboard_server_node \
      "${NODE_NAMES[$node_index]}" \
      "${NODE_DIRS[$node_index]}" \
      "${NODE_HTTP_PORTS[$node_index]}" \
      "${NODE_P2P_PORTS[$node_index]}" \
      "${NODE_S3_PORTS[$node_index]}" \
      "${NODE_OPS_PORTS[$node_index]}" \
      "${NODE_PORTAL_PORTS[$node_index]}"
  done
}

verify_deployment() {
  if [[ -n "$PORTAL_DIR" ]]; then
    log "Verifying the portal route on every node"
    for node_index in "${!NODE_NAMES[@]}"; do
      verify_portal_route \
        "${NODE_NAMES[$node_index]}" \
        "${NODE_PORTAL_URLS[$node_index]}" \
        "$(public_api_url "$node_index")"
    done
  fi

  if [[ "$WITH_KEYCLOAK" == "1" ]]; then
    log "Verifying the configured OIDC issuer"
    verify_oidc_issuer
  fi
}

report_deployment() {
  write_credentials_file "$DEPLOY_ROOT/credentials.txt"
  write_summary_file "$DEPLOY_ROOT/summary.txt" "$DEPLOY_ROOT/credentials.txt"

  if [[ "$WITH_KEYCLOAK" == "1" ]]; then
    log "$NODE_COUNT aruna nodes and Keycloak are up"
  else
    log "$NODE_COUNT aruna nodes are up"
  fi

  log "Deployment summary:"
  print_file "$DEPLOY_ROOT/summary.txt"
  printf '\n'
  print_file "$DEPLOY_ROOT/credentials.txt"

  if [[ "$EXIT_AFTER_READY" == "1" ]]; then
    log "Exiting after readiness because ARUNA_TEST_DEPLOY_EXIT_AFTER_READY=1"
    exit 0
  fi

  log "Press Ctrl-C to stop the deployment"
}

main() {
  parse_arguments "$@"
  validate_settings
  install_traps
  require_commands
  prepare_deployment
  build_release
  start_deployment
  verify_deployment
  report_deployment
  monitor_nodes
}

main "$@"
