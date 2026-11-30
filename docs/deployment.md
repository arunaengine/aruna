<!-- Production and pre-production deployment guide for Aruna v3 node operators. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Production deployment guide

This guide walks through deploying a persistent Aruna v3 node with Docker Compose, covering host
preparation, release tags, networking, sign-in, storage, backups, and upgrades.

Related guides:

- [Operations guide](operations.md): day-to-day storage rules, encrypted buckets, NFS imports, the
  global registry, and trust between nodes.
- [`.env.example`](../.env.example): every environment variable with its default.

## Contents

- [Releases and image tags](#releases-and-image-tags)
- [Host sizing and preparation](#host-sizing-and-preparation)
- [Public endpoints, DNS and firewall ports](#public-endpoints-dns-and-firewall-ports)
- [Recommended deployment with Docker Compose](#recommended-deployment-with-docker-compose)
- [Persistent directories and storage layout](#persistent-directories-and-storage-layout)
- [Storage backends and quotas](#storage-backends-and-quotas)
- [Identity provider (OIDC) setup](#identity-provider-oidc-setup)
- [First start and initial admin bootstrap](#first-start-and-initial-admin-bootstrap)
- [Backups and disaster recovery](#backups-and-disaster-recovery)
- [Upgrades and migrations](#upgrades-and-migrations)
- [Observability, compute and multi-node realms](#observability-compute-and-multi-node-realms)
- [Native filesystem mounts (SMB and NFS)](#native-filesystem-mounts-smb-and-nfs)
- [Applet hosting](#applet-hosting)
- [Operator pre-flight checklist](#operator-pre-flight-checklist)

## Releases and image tags

Aruna v3 is in public alpha (`v3.0.0-alpha.*`). Container images for `linux/amd64` are published
on the GitHub Container Registry:

```text
ghcr.io/arunaengine/aruna:<tag>
```

### What the image contains

The image uses a distroless Debian 13 runtime and contains no shell.

| Path | Contents |
| --- | --- |
| `/run/aruna` | The node server (default entrypoint) |
| `/run/aruna-doctor` | Maintenance CLI: backups, restores, migrations, admin recovery, and diagnostics |
| `/run/iroh-doctor` | Peer-to-peer QUIC and relay diagnostics |
| `/run/portal` | The web portal, included only in portal-qualified releases |

How the embedded portal is packaged:

- Releases that bundle a portal carry a `v<version>-portal.<portal-tag>` tag in
  `release-images.json`.
- Those images set `PORTAL_DIR=/run/portal`, so `PORTAL_MODE=artifact` serves the bundled portal
  without downloading anything at startup.
- Headless releases omit `/run/portal` and require `PORTAL_ARTIFACT_URL` and
  `PORTAL_ARTIFACT_SHA256` to serve the portal.

### Which tag to deploy

| Use | Tag |
| --- | --- |
| Persistent pre-production and production | A pinned release tag (`v3.0.0-alpha.210` or newer) from the [releases page](https://github.com/arunaengine/aruna/releases) |
| Embedded portal (`PORTAL_MODE=artifact` without `PORTAL_ARTIFACT_URL`) | The portal-qualified tag `v<version>-portal.<portal-tag>`, or the pinned digest `reference`, from the release's `release-images.json` |
| Short-lived evaluation only | The floating `v3` tag, which tracks the latest v3 release |

- **Pin tags for controlled upgrades.** Pinning prevents a container recreation from pulling a
  newer release before you have taken a backup and run `aruna-doctor migrate`.
- **The `v3` tag can be headless.** It omits the portal whenever the latest release was published
  without a portal tag.
- **Match your clients.** Use [Aruna Desktop](https://github.com/arunaengine/aruna-desktop/releases)
  and `aruna-cli` versions that match the release your realm runs.

To look up the portal-qualified tag and digest of a release, query its `release-images.json`:

```bash
curl -fsSL https://github.com/arunaengine/aruna/releases/download/v3.0.0-alpha.210/release-images.json \
  | jq -er '.images[] | select(.name == "aruna" and any(.tags[]; contains("-portal."))) | (.tags[] | select(contains("-portal."))), .reference'
```

### Build the image yourself

Build from a tagged commit when you need optional compile-time features or want to audit the build:

```bash
docker build -t aruna:local .
```

A source build omits the web portal unless you supply it in one of three ways:

- stage a built [website](https://github.com/arunaengine/website) bundle in `.portal-embed` before
  running `docker build`,
- run `bash scripts/build_images.sh --portal <portal tag> aruna`, which downloads a portal
  release, checks its SHA-256, and embeds it in the image,
- set `PORTAL_MODE=artifact` with `PORTAL_ARTIFACT_URL` and `PORTAL_ARTIFACT_SHA256` so the node
  fetches a signed release archive at startup.

## Host sizing and preparation

A persistent single node runs on a Linux VM (such as Debian 13 or Ubuntu LTS) with
Docker Engine and the Docker Compose plugin.

| Resource | Recommendation |
| --- | --- |
| CPU and RAM | 4 vCPUs and 8 GiB RAM for small pilot nodes; 8 to 16 vCPUs and 16 to 32+ GiB RAM for concurrent S3 transfers, metadata indexing, and database caching. Plan for more if you enable local container compute. |
| Disk | Put persistent data on a dedicated filesystem, such as `/srv/aruna`. |
| Time | Run NTP (`systemd-timesyncd` or `chrony`) on every node. |

### Disk layout

- Keep the database (`DATABASE_DIR`) separate from object storage (`CONTENT_DIR` or external S3
  backends) where possible so database backups stay small and fast.
- Leave headroom on `SPOOL_PATH` (default `DATABASE_DIR/spool`): importing a large RO-Crate dataset
  temporarily requires roughly twice the dataset's size.

### Clock

Aruna rejects metadata events whose timestamps drift by more than `MAX_CLOCK_SKEW_SECS` (default
300 seconds).

### Database durability and cache

- **Durability.** Set `ARUNA_FJALL_PERSIST_MODE=sync_all` for pre-production and production so
  every committed write syncs data and metadata to disk before returning. The default (`buffer`)
  favors throughput and can lose the last few writes on sudden power loss.
- **Cache.** `ARUNA_FJALL_CACHE_MIB` defaults to `256` MiB. On hosts with 16 to 32+ GiB RAM,
  raising it to `2048` or `4096` reduces disk reads for metadata and object lookups.

### Registry opt-out for private pilots

A realm with public `API_PUBLIC_URL` and `PORTAL_PUBLIC_URL` addresses registers its public summary
in `https://registry.aruna-engine.org`: realm ID, name, URLs, and aggregate counts.

To keep a pre-production node unlisted, set `FEDERATION_REGISTRY_URL=` (empty) **before its first
start**.

## Public endpoints, DNS and firewall ports

A node exposes up to four network interfaces plus an internal operations listener.

### DNS hostnames

Give each public HTTP service its own DNS hostname. [Native HTTPS](operations.md#native-https)
requires distinct hostnames because a single TLS listener routes requests by SNI and the `Host`
header, and S3 claims every subdomain below its host.

If your institution delegates a subdomain such as `rdm.example.org`, this layout works well:

| Service | Example hostname | DNS record | TLS certificate SAN |
| :--- | :--- | :--- | :--- |
| Web portal | `rdm.example.org` | `A` / `AAAA` to node | `rdm.example.org` |
| REST, Git and MCP API | `api.rdm.example.org` | `A` / `AAAA` to node | `api.rdm.example.org` |
| S3 API (path-style) | `s3.rdm.example.org` | `A` / `AAAA` to node | `s3.rdm.example.org` |
| S3 API (virtual-hosted, optional) | `*.s3.rdm.example.org` | Wildcard `A` / `AAAA` | `*.s3.rdm.example.org` |

> [!NOTE]
> Virtual-hosted S3 URLs (`https://<bucket>.s3.rdm.example.org/<key>`) need a wildcard DNS record
> and a wildcard TLS certificate for `*.s3.rdm.example.org`.
>
> - A wildcard certificate covers single-label bucket names only.
> - Buckets with dots in their names always use path-style requests
>   (`https://s3.rdm.example.org/<bucket>/<key>`).
> - Without a wildcard certificate, configure S3 clients for path-style addressing.

### Network port matrix

| Purpose | Container port | Host exposure | Protocol | Notes |
| :--- | :--- | :--- | :--- | :--- |
| Native HTTPS (portal, REST, MCP, S3) | `8443` | Public (`443:8443`) | TCP | Recommended standalone setup. Clients must connect by hostname; IP addresses are refused. |
| HTTP-to-HTTPS redirect (optional) | `8080` | Public (`80:8080`) | TCP | Returns `308` to configured HTTPS origins. Do not rely on it for S3 clients. |
| Peer-to-peer federation (Iroh QUIC) | `3001` | Public (`3001:3001/udp`) | **UDP** | Node-to-node and Aruna Desktop sync. Cannot pass through an HTTP reverse proxy. |
| REST API, Swagger UI, Git, MCP | `3000` | Reverse proxy only | TCP | Do not publish directly when using native HTTPS. |
| S3 API | `1337` | Reverse proxy or compute only | TCP | Do not publish directly when using native HTTPS. |
| Web portal | `3003` | Reverse proxy only | TCP | Can stay on `127.0.0.1:3003` under native HTTPS. |
| Embedded SMB 3.1.1 (optional) | `445` | LAN or VPN only (`445:445`) | TCP | Off unless `ARUNA_VFS_SMB_LISTEN_ADDR` is set. For public access without opening port 445, enable `ARUNA_VFS_SMB_TUNNEL=enabled` over HTTPS (`443`). |
| Embedded NFSv4.1 over TLS (optional) | `2049` | LAN, VPN or cluster (`2049:2049`) | TCP | Off unless `ARUNA_VFS_NFS_LISTEN_ADDR` is set. Needs TLS certificates and enrolled client hosts. |
| Health probes and Prometheus metrics | `3002` | **Loopback only** (`127.0.0.1:3002`) | TCP | **Unauthenticated.** Never expose it to the public network. |

### Peer-to-peer networking and outbound access

Aruna uses [Iroh](https://www.iroh.computer/) over QUIC (`P2P_SOCKET_ADDRESS`, default port
`3001/udp`) for node-to-node replication, federated transfers, and Aruna Desktop device sync.

- **Open inbound UDP `3001`** on the host and campus firewall so peer nodes and desktop clients
  can open direct, encrypted QUIC connections.
- **Relay fallback.** When a firewall or symmetric NAT blocks direct UDP, Iroh falls back to
  outbound HTTPS or QUIC relays using the default n0 relays plus any listed in
  `P2P_ADDITIONAL_RELAY_URLS`. Direct connections are faster and avoid relay bandwidth limits, so
  open `3001/udp` on server nodes.
- **Allow outbound TCP `443`** from the node to:
  - your OIDC identity provider (discovery document and JWKS endpoint),
  - Iroh relay servers (for peer discovery and relay fallback),
  - external S3 backends, Zenodo or InvenioRDM, and the global realm registry (if enabled).
- **Verify P2P connectivity** after startup with `/run/aruna-doctor iroh check` or
  `/run/iroh-doctor`.

## Recommended deployment with Docker Compose

Choose between two TLS setups:

| Setup | Choose it when |
| --- | --- |
| **Option A: native HTTPS** (recommended) | A dedicated VM has no ingress controller yet. Fewer moving parts, clean streaming S3 uploads, and no reverse-proxy buffering issues. |
| **Option B: reverse proxy** | Your site already terminates TLS on a shared Nginx, Caddy, HAProxy, or Kubernetes ingress. |

### Prepare host directories

Create a persistent directory tree under `/srv/aruna`:

```bash
sudo mkdir -p /srv/aruna/{config,data,blobs,backups,tls,legal}
sudo chmod 700 /srv/aruna/config /srv/aruna/data /srv/aruna/backups
```

### Option A: Docker Compose with native HTTPS (recommended)

**1. Create `/srv/aruna/config/aruna.env`** (mode `0600`):

```bash
# Core storage paths inside the container
DATABASE_DIR=/data
CONTENT_DIR=/blobs
SPOOL_PATH=/data/spool
ARUNA_FJALL_PERSIST_MODE=sync_all
ARUNA_FJALL_CACHE_MIB=2048

# Internal plain listeners (not published on the host in native HTTPS mode)
SOCKET_ADDRESS=0.0.0.0:3000
S3_ADDRESS=0.0.0.0:1337
PORTAL_SOCKET_ADDRESS=127.0.0.1:3003
OPS_SOCKET_ADDRESS=0.0.0.0:3002
P2P_SOCKET_ADDRESS=0.0.0.0:3001

# Native HTTPS listener and HTTP redirect
HTTPS_SOCKET_ADDRESS=0.0.0.0:8443
HTTPS_CERTIFICATE_PATH=/tls/fullchain.pem
HTTPS_KEY_PATH=/tls/privkey.pem
REDIRECT_SOCKET_ADDRESS=0.0.0.0:8080

# Public endpoints (distinct DNS hostnames required for native HTTPS)
API_PUBLIC_URL=https://api.rdm.example.org
S3_PUBLIC_URL=https://s3.rdm.example.org
S3_HOST=s3.rdm.example.org
PORTAL_PUBLIC_URL=https://rdm.example.org
CORS_ALLOWED_ORIGINS=https://rdm.example.org

# Web portal (uses embedded /run/portal from a portal-qualified image; add PORTAL_ARTIFACT_URL and
# PORTAL_ARTIFACT_SHA256 when deploying a headless image)
PORTAL_MODE=artifact
PORTAL_LANDING=enabled

# Realm identity and metadata
REALM_DESCRIPTION="Example Research Data Realm"
# Set empty before first start to keep a private/pre-production realm out of the global registry:
FEDERATION_REGISTRY_URL=

# Identity provider (OIDC) - replace with your provider's values
OIDC_PROVIDER_IDS=main
OIDC_MAIN_ISSUER=https://id.example.org/realms/aruna
OIDC_MAIN_AUDIENCE=aruna-api
OIDC_MAIN_DISCOVERY_URL=https://id.example.org/realms/aruna/.well-known/openid-configuration

# Compute (keep disabled until needed)
ARUNA_COMPUTE_EXECUTOR=none

# Logging
LOG_FORMAT=json
RUST_LOG=info
```

**2. Create `/srv/aruna/compose.yaml`:**

```yaml
services:
  aruna:
    # Copy the portal-qualified tag or pinned digest reference from the release's release-images.json
    # (or use ghcr.io/arunaengine/aruna:v3.0.0-alpha.210 for headless or PORTAL_ARTIFACT_URL setups).
    image: ghcr.io/arunaengine/aruna:v3.0.0-alpha.210-portal.<portal-tag>
    container_name: aruna
    restart: unless-stopped
    stop_grace_period: 30s
    ports:
      - "443:8443"
      - "80:8080"
      - "3001:3001/udp"
      - "127.0.0.1:3002:3002"
    volumes:
      - /srv/aruna/data:/data
      - /srv/aruna/blobs:/blobs
      - /srv/aruna/backups:/backups
      - /srv/aruna/tls:/tls:ro
      - /srv/aruna/config/aruna.env:/run/.env:ro
      # Uncomment if using a custom backends.toml (also set BLOB_BACKENDS_PATH=/etc/aruna/backends.toml):
      # - /srv/aruna/config/backends.toml:/etc/aruna/backends.toml:ro
      # Uncomment if serving local Markdown legal pages via PORTAL_LEGAL:
      # - /srv/aruna/legal:/etc/aruna/legal:ro
```

**3. Install the certificates:**

- Place the leaf certificate followed by its intermediates in `/srv/aruna/tls/fullchain.pem`, and
  the private key in `/srv/aruna/tls/privkey.pem`.
- For a private or institutional CA outside public root stores, mount the CA certificate and set
  `HTTPS_CA_PATH=/tls/ca.pem`.
- Mount the **directory** (`/srv/aruna/tls:/tls:ro`) instead of single files so atomic renames
  during renewal are visible inside the container.

**4. Reload certificates on renewal.** Aruna checks for renewed certificates every hour and
immediately on `SIGHUP`. In your ACME or certbot deploy hook, write updated files atomically into
`/srv/aruna/tls/` and run:

```bash
docker kill --signal=HUP aruna
```

### Option B: Docker Compose behind an existing reverse proxy

Use this when Nginx, Caddy, Traefik, or a site load balancer terminates TLS on ports 80 and 443.

**1. Leave native HTTPS disabled.** Keep `HTTPS_SOCKET_ADDRESS`, `HTTPS_CERTIFICATE_PATH`,
`HTTPS_KEY_PATH`, `HTTPS_CA_PATH`, and `REDIRECT_SOCKET_ADDRESS` **unset** in `aruna.env`.

**2. Trust the proxy.** Set `PORTAL_SOCKET_ADDRESS=0.0.0.0:3003` and set `TRUSTED_PROXIES` to the
proxy's IP or CIDR (for example `TRUSTED_PROXIES=127.0.0.1/32,172.18.0.0/16`) so Aruna honors
`X-Forwarded-For`, `X-Forwarded-Proto`, and `X-Forwarded-Host` for rate limiting and client URLs.

**3. Publish internal ports safely.** Bind `3000`, `1337`, and `3003` on loopback or only on the
shared proxy Docker network. Keep `3001/udp` published directly on the host:

```yaml
ports:
  - "127.0.0.1:3000:3000"
  - "127.0.0.1:1337:1337"
  - "127.0.0.1:3003:3003"
  - "127.0.0.1:3002:3002"
  - "3001:3001/udp"
```

**4. Configure the proxy for S3 and large streaming transfers.** Example Nginx directives:

```nginx
# S3 virtual host (s3.rdm.example.org and optional *.s3.rdm.example.org)
server {
    listen 443 ssl http2;
    server_name s3.rdm.example.org *.s3.rdm.example.org;

    client_max_body_size 0;
    proxy_request_buffering off;
    proxy_buffering off;
    proxy_http_version 1.1;
    proxy_read_timeout 1800s;
    proxy_send_timeout 1800s;

    location / {
        proxy_pass http://127.0.0.1:1337;
        proxy_set_header Host $http_host;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_set_header X-Forwarded-Host $http_host;
    }
}
```

Key proxy requirements:

- **Preserve the `Host` header (`$http_host`).** S3 Signature V4 signs `Host`, and Aruna pairs it
  with `S3_HOST` to parse virtual-hosted bucket names.
- **Disable buffering and body-size caps for S3.** Otherwise Nginx spools multi-gigabyte uploads to
  temporary disk or rejects them with `413 Request Entity Too Large`.
- **REST API and portal.** Forward `api.rdm.example.org` to `127.0.0.1:3000` and `rdm.example.org`
  to `127.0.0.1:3003` with `proxy_http_version 1.1`, `Host`, `X-Forwarded-For`,
  `X-Forwarded-Proto`, and `X-Forwarded-Host`. Set `proxy_buffering off;` on `/mcp` and on download
  and export routes so streaming responses are not buffered.

## Persistent directories and storage layout

Knowing what lives in each directory ensures complete backups and keeps node keys safe.

| Host path (example) | Container path or variable | Contents | Persistent? | In `aruna-doctor backup`? |
| :--- | :--- | :--- | :--- | :--- |
| `/srv/aruna/data` | `/data` (`DATABASE_DIR`) | Main Fjall database, **node and realm keys**, user, group, bucket and object metadata, roles, tokens, sync metadata | **Critical** | **Yes** (`main/`) |
| `/srv/aruna/data/craqle` | `CRAQLE_STORAGE_PATH` | RO-Crate RDF metadata graph (`craqle/store`) and Tantivy search index | **Critical** | **Yes** (`craqle/store`; the search index rebuilds) |
| `/srv/aruna/data/document-sync` | `DOCUMENT_SYNC_STORAGE_PATH` | Replicated realm, group and user documents (Irokle) | **Critical** | **Yes** (`document-sync/`) |
| `/srv/aruna/data/git` | `<DATABASE_DIR>/git` | Bare Git repositories for native Git and ARC datasets | **Critical** | **Yes** (`git`) |
| `/srv/aruna/blobs` | `/blobs` (`CONTENT_DIR`, default `<DATABASE_DIR>/blobstore`) | Stored file bytes for the default local filesystem backend | **Critical** | **No, back up separately** |
| `/srv/aruna/data/spool` | `SPOOL_PATH` | Temporary files during imports and large transfers | Transient | No |
| `/srv/aruna/data/vfs-stage` | `ARUNA_VFS_STAGE_DIR` (default `<DATABASE_DIR>/vfs-stage`) | Active and retained local write checkpoints for SMB and NFS mounts | Persistent while mounts are active | No |
| `/srv/aruna/data/backup.sock` | `<DATABASE_DIR>/backup.sock` | Live backup Unix socket, created while running | Transient | No |
| `/srv/aruna/config` | `/run/.env`, `BLOB_BACKENDS_PATH` | Node environment file and optional `backends.toml` | **Critical** | No (back up with host config) |
| `/srv/aruna/tls` | `HTTPS_CERTIFICATE_PATH`, `HTTPS_KEY_PATH` | TLS certificate chain and private key (native HTTPS) | Config | No (managed by ACME or PKI) |
| `/srv/aruna/legal` | `PORTAL_LEGAL` files | Optional Markdown legal pages (imprint, privacy, terms) | Config | No (back up with host config) |
| `/srv/aruna/compute-state` | `ARUNA_COMPUTE_STATE_ROOT` | Active compute workspaces and Apptainer SIF cache (when enabled) | Transient | No |

> [!CAUTION]
> The node identity key in `DATABASE_DIR` protects secrets stored in the database, such as
> external storage credentials and access tokens, and authenticates this node to its peers.
>
> - Protect `DATABASE_DIR` and `aruna-doctor` backup files with restricted permissions
>   (`0700` / `0600`).
> - Never restore a node without its database backup.

## Storage backends and quotas

By default, Aruna stores file bytes in `CONTENT_DIR` (or `DATABASE_DIR/blobstore`).

To add external storage or custom policies, mount a TOML file and set
`BLOB_BACKENDS_PATH=/etc/aruna/backends.toml`. It can configure:

- external S3 storage, such as Ceph RGW, MinIO, or institutional S3,
- tiered storage classes and routing rules,
- per-backend quotas and retention policies,
- local or NFS folders that groups can import in place.

### Rules for `backends.toml`

- Every `[backend.<name>]` entry **must** set `multipart_bucket`.
- **Exactly one** backend must set `default = true`.
- Keep S3 credentials out of the file. Pass them via `BLOB_BACKEND_<NAME>_ACCESS_KEY_ID` and
  `BLOB_BACKEND_<NAME>_SECRET_ACCESS_KEY`, where `<NAME>` is the backend name in upper case with
  every non-alphanumeric character replaced by `_`.
- `[compute.<name>]` tables are reserved for later use and rejected at startup; configure compute
  through the `ARUNA_COMPUTE_EXECUTOR` environment variables instead.

### Example `backends.toml`

```toml
# Default local filesystem backend with a 150 GiB quota
[backend.local]
type = "filesystem"
default = true
class = "standard"
root = "/blobs"
multipart_bucket = "uploaded-parts"
quota_bytes = 161061273600
cleanup = "reclaim"          # "reclaim" (default) or "retain"
reclaim_after_secs = 86400   # grace period in seconds before unreferenced bytes are deleted

# Optional external S3 backend (e.g. institutional Ceph RGW / MinIO)
# Provide BLOB_BACKEND_ARCHIVE_S3_ACCESS_KEY_ID and BLOB_BACKEND_ARCHIVE_S3_SECRET_ACCESS_KEY in env.
[backend.archive-s3]
type = "s3"
class = "archive"
allow_tenants = true
endpoint = "https://object.example.org"
region = "eu-central-1"
bucket_prefix = "aruna-archive-"
max_bucket_size = 100000
multipart_bucket = "aruna-archive-multipart"
force_path_style = true
cleanup = "retain"           # archive / WORM tiers should keep bytes

# Optional operator routing rules (first match wins)
[[routing]]
bucket = "long-term-archive"
target = { class = "archive" }

# Optional local or NFSv4 folders that listed groups may import in place
# [import_root.shared-lab]
# path = "/mnt/nfs/shared-lab"   # path inside the container
# groups = ["01JABCDEF0123456789ABCDEFG"]
# writable = false

# Optional node-level egress restrictions for tenant-configured external storage
[egress]
serve_group_backends = true
deny = ["169.254.0.0/16"]
```

Related sections in the operations guide:

- [Local and NFS folders](operations.md#local-and-nfs-folders): NFSv4 mount options (`hard`,
  locking on, `sync` export).
- [Your own storage](operations.md#your-own-storage): group-managed S3 buckets.

## Identity provider (OIDC) setup

Aruna authenticates users with OpenID Connect (OIDC), then issues short-lived realm bearer tokens
(up to 24 hours) along with API and S3 sessions.

Aruna never stores an OIDC client secret; it verifies signed JWTs directly against your provider's
JWKS.

### Choose a provider

- **Recommended: a dedicated Keycloak instance.** Run Keycloak alongside Aruna, or reuse an
  institutional Keycloak standalone or as an identity broker. This gets you running fastest:
  1. Start immediately with local test and admin accounts in a dedicated Keycloak realm while you
     verify portal sign-in, S3, backups, and workflows.
  2. Connect institutional SSO later (DFN-AAI, eduGAIN, Shibboleth SAML, Life Science AAI, LDAP or
     Active Directory, GitHub, or ORCID) as upstream identity providers inside Keycloak without
     changing Aruna's `OIDC_*` settings or existing user links.
- **Direct institutional OIDC provider.** Connect directly to any standards-compliant OIDC
  provider (institutional Keycloak, Authentik, Dex, Entra ID, Life Science AAI, and others) that
  meets the token requirements below.

### OIDC client settings

Create a **public OIDC client** at your identity provider. See
[`scripts/keycloak/realm-import/aruna-realm.json`](../scripts/keycloak/realm-import/aruna-realm.json)
for a complete working reference.

| Setting | Value |
| --- | --- |
| Client ID | For example `aruna-api`. Must match `OIDC_<ID>_AUDIENCE`. |
| Client type | Public (client authentication off, no client secret) |
| Flow | Authorization Code Flow (Standard Flow) with **PKCE (`S256`)** |
| Direct Access Grants | Enable to bootstrap the first admin with `aruna-doctor create-token`. Without it, follow [Path B](#path-b-without-direct-access-grants). |
| Valid redirect URIs | `https://<your-portal-host>/*` (for example `https://rdm.example.org/*`), plus `aruna://auth/callback` for [Aruna Desktop](https://github.com/arunaengine/aruna-desktop) |
| Web origins (CORS at the IdP) | `https://<your-portal-host>`, plus `tauri://localhost` and `http://tauri.localhost` for Aruna Desktop |
| Scopes | `openid`, `profile`, `email` |

### Token claims Aruna checks

- **Signature.** An asymmetric algorithm (`RS256/384/512`, `PS256/384/512`, `ES256/384`, or
  `EdDSA`), with a `kid` header present in the provider's JWKS (`jwks_uri` from discovery).
- **Issuer.** `iss` must equal both `OIDC_<ID>_ISSUER` and the discovery document's `issuer`
  exactly.
- **Audience.** `aud` must contain `OIDC_<ID>_AUDIENCE`. If `aud` is an array with multiple
  entries, `azp` must also equal `OIDC_<ID>_AUDIENCE`. In Keycloak, add an Audience protocol mapper
  if your client does not receive its own client ID in `aud`.
- **Subject and time.** A non-empty `sub`, a valid `exp`, and (if present) a valid `nbf`.
- **Optional profile claims** for display and account matching: `name`, `preferred_username`,
  `given_name`, `family_name`, `email` with `email_verified` (`true`), and `auth_time`.

### Multiple providers and portal login chooser

Configure multiple providers by comma-separating their IDs in `OIDC_PROVIDER_IDS`:

```bash
OIDC_PROVIDER_IDS=main,campus
OIDC_MAIN_ISSUER=https://id.example.org/realms/aruna
OIDC_MAIN_AUDIENCE=aruna-api
OIDC_MAIN_DISCOVERY_URL=https://id.example.org/realms/aruna/.well-known/openid-configuration
OIDC_CAMPUS_ISSUER=https://sso.campus.example.org/oidc
OIDC_CAMPUS_AUDIENCE=aruna-portal
OIDC_CAMPUS_DISCOVERY_URL=https://sso.campus.example.org/oidc/.well-known/openid-configuration
```

To customize sign-in buttons or pass Keycloak `kc_idp_hint` parameters to brokered identity
providers, set `PORTAL_LOGIN` to a single line of JSON (see `.env.example` for the schema).

## First start and initial admin bootstrap

**1. Start the node** and confirm it initializes a realm and reports ready:

```bash
cd /srv/aruna
docker compose up -d
docker compose logs -f aruna
curl -sf http://127.0.0.1:3002/readyz && echo "READY"
```

When starting with an empty `DATABASE_DIR` (and `ONBOARDING_SECRET` unset), Aruna generates its
realm and node keys and initializes a new realm.

**2. Generate the bootstrap secret.** This one-time secret lets your first user claim realm
administrator rights. Because the embedded database allows only one writer at a time, stop the
container briefly:

```bash
cd /srv/aruna
docker compose stop aruna
SECRET=$(docker compose run --rm --no-deps aruna /run/aruna-doctor recover-admin | tail -n 1)
docker compose start aruna
```

**3. Claim admin rights** using Path A or Path B.

### Path A: with Direct Access Grants

Use `aruna-doctor create-token` when your identity provider allows password grants:

```bash
read -rsp "OIDC password: " ARUNA_OIDC_PASSWORD && echo
export ARUNA_OIDC_PASSWORD
docker exec -e ARUNA_OIDC_PASSWORD aruna /run/aruna-doctor create-token \
  --oidc-username "<admin-oidc-username>" \
  --bootstrap-secret "$SECRET"
unset ARUNA_OIDC_PASSWORD SECRET
```

- The last line of output is an Aruna realm administrator bearer token.
- Signing in to the portal with the same OIDC account gives you full realm admin access.
- Afterward, you can turn off Direct Access Grants on the OIDC client if you no longer need
  `aruna-doctor create-token`.

### Path B: without Direct Access Grants

Use this flow when your identity provider permits browser sign-in only:

1. Obtain an OIDC ID token (or a JWT access token with a matching `aud`) for the admin user, using
   either a standard Authorization Code + PKCE sign-in or a brokered Keycloak local admin account.
2. Register the user with the bootstrap secret:

   ```bash
   curl -sf -X POST https://api.rdm.example.org/api/v1/access/users/register \
     -H "Authorization: Bearer $OIDC_TOKEN" \
     -H "Content-Type: application/json" \
     -d "{\"onboarding_secret\": \"$SECRET\"}"
   ```

3. Sign in to the portal (`https://rdm.example.org`) with that account, or exchange the OIDC token
   for an Aruna token via `GET https://api.rdm.example.org/api/v1/access/token`.

## Backups and disaster recovery

A complete recovery plan backs up **three** things:

| What | How |
| --- | --- |
| Node database, metadata graph, sync state, and Git repositories | `aruna-doctor backup` |
| File bytes | Copy `CONTENT_DIR`, and back up any external storage backends in `BLOB_BACKENDS_PATH` |
| Configuration | Copy `/srv/aruna/config/aruna.env`, `backends.toml`, and `legal/` |

### Automated live database backup (no downtime)

`aruna-doctor backup` connects to `<DATABASE_DIR>/backup.sock` on a running node. It:

- takes one consistent snapshot across all Fjall stores and Git repositories,
- verifies its BLAKE3 checksum,
- writes it atomically to a new file (refusing to overwrite an existing one).

```bash
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
docker exec aruna /run/aruna-doctor backup /data "/backups/aruna-${STAMP}.bak"
```

Schedule this daily or more often using a systemd timer or cron job. Right afterward, back up
`/srv/aruna/blobs` incrementally (with `restic`, `borg`, or `rsync` to off-host storage) alongside
`/srv/aruna/config`.

Example script `/usr/local/sbin/aruna-backup.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
BACKUP_FILE="/srv/aruna/backups/aruna-${STAMP}.bak"

# 1. Live consistent database + metadata + Git snapshot
docker exec aruna /run/aruna-doctor backup /data "/backups/aruna-${STAMP}.bak"
chmod 600 "$BACKUP_FILE"

# 2. Ship DB snapshot, blob directory and config to encrypted off-host storage
# Replace with your institution's backup tool (restic, borg, rsync, etc.):
# restic backup "$BACKUP_FILE" /srv/aruna/blobs /srv/aruna/config

# 3. Retain the last 14 local snapshots
find /srv/aruna/backups -maxdepth 1 -name 'aruna-*.bak' -mtime +14 -delete
```

### Cold full backup (before upgrades or hardware moves)

When downtime is acceptable, stop the node and copy `/srv/aruna/data`, `/srv/aruna/blobs`, and
`/srv/aruna/config` together for an exact point-in-time copy of everything on disk:

```bash
cd /srv/aruna
docker compose stop aruna
rsync -aHAX --delete /srv/aruna/data /srv/aruna/blobs /srv/aruna/config /mnt/offhost-backup/aruna/
docker compose start aruna
```

### Restore from a backup

1. Restore the file bytes to `/srv/aruna/blobs`, or check that external S3 backends are reachable.
2. Restore the database snapshot into a **new** directory that does not exist yet (such as
   `/srv/aruna/data-restored`):

   ```bash
   docker run --rm \
     -v /srv/aruna:/srv/aruna \
     ghcr.io/arunaengine/aruna:v3.0.0-alpha.210 \
     /run/aruna-doctor restore /srv/aruna/backups/aruna-<timestamp>.bak /srv/aruna/data-restored
   ```

3. Move the restored directory into `/srv/aruna/data`, keeping the old directory aside until the
   storage check below passes. Then start the node with `docker compose up -d`.
4. On startup, Aruna queues a storage check for every bucket. Query
   `GET /api/v1/data/buckets/{bucket}/storage/check` to confirm that no object version is missing
   its backing file.

Practice a restore periodically on a staging host or into a temporary directory.

## Upgrades and migrations

Follow these steps to move from one pinned tag to the next:

1. **Read the release notes** for configuration changes and breaking changes between the two tags.
2. **Take a fresh backup** while the node runs:

   ```bash
   docker exec aruna /run/aruna-doctor backup /data "/backups/pre-upgrade-$(date -u +%Y%m%dT%H%M%SZ).bak"
   ```

3. **Update the tag** in `/srv/aruna/compose.yaml` and pull the new image:

   ```bash
   cd /srv/aruna
   docker compose pull aruna
   ```

4. **Stop the node and run the migration** with the new image. Running `migrate` more than once is
   safe:

   ```bash
   docker compose stop aruna
   docker compose run --rm --no-deps aruna /run/aruna-doctor migrate /data
   ```

5. **Start the new version** and check its health:

   ```bash
   docker compose up -d
   curl -sf http://127.0.0.1:3002/readyz && echo "READY"
   docker exec aruna /run/aruna-doctor info
   ```

6. **Keep the pre-upgrade backup** until the new version has run without issues.

## Observability, compute and multi-node realms

### Health checks, metrics and logs

Health endpoints on port `3002` (loopback only):

| Endpoint | Use |
| --- | --- |
| `GET /healthz` (or `/health`) | Liveness probe |
| `GET /readyz` (or `/ready`) | Readiness probe. Returns `200` once storage, network, and listeners are ready. |
| `GET /metrics` | Prometheus scrape endpoint |

- **Prometheus and alerts.** Scrape and alert rule examples:
  [`scripts/observability/prometheus.yml`](../scripts/observability/prometheus.yml) and
  [`scripts/observability/alerts.yml`](../scripts/observability/alerts.yml).
- **Logs and traces.** Set `LOG_FORMAT=json` for log shippers (Loki, OpenSearch, systemd journal)
  and tune verbosity with `RUST_LOG` (default `info`). Export traces with
  `OTEL_EXPORTER_OTLP_ENDPOINT`.
- **Node diagnostics.** While running, inspect the node with `/run/aruna-doctor info` (pass
  `--token` or set `ARUNA_TOKEN` for topology and backend details). While stopped, run
  `/run/aruna-doctor report --database-path /data`.

### Compute executors

Keep `ARUNA_COMPUTE_EXECUTOR=none` during initial installation.

To run GA4GH TES jobs or Jupyter notebooks on the node, choose `docker`, `apptainer`, `kubernetes`,
or `slurm` (the `slurm` executor requires a build with the `slurm` feature enabled).

When using `docker`:

- Mount the host Docker socket.
- Check that `ARUNA_COMPUTE_DOCKER_SESSION_SUBNET` (default `172.30.255.0/24`) does not overlap
  with host or campus networks.
- Set `ARUNA_COMPUTE_S3_URL` if job containers reach S3 at a different address from
  `S3_PUBLIC_URL`.

### Workflows

Workflows require both a compute executor and a workflow coordinator:

- Set `ARUNA_WORKFLOW_COORDINATOR_IMAGE` to the `aruna-coordinator` image of the same release (for
  example `ghcr.io/arunaengine/aruna-coordinator:v<version>`). Without it, the node runs no
  workflows.
- The coordinator image runs on the compute executor. Without an executor, the node logs a warning
  and leaves workflows disabled.
- For development, `ARUNA_WORKFLOW_COORDINATOR_BIN` names a local coordinator binary and runs
  without a compute executor.

### Realm features

A realm admin can toggle features for the realm or individual groups in the portal or via
`PUT /api/v1/system/realm/features`.

- Applets and automations stay off until a realm admin enables them. Automations also depend on
  workflows.
- Operators can permanently disable features on a node with `ARUNA_DISABLED_FEATURES`
  (comma-separated keys; see `.env.example`). Realm settings cannot re-enable them there, and an
  unknown key stops startup.

### Growing to a multi-node realm

Additional infrastructure nodes join an existing realm using a one-time onboarding secret generated
by a realm administrator in the portal or via the API.

1. Prepare the new node with an **empty** `DATABASE_DIR` and set `ONBOARDING_SECRET=<secret>` in
   `aruna.env` **before its first start**.
2. Optionally set `ARUNA_NODE_LOCATION`, `ARUNA_NODE_WEIGHT`, and `ARUNA_NODE_LABELS` (`k=v,...`)
   before first start to configure its placement attributes.
3. Start the node. Once it has synced and joined the realm, remove `ONBOARDING_SECRET` from
   `aruna.env` (it is read on first start only).

## Native filesystem mounts (SMB and NFS)

A node can expose local buckets, folders, and compute job workspaces as network folders over
**SMB 3.1.1** and **NFSv4.1**. Both servers are built into the node and stay off until you enable
them.

| Mode | For | Sign-in |
| --- | --- | --- |
| **SMB HTTPS tunnel** (`ARUNA_VFS_SMB_TUNNEL=enabled`) | Researchers mounting buckets over the public internet without a VPN or open port `445` | Authenticated `aruna-cli mount` WebSocket (`GET /api/v1/data/vfs/smb/tunnel`) over HTTPS (`443`), serving loopback SMB 3.1.1 on `127.0.0.1` for macOS, Linux, and Windows 11 24H2+; older Windows builds use native Windows Cloud Files (`--driver cloud-files`) over S3 |
| **Direct SMB 3.1.1** (`ARUNA_VFS_SMB_LISTEN_ADDR`) | Trusted campus networks or VPNs without `aruna-cli` | An Aruna S3 access key and secret key issued on this node |
| **NFSv4.1 over mTLS** (`ARUNA_VFS_NFS_LISTEN_ADDR`) | Linux servers, HPC login and compute nodes, Kubernetes worker pools | Each client machine is enrolled once with its client certificate and allowed CIDRs, then bound to buckets, folders, or read-only job input views |

### Node configuration

Add the settings you need to `/srv/aruna/config/aruna.env`:

```bash
# Public-safe SMB 3.1.1 over authenticated HTTPS WebSocket (/api/v1/data/vfs/smb/tunnel)
# Works standalone without opening port 445, or alongside ARUNA_VFS_SMB_LISTEN_ADDR
ARUNA_VFS_SMB_TUNNEL=enabled

# Optional direct SMB 3.1.1 listener (LAN / VPN only)
# ARUNA_VFS_SMB_LISTEN_ADDR=0.0.0.0:445

# Enable NFSv4.1 over TLS (certificate and key are required on non-loopback addresses)
ARUNA_VFS_NFS_LISTEN_ADDR=0.0.0.0:2049
ARUNA_VFS_NFS_CERTIFICATE_PATH=/tls/nfs-fullchain.pem
ARUNA_VFS_NFS_KEY_PATH=/tls/nfs-privkey.pem

# Staging folder and space limits for open writes and retained checkpoints
# Defaults: <DATABASE_DIR>/vfs-stage, 4 GiB node cap, 1 GiB per-group cap
ARUNA_VFS_STAGE_DIR=/vfs-stage
ARUNA_VFS_NODE_STAGE_BYTES=17179869184
ARUNA_VFS_GROUP_STAGE_BYTES=4294967296
ARUNA_VFS_STAGE_RETENTION_SECS=604800
ARUNA_VFS_TOMBSTONE_RETENTION_SECS=86400
ARUNA_VFS_NFS_LEASE_SECS=90
ARUNA_VFS_PEER_CONNECTIONS=16
ARUNA_VFS_PRINCIPAL_OPERATIONS=1024
```

In `/srv/aruna/compose.yaml`, publish only the ports you enabled, restrict them to your campus
network, VPN, or cluster subnet, and mount a persistent local directory for `ARUNA_VFS_STAGE_DIR`
if it sits outside `/data`:

```yaml
    ports:
      - "445:445"     # SMB 3.1.1 (restrict in firewall to LAN / VPN)
      - "2049:2049"   # NFSv4.1 over TLS (restrict in firewall to LAN / VPN / cluster)
    volumes:
      - /srv/aruna/vfs-stage:/vfs-stage
```

### Security and storage notes

> [!WARNING]
> **Never expose ports 445 or 2049 to the open internet.** Even though SMB 3.1.1 uses encryption
> and signing and NFSv4.1 requires mTLS plus CIDR allowlists, keep direct ports `445` and `2049`
> behind campus firewalls or a VPN.

- **HTTPS tunnel for public workstations.** Enable `ARUNA_VFS_SMB_TUNNEL=enabled` so workstation
  mounts ride over HTTPS port `443` behind your existing TLS and bearer-token authentication. When
  terminating TLS in Nginx or Caddy in front of the REST API, forward HTTP/1.1 WebSocket `Upgrade`
  and `Connection` headers on `/api/v1/data/vfs/smb/tunnel` with a generous idle read timeout.
- **NFS requires TLS.** The node refuses to start NFS without `ARUNA_VFS_NFS_CERTIFICATE_PATH` and
  `ARUNA_VFS_NFS_KEY_PATH`. `ARUNA_VFS_NFS_LOOPBACK_CLEARTEXT=enabled` is accepted only on
  loopback addresses (`127.0.0.1` or `::1`), for local development.
- **Keep `ARUNA_VFS_STAGE_DIR` on persistent local disk.** Open edits are staged there until
  closed and recovered across restarts. Use fast local storage with headroom above
  `ARUNA_VFS_NODE_STAGE_BYTES`.
- **Group cap.** `ARUNA_VFS_GROUP_STAGE_BYTES` must not exceed `ARUNA_VFS_NODE_STAGE_BYTES`.
- **Shared admission limits.** SMB and NFS share the node's IP and principal rate limits with REST
  and S3, alongside their own `ARUNA_VFS_PEER_CONNECTIONS` and `ARUNA_VFS_PRINCIPAL_OPERATIONS`
  caps.

### Public workstation mounts via `aruna-cli mount`

With `ARUNA_VFS_SMB_TUNNEL=enabled` on the node, signed-in users can mount a bucket locally on any
desktop OS with no administrator privileges and no open port `445`:

```bash
# macOS, Linux, Windows 11 24H2+: opens a loopback SMB 3.1.1 tunnel over HTTPS
# Windows 10 and older Windows 11 builds: automatically uses Windows Cloud Files over S3
aruna-cli mount my-bucket

# Optional explicit mountpoint, read-only mode, or driver override:
aruna-cli mount my-bucket ~/Aruna/my-bucket --read-only
aruna-cli mount my-bucket Z: --driver smb                # Windows 11 24H2+
aruna-cli mount my-bucket C:\Users\me\Aruna\my-bucket --driver cloud-files
```

When `--access-key` and `--secret-key` are omitted, `aruna-cli mount` mints an ephemeral credential
or S3 session automatically and revokes it on Ctrl-C.

### Connect direct SMB clients (LAN or VPN)

Create a local S3 access key on the target node (in the portal or via the REST API), then mount a
bucket using the access key as username and the secret key as password:

| System | Address |
| --- | --- |
| macOS (Finder, Connect to Server) | `smb://<node-host>/<bucket>` |
| Windows (File Explorer or `net use`) | `\\<node-host>\<bucket>` |

On Linux:

```bash
mount -t cifs //<node-host>/<bucket> /mnt/aruna \
  -o vers=3.1.1,seal,username=<access-key>,password=<secret-key>
```

A compute job's captured inputs can also be mounted read-only at `//<node-host>/in-<job-id>`
(lowercase job ID).

### Connect NFS clients (Linux servers and HPC)

1. **Enroll the client host** once via `POST /data/nfs/hosts`, providing its Ed25519 certificate
   or public key, proof of possession, and allowed source CIDRs.
2. **Create a mount binding** via `POST /data/nfs/mounts`, naming `host_id`, an S3 `access_key`,
   `group_id`, and either a `bucket` (with an optional folder `prefix`) or a read-only `job_id`.
3. **Mount the returned `<mount_id>`** using NFSv4.1 with mutual TLS:

   ```bash
   mount -t nfs4 -o vers=4.1,xprtsec=mtls <node-host>:/m/<mount_id> /mnt/aruna
   ```

### Kubernetes compute mounts

With `ARUNA_COMPUTE_EXECUTOR=kubernetes`, job input views and interactive session workspaces can
be mounted through standard Kubernetes SMB (`smb.csi.k8s.io`) or NFS (`nfs.csi.k8s.io`) CSI
drivers instead of S3:

```bash
ARUNA_COMPUTE_K8S_SHARE_HOST=node.rdm.example.org
ARUNA_COMPUTE_K8S_SHARE_DRIVER=nfs          # "smb" or "nfs"
ARUNA_COMPUTE_K8S_SHARE_INPUTS=true
ARUNA_COMPUTE_K8S_SHARE_SESSIONS=true
# Required only when ARUNA_COMPUTE_K8S_SHARE_DRIVER=nfs:
ARUNA_COMPUTE_K8S_NFS_HOST_ID=<enrolled-worker-pool-host-ulid>
```

For NFS host rotation, mount revocation, and recovery of retained stages, see
[Native filesystem mounts (SMB and NFS)](operations.md#native-filesystem-mounts-smb-and-nfs) in
the operations guide.

## Applet hosting

Applet hosting is optional and stays off while `APPLETS_DOMAIN` is unset.

When enabled, each applet runs on its own origin (`https://<slug>.<APPLETS_DOMAIN>`) behind the
stateless `aruna-gateway` process, which fetches host decisions and pinned files from the node's
`/api/v1/edge/v1/*` routes using a shared edge key.

### Use a dedicated registered domain

Serve applets from a **separate registered domain**, the way GitHub serves Pages on `github.io`
instead of `github.com`. If your portal, API, S3, and OIDC provider live under `example.org`, set
`APPLETS_DOMAIN=apps.example.net` and avoid subdomains of `example.org`.

- **Reason.** Browsers scope parent-domain cookies (`Domain=...`) and `SameSite` checks by
  registered domain, covering all of its hostnames. Applet code hosted on a subdomain of the
  portal or identity provider could set cookies for the parent domain, and its requests to sibling
  services would count as same-site.
- **Startup check.** The node refuses to start if `APPLETS_DOMAIN` shares its last two DNS labels
  with `APPLETS_PORTAL_ORIGIN`, `PORTAL_PUBLIC_URL`, `API_PUBLIC_URL`, `S3_PUBLIC_URL`, `S3_HOST`,
  or any configured OIDC issuer or discovery host.
- **Custom domains.** When `APPLETS_CUSTOM_DOMAINS=true`, each custom domain must:
  - have at least three DNS labels,
  - lie outside `APPLETS_DOMAIN`,
  - pass the `_aruna-verify.<host>` TXT and IP checks,
  - avoid sharing a registered domain with the node's portal, API, S3, or OIDC hosts.

  A verified custom domain still shares cookie and `SameSite` scope with its own parent domain, so
  groups should avoid pointing applets at subdomains of sensitive institutional zones.

### Node and gateway settings

On the node (`aruna.env`):

```bash
APPLETS_DOMAIN=apps.example.net
APPLETS_EDGE_KEY_SHA256=<64-hex-sha256-of-APPLETS_EDGE_KEY>
APPLETS_PORTAL_ORIGIN=https://rdm.example.org
APPLETS_CUSTOM_DOMAINS=false
APPLETS_GUESTS=false
APPLETS_EMBEDDING=false
APPLETS_MAX_ORIGINS=8
```

On the gateway (`aruna-gateway`):

```bash
APPLETS_EDGE_KEY=<random-shared-secret>
ARUNA_GATEWAY_UPSTREAMS=http://aruna:3000
ARUNA_GATEWAY_LISTEN=0.0.0.0:8090
# Set when a reverse proxy terminates TLS in front of the gateway:
ARUNA_GATEWAY_TRUSTED_PROXY=172.18.0.2
```

Each comma-separated `ARUNA_GATEWAY_UPSTREAMS` entry is a node URL. A bare origin such as
`http://aruna:3000` gets the API path `/api/v1`; a URL with any other path is used as given. An
entry with a query or fragment is refused at startup.

### Reverse proxy and TLS

- **TLS.** Terminate TLS for `*.<APPLETS_DOMAIN>` with a wildcard certificate and forward requests
  to `aruna-gateway` with the original `Host` header.
- **On-demand TLS.** If you enable custom domains with on-demand TLS (such as Caddy
  `on_demand_tls`), point the proxy's internal ask check at
  `http://<gateway>:8090/_edge/tls-check`.
- **Keep `/_edge/*` internal.** Never expose `/_edge/health` or `/_edge/tls-check` through your
  public ingress. The gateway rejects browser requests to `/_edge/tls-check`, and blocking
  `/_edge/*` at the proxy also stops external probes from checking which hosts exist.
- **Portal previews.** When `APPLETS_DOMAIN` is set, the node extends the portal's `frame-src` CSP
  to `blob: https://*.<APPLETS_DOMAIN>`, allowing builder previews to load while custom domains
  and other external frames stay blocked.

## Operator pre-flight checklist

Verify each item before opening a new deployment to users:

- [ ] `compose.yaml` pins a specific release tag (avoiding the floating `v3` tag).
- [ ] The host clock is synchronized with NTP.
- [ ] `ARUNA_FJALL_PERSIST_MODE=sync_all` and an appropriate `ARUNA_FJALL_CACHE_MIB` are set.
- [ ] DNS records and valid TLS certificates are in place for the portal, API, and S3 (plus
      `*.s3.*` for virtual-hosted S3), with renewal wired to `SIGHUP` or the reverse proxy.
- [ ] The firewall allows inbound `443/tcp` (and optional `80/tcp`) plus `3001/udp`, while
      `3002/tcp` is bound to loopback only and unreachable externally.
- [ ] If SMB (`445/tcp`) or NFS (`2049/tcp`) mounts are enabled, both ports are restricted to
      trusted networks or a VPN, NFS TLS certificates are installed, and `ARUNA_VFS_STAGE_DIR` is
      on persistent local disk with enough space.
- [ ] The OIDC client is public, uses PKCE `S256`, has a matching `aud`, and lists the portal
      (plus optional `aruna://auth/callback`) redirect URIs.
- [ ] `FEDERATION_REGISTRY_URL` is set to empty for private or pre-production deployments.
- [ ] The first admin is registered, and portal sign-in plus S3 upload and download work.
- [ ] Scheduled `aruna-doctor backup` plus file and config backups are running, and a test restore
      has succeeded.
- [ ] Optional quick check of the image itself: `bash scripts/alpha_check.sh --image <your pinned image>`.
