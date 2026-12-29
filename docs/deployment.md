<!-- Deployment and operations guide for running and administering Aruna v3 nodes. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Deployment and operations guide

This guide covers deploying, configuring, backing up, and upgrading a persistent Aruna v3 node.
If you only want a temporary local test cluster on your laptop, start with `just preview` in the
[README](../README.md). For the full list of environment variables and their defaults, see
[`.env.example`](../.env.example).

## Contents

- [Releases and container images](#releases-and-container-images)
- [Host sizing and preparation](#host-sizing-and-preparation)
- [Networking: built-in HTTPS or a reverse proxy](#networking-built-in-https-or-a-reverse-proxy)
- [Deploying with Docker Compose](#deploying-with-docker-compose)
- [Identity provider (OIDC) setup](#identity-provider-oidc-setup)
- [First start and claiming the first admin](#first-start-and-claiming-the-first-admin)
- [Persistent directories, backups, and upgrades](#persistent-directories-backups-and-upgrades)
- [Storage backends, external S3, and encryption](#storage-backends-external-s3-and-encryption)
- [Native filesystem mounts (SMB and NFS)](#native-filesystem-mounts-smb-and-nfs)
- [Monitoring and logs](#monitoring-and-logs)
- [Compute, workflows, and multi-node realms](#compute-workflows-and-multi-node-realms)
- [Applet hosting](#applet-hosting)
- [Realm registry and trust between nodes](#realm-registry-and-trust-between-nodes)
- [Launch checklist](#launch-checklist)

## Releases and container images

Aruna v3 is in public alpha (`v3.0.0-alpha.*`). Container images for `linux/amd64` are published to
the GitHub Container Registry:

```text
ghcr.io/arunaengine/aruna:<tag>
```

### What is inside the image

The runtime image is a minimal Debian 13 container without a shell:

| Path | Contents |
| --- | --- |
| `/run/aruna` | Node server (default entrypoint) |
| `/run/aruna-doctor` | Maintenance CLI: backups, restores, repairs, admin recovery, and diagnostics |
| `/run/iroh-doctor` | Peer-to-peer QUIC and relay diagnostics |
| `/run/portal` | Web portal (present only in `-portal.*` image tags) |

Tags of the form `v<version>-portal.<portal-tag>` bundle the web portal at `/run/portal` and set
`PORTAL_DIR=/run/portal`, so `PORTAL_MODE=artifact` serves the frontend directly without fetching
anything at startup. Headless tags omit `/run/portal`. To serve the portal from a headless image, set
`PORTAL_ARTIFACT_URL` and `PORTAL_ARTIFACT_SHA256` so the node downloads and verifies the bundle on
boot.

### Choosing a tag

| Use case | Tag |
| --- | --- |
| Persistent or production servers | Pinned release tag (`v3.0.0-alpha.232` or newer) from the [releases page](https://github.com/arunaengine/aruna/releases) |
| Node with the bundled web portal | Portal-qualified tag `v<version>-portal.<portal-tag>`, or its pinned `reference` digest, from `release-images.json` |
| Throwaway evaluation | Floating `v3` tag |

Pin a concrete release tag on any server you plan to keep so an accidental `docker compose up` does
not upgrade the binary before you take a backup. Note that the floating `v3` tag can be headless:
whenever a backend release ships without a new frontend build, `v3` omits `/run/portal`. Also keep [Aruna Desktop](https://github.com/arunaengine/aruna-desktop/releases)
and `aruna-cli` aligned with the server release running on your realm.

This guide on the `main` branch can describe features that no release contains yet. Read the guide
of the release you deploy at `https://github.com/arunaengine/aruna/blob/<tag>/docs/deployment.md`.

To find the portal-qualified tag and pinned digest for a given release:

```bash
curl -fsSL https://github.com/arunaengine/aruna/releases/download/v3.0.0-alpha.232/release-images.json \
  | jq -er '.images[] | select(.name == "aruna" and any(.tags[]; contains("-portal."))) | (.tags[] | select(contains("-portal."))), .reference'
```

### Building the image from source

Build from a tagged checkout if you need optional compile-time features such as `slurm`, or want
to inspect what goes into the binary:

```bash
docker build -t aruna:local .
```

A plain source build skips the web portal unless you either stage a built
[website](https://github.com/arunaengine/website) bundle in `.portal-embed` before running
`docker build`, run `bash scripts/build_images.sh --portal <portal tag> aruna` (which fetches the
release, verifies its SHA-256 checksum, and embeds it), or keep the image headless and set
`PORTAL_MODE=artifact`, `PORTAL_ARTIFACT_URL`, and `PORTAL_ARTIFACT_SHA256` in your environment
file.

## Host sizing and preparation

A typical node runs on a Linux VM (Debian 13 or Ubuntu LTS) with Docker Engine and the Docker
Compose plugin installed. Plan for 4 vCPUs and 8 GiB RAM for a small pilot, or 8 to 16 vCPUs and
16 to 32+ GiB RAM once you handle concurrent S3 uploads, metadata search traffic, and larger
database caches (add headroom if you run local Docker compute jobs).

Place persistent state on a dedicated volume such as `/srv/aruna`. Put the database (`DATABASE_DIR`)
on fast local SSD/NVMe separate from file storage (`CONTENT_DIR` or external S3) so database backups
stay small and fast. Leave free disk space on `SPOOL_PATH` (default `DATABASE_DIR/spool`): importing
a large RO-Crate dataset temporarily uses roughly twice the size of the crate. Keep NTP active
(`systemd-timesyncd` or `chrony`) on every node, because Aruna rejects metadata events whose clock
skew exceeds `MAX_CLOCK_SKEW_SECS` (default 300 seconds).

A node keeps its state in one embedded database, chosen with `ARUNA_DATABASE`. The default `fjall`
is what all nodes ran on so far. Support for `sqlite` is experimental: it works best on NVMe disks
and has not yet run in production, so try it on a test node first. It is a choice for a new node: a
node whose folder holds the other database does not start, writes nothing, and names the folder and
what to do.

The database also holds the document sync rows and the metadata graphs. Earlier releases kept both
in databases of their own: the sync rows in `<DATABASE_DIR>/document-sync` or where
`DOCUMENT_SYNC_STORAGE_PATH` named it, the graphs in `store` below `CRAQLE_STORAGE_PATH`. A node with
data of an earlier release does not serve. It ends with status 81, or it stays up while `/healthz`
answers 503, and the log names `aruna-doctor migrate`. See
[Migrating from an earlier release](#migrating-from-an-earlier-release), also for the releases that
the command knows. For any other, start the release that wrote the data. The command cannot recognize
the data of every other build. If it asks for the release, a wrong name can lose data.
`DOCUMENT_SYNC_STORAGE_PATH` has no effect any more. `CRAQLE_STORAGE_PATH` still names the folder of
the full text index. `STORAGE_PATH` and `BLOB_ROOT` of 3.0.0-alpha.159 are named `DATABASE_DIR` and
`CONTENT_DIR` now; the old names still work.

The settings that start with `ARUNA_FJALL_` keep their names and apply to both databases:

| Setting | With `fjall` | With `sqlite` |
| :--- | :--- | :--- |
| `ARUNA_FJALL_PERSIST_MODE` | when a write counts as stored | the same |
| `ARUNA_FJALL_CACHE_MIB` | block cache of the database, for all its rows | cache for writes; reads use the file cache of the system, so a larger value helps little |
| `ARUNA_FJALL_SLOW_CALL_MS` | when a database call is reported as slow | the same |

Before going live, adjust two database settings in your environment file. Set
`ARUNA_FJALL_PERSIST_MODE=sync_all`: by default Aruna uses `buffer` for higher write throughput,
which can drop the last few writes on a sudden power loss. On machines with 16 to 32+ GiB RAM and
the database `fjall`, also consider raising `ARUNA_FJALL_CACHE_MIB` from its `768` MiB default to
`2048` or `4096` to reduce disk reads on busy nodes.

SSD storage for the database is recommended, not required. A database call that takes 50 ms or
longer counts as slow, and the node sums slow calls up in one warning at most once a minute:
`Slow storage calls since the last report` with their number (`slow_calls`), the time of the slowest
(`slowest_ms`) and its operation and keyspace. With `sync_all`, every write waits for the disk, so on
a disk that is not an SSD the warning also appears on an idle node. It reports latency and does not
mean that data is at risk. If requests are fast enough for your users, raise the limit above the
usual time of your disk with `ARUNA_FJALL_SLOW_CALL_MS` (default `50`). Act when requests are slow,
when `slowest_ms` reaches seconds, or when `Storage effects waited longer than threshold in queue`
appears often: look for other load on the disk, then move `DATABASE_DIR` to an SSD.

If you are setting up an internal test or pre-production realm with public URLs and do not want it
listed in `https://registry.aruna-engine.org`, set `FEDERATION_REGISTRY_URL=` (empty) on every
management node before its first start, and leave it there. See [Realm registry](#realm-registry) for
details.

## Networking: built-in HTTPS or a reverse proxy

An Aruna node exposes three HTTP interfaces (the web portal, the REST/Git/MCP API, and the S3 API),
plus an internal health listener (`3002`) and a peer-to-peer QUIC socket (`3001/udp`). Users can also
push and pull dataset repositories over HTTPS with an access token and store large files in Git LFS;
see the [native Git guide](../scripts/arc-native/README.md).

Decide how TLS is terminated before writing your Compose file. Option A terminates TLS inside the
`aruna` container on port `8443` without a reverse proxy; Option B lets an existing proxy terminate
TLS and forwards plain HTTP to three separate ports (`3003`, `3000`, `1337`).

```text
Option A: Built-in native HTTPS (no reverse proxy needed)
  Clients --443/tcp (HTTPS)--+
  Clients ---80/tcp (308) ---+--> aruna [8443 TLS / 8080 redirect]
                                     +-- Host == PORTAL_PUBLIC_URL --> portal (3003 internal)
                                     +-- Host == API_PUBLIC_URL    --> REST/MCP/Git (3000 internal)
                                     +-- Host == S3_PUBLIC_URL     --> S3 (1337 internal)

Option B: Reverse proxy TLS + three separate plain HTTP routes
  Clients --443/tcp (TLS proxy: Nginx / Caddy / Traefik / K8s Ingress)
             +-- portal host --> http://aruna:3003  (portal)
             +-- API host    --> http://aruna:3000  (REST / Git / MCP / SMB tunnel)
             +-- S3 host     --> http://aruna:1337  (S3 + *.s3.*)

Independent of Option A vs B (always direct to the node container):
  Peers / Desktop --3001/udp (QUIC)--------------> aruna:3001/udp (cannot go via HTTP proxy)
  Localhost only  --127.0.0.1:3002/tcp (HTTP)----> aruna:3002 (/healthz, /readyz, /metrics)
```

| | Option A: Built-in HTTPS (`8443`) | Option B: Reverse proxy TLS |
| --- | --- | --- |
| When to pick it | Dedicated VM without an existing proxy or ingress controller | Nginx, Caddy, Traefik, or Kubernetes Ingress already terminates TLS |
| Public host ports | `443:8443` (plus optional `80:8080` for `308` HTTP-to-HTTPS redirect) | Proxy owns `443`/`80`; container ports `3000`, `1337`, `3003` stay on loopback or a private proxy network |
| Native HTTPS env vars | Set `HTTPS_SOCKET_ADDRESS=0.0.0.0:8443`, `HTTPS_CERTIFICATE_PATH`, `HTTPS_KEY_PATH` (optional `HTTPS_CA_PATH`, `REDIRECT_SOCKET_ADDRESS`) | Leave all `HTTPS_*` and `REDIRECT_SOCKET_ADDRESS` variables unset |
| Proxy trust | Leave `TRUSTED_PROXIES` unset | Set `TRUSTED_PROXIES` to your proxy IP/CIDR (for example `127.0.0.1/32,172.18.0.0/16`) |
| `PORTAL_SOCKET_ADDRESS` | Keep `127.0.0.1:3003` (served inside the process over `8443`) | Bind where the proxy can reach it (`0.0.0.0:3003` inside Docker) |
| Internal plain ports (`3000`, `1337`) | Stay open only inside the container or Docker network for compute jobs; do not publish to host | Bound to `127.0.0.1` or a shared proxy network for upstream routes |

### DNS hostnames

Give each public HTTP service its own DNS hostname. Even behind a reverse proxy this keeps cookies,
CORS, and S3 bucket subdomains clean; with built-in HTTPS it is strictly required because Aruna
routes connections on `8443` by TLS SNI hostname and `Host` header, and S3 claims every subdomain
under `S3_HOST`.

For an institutional subdomain like `rdm.example.org`:

| Service | Example hostname | DNS record | TLS certificate SAN |
| :--- | :--- | :--- | :--- |
| Web portal | `rdm.example.org` | `A` / `AAAA` | `rdm.example.org` |
| REST, Git, MCP, and SMB tunnel | `api.rdm.example.org` | `A` / `AAAA` | `api.rdm.example.org` |
| S3 API (path-style) | `s3.rdm.example.org` | `A` / `AAAA` | `s3.rdm.example.org` |
| S3 API (virtual-hosted, optional) | `*.s3.rdm.example.org` | Wildcard `A` / `AAAA` | `*.s3.rdm.example.org` |

> [!NOTE]
> Virtual-hosted S3 URLs (`https://<bucket>.s3.rdm.example.org/<key>`) need both a wildcard DNS
> record and a wildcard certificate covering `*.s3.rdm.example.org`. A wildcard certificate only
> matches single-label bucket names, so buckets containing dots always fall back to path-style URLs
> (`https://s3.rdm.example.org/<bucket>/<key>`). If you do not have a wildcard certificate, leave
> S3 clients in path-style mode.

Under Option A (built-in HTTPS), `API_PUBLIC_URL`, `S3_PUBLIC_URL`, and `PORTAL_PUBLIC_URL` must all
be bare `https://` origins with DNS hostnames and no path, query, or userinfo (an explicit port is
allowed). `S3_HOST` must match the hostname (and port, if non-default) of `S3_PUBLIC_URL`. Clients
connecting by raw IP address send no SNI hostname and are refused on `8443`, so always point health
probes at port `3002`.

Set `API_PUBLIC_URL` on every node of a realm. A GA4GH DRS lookup or download of an object that
another node holds points the client at that node's published API URL, and answers `503` when that
node published none.

### Complete port matrix

| Purpose | Container port | Host exposure | Protocol | Notes |
| :--- | :--- | :--- | :--- | :--- |
| Native HTTPS (portal, API, S3) | `8443` | Public (`443:8443`) | TCP | Active only when `HTTPS_SOCKET_ADDRESS` is set (Option A). |
| HTTP-to-HTTPS redirect | `8080` | Public (`80:8080`) | TCP | Optional under Option A (`REDIRECT_SOCKET_ADDRESS`). Returns `308`; configure S3 clients with `https://` directly. |
| Plain REST API, Swagger, Git, MCP | `3000` | Proxy only | TCP | Route `api.rdm.example.org` here in Option B. Keep off public internet in Option A. |
| Plain S3 API | `1337` | Proxy / compute only | TCP | Route `s3.rdm.example.org` (and `*.s3.*`) here in Option B. Job containers can reach it over Docker network. |
| Plain web portal | `3003` | Proxy only | TCP | Route `rdm.example.org` here in Option B (`PORTAL_SOCKET_ADDRESS=0.0.0.0:3003`). |
| Peer-to-peer federation (Iroh QUIC) | `3001` | Public (`3001:3001/udp`) | UDP | Node-to-node sync and Aruna Desktop. **Cannot pass through an HTTP reverse proxy.** |
| Embedded SMB 3.1.1 (optional) | `445` | LAN or VPN only | TCP | Disabled unless `ARUNA_VFS_SMB_LISTEN_ADDR` is set. Use `ARUNA_VFS_SMB_TUNNEL=enabled` over HTTPS `443` instead of exposing `445`. |
| Embedded NFSv4.1 over TLS (optional) | `2049` | LAN, VPN, or cluster only | TCP | Disabled unless `ARUNA_VFS_NFS_LISTEN_ADDR` is set. Never expose on the public internet. |
| Health probes and Prometheus metrics | `3002` | Loopback only (`127.0.0.1:3002`) | TCP | **Unauthenticated.** Never publish `3002` on a public interface. |

### Peer-to-peer (QUIC) and outbound firewall rules

Nodes replicate metadata, transfer files between nodes, and sync with Aruna Desktop over
[Iroh](https://www.iroh.computer/) QUIC on `3001/udp`. Open `3001/udp` inbound on host and campus
firewalls so peer nodes and Desktop clients connect directly without relaying traffic. When a client
sits behind strict NAT or blocked UDP, Iroh falls back to outbound TLS/QUIC through the default n0
relay servers plus any URLs in `P2P_ADDITIONAL_RELAY_URLS`, though direct `3001/udp` is much faster.

After you claim the first admin, check peer reachability with `aruna-doctor iroh check` (see
[First start](#first-start-and-claiming-the-first-admin), step 4). Also allow outbound `443/tcp`
from the node to:

- your OIDC identity provider (discovery document and JWKS keys)
- Iroh relay servers (peer discovery and fallback transport)
- external S3 storage, Zenodo or InvenioRDM (if used), and the global realm registry (if enabled)

Outbound requests that pass the node's egress screen are refused when they resolve to a loopback,
private or platform-internal address. Some destinations do not pass that screen, because only the
node operator or a realm administrator can set them: the endpoints of the OIDC provider, the SMTP
host of the realm email profile, the storage backends in `backends.toml`, and the addresses that the
realm publishes for its own nodes. They may point at internal addresses, for example a mail relay on
the same network. Give the realm administrator role only to people you trust with that reach.

### Private CAs for outgoing connections

The node checks the certificate of every TLS server it connects to, such as the OIDC provider,
external S3 storage, Zenodo or InvenioRDM, other nodes of the realm and the SMTP server of the realm
email profile. It trusts the system CA list, which is the Debian list in the image. Mail and the iroh
relays use a list built into the node instead. `HTTPS_CA_PATH` changes neither list; it only completes
the chain of the node's own certificate. When one of these servers has a certificate from a private
CA, the connection fails. If the node cannot load the discovery document or the signing keys of the
OIDC provider for this reason, it rejects sign-ins with `401`, unless it still has the keys. Its log
does not name the certificate.

To trust your own root as well, create `/srv/aruna/ca`, put the root certificate in it as a PEM
file, and add these lines to the `aruna` service in `compose.yaml`:

```yaml
    environment:
      ARUNA_EXTRA_CA_PATH: /etc/aruna/ca
    volumes:
      - /srv/aruna/ca:/etc/aruna/ca:ro
```

`ARUNA_EXTRA_CA_PATH` is the absolute path of one PEM file or of a folder. A file may hold several
certificates. In a folder, every file must hold at least one; subfolders and names that start with a
dot are left out. The certificates add to the lists above and replace nothing, so CA updates still
arrive with new images. They apply to every outgoing connection of the node, relays included, but do
not change which addresses the egress screen refuses. The applet gateway reads the same setting for
its connection to the nodes, and `aruna-doctor` for the OIDC sign-in and the portal download. Docker
and Kubernetes keep the CA settings of their own client configuration.

Put only CA certificates there, not the certificate of a server: each one is trusted as a root, and
the date it expires is not checked. The node reads the files at startup, so restart it after a
change. Only the check of a Git push reads them again each time, so replace the files as a whole and
restart the node right after. A path that is missing, cannot be read or holds no certificate stops
the start with an error that names the setting and the file.

## Deploying with Docker Compose

Start by creating the host directory layout under `/srv/aruna`:

```bash
sudo mkdir -p /srv/aruna/{config,data,blobs,backups,tls,legal}
sudo chmod 700 /srv/aruna/config /srv/aruna/data /srv/aruna/backups
```

Aruna reads configuration from process environment variables first, falling back to `.env` in its
working directory (`/run/.env` inside the container). Process variables override `.env`. On an empty
`DATABASE_DIR`, the node creates its realm and node keys automatically at startup, so there are no
keys to pre-generate. As a safety guard, the node refuses to boot if the repository's sample demo
keys are present.

### Option A: Docker Compose with built-in HTTPS (recommended)

**1. Create `/srv/aruna/config/aruna.env`** (set mode `0600`):

```dotenv
# Core storage paths inside the container
DATABASE_DIR=/data
CONTENT_DIR=/blobs
SPOOL_PATH=/data/spool
ARUNA_DATABASE=fjall
ARUNA_FJALL_PERSIST_MODE=sync_all
ARUNA_FJALL_CACHE_MIB=2048

# Internal plain listeners (kept private inside the container)
SOCKET_ADDRESS=0.0.0.0:3000
S3_ADDRESS=0.0.0.0:1337
PORTAL_SOCKET_ADDRESS=127.0.0.1:3003
OPS_SOCKET_ADDRESS=0.0.0.0:3002
P2P_SOCKET_ADDRESS=0.0.0.0:3001

# Built-in HTTPS on 8443 and HTTP->HTTPS redirect on 8080
HTTPS_SOCKET_ADDRESS=0.0.0.0:8443
HTTPS_CERTIFICATE_PATH=/tls/fullchain.pem
HTTPS_KEY_PATH=/tls/privkey.pem
REDIRECT_SOCKET_ADDRESS=0.0.0.0:8080

# Public origins (distinct DNS hostnames required in built-in HTTPS mode)
API_PUBLIC_URL=https://api.rdm.example.org
S3_PUBLIC_URL=https://s3.rdm.example.org
S3_HOST=s3.rdm.example.org
PORTAL_PUBLIC_URL=https://rdm.example.org
CORS_ALLOWED_ORIGINS=https://rdm.example.org

# Web portal (uses embedded /run/portal on -portal.* image tags;
# add PORTAL_ARTIFACT_URL and PORTAL_ARTIFACT_SHA256 for headless images)
PORTAL_MODE=artifact
PORTAL_LANDING=enabled

# Realm identity and metadata
REALM_DESCRIPTION="Example Research Data Realm"
# Set empty before first start to stay off https://registry.aruna-engine.org:
FEDERATION_REGISTRY_URL=

# Identity provider (OIDC) - adjust to your provider
OIDC_PROVIDER_IDS=main
OIDC_MAIN_ISSUER=https://id.example.org/realms/aruna
OIDC_MAIN_AUDIENCE=aruna-api
OIDC_MAIN_DISCOVERY_URL=https://id.example.org/realms/aruna/.well-known/openid-configuration

# Compute is disabled until configured
ARUNA_COMPUTE_EXECUTOR=none

# Logging
LOG_FORMAT=json
RUST_LOG=info
```

**2. Create `/srv/aruna/compose.yaml`:**

```yaml
services:
  aruna:
    # Copy the portal-qualified tag or digest from the release's release-images.json
    # (or use ghcr.io/arunaengine/aruna:v3.0.0-alpha.232 if headless or using PORTAL_ARTIFACT_URL).
    image: ghcr.io/arunaengine/aruna:v3.0.0-alpha.232-portal.<portal-tag>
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

**3. Install your TLS certificates:**

Place the leaf certificate first and any intermediates after it in `/srv/aruna/tls/fullchain.pem`,
and place a single private key in `/srv/aruna/tls/privkey.pem`. If your certificate is signed by a
private institutional CA outside public trust stores, put its root certificate in
`/srv/aruna/tls/ca.pem` and set `HTTPS_CA_PATH=/tls/ca.pem`. This covers only the node's own
certificate. If your OIDC provider or S3 storage also uses the private CA, see
[Private CAs for outgoing connections](#private-cas-for-outgoing-connections).

At startup, Aruna verifies that the key matches the certificate, the chain is valid and unexpired,
and all configured hostnames (`API_PUBLIC_URL`, `S3_PUBLIC_URL`, `PORTAL_PUBLIC_URL`) appear on the
certificate; startup aborts if any check fails. Mount `/srv/aruna/tls:/tls:ro` as a directory rather
than individual files so atomic renames by `certbot` or `acme.sh` become visible inside the
container without restarting it. The optional redirect listener (`8080`) returns `308` to your
configured HTTPS origin while preserving path and query, or `400` for unknown hosts; point S3
clients straight at `https://` rather than relying on redirects.

**4. Reload certificates on `SIGHUP`:**

Aruna checks certificate files once per hour and immediately on `SIGHUP`. If a renewed pair fails
validation, the node logs why and keeps serving the existing pair in memory. In your ACME or certbot
deploy hook, signal the container after replacing the files atomically:

```bash
docker kill --signal=HUP aruna
```

### Option B: Docker Compose behind a reverse proxy

Use this layout if Nginx, Caddy, Traefik, or a campus ingress already owns ports `80` and `443`:

1. Keep `HTTPS_SOCKET_ADDRESS`, `HTTPS_CERTIFICATE_PATH`, `HTTPS_KEY_PATH`, `HTTPS_CA_PATH`, and
   `REDIRECT_SOCKET_ADDRESS` unset in `aruna.env`. If `HTTPS_SOCKET_ADDRESS` is unset, none of the
   other `HTTPS_*` variables may be set.
2. Set `PORTAL_SOCKET_ADDRESS=0.0.0.0:3003` and list your proxy's IP or Docker subnet in
   `TRUSTED_PROXIES` (for example `TRUSTED_PROXIES=127.0.0.1/32,172.18.0.0/16`) so Aruna accepts
   `X-Forwarded-For`, `X-Forwarded-Proto`, and `X-Forwarded-Host` for rate limiting and generated
   links.
3. Publish the three plain HTTP ports (`3000`, `1337`, `3003`) to loopback or your proxy network,
   alongside `127.0.0.1:3002` and public `3001/udp`:

   ```yaml
   ports:
     - "127.0.0.1:3000:3000"   # API host upstream
     - "127.0.0.1:1337:1337"   # S3 host upstream
     - "127.0.0.1:3003:3003"   # Portal host upstream
     - "127.0.0.1:3002:3002"   # Local health & metrics
     - "3001:3001/udp"         # Direct P2P QUIC (never proxied)
   ```

4. Route each hostname to its upstream port (`rdm.example.org` to `3003`, `api.rdm.example.org` to
   `3000`, and `s3.rdm.example.org` plus optional `*.s3.rdm.example.org` to `1337`). Here is an
   Nginx virtual host for S3:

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

Forward the original `Host` header intact (`$http_host` in Nginx), because S3 Signature V4 signs
`Host` and Aruna pairs it with `S3_HOST` to extract virtual-hosted bucket names. On S3 routes,
disable `client_max_body_size` and proxy buffering so large uploads are not rejected with `413` or
spooled to disk at the proxy first. For the REST API (`3000`) and portal (`3003`), pass
`proxy_http_version 1.1`, `Host`, `X-Forwarded-For`, `X-Forwarded-Proto`, and `X-Forwarded-Host`,
turn off `proxy_buffering` on `/mcp`, file downloads, and table exports so responses stream as they
arrive, and allow WebSocket `Upgrade` and `Connection` headers on `/api/v1/data/vfs/smb/tunnel` with
a generous read timeout if the SMB tunnel is enabled.

### Web portal and legal links

When `PORTAL_MODE=artifact` is enabled, the node needs `PORTAL_SOCKET_ADDRESS`, `API_PUBLIC_URL`,
and the portal origin inside `CORS_ALLOWED_ORIGINS`.

By default `PORTAL_LANDING=enabled` shows the landing page at `/`; set `PORTAL_LANDING=disabled` to
send visitors directly into the app at `/`. To render imprint, privacy, and terms links in the
portal footer, set `PORTAL_LEGAL` to a single-line JSON array in display order where each entry has a
`label` and either an `https://` `url` or a `file` path to a local UTF-8 Markdown document (read once
at startup, kept to a few KiB, requiring a container restart after edits). Startup stops with an
error naming `PORTAL_LEGAL` if the JSON is invalid, a label is empty, a file is missing, unreadable,
or non-UTF-8, a plain `http://` URL is used, or an entry specifies both or neither source. Both
`PORTAL_LANDING` and `PORTAL_LEGAL` are ignored unless `PORTAL_MODE=artifact`.

```dotenv
# Mix external URLs and local Markdown files served inside the portal:
PORTAL_LEGAL='[{"label":"Imprint","file":"/etc/aruna/legal/imprint.md"},{"label":"Privacy","url":"https://example.org/privacy"}]'
```

## Identity provider (OIDC) setup

Aruna authenticates users with OpenID Connect (OIDC), verifies JWT signatures directly against your
identity provider's JWKS (no client secret is ever configured on Aruna), and issues its own
short-lived realm bearer tokens (up to 24 hours) as well as API and S3 sessions.

Running Keycloak in front of institutional SSO (DFN-AAI, eduGAIN, Shibboleth SAML, Life Science AAI,
LDAP/AD, GitHub, ORCID) is often the simplest path: you can create local admin accounts on day one
and plug in upstream identity brokers later without changing Aruna's `OIDC_*` variables or existing
user accounts. Authentik, Dex, Microsoft Entra ID, Life Science AAI, and other standards-compliant
providers also work directly as long as the client and token claims match below.

If you run your own Keycloak, it holds state the node depends on. Aruna links each account to the
issuer URL and the user's subject ID (`sub`) in the token. A Keycloak rebuilt without its database
issues new subject IDs, so users can no longer sign in to their existing Aruna accounts. Back up
Keycloak and its database on the same schedule as the node, and never change the issuer URL.

Create a public OIDC client with these settings:

| Setting | Value |
| --- | --- |
| Client ID | Matches `OIDC_<ID>_AUDIENCE` (for example `aruna-api`). |
| Client type | Public (`client authentication` off, no secret). |
| Login flow | Authorization Code Flow with PKCE (`S256`). |
| Direct Access Grants | Not needed for portal or Desktop sign-in. Enable only if you run a headless server without a portal and want `aruna-doctor create-token` to exchange a username and password on the CLI. |
| Valid redirect URIs | `https://<your-portal-host>/*` (for example `https://rdm.example.org/*`), plus `aruna://auth/callback` if users connect with [Aruna Desktop](https://github.com/arunaengine/aruna-desktop). |
| Web origins | `https://<your-portal-host>`, plus `tauri://localhost` and `http://tauri.localhost` for Aruna Desktop. |
| Scopes | `openid`, `profile`, `email`. |

> [!WARNING]
> [`scripts/keycloak/realm-import/aruna-realm.json`](../scripts/keycloak/realm-import/aruna-realm.json)
> is the development realm of `just preview`, not a template for this table. It allows any redirect
> URI and web origin, enables Direct Access Grants, and contains demo users with known passwords.
> Use it only for local tests.

Incoming OIDC tokens must pass these checks:

- Signature uses an asymmetric algorithm (`RS256/384/512`, `PS256/384/512`, `ES256/384`, or
  `EdDSA`) with a `kid` published at the provider's `jwks_uri`.
- `iss` matches both `OIDC_<ID>_ISSUER` and the discovery document's `issuer` string
  character-for-character.
- `aud` includes `OIDC_<ID>_AUDIENCE`; if `aud` is a multi-value array, `azp` must also equal
  `OIDC_<ID>_AUDIENCE` (in Keycloak, add an Audience mapper if the client ID is missing from `aud`).
- Non-empty `sub`, valid `exp`, and valid `nbf` (when present).
- Profile claims (`name`, `preferred_username`, `given_name`, `family_name`, `email`,
  `email_verified` as `true`, and `auth_time`) populate display names and match existing accounts.

To offer more than one identity provider, list IDs in `OIDC_PROVIDER_IDS`:

```dotenv
OIDC_PROVIDER_IDS=main,campus
OIDC_MAIN_ISSUER=https://id.example.org/realms/aruna
OIDC_MAIN_AUDIENCE=aruna-api
OIDC_MAIN_DISCOVERY_URL=https://id.example.org/realms/aruna/.well-known/openid-configuration
OIDC_CAMPUS_ISSUER=https://sso.campus.example.org/oidc
OIDC_CAMPUS_AUDIENCE=aruna-portal
OIDC_CAMPUS_DISCOVERY_URL=https://sso.campus.example.org/oidc/.well-known/openid-configuration
```

These settings count only when the realm is created. A node whose settings name a provider that the
realm does not use as given warns at each start.

If you want custom sign-in buttons or Keycloak `kc_idp_hint` links on the portal chooser, configure
`PORTAL_LOGIN` as a single line of JSON (see [`.env.example`](../.env.example)).

## First start and claiming the first admin

**1. Start the node** and wait until `/readyz` returns HTTP 200:

```bash
cd /srv/aruna
docker compose up -d
docker compose logs -f aruna
curl -sf http://127.0.0.1:3002/readyz && echo "READY"
```

With an empty `DATABASE_DIR` and `ONBOARDING_SECRET` unset, Aruna generates its realm and node keys
and creates a new realm. To join an existing realm instead, set `ONBOARDING_SECRET` before that
first boot; changing `ONBOARDING_SECRET` later has no effect on an already initialized node.

**2. Get the one-time admin onboarding secret:**

Anyone who can authenticate at your identity provider can register as a regular user, so Aruna
protects initial administrator elevation with a one-time secret printed only on the host and never
written to container logs. Because the embedded database allows a single writer at a time, stop the
container briefly to run `aruna-doctor recover-admin`, then start it again:

```bash
cd /srv/aruna
docker compose stop aruna
SECRET=$(docker compose run --rm --no-deps aruna /run/aruna-doctor recover-admin | tail -n 1)
docker compose start aruna
echo "$SECRET"
```

Copy the printed secret for the next step. The headless fallback below also reads it from `$SECRET`.

**3. Claim admin by signing in through the browser (recommended):**

When the web portal or Aruna Desktop is available, you do not need `aruna-doctor create-token`,
Direct Access Grants, or raw `curl` calls. Sign in using a local OIDC provider configured on this
node rather than federated login from another Aruna realm.

In the web portal or Aruna Desktop, open the sign-in screen, expand **Claim initial administrator**,
paste the secret into **Onboarding secret**, sign in, and complete login at your OIDC provider.

Your normal browser OIDC sign-in creates or updates your account, consumes the secret, and grants
realm administrator privileges. This also works if you already signed in once as a plain user before
retrieving the secret.

**Fallback for headless servers (no portal):**

If your node runs headless without a portal, you can claim the admin account from the command line.

If Direct Access Grants are enabled on your OIDC client:

```bash
read -rsp "OIDC password: " ARUNA_OIDC_PASSWORD && echo
export ARUNA_OIDC_PASSWORD
docker exec -e ARUNA_OIDC_PASSWORD aruna /run/aruna-doctor create-token \
  --oidc-username "<admin-oidc-username>" \
  --bootstrap-secret "$SECRET"
unset ARUNA_OIDC_PASSWORD SECRET
```

The last line prints a realm administrator bearer token.

Without Direct Access Grants, obtain an OIDC ID token (or JWT access token with matching `aud`) for
your admin user, pass the secret to `/access/users/register`, and exchange it for an Aruna token:

```bash
curl -sf -X POST https://api.rdm.example.org/api/v1/access/users/register \
  -H "Authorization: Bearer $OIDC_TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"onboarding_secret\": \"$SECRET\"}"

curl -sf -H "Authorization: Bearer $OIDC_TOKEN" \
  https://api.rdm.example.org/api/v1/access/token
```

**4. Check peer connectivity:**

`aruna-doctor iroh check` dials the node's own peer-to-peer endpoint. It reads the node's network
details, which the node shows only to a signed-in user, so pass a realm token with `--token` or
`ARUNA_TOKEN`. Without one, the check stops with `node reports no topology`. The fallback above
shows how to get a token on the command line.

```bash
read -rsp "Realm token: " ARUNA_TOKEN && echo
export ARUNA_TOKEN
docker exec -e ARUNA_TOKEN aruna /run/aruna-doctor iroh check
unset ARUNA_TOKEN
```

The image also ships `/run/iroh-doctor` for diagnostics without a node:
`docker exec aruna /run/iroh-doctor relay-urls` measures the public relays. It is built from an
upstream revision after release `0.101.0`, whose `relay-urls` command fails for every relay with
`No rustls crypto provider configured`.

## Persistent directories, backups, and upgrades

### Directory layout

| Host path | Container path / variable | Contents | In `aruna-doctor backup` |
| :--- | :--- | :--- | :--- |
| `/srv/aruna/data` | `/data` (`DATABASE_DIR`) | The database: node and realm keys, users, groups, buckets, object metadata, tokens, replicated realm, group, and user documents, document sync rows, RO-Crate RDF graphs | Yes (`main/`) |
| `/srv/aruna/data/craqle` | `CRAQLE_STORAGE_PATH` | Tantivy search index | No (it is built again) |
| `/srv/aruna/data/git` | `<DATABASE_DIR>/git` | Bare Git repositories for native Git and ARC datasets | Yes (`git`) |
| `/srv/aruna/blobs` | `/blobs` (`CONTENT_DIR`, default `<DATABASE_DIR>/blobstore`) | Stored file bytes for local filesystem backend | No (in `aruna-doctor bundle`) |
| `/srv/aruna/data/vfs-stage` | `ARUNA_VFS_STAGE_DIR` | Open writes and retained checkpoints for SMB/NFS mounts | No |
| `/srv/aruna/data/spool` | `SPOOL_PATH` | Temporary files during imports and large transfers | No |
| `/srv/aruna/data/backup.sock` | `<DATABASE_DIR>/backup.sock` | Unix socket for live backups while running | No |
| `/srv/aruna/config` | `/run/.env`, `BLOB_BACKENDS_PATH` | Node config file and `backends.toml` | No (in `aruna-doctor bundle`) |
| `/srv/aruna/tls` | `HTTPS_CERTIFICATE_PATH`, `HTTPS_KEY_PATH` | TLS chain and private key (Option A) | No |
| `/srv/aruna/ca` | `ARUNA_EXTRA_CA_PATH` | Optional private root certificates for outgoing connections | No |
| `/srv/aruna/legal` | `PORTAL_LEGAL` files | Optional Markdown legal documents | No |
| `/srv/aruna/compute-state` | `ARUNA_COMPUTE_STATE_ROOT` | Active job workspaces and Apptainer SIF cache | No |

> [!CAUTION]
> The node identity key stored inside `DATABASE_DIR` encrypts stored secrets (such as external
> storage credentials and tokens) and proves this node's identity to peers. Keep `DATABASE_DIR`
> and backup archives `0700`/`0600`, and never restore a node without its database backup.

### Live database backups (no downtime)

A complete backup covers three things: the database snapshot (`aruna-doctor backup`), the stored
file bytes (`CONTENT_DIR` plus any external S3 backends), and `/srv/aruna/config`. It holds the job
records but not the executors' own state, so drain compute and let running jobs finish before a
backup that you will restore on another host. If you run your own identity provider, back it up as
well (see [Identity provider (OIDC) setup](#identity-provider-oidc-setup)).

While the node is running, `aruna-doctor backup` connects to `<DATABASE_DIR>/backup.sock` (Unix
only), writes one atomic snapshot of the node database and then the Git repos one after another,
verifies the BLAKE3 checksum, and refuses to overwrite an existing destination file. Of two pushes
that arrive meanwhile, the backup can hold only the later one; a bundle holds one instant of all:

> [!IMPORTANT]
> Neither a backup nor a bundle holds `ARUNA_VFS_STAGE_DIR`. Both commands refuse to publish a file
> while the node store references SMB or NFS checkpoints there: open writes, sealed SMB closes, and
> stages retained after a failed publish. A node restored from such a file would not start with the
> file servers on. While the node runs, close open SMB and NFS writes so the node publishes them,
> and publish retained stages with the stage recovery routes
> (`GET /data/buckets/{bucket}/nfs/stages`, then `POST .../stages/{stage_id}/publish`), then run
> the command again.

```bash
#!/usr/bin/env bash
set -euo pipefail

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
BACKUP_FILE="/srv/aruna/backups/aruna-${STAMP}.bak"

# 1. Live database, metadata graph, and Git snapshot
docker exec aruna /run/aruna-doctor backup /data "/backups/aruna-${STAMP}.bak"
chmod 600 "$BACKUP_FILE"

# 2. Ship DB snapshot, blobs, and config to encrypted off-host storage
# restic backup "$BACKUP_FILE" /srv/aruna/blobs /srv/aruna/config

# 3. Prune local snapshots older than 14 days
find /srv/aruna/backups -maxdepth 1 -name 'aruna-*.bak' -mtime +14 -delete
```

### Keeping S3 backups in step with the database

A copy of an external S3 backend, such as a Ceph cluster, is taken at another time than the
database backup. The two still fit together, because Aruna never overwrites a stored object: each
upload writes a new object under a new name. An object that no file version uses any more is
deleted only after the backend's `reclaim_after_secs` (default 24 hours), or never with
`cleanup = "retain"`.

1. Take the database backup first (`aruna-doctor backup`).
2. Then copy the buckets of the backend: every bucket whose name starts with its `bucket_prefix` (or
   its single `bucket`), and its `multipart_bucket`.
3. Let step 2 finish within `reclaim_after_secs` of step 1. If your S3 backup runs less often or
   takes longer, raise `reclaim_after_secs`, or turn on versioning for those buckets: a delete by
   Aruna then only hides the object, and the S3 backup keeps it.

The parts of a multipart upload are deleted without that delay when its client replaces a part, or
completes or aborts the upload. After a restore, clients start unfinished uploads again.

The same order applies to `CONTENT_DIR`, as in the script above. After a restore, the node checks
every bucket, and `GET /api/v1/data/buckets/{bucket}/storage/check` lists versions whose object is
missing. Objects written after the database backup stay in S3 without a file version that uses them.

### Looking into the database

`aruna-doctor sql` answers questions in SQL about the database of a stopped node or of a restored
backup, in the same way for Fjall and SQLite. [Look into the database of a node](database.md) shows
how, with questions from practice, and describes the exports.

### Quiesced node bundles (offline)

Before a hardware move or a planned rebuild, stop the node and write one bundle file that holds
the whole node: the database (with the node identity and the keys derived from it), the Git
repositories, every file below `CONTENT_DIR`, `.env`, and `backends.toml`
when the node has one. The file ends with entry counts and a BLAKE3 checksum.
An empty content folder is refused while the node stores files in it, as its volume is not mounted.
Close SMB and NFS writes and publish retained stages before you stop the node, as described for
live backups above. A stopped node cannot publish them, and the bundle command refuses them.

```bash
cd /srv/aruna
docker compose stop aruna
docker compose run --rm --no-deps -v /srv/aruna/backups:/backups aruna \
  /run/aruna-doctor bundle /data /backups/aruna-node.bundle \
  --env-file /run/.env --backends-file /etc/aruna/backends.toml --content-dir /blobs
docker compose up -d
```

The bundle command opens the node's database itself and holds it until the file is written. A
running node already holds it, so the command refuses to run while the node is up, and the node
cannot start while a bundle is written. Leave out `--backends-file` when the node has no
`backends.toml`; `--content-dir` defaults to `<DATABASE_DIR>/blobstore`, and `--craqle-path`, where
the command looks for a database of an earlier release, to `<DATABASE_DIR>/craqle`. Pass those flags
whenever `CONTENT_DIR` or `CRAQLE_STORAGE_PATH` point elsewhere.
The command writes into an owner-only temporary file, checks the whole file, and only then
publishes it under its name. It never replaces an existing file.

`aruna-doctor restore` accepts a bundle like a live backup and builds the new directory in one
step: the stores and Git repositories at its root, the blobs in `blobstore/`, and the
configuration files in `config/`. It refuses a cut, corrupt, or incomplete bundle, and a bundle
whose manifest names another node than its identity record. A refused restore leaves no target
directory behind.

The bundle covers one node at one instant. It does not cover:

- Blobs on other backends: external S3, group storage, and further folders in `backends.toml`.
- TLS certificates and keys, `PORTAL_LEGAL` files, `SPOOL_PATH`, `ARUNA_VFS_STAGE_DIR`, and
  `ARUNA_COMPUTE_STATE_ROOT`.
- Changes the rest of the realm made after the bundle was written. The restored node catches up
  through document sync before it serves again.

Stored blob locations name the blob folder they were written to. Restore the blobs to the same
`CONTENT_DIR` path the node used before, and keep that path in the restored `.env`. The full text
index is not part of a bundle; the node builds it again.

### Moving a node to another database

A node keeps its state in one of two embedded databases, which `ARUNA_DATABASE` names: `fjall` (the
default) or `sqlite` (experimental). The setting does not convert stored data. `aruna-doctor
copy-database` copies a stopped node into a new folder on the database you choose, and leaves the
old folder as it is. It refuses a node of an earlier release.
Use it to change the database of a node. For backups, use `backup` or `bundle`.

Both folders exist at the same time, so check the free space first. The new folder needs room for
every row, the Git repositories, open SMB and NFS writes, and the full text index. The command
prints the size of the old database when it starts. Fjall compresses its rows and SQLite does not, so
a SQLite copy can be much larger than that. A full disk ends the copy and leaves no new folder.

```bash
cd /srv/aruna
docker compose stop aruna
docker run --rm -v /srv/aruna:/srv/aruna ghcr.io/arunaengine/aruna:<pinned-tag> \
  /run/aruna-doctor copy-database --from /srv/aruna/data --to /srv/aruna/data-sqlite \
  --database sqlite
mv /srv/aruna/data /srv/aruna/data-old
mv /srv/aruna/data-sqlite /srv/aruna/data
# Set ARUNA_DATABASE=sqlite in the node's .env file, then:
docker compose up -d
```

The command opens the old database only for reads and holds it until it ends, so it refuses to run
while the node is up, and the node cannot start meanwhile. It reads every copied row and file
back, compares counts and checksums with the source, and only then creates the new folder. A copy
that fails leaves no new folder. A copy that is killed leaves a folder `.restore-*` beside the
target. The command prints its path when it starts. Delete that folder and run the command again.

At its end the command prints the rows and the checksum of each keyspace and the next steps:

- Give the new folder the path of the old one, as above. Stored blob locations name the folder they
  were written to.
- The command names the entries of the old folder that it did not copy. Move `blobstore/` into the
  new folder when `CONTENT_DIR` is not set. `spool/` and other temporary folders are created again.
- If `CRAQLE_STORAGE_PATH` is set, name that folder with `--craqle-path`. The copy holds it in
  `craqle/`. Move it to a new folder and change the setting, or remove the setting.
- Other folders outside the old one that settings name, such as `ARUNA_VFS_STAGE_DIR`, are not
  copied. Keep them and their settings as they are.

> [!CAUTION]
> Once the node has started on the copy, never start the old folder again as this node. Both would
> continue the same signed operation log and use the same sequence numbers for different
> operations.

To go back before the node has started on the copy, undo the two renames, move `blobstore/` back if
you moved it, and set `ARUNA_DATABASE` to its old value. After the node has started on the copy,
stop it and copy the new folder with `--database fjall` in the same way, so that nothing written
since is lost. Delete the old folder when you no longer need it. It holds the node's keys.

`aruna-doctor restore` and `aruna-doctor import` create a Fjall database whichever database wrote
the file. Add `--database sqlite` for a node with `ARUNA_DATABASE=sqlite`.

### Restoring from backup

1. Restore `/srv/aruna/blobs` (or verify external S3 backends are reachable). For a bundle, move
   `blobstore/` of the restored directory to the old `CONTENT_DIR` after step 2, and put
   `config/.env` and `config/backends.toml` back to their host files in `/srv/aruna/config`.
2. Restore the database archive (`.bak`) or bundle (`.bundle`) into a new, non-existent folder using
   the same pinned image tag or digest that created it:

   ```bash
   docker run --rm \
     -v /srv/aruna:/srv/aruna \
     ghcr.io/arunaengine/aruna:<pinned-tag> \
     /run/aruna-doctor restore /srv/aruna/backups/aruna-<timestamp>.bundle /srv/aruna/data-restored
   ```

   The restore raises the heartbeat floor to a value from the wall clock, so peers accept the
   restored node's heartbeats again; that value is safe when the host clock is about right. If you
   restore a node again, its clock must be ahead of that of the earlier restore, or peers ignore its
   heartbeats and announcements.

   A backup or bundle of an earlier release that kept three databases is refused. Restore it with
   that release. Data of the releases 3.0.0-alpha.159, 3.0.0-alpha.231 and 3.0.0-alpha.232 can then
   be brought here with `aruna-doctor migrate`.

3. Move `/srv/aruna/data-restored` into `/srv/aruna/data` (keeping the old directory aside until
   verified) and start the node with `docker compose up -d`. Its public ports stay closed until it
   has caught up with the other nodes, so that nobody reads what was closed or revoked after the
   backup. Meanwhile `/readyz` fails with the reason, and the log names what is missing. The only
   node of a realm opens at once, and so does one whose backup is older than the first other node.

   If the other nodes are gone for good, stop the node, run
   `aruna-doctor restore --no-wait <DATABASE_DIR>`, and start it again. A folder that came back in
   another way, such as a copy or a snapshot of the machine, does not wait: before its first start,
   write a bundle of it with `aruna-doctor bundle` and restore that.
4. Repeat what only this node knew. Files that were deleted, and S3 keys and share links that were
   revoked on this node after the backup are back, so delete and revoke them again. New files, and
   all changes that had not reached another node, are lost. In a distributed bucket this node shows
   files that changed after the backup in their old state or not at all, also when another node has
   the newer version. Upload those again.
5. On boot, Aruna runs a backing-file check across every bucket. Call
   `GET /api/v1/data/buckets/{bucket}/storage/check` once it has finished. Page by page (`next`, then
   `after`), it lists the current versions that you may read and whose object is missing. It does not
   look at older versions, and `progress.failed` counts those that it could not check.
6. A restored node launches and resubmits no compute: it keeps its start fence, advertises compute
   as draining and logs a warning at each start. An executor may have run a job after the backup,
   so its submitters first cancel each job that must not run again with
   `POST /api/v1/compute/jobs/{job_id}/cancel` and confirm it; the fence stays while that is open.
   A workflow run is cancelled on this node, with its job or with
   `POST /api/v1/compute/workflow-runs/{run_id}/cancel`; either way its child jobs are cancelled
   too. Repeat the call while the run shows `cancelling`, and confirm that the run and its children
   have ended.
   Then an operator with WRITE on the realm configuration sends `POST /api/v1/compute/drain` with
   `{"draining": false}`. The fence lifts at the node's next successful catch-up with its
   management peers.

### Upgrading to a new pinned release

Before the first beta no release promises to read the data of an earlier release. Before you
upgrade a node whose data you cannot lose, restore its latest backup into a new folder with
`aruna-doctor restore` of the new release. Then run its `aruna-doctor info` with `DATABASE_DIR` set to
that folder and `SOCKET_ADDRESS` set to an address where no node answers, such as `127.0.0.1:9`, and
compare the two storage layout numbers (see "Storage layout number"). The command ends with an error,
since no node answers. Never start this copy beside the node: two copies of one node must not run at
the same time.

1. Check the release notes for any new or changed environment variables.
2. Take a live backup:

   ```bash
   docker exec aruna /run/aruna-doctor backup /data "/backups/pre-upgrade-$(date -u +%Y%m%dT%H%M%SZ).bak"
   ```

3. Update the pinned tag in `/srv/aruna/compose.yaml` and pull the image (`docker compose pull aruna`).
4. Start the node (`docker compose up -d`), check `http://127.0.0.1:3002/readyz`, and run
   `docker exec aruna /run/aruna-doctor info`. Keep the pre-upgrade backup until you are satisfied
   with the new version.

#### Migrating from an earlier release

Data of the releases 3.0.0-alpha.159, 3.0.0-alpha.231 and 3.0.0-alpha.232 can be brought to this
release. All nodes of a realm migrate together, and the settings stay as they are.

- **The migration can start by itself.** Where something runs `aruna-doctor migrate` before each
  start, such as an init container in Kubernetes, it begins with the first start of the new release.
  Then change all nodes at the same time. Everywhere else the node refuses to start and names the
  command.
- **Every node has to be up to date.** If a node was off while another one joined the realm, start it
  with the old release and let it catch up before you stop all nodes. Otherwise it turns the new node
  away, and the realm can stay closed while the new node reports that its realm went on without it.
  If no node has served since the migration, follow `before-migration/way-back.txt` on all nodes, let
  the node that was off catch up, and migrate again.
- **Plan a break.** The realm serves nobody from the stop until all nodes have migrated and met. A
  small realm needs about a minute, and a node with 22 million file versions needed 20 minutes.
- **Probes in Kubernetes:** a node that waits for the others answers `/healthz`, but not `/readyz`. So
  only the readiness probe may ask `/readyz`.

1. Stop all nodes.
2. On each node, run `aruna-doctor migrate` of the new release with the settings and as the user of
   the node:

   ```bash
   docker compose pull aruna
   docker compose run --rm --no-deps aruna /run/aruna-doctor migrate
   ```

3. Start all nodes. Then update `aruna-cli` and Aruna Desktop to exactly the version of the nodes.

If something cannot be brought along, the command names it and changes nothing, and the old release
can start again. That is so while a workflow run, a job on an outside executor or a change of the
data placement has not ended, and while an access rule takes a text, a list or an empty value for
yes or no and would refuse to show or to change the rules. The new release refuses every request
that such a rule applies to, so compare the value: write `user == ''` and not `!user`, and
`body != null && body.public == true` and not `body && body.public == true`. If such a rule only
applies to other requests, the report names it. The command does not find a rule whose wrong part
needs a certain value. `aruna-doctor migrate --dry-run` tells it beforehand on a stopped node. The
command also stops if the disk has too little free space, up to three times the size of the old
databases. After a kill, run it again. For SQLite, set `ARUNA_DATABASE=sqlite` before you run it.

The nodes serve nobody until all of them have met once and agreed on their rights, users and
settings. Meanwhile `/readyz` fails with the reason, and the log names the missing nodes. What was
revoked or deleted on one node is then gone on all, and the log lists every such decision. Let
imports from another realm end before you stop the nodes. An import that still runs then has to be
started again.

What Aruna Desktop keeps on a computer is not migrated, and its new version cannot start on it.
Before you stop the nodes, let it send its drafts and edits, and publish the results of local runs.
Whatever is only on the computer later is lost. After the start, Aruna Desktop says that it needs an
update. Choose **Remove local data and set up again** there first, and then install the new version.
The files in linked folders stay, but the folders have to be linked again.

If a node is gone for good, the others would wait for it forever. Stop each node whose log names it
and run the command from that line, `aruna-doctor migrate --without <node id>`. It is no node of the
realm any more then. What only it knew cannot be compared: a right that it had taken back can count
again. It can only join again as a new node with an empty folder. Name only a node that is switched
off and will never run again. One that only lost its network can be serving already and goes on with
the old rights, and a management node that gets the names of all others opens a second realm. A node
that is lost for good in the first minutes after the start keeps the others from taking in new data.
Then go back to the old release on all others, and migrate them again without it.

The old node stays in the folder `before-migration` below `DATABASE_DIR`, with a report. Delete it
when you are satisfied. The file `way-back.txt` in it says how to go back to the old release, which
all nodes have to do together and which loses what was written since. Go back within
`reclaim_after_secs` (24 hours by default): later the new release has deleted contents of files that
were deleted or stored in another form since, and the old release would miss them. In a linked
bucket a changed write pattern, a merge of equal files or a deletion for good removes files at the
provider sooner. Setting back only the image is not enough: the old release then stops with an
error.

#### Storage layout number

The node checks the storage layout number right after it opens its database, before it loads its
configuration and before any background work starts. If the number is missing or older than the
release expects, the node does not start. It exits with code 81 and a message like this one:

```text
The database at /data holds storage layout 2, and this release expects layout 3. Only data of the
releases 3.0.0-alpha.159, 3.0.0-alpha.231 and 3.0.0-alpha.232 can be brought here, with
`aruna-doctor migrate`. For any other, start the release that wrote the data, or start a new node on
an empty folder.
```

For data of a release from before layout numbers the message says that the database has no
storage layout number and names the one the release expects. A database with a higher number
than the release expects is
refused with the same exit code; start the newer release that wrote it. Exit code 81 means one of
these two refusals, so a supervisor can tell them apart from a crash (exit code 1). A
new, empty database gets its number on the first start. A database that holds rows but neither a
node identity nor a number is no node database: the node refuses it with exit code 1 and does not
create a new identity there. A backup file loaded with `aruna-doctor import` instead of `restore`
looks like that.

`aruna-doctor info` shows the number the release expects. While the node is stopped it also shows
the number the database holds, and then it ends with an error because no node answers. That error
is expected. `recover-admin`, `view-token` and `create-token --bootstrap-secret` refuse a database
of another layout in the same way as the node. They work only on a node that has started once:
they refuse a folder without a node database, such as an empty one, and write nothing there. Check
`DATABASE_DIR` when they report that no node database was found. With an OIDC provider in the
settings, `create-token --bootstrap-secret` asks the running node instead and reads no database.
`topic purge`,
`metadata repair-cursor` and `reclaim seed` refuse a database that a newer release wrote.
`heartbeat repair-floor` refuses it too; it replaces an unreadable heartbeat floor row, which stops
the node's heartbeats, with a value from the wall clock that is safe when the host clock is about
right.

#### Rolling back

An older release refuses a database with a higher layout number. To roll back, restore the
pre-upgrade backup into a new folder (see "Restoring from backup") and start the older release
on it.

## Storage backends, external S3, and encryption

### Node storage backends (`backends.toml`)

Without a `backends.toml` file, Aruna stores file bytes in `CONTENT_DIR` (or `DATABASE_DIR/blobstore`).
To configure multiple storage tiers, external S3 backends (Ceph RGW, MinIO, institutional S3),
routing policies, or local/NFS import roots, mount a TOML file and set
`BLOB_BACKENDS_PATH=/etc/aruna/backends.toml`.

> [!IMPORTANT]
> Backend names are immutable. Every stored file records the name of the backend that holds it, so
> never rename or remove a backend once files are stored on it. A node that ran without a
> `backends.toml` stored its files on a backend named `default` whose `root` is `CONTENT_DIR`. Keep
> that name and root when you add the file, as the example below does.
>
> At startup the node logs one error for each backend that stored files use but `backends.toml` does
> not name. Downloads of those files fail with `503 ServiceUnavailable` and name the backend, until
> you add the backend with its former settings or give a renamed one its old name back. Files on
> `default` in `CONTENT_DIR` are an exception: they stay readable, but the node stores and deletes no
> file there and does not count that backend in its capacity. Still add `[backend.default]` with its
> former settings to clear the error and to free the space of deleted files. Before you
> start the node on a changed `backends.toml`, list stored files whose backend is no longer
> configured, with the node stopped:
>
> ```bash
> docker compose run --rm --no-deps aruna /run/aruna-doctor explore locations /data \
>   --backends-path /etc/aruna/backends.toml
> ```

Startup enforces a few rules on `backends.toml`:

- Every `[backend.<name>]` block must set `multipart_bucket`.
- Exactly one backend must set `default = true`. This flag picks the backend for new files; it is
  unrelated to the backend named `default`.
- Never place S3 credentials in the TOML file; pass `BLOB_BACKEND_<NAME>_ACCESS_KEY_ID` and
  `BLOB_BACKEND_<NAME>_SECRET_ACCESS_KEY` in `aruna.env`, with `<NAME>` uppercased and
  non-alphanumeric characters turned into `_` (`archive-s3` becomes
  `BLOB_BACKEND_ARCHIVE_S3_ACCESS_KEY_ID`).
- `[compute.<name>]` sections are rejected at startup; configure compute via `ARUNA_COMPUTE_*`
  variables instead.

A node starts without an S3 backend it cannot reach. It reports the backend as unavailable, checks it
every 30 seconds and creates its multipart bucket once it answers.

```toml
[backend.default]
type = "filesystem"
default = true
class = "standard"
root = "/blobs"
multipart_bucket = "uploaded-parts"
quota_bytes = 161061273600
cleanup = "reclaim"          # "reclaim" (default) or "retain"
reclaim_after_secs = 86400   # grace window before unreferenced blobs are deleted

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
cleanup = "retain"

[[routing]]
bucket = "long-term-archive"
target = { class = "archive" }

# [import_root.shared-lab]
# path = "/mnt/nfs/shared-lab"   # path inside container
# groups = ["01JABCDEF0123456789ABCDEFG"]
# writable = false

[egress]
serve_group_backends = true
deny = ["169.254.0.0/16"]
```

### Group-managed S3 storage ("Your own storage")

Group admins can register their own S3 endpoint and credentials under the group's **Storage** tab
without setting up rules yet, then attach buckets in either of two ways.

A bucket, or a folder in it, can be connected only once in a realm. When a group registers a storage
with a fixed bucket, the node asks every server of the realm. The registration is refused when one of
them uses the same folder, a folder inside it or one around it. Separate folders of one bucket can be
connected separately. Aruna writes nothing into the bucket for this. A server that does not answer
stops nobody: the storage works, but files of linked folders are not deleted for good at the provider
until every server has answered. The storage page names the missing servers, and the node asks them
again every five minutes. A server that was removed from the realm is not asked.

No server can ask a personal computer, as it is often off. So a personal computer never deletes files of
linked folders for good at a provider, and its storages give way: a server does not wait for them. Do
not connect a folder on a personal computer that a storage of a server uses as well.

Two storages can still end up with the same folder when their servers could not reach each other. Once
they do, neither deletes files of linked folders for good at the provider until one of the two is
removed. What is deleted in Aruna meanwhile stays at the provider. A storage that every server confirmed
stays on, otherwise the older one. The other one is switched off and says why. Storages without any
answers yet, as after an upgrade or a restore, always stay on.

On a storage without a fixed bucket each bucket is checked on its own when a link or the default rule
first uses it, and a bucket that another storage uses is refused. Such a storage always stays on. A
few minutes after the last link to a bucket is gone, others can connect it. A bucket that ever held
the default rule stays with its storage, as Aruna's own files are in it.

A default rule (`PUT /data/groups/{group_id}/storage/routing`) sends new uploads for all buckets in
the group into one external S3 bucket under Aruna's own object layout, without scanning existing
files in that bucket. At most one default rule can exist per group. Selecting **Use as default** on
Aruna node storage moves new uploads back to the node while leaving existing files in place until
moved explicitly via `/data/buckets/{bucket}/storage/move` (not yet supported for encrypted buckets).

Linked buckets (`/data/groups/{group_id}/storage/imports`) map an Aruna bucket or folder to an
external S3 bucket or folder in both directions: import runs index pre-existing objects, and new uploads
land under their own names. Aruna deletes files in the external bucket only on request, such as when
it gives them the names of a changed write pattern, merges equal files, or when a deletion for good
includes the files in the storage. An ordinary delete and a renamed folder in Aruna leave them as
they are. Two linked rules
cannot overlap inside the same bucket or reuse the default rule's bucket, and external storage paths
are capped at 1024 bytes. Running `/data/buckets/{bucket}/storage/check` flags entries whose backing
file disappeared, and cleanup removes those dangling entries. Cleanup checks each file again first
with an existence request that reads no bytes, except for a version without a location record or
whose storage record is gone: such a version stays broken from the records alone. It keeps files
found at their place again, release crates and the versions they pin, every version on a User node
or on a node the realm config does not list, and every version for which the node records another
place for its bytes: another registered copy (a local copy, or a file a linked import registered for
the version under a path its rule gives the key, a tagged copy included), the file it was imported
from, or another version of the key with the same content. Two such versions keep each other even
when both files are lost; remove one on purpose with an S3 delete that names its version id. The
same bytes under another key are not looked for, and a key inside a folder of a discovery mapping
keeps its versions.

### Referenced files vs. snapshots

When importing from external storage or another node, Aruna stores each file either as a snapshot
(copying the bytes into its own storage so upstream edits do not affect it) or as a reference
(recording where the file lives along with its size, ETag, timestamp, and checksums, and streaming
bytes on demand).

`HEAD` requests behave differently depending on the source: on an external storage reference `HEAD`
answers from recorded metadata without calling the upstream server, whereas on a cross-node Aruna
reference `HEAD` contacts the source node directly.

If `GET` detects that the upstream source file changed, Aruna records a new version and serves it (up
to 100 automatic advances per reference, after which reads fail with `409 ReferenceAdvanceExhausted`).
Reading a modified file that fails its recorded checksum returns `412 PreconditionFailed` (range
reads verify the full-object checksum first when verification is required). Older `versionId` reads
whose underlying external file moved or changed return `404 NoSuchVersion`.

| Response | Meaning |
| --- | --- |
| `404 NoSuchKey` | File missing across all configured sources |
| `403 AccessDenied` | Source denied the read |
| `503 ServiceUnavailable` | Source unreachable, failing, or changing mid-read (retryable) |

### Local and NFS folders imported in place

To let specific groups import an existing local directory or NFS mount without copying bytes first,
bind-mount the folder into the container and add an `[import_root.<name>]` block to `backends.toml`
while still keeping a default `[backend.<name>]`. Listed groups see only the root name (never host
filesystem paths) via `GET /data/groups/{group_id}/storage/import-roots` and attach an `fs` storage
naming that root plus an optional subfolder such as `raw/2026/`.

An `fs` storage only works as the source of linked import rules, not as a group default rule; a
`writable = false` root requires another writable storage for new uploads. Aruna skips special files
and never follows symlinks outside the root. A missing directory logs a warning at startup rather
than blocking boot in case a mount arrives late, and `[egress] serve_group_backends = false` hides
these storages as well.

When backing `[import_root.*]` with NFS shares, mount NFSv4 with `hard` and locking enabled (avoid
`soft` and `nolock`), export with `sync`, and make sure hard links work because Aruna stages
temporary files and links or renames them into place. Schedule large initial scans during quiet hours
since new or modified files are hashed once.

### Encrypted buckets

Group admins can turn on bucket encryption in the portal or via
`PUT /data/buckets/{bucket}/storage/encryption`, sealing newly uploaded files with that bucket's key:

| Mode | Behavior |
| --- | --- |
| `node_managed` | The node keeps the key and opens the bucket automatically after restarts so S3 and jobs work unattended. |
| `vault_locked` | No key stays on disk. A key holder must unlock the bucket in the portal; the key remains in memory only until locked again, timeout, or node restart. |

The bucket creator, current group admins, and explicitly granted users each hold a sealed copy of
the bucket key. Keep at least two key holders (or one with a recovery key) so nobody is locked out.
While a bucket is `vault_locked`, uploads, listings, metadata queries, and portal downloads for users
with an explicit file or folder grant continue to work, whereas plain S3 clients, compute jobs,
cross-bucket copies, and moves require an unlocked bucket and otherwise fail with `403 AccessDenied`
and header `x-aruna-bucket-locked: true`.

An S3 credential can read encrypted buckets while they are locked. The client makes an X25519 key,
keeps the private half as its token and passes the public one as `token_public_key` with
`encrypted_buckets` to `POST /access/credentials`. S3 clients send the lowercase hex of the token
with each signed request, as `aws_session_token` (`~/.aws/credentials`); it does not work in
presigned URLs, and the node stores only its public half. An unlocked or node managed bucket issues
the keys for the token at once, and for a locked one a key holder issues what `key_requests` lists.
Revoking the credential or a key rotation ends them.
`GET /data/buckets/{bucket}/storage/encryption/tokens` lists the issued ones.

Over S3, encrypted buckets report `AES256`, and `PutBucketEncryption` with `AES256` enables
`node_managed` encryption; disabling encryption is REST-only, and KMS or SSE-C headers are rejected.
Note the scope of bucket encryption: turning encryption on does not overwrite prior plaintext uploads,
existing backups, or freed disk blocks; deleting files does not scrub blocks; job scratch folders and
logs created outside encrypted buckets remain unencrypted; and plaintext content hashes remain stored
for deduplication.

On cross-node copies, encrypted targets seal incoming bytes on arrival; when both source and target
buckets are encrypted, the source node re-grants files directly without handing over its bucket key.
Locked source buckets pause outgoing sync until unlocked, and unencrypted targets only accept
encrypted copies when a key holder explicitly passes `plaintext: true`.

## Native filesystem mounts (SMB and NFS)

Aruna nodes include built-in SMB 3.1.1 and NFSv4.1 servers so workstations, Linux hosts, and
Kubernetes workers can mount ordinary local buckets, folders, or read-only compute job input views
(`in-<job-id>`) as native directories. Both servers are disabled by default until configured.

| Mode | Use when | Authentication |
| --- | --- | --- |
| SMB over HTTPS tunnel (`ARUNA_VFS_SMB_TUNNEL=enabled`) | Desktop users over the public internet with no VPN and no port `445` | `aruna-cli mount` opens an authenticated WebSocket (`GET /api/v1/data/vfs/smb/tunnel`) over HTTPS (`443`) to a loopback SMB 3.1.1 mount (or Cloud Files on older Windows 10/11) |
| Direct SMB 3.1.1 (`ARUNA_VFS_SMB_LISTEN_ADDR`) | Trusted campus LANs or VPNs without installing `aruna-cli` | Local Aruna S3 access key as username and secret key as password |
| NFSv4.1 over mTLS (`ARUNA_VFS_NFS_LISTEN_ADDR`) | Linux servers, HPC login/compute nodes, Kubernetes CSI | Host Ed25519 certificate (mTLS) plus source IP CIDR allowlist; `AUTH_SYS` UID/GID values are ignored |

### How writes and permissions work

Open writes stream into `ARUNA_VFS_STAGE_DIR` (`<DATABASE_DIR>/vfs-stage`, bounded by
`ARUNA_VFS_NODE_STAGE_BYTES` defaulting to 4 GiB and `ARUNA_VFS_GROUP_STAGE_BYTES` defaulting to 1
GiB) and publish as normal object versions once the last writer closes the file. Keep
`ARUNA_VFS_STAGE_DIR` on persistent local disk rather than `tmpfs`: if publishing fails because of a
full group quota, the node retries in the background. After a permission change while open it does
not retry: it keeps the staged checkpoint for `ARUNA_VFS_STAGE_RETENTION_SECS` (default 7 days; stale
tombstones `ARUNA_VFS_TOMBSTONE_RETENTION_SECS`, default 24 hours), and a bucket admin can publish it
with `POST /api/v1/data/buckets/{bucket}/nfs/stages/{stage_id}/publish`.

Permissions are checked live against the S3 key, user account, group roles, and bucket lock state, so
revoking an S3 key or locking a `vault_locked` bucket cuts off active mounts immediately.

### Enabling mounts on the node

Add only the modes you want to `aruna.env`:

```dotenv
# SMB over authenticated HTTPS WebSocket (safe for public users without opening port 445)
ARUNA_VFS_SMB_TUNNEL=enabled

# Direct SMB 3.1.1 (campus LAN or VPN only)
# ARUNA_VFS_SMB_LISTEN_ADDR=0.0.0.0:445

# NFSv4.1 over TLS (LAN, VPN, or cluster only; certificate and key required on non-loopback)
ARUNA_VFS_NFS_LISTEN_ADDR=0.0.0.0:2049
ARUNA_VFS_NFS_CERTIFICATE_PATH=/tls/nfs-fullchain.pem
ARUNA_VFS_NFS_KEY_PATH=/tls/nfs-privkey.pem

ARUNA_VFS_STAGE_DIR=/vfs-stage
ARUNA_VFS_NODE_STAGE_BYTES=17179869184
ARUNA_VFS_GROUP_STAGE_BYTES=4294967296
ARUNA_VFS_STAGE_RETENTION_SECS=604800
ARUNA_VFS_TOMBSTONE_RETENTION_SECS=86400
ARUNA_VFS_NFS_LEASE_SECS=90
ARUNA_VFS_PEER_CONNECTIONS=16
ARUNA_VFS_PRINCIPAL_OPERATIONS=1024
```

In `compose.yaml`, publish `445:445` and/or `2049:2049` only on private interfaces and mount
`/srv/aruna/vfs-stage:/vfs-stage` when `ARUNA_VFS_STAGE_DIR` lives outside `/data`.

> [!WARNING]
> Never expose port `445` or `2049` to the open internet. Always keep direct SMB and NFS behind
> campus firewalls or a VPN, and use `ARUNA_VFS_SMB_TUNNEL=enabled` over HTTPS `443` for offsite
> users. (`ARUNA_VFS_NFS_LOOPBACK_CLEARTEXT=enabled` is accepted only on `127.0.0.1` and `::1` for
> local development.)

### Client setup

For offsite workstations using `aruna-cli mount`:

```bash
aruna-cli mount my-bucket
aruna-cli mount my-bucket ~/Aruna/my-bucket --read-only
aruna-cli mount my-bucket Z: --driver smb                       # Windows 11 24H2+
aruna-cli mount my-bucket C:\Users\me\Aruna\my-bucket --driver cloud-files
```

When `--access-key` and `--secret-key` are omitted, `aruna-cli` opens an ephemeral S3 session and
revokes it on exit.

For direct SMB on a LAN or VPN, connect to `smb://<node-host>/<bucket>` (macOS),
`\\<node-host>\<bucket>` (Windows), or `mount -t cifs //<node-host>/<bucket> /mnt/aruna -o vers=3.1.1,seal,username=<access-key>,password=<secret-key>`
on Linux. Job inputs are exposed read-only under `in-<job-id>`.

NFSv4.1 hosts, mounts, and stage recovery routes:

| Task | Route / command |
| --- | --- |
| Enroll, inspect, rotate, or revoke client host | `POST /data/nfs/hosts`, `GET /data/nfs/hosts`, `GET\|PUT\|DELETE /data/nfs/hosts/{host_id}` |
| Create, list, or revoke mount binding (`host_id`, `access_key`, `group_id`, `bucket`+`prefix` or `job_id`) | `POST /data/nfs/mounts`, `GET /data/nfs/mounts`, `GET\|DELETE /data/nfs/mounts/{mount_id}` |
| Mount on Linux client | `mount -t nfs4 -o vers=4.1,xprtsec=mtls <node-host>:/m/<mount_id> /mnt/aruna` |
| List, publish, or discard retained stages | `GET /data/buckets/{bucket}/nfs/stages`, `POST .../stages/{stage_id}/publish`, `DELETE .../stages/{stage_id}` |

For Kubernetes CSI compute mounts (`ARUNA_COMPUTE_EXECUTOR=kubernetes`), set
`ARUNA_COMPUTE_K8S_SHARE_HOST`, `ARUNA_COMPUTE_K8S_SHARE_DRIVER` (`smb` or `nfs`),
`ARUNA_COMPUTE_K8S_SHARE_INPUTS=true`, `ARUNA_COMPUTE_K8S_SHARE_SESSIONS=true`, and (for NFS)
`ARUNA_COMPUTE_K8S_NFS_HOST_ID`.

## Monitoring and logs

Port `3002` (loopback only, unauthenticated) exposes three HTTP endpoints:

- `GET /healthz` (`/health`) for container liveness, see [Failing health check](#failing-health-check)
- `GET /readyz` (`/ready`), returning `200` once storage, network, and listeners are ready
- `GET /metrics` for Prometheus scraping

### Failing health check

`/healthz` answers `503` only for a storage fault that lasts until the node restarts. The body names
the fault:

| Body | Meaning |
| --- | --- |
| `storage refuses writes after a failed flush or sync; restart the node` | The database could not write and refuses every later write. |
| `storage refuses writes since the disk is full; free some space, then restart the node` | The same, because the disk was full. |
| `storage worker stuck in one call for <n> s; restart the node` | One database call has not returned for 10 minutes, for example because the disk hangs or because a failed flush blocks every write behind it. |
| `storage worker dead` | The storage thread ended; the node can neither read nor write. |

A node that refuses writes keeps running and keeps serving reads, and it never ends itself for one of
these faults. A slow disk alone does not fail the check, and `/readyz` fails earlier than `/healthz`.

To recover, repair the cause first: free or add disk space, or replace the failing disk. Freeing
space alone is not enough, because the database accepts writes again only after a restart. Then
restart the node. An orchestrator that uses `/healthz` as its liveness check, such as a Kubernetes
`livenessProbe`, restarts the node by itself. While the disk is still full, the restarted node fails
again or does not start. To keep reads available until the disk is repaired, use no liveness check
on `/healthz` and restart the node yourself.

### Metrics

The SMB and NFS servers and the peer transport add these metric families. Every label value comes
from a fixed set, never from a user, share, path, host or peer id. The status `retry_later` marks an
answer that asks the client to try again, such as a principal over its work limit, so
`server_error` holds real faults only.

| Family | Type | Labels | Counts |
| --- | --- | --- | --- |
| `aruna_smb_requests_total` | counter | `command`, `status` | SMB requests that reached dispatch; `status` is `success`, `client_error`, `access_denied`, `server_error`, `retry_later` or `cancelled` |
| `aruna_smb_request_duration_seconds` | histogram | `command` | Time from an SMB request to its answer |
| `aruna_smb_sessions_total` | counter | `outcome` | Session setups: `opened`, or refused as `bad_credentials`, `invalid_request`, `unsupported`, `unknown_session`, `retry_later`, `server_error` or `closed` (mostly the handshake rate limit) |
| `aruna_smb_connections` | gauge | none | Open SMB connections over TCP and the tunnel |
| `aruna_nfs_operations_total` | counter | `operation`, `status` | NFS operations by their RFC 8881 name; `status` as for SMB but without `cancelled` |
| `aruna_nfs_compound_duration_seconds` | histogram | none | Time to run one COMPOUND |
| `aruna_nfs_sessions_total` | counter | `outcome` | CREATE_SESSION results: `created` or `refused` |
| `aruna_nfs_connections` | gauge | none | Open NFS connections, counted from before TLS admission |
| `aruna_peer_inbound_streams_total` | counter | `protocol`, `outcome` | Inbound peer streams: `admitted`, `refused_budget`, `refused_device`, `refused_untrusted` or `dropped`; a refused connection counts as one stream, and a stream of the node to itself counts as admitted |
| `aruna_peer_handshake_failures_total` | counter | `reason` | Inbound connections lost before their protocol was known: `limit`, `error`, `timeout` or `unknown_protocol` |
| `aruna_peer_inbound_connected` | gauge | `kind` | Peers with an open inbound connection: `infrastructure` or `device` |

The applet gateway (`aruna applet-gateway`) runs apart from the node and keeps its own metrics. Set
`ARUNA_GATEWAY_METRICS` to a loopback address and port, such as `127.0.0.1:8091`, and the gateway
serves `GET /metrics` there without authentication; any other address fails its start. The public
applet listener never serves it. The gateway counts each applet request once, `/_edge/` routes
excluded, and times it until its response headers are ready.

| Family | Type | Labels | Counts |
| --- | --- | --- | --- |
| `aruna_gateway_requests_total` | counter | `status`, `outcome` | Applet requests; `status` is the class `1xx` to `5xx`, and `outcome` is `served`, `unknown_host` (no valid host, or no applet serves it), `refused` (a service worker script) or `unavailable` (no node answered) |
| `aruna_gateway_request_duration_seconds` | histogram | `outcome` | Time from an applet request to its response headers |

Example Prometheus scrape and alert rules are in [`scripts/observability/prometheus.yml`](../scripts/observability/prometheus.yml)
and [`scripts/observability/alerts.yml`](../scripts/observability/alerts.yml). `ArunaNodeDown`
expects the scrape job name `aruna` from `prometheus.yml`. Two alerts have severity `critical`
because the node cannot serve: `ArunaNodeDown` and `ArunaStorageWorkerDown`. All other alerts are
`warning`. The thresholds are conservative defaults. Tune them to your traffic and test a change
with `promtool test rules scripts/observability/alerts.test.yml`. Panel names refer to the Grafana
dashboard in
[`aruna-observability.json`](../scripts/observability/grafana/dashboards/aruna-observability.json).

| Alert | Meaning | Check first |
| --- | --- | --- |
| `ArunaNodeDown` | Prometheus has not scraped the node for 5 minutes. | Container state, node log, port `3002` |
| `ArunaStartupStalled` | The node has not finished startup after 15 minutes. | Startup lines in the log, `GET /readyz` |
| `ArunaNodeRestarting` | The node restarted more than 3 times in 30 minutes. | Node log before each start, exit reason of the container |
| `ArunaNodeNotReady` | The node finished startup, but one `/readyz` check (label `check`) failed for 5 minutes. | `GET /readyz` and `GET /healthz`, storage errors in the log; if `/healthz` fails, repair the disk and restart the node |
| `ArunaStorageWorkerDown` | The storage worker stopped: no reads, no writes, `/healthz` fails. | Storage error in the log, then restart the node |
| `ArunaStorageErrors` | More than 1% of storage requests failed for 10 minutes, conflicts not counted, at more than 2 requests per second. | Free disk space, disk health, storage errors in the log; after `Storage refuses writes`, restart the node once the disk works |
| `ArunaFreeSpaceLow` | The volume that holds the database or the blob content (label `volume`) had less than 10% free space for 15 minutes. | Free space or grow the volume; a node that already ran out of space also needs a restart |
| `ArunaRecoveryStalled` | Remote recovery is not converged and made no progress for 10 minutes. | Peer reachability, `startup.recovery.degraded` events; do not restart only because peers are down |
| `ArunaRecoveryStopped` | The recovery driver stopped on an error or panic and runs again only after a restart. | The `startup.recovery.degraded` event; restart once its cause is fixed |
| `ArunaOutboxCapped` | A durable queue reached its depth scan ceiling, so its depth is a lower bound. | Peer reachability, `pipeline.drain.summary` events; panel "Document Sync Outbox Depth Capped". Never delete the outbox |
| `ArunaOutboxOld` | A durable queue holds records older than 15 minutes. | Peer reachability, `pipeline.drain.summary` events; panel "Document Sync Outbox Oldest Age". In the queue `admin_waiting_events` a change of rights, of a group or of a user waits for an event it names; `aruna-doctor report` lists it. If the node it names is lost for good, make the change again on another node; the node that made it would name the same event again |
| `ArunaDeliveryOld` | Another node has not confirmed events of this node for 15 minutes, so documents have fewer copies than wanted. | That every node of the realm runs and is reachable; `aruna_queue_depth{queue="document_sync_delivery"}` counts the pairs of a node and a topic that wait |
| `ArunaQueueProbeDown` | The queue depth probe fails, so the backlog alerts are blind. | Storage worker, ops listener; panel "Document Sync Outbox Probe" |
| `ArunaQueueProbeStale` | The queue probe reports success but has not refreshed for 10 minutes. | Queue lag sampler in the log; restart the node if it stopped |
| `ArunaDeadLettersGrowing` | The number of materialization jobs parked after repeated failures rose in the last 2 hours and in the 2 hours before, for an hour. One stuck job does not fire it. | Materialization errors in the log |
| `ArunaServerErrors` | More than 5% of requests on one interface got a 5xx other than 503 for 10 minutes. | Panel "Responses by Interface and Code", request errors in the log |
| `ArunaS3ReadsSlow` | The 95th percentile of S3 list, head and get requests stayed above 2.5 seconds for 15 minutes. | Panel "p95 Latency by Interface and Operation", storage errors, peer reachability |
| `ArunaSmbServerErrors` | More than 5% of SMB requests ended in an internal error or a full disk for 10 minutes, at more than 0.1 requests per second. | Free space, storage errors, SMB lines in the log |
| `ArunaNfsServerErrors` | More than 5% of NFS COMPOUND requests ended in a server fault, an I/O error or a full volume for 10 minutes, at more than 0.1 per second. | Free space, storage errors, NFS lines in the log |
| `ArunaSmbLogonFailures` | More than 0.2 SMB session setups per second failed on bad credentials or were closed, mostly by the handshake rate limit, for 10 minutes. | SMB lines in the log; a client that guesses or retries a stale password |
| `ArunaSmbRequestsSlow` | The 99th percentile of SMB read, write or create requests (label `command`) stayed above 5 seconds for 15 minutes. | Storage errors, free space, peer reachability |
| `ArunaNfsRequestsSlow` | The 99th percentile of NFS COMPOUND requests stayed above 5 seconds for 15 minutes. | Storage errors, free space, peer reachability |
| `ArunaNfsSessionsRefused` | More than 0.1 NFS CREATE_SESSION requests per second were refused for 15 minutes. | NFS lines in the log, mount options of the client |
| `ArunaPeerUntrusted` | More than 0.2 inbound peer streams per second were refused for 15 minutes, because the peer is no admitted realm member or its kind may not use the protocol. | The peer in the node log; a node removed from the realm may still run |
| `ArunaDeviceRefused` | More than 1 inbound stream per second from user devices over their realm limit was refused for 30 minutes. | The device in the node log and its client |
| `ArunaPeerHandshakeLimit` | Inbound peer connections found all handshake slots taken in every 5-minute window for 10 minutes. | Node load; a peer that keeps dialing in the log |
| `ArunaPeerHandshakeTimeouts` | More than 0.5 inbound peer handshakes per second timed out for 10 minutes. | Node load, network path to the peers, peer lines in the log |

`ArunaNodeRestarting` counts only starts that Prometheus scraped, so a node that stops before its
first scrape is caught by `ArunaNodeDown` instead. Every 10 seconds the node asks the file system
that holds `DATABASE_DIR` and the one that holds `CONTENT_DIR` for their space, network mounts and
links included. A path whose space cannot be read has no series, so `ArunaFreeSpaceLow` stays
silent for it. `CRAQLE_STORAGE_PATH` and `SPOOL_PATH` may lie on other volumes, and `CONTENT_DIR` is reported even when blobs live in another backend; watch those volumes
with a host exporter.

One fault can raise several alerts. Stuck storage fails the `storage` and `sync` readiness checks
and the probe of every queue, and two data paths on one volume fire `ArunaFreeSpaceLow` twice.
Group alerts by `instance` in Alertmanager.

No shipped rule reads `refused_budget`, because a full stream queue in a burst is normal
back-pressure, or `aruna_peer_inbound_connected`, because a single node has no peers. In a realm
with several nodes, add a rule for `aruna_peer_inbound_connected{kind="infrastructure"}` at 0 while
`aruna_node_started` is 1. Outbound peer connections, certificate expiry and quotas have
no metric. Watch them through your container platform or a host exporter.

Set `LOG_FORMAT=json`
and `RUST_LOG` (`error` by default, with Aruna crates at `debug` or `info`) for log shippers, and
`OTEL_EXPORTER_OTLP_ENDPOINT` for OpenTelemetry traces. Run `/run/aruna-doctor info` (pass `--token` or `ARUNA_TOKEN` to inspect realm
topology) on a live node, or `/run/aruna-doctor report --database-path /data` when stopped.

## Compute, workflows, and multi-node realms

### Compute executors, workflows, and realm features

Leave `ARUNA_COMPUTE_EXECUTOR=none` until compute infrastructure is ready, then pick `docker`,
`apptainer`, `kubernetes`, or `slurm` (which requires a binary built with the `slurm` feature). Under
`docker`, mount the host Docker socket, confirm `ARUNA_COMPUTE_DOCKER_SESSION_SUBNET`
(`172.30.255.0/24`) does not overlap local networks, and set `ARUNA_COMPUTE_S3_URL` if job
containers reach S3 on an internal address. Under `apptainer`, a job keeps the newest 64 MiB of
its output and the newest 64 MiB of its error output; older text is dropped while the job goes on.
On a file system that cannot free the beginning of a file, such a job is stopped with
`log limit exceeded`.

Workflow execution requires both an active compute executor and `ARUNA_WORKFLOW_COORDINATOR_IMAGE`
pointing to the matching `ghcr.io/arunaengine/aruna-coordinator:v<version>` image (or
`ARUNA_WORKFLOW_COORDINATOR_BIN` in local development). When the `docker` backend runs the
coordinator image, the coordinator's working folder `/tmp`, which also holds the task outputs it
downloads, is a memory-backed tmpfs sized by `ARUNA_WORKFLOW_DISK_BYTES` (4 GiB by default) that
counts against `ARUNA_WORKFLOW_MEMORY_BYTES` (2 GiB by default). Raise the memory for workflows
with large outputs, and both values when the outputs do not fit the folder.
`ARUNA_WORKFLOW_WALLTIME` limits one coordinator attempt, in seconds (86400, one day, by default).
The next attempt goes on where the last one stopped. A run that finishes no step and delivers no
output ends without a result after five attempts; an attempt that got further leaves four more after
it. Raise the value when one step takes days.

Realm admins enable or disable portal and node features in the portal or via
`PUT /api/v1/system/realm/features` (applets and automations are disabled by default; automations
require workflows). Node operators can hard-disable features per node with `ARUNA_DISABLED_FEATURES`.

### Adding nodes to a realm

1. Mint a one-time server onboarding secret as a realm admin in the portal or via the API.
2. On the new node with an empty `DATABASE_DIR`, set `ONBOARDING_SECRET=<secret>` plus optional
   `ARUNA_NODE_LOCATION`, `ARUNA_NODE_WEIGHT`, and `ARUNA_NODE_LABELS` (`k=v,...`) before boot.
   The realm keeps the location and labels of the first try, also when the join is repeated. An
   administrator changes them later in the placement settings of the realm.
3. Start the node, wait for sync to complete, and remove `ONBOARDING_SECRET` from `aruna.env` once
   it has joined.

## Applet hosting

Applet hosting is disabled when `APPLETS_DOMAIN` is unset. When enabled, each applet loads from its
own origin (`https://<slug>.<APPLETS_DOMAIN>`) served by `aruna applet-gateway`, which
calls the node's `/api/v1/edge/v1/*` routes using a shared edge secret.

### Use a separate registered domain

Host applets on a different registered domain from your portal, API, S3, and OIDC provider (just as
GitHub separates `github.io` from `github.com`): if your node runs under `example.org`, set
`APPLETS_DOMAIN=apps.example.net`. Because browsers scope cookies and `SameSite` by registered
domain, sharing a parent domain would let applet scripts interfere with portal or IdP sessions.
Startup fails if `APPLETS_DOMAIN` shares its last two DNS labels with `APPLETS_PORTAL_ORIGIN`,
`PORTAL_PUBLIC_URL`, `API_PUBLIC_URL`, `S3_PUBLIC_URL`, `S3_HOST`, or any configured OIDC host.

If `APPLETS_CUSTOM_DOMAINS=true`, custom domains must have at least three DNS labels, sit outside
`APPLETS_DOMAIN`, pass `_aruna-verify.<host>` TXT and IP verification, and not share a registered
domain with node or IdP hosts.

### Configuration and proxy rules

Node (`aruna.env`):

```dotenv
APPLETS_DOMAIN=apps.example.net
APPLETS_EDGE_KEY_SHA256=<64-hex-sha256-of-APPLETS_EDGE_KEY>
APPLETS_PORTAL_ORIGIN=https://rdm.example.org
APPLETS_CUSTOM_DOMAINS=false
APPLETS_GUESTS=false
APPLETS_EMBEDDING=false
APPLETS_MAX_ORIGINS=8
```

Gateway (`aruna applet-gateway`):

```dotenv
APPLETS_EDGE_KEY=<random-shared-secret>
ARUNA_GATEWAY_UPSTREAMS=http://aruna:3000
ARUNA_GATEWAY_LISTEN=0.0.0.0:8090
# When a reverse proxy terminates TLS in front of the gateway:
ARUNA_GATEWAY_TRUSTED_PROXY=172.18.0.2
```

Each comma-separated entry in `ARUNA_GATEWAY_UPSTREAMS` accepts either a bare node origin such as
`http://aruna:3000` (which appends `/api/v1` automatically) or an explicit path used as written;
entries containing queries or fragments fail startup.

Terminate TLS for `*.<APPLETS_DOMAIN>` at your reverse proxy and forward requests to
`aruna applet-gateway` with the original `Host` header. For Caddy `on_demand_tls` with custom
domains, point the ask check
at `http://<gateway>:8090/_edge/tls-check`. Block `/_edge/*` from external traffic on your public
ingress so `/_edge/health` and `/_edge/tls-check` stay internal. When `APPLETS_DOMAIN` is set, the
node automatically extends the portal's `frame-src` CSP to allow `blob: https://*.<APPLETS_DOMAIN>`
in builder previews.

## Realm registry and trust between nodes

### Realm registry

Public realms register themselves in `https://registry.aruna-engine.org` every 6 hours unless opted
out. The signed payloads carry what the federation settings of the realm hold: its ID, name and
description, the addresses of its API and portal, and the contact address and login providers chosen
there. The number of configured nodes goes with them, and the numbers of datasets and groups if the
node knows them. After a successful registration the number and total size of the objects may follow;
objects of nodes that do not report can be missing. All these numbers count what is private too, but
name none of it.

When a realm is created, or its management node with the lowest ID starts again, with no federation
settings yet and public HTTPS URLs, registration enables automatically (plain HTTP, loopback/private
addresses and local `just` clusters are skipped). To keep a deployment private, set `FEDERATION_REGISTRY_URL=` (empty) on every
management node before its first start and leave it there, or name your own registry. The realm does
not remember an empty setting: a management node that starts later without it can register the realm.
Later, realm admins can update or withdraw registration via
`PUT /api/v1/system/realm/federation`: disabling registration sends up to three withdrawal notices,
and clearing the registry URL lets the entry expire after 72 hours.

### Trust between nodes

When nodes read, copy, or forward requests for users, the receiving node always enforces local
authorization:

| Sender | What it can do |
| --- | --- |
| Infrastructure nodes | May assert which user a read, copy, or forwarded request acts for; the receiving node independently checks that user's permissions and path restrictions. |
| User devices | May act only for their configured owner node identity. Devices never push copies to other nodes and never learn where other replicas live. |
| Forwarded bearer tokens | Any configured node (including a device) may forward a user's valid bearer token (for example during search or metadata fan-out). The receiver validates the token directly. |
| DRS download tickets | A node that redirects a DRS download to the node holding the bytes signs a single-use ticket for the caller, valid for a few seconds. The receiver checks the signature, the token's revocation, and that user's permissions. |

> [!WARNING]
> Because a configured infrastructure node can assert requests for any user in its realm, protect
> node keys in `DATABASE_DIR` with the same care as realm admin credentials.

Reference updates remain tied to the original sending node and source, requests from unknown nodes
or foreign realms are rejected before data reads, and users from federated realms only hold roles
explicitly granted to them locally.

Deactivating a user (`PUT /api/v1/access/users/{id}/status`) or revoking all of a user's tokens
(`DELETE /api/v1/access/users/{id}/tokens`) also removes every device of that user from the realm
and retires the enrollment secrets those devices redeemed. When the user owns devices, the caller
also needs WRITE on `/{realm}/admin/onboarding`, and a management node removes them. Reactivating
the account does not bring the devices back: the user must enroll each device again.

Deactivating a user also stops their unfinished jobs, workflow runs and syncs, on each node by itself
and within some minutes. Reactivating the account starts none of them again: the user starts jobs and
runs anew and resumes each sync.

## Launch checklist

Verify before inviting users:

- [ ] `compose.yaml` pins a specific release tag (not floating `v3`).
- [ ] NTP is active (`chrony` or `systemd-timesyncd`).
- [ ] `ARUNA_FJALL_PERSIST_MODE=sync_all` and `ARUNA_FJALL_CACHE_MIB` are set.
- [ ] DNS records and TLS certificates cover the portal, API, and S3 (plus `*.s3.*` if using
      virtual-hosted S3), with renewal wired to `SIGHUP` (Option A) or your reverse proxy (Option B).
- [ ] Firewall allows `443/tcp` (and optional `80/tcp`) plus `3001/udp`; `3002/tcp` stays loopback-only
      and `3000`/`1337`/`3003` are not exposed publicly if using Option A or behind a local proxy.
- [ ] If SMB (`445/tcp`) or NFS (`2049/tcp`) is enabled, ports are firewalled to trusted networks or
      VPN, NFS TLS certificates exist, and `ARUNA_VFS_STAGE_DIR` sits on persistent local disk.
- [ ] OIDC client is public, uses PKCE `S256`, sets matching `aud`, and lists portal plus optional
      `aruna://auth/callback` redirect URIs.
- [ ] `FEDERATION_REGISTRY_URL` is empty on every management node if keeping a private or pilot
      deployment unlisted.
- [ ] If you added a `backends.toml` to a node that already stored files, its local backend is still
      named `default`, and `aruna-doctor explore locations` lists no files.
- [ ] The first realm admin has signed in and verified portal login plus an S3 upload/download.
- [ ] `aruna-doctor backup`, `CONTENT_DIR` backups, and config backups run on schedule and a test
      restore has succeeded.
- [ ] Optional image check: `bash scripts/alpha_check.sh --image <your pinned image>`.
