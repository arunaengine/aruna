<!-- Operations guide: configuration, backups, storage, encryption, registry and node trust. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Operations guide

This guide covers day-to-day administration for node operators and for group admins managing
storage.

- For a quick local run, start with the [README](../README.md).
- For an initial server deployment, follow the [production deployment guide](deployment.md):
  release tags, DNS, firewall ports, Docker Compose, OIDC, backups, and upgrades.

## Configuration

### Settings and data

- **Environment variables.** The node reads settings from environment variables and a `.env` file
  in its working directory (`/run/.env` inside the container image). Process environment variables
  take precedence over the file. [`.env.example`](../.env.example) lists every variable and its
  default.
- **Data folder.** Everything under `DATABASE_DIR` is node state: the main database, metadata,
  document sync, Git repositories, node identity, and (by default) stored files (`blobstore`). One
  volume at `DATABASE_DIR` holds all of it unless you point `CONTENT_DIR` or `BLOB_BACKENDS_PATH`
  elsewhere.
- **Keys.** The node generates its realm and node keys automatically on first start and keeps them
  in the data folder, so nothing needs to be generated ahead of time. The tracked `.env` in this
  repository contains published demo keys, and the node refuses to start while they are set.

### Ports

| Port | Serves |
| --- | --- |
| `3000` | REST API and Swagger UI |
| `1337` | S3 |
| `3001` (UDP) | Peer-to-peer connections between nodes |
| `3002` | Health and metrics (**unauthenticated**; bind to loopback only) |
| `3003` | Web portal |
| `ARUNA_VFS_SMB_LISTEN_ADDR` (typically `445`) | Optional SMB file shares |
| `ARUNA_VFS_NFS_LISTEN_ADDR` (typically `2049`) | Optional NFS file shares |

- Inside a container, bind `0.0.0.0` on every port you publish.
- With [native HTTPS](#native-https), a single TLS port serves REST, S3, and the portal.

### Addresses and sign-in

- **Public addresses.** Set `API_PUBLIC_URL`, `S3_PUBLIC_URL`, and (when serving the portal)
  `PORTAL_PUBLIC_URL` to the addresses clients use. Set `TRUSTED_PROXIES` when a reverse proxy adds
  `x-forwarded-*` headers.
- **Sign-in.** The portal requires at least one OIDC provider: list provider IDs in
  `OIDC_PROVIDER_IDS`, then set `OIDC_<ID>_ISSUER`, `OIDC_<ID>_AUDIENCE`, and
  `OIDC_<ID>_DISCOVERY_URL` for each ID.

### Portal

- **Embedded portal.** The image includes the portal only when the built
  [website](https://github.com/arunaengine/website) is staged in `.portal-embed` before the build.
- **Downloaded portal.** Alternatively, set `PORTAL_MODE=artifact` and `PORTAL_ARTIFACT_URL` so
  the node downloads a portal release archive at startup.
- **Required settings.** An enabled portal requires `PORTAL_SOCKET_ADDRESS`, `API_PUBLIC_URL`, and
  the portal origin in `CORS_ALLOWED_ORIGINS`.
- **Landing page.** Set `PORTAL_LANDING=disabled` to open the app directly at `/` instead of
  showing the landing page (the default is `enabled`).

`PORTAL_LANDING` and `PORTAL_LEGAL` take effect only with `PORTAL_MODE=artifact` and are ignored
otherwise.

### Legal pages

`PORTAL_LEGAL` configures the deployment's imprint, privacy, and terms links as a single JSON list
in display order. When unset, the portal shows no legal links.

- Each entry sets a `label` and exactly one of `url` (an `https://` page) or `file` (a UTF-8
  Markdown file on the node).
- The node reads each file at startup and sends its contents when the portal loads. Keep files to a
  few KiB and restart the node after editing them.
- Startup fails with an error naming `PORTAL_LEGAL` on invalid JSON, an empty label, a missing,
  unreadable, or non-UTF-8 file, a plain `http` URL, or an entry that sets both or neither source.

Link to legal pages your institution already publishes:

```
PORTAL_LEGAL='[{"label":"Imprint","url":"https://example.org/imprint"},
  {"label":"Privacy","url":"https://example.org/privacy"}]'
```

Or serve your own Markdown texts inside the portal:

```
PORTAL_LEGAL='[{"label":"Imprint","file":"/srv/aruna/legal/imprint.md"},
  {"label":"Privacy","file":"/srv/aruna/legal/privacy.md"},
  {"label":"Terms of service","file":"/srv/aruna/legal/terms.md"}]'
```

You can mix both kinds in the same list.

### Optional features

- **Compute.** `ARUNA_COMPUTE_EXECUTOR` defaults to `none`. The `docker` executor requires the
  host Docker socket and an S3 address reachable from job containers.
- **Native mounts.** Built-in SMB 3.1.1 and NFSv4.1 servers stay disabled while
  `ARUNA_VFS_SMB_LISTEN_ADDR`, `ARUNA_VFS_SMB_TUNNEL`, and `ARUNA_VFS_NFS_LISTEN_ADDR` are unset
  or disabled. See
  [Native filesystem mounts (SMB and NFS)](#native-filesystem-mounts-smb-and-nfs) and the
  [production deployment guide](deployment.md#native-filesystem-mounts-smb-and-nfs).
- **Applets.** Disabled while `APPLETS_DOMAIN` is unset. See
  [Applet hosting](deployment.md#applet-hosting).
  - Give applets a dedicated registered domain, separate from your portal, API, S3, and OIDC
    hosts. The node refuses to start if they share a registered domain.
  - Set `APPLETS_EDGE_KEY_SHA256` and `APPLETS_PORTAL_ORIGIN`.
  - Keep the gateway's `/_edge/*` routes off your public ingress.

## Native HTTPS

A node can terminate HTTPS itself, removing the need for a separate reverse proxy in Docker or
Compose deployments. Plain HTTP behind an existing ingress remains the default.

### Turn it on

- Set `HTTPS_SOCKET_ADDRESS`, `HTTPS_CERTIFICATE_PATH`, and `HTTPS_KEY_PATH`.
- Place the leaf certificate first in the certificate file, followed by its intermediates. Put one
  private key in the key file.
- When `HTTPS_SOCKET_ADDRESS` is unset, keep all other HTTPS settings unset too.

### Hostnames

A single HTTPS port serves three virtual hosts:

| Host of | Serves |
| --- | --- |
| `API_PUBLIC_URL` | REST and MCP |
| `S3_PUBLIC_URL` | S3, including bucket subdomains |
| `PORTAL_PUBLIC_URL` | The portal |

- Each URL must be an `https` origin with a domain name and no path, query, or userinfo (an
  explicit port is allowed).
- `S3_HOST` must match the hostname in `S3_PUBLIC_URL`.
- When the portal is enabled, include the portal origin in `CORS_ALLOWED_ORIGINS`.
- **Domain names only.** Clients connecting by IP address send no SNI server name and are refused.
  Keep health checks pointed at the private port `3002`.

### Certificates

- **Startup checks.** The node refuses to start if the key does not match, the certificate chain is
  incomplete or expired, or any configured hostname is missing from the certificate.
- **Trust.** Chains are verified against the public root certificates bundled with Aruna. For a
  private CA or self-signed certificate, supply it via `HTTPS_CA_PATH`.
- **Renewal.** The node checks certificate files once per hour and immediately on `SIGHUP`. Send
  `SIGHUP` from your renewal hook (for example certbot's `--deploy-hook`).
- **Failed renewal.** A renewed pair replaces the active one only after passing every check;
  otherwise the active pair remains in service and the node logs the reason.
- **Atomic files.** Replace certificate files atomically by writing a temporary file in the same
  directory and renaming it (as certbot does). Mount the directory instead of single files so the
  container sees renames.
- **S3 buckets as hostnames.** Requests like `bucket.s3.example.org` require a wildcard certificate
  for `*.s3.example.org`. It covers single-label bucket names only; buckets with dots in their
  names must use path-style requests.

### Redirect, sign-in and other ports

- **Redirect.** `REDIRECT_SOCKET_ADDRESS` starts a plain HTTP listener that returns `308` to the
  configured HTTPS origin while preserving path and query. Unknown hosts receive `400`. Configure
  S3 clients directly with the HTTPS endpoint instead of relying on the redirect.
- **Sign-in.** Add the HTTPS portal origin to the redirect URIs and web origins of your OIDC client
  at the identity provider.
- **Other ports.** `SOCKET_ADDRESS`, `S3_ADDRESS`, and `PORTAL_SOCKET_ADDRESS` continue serving
  plain HTTP internally. Do not publish them on the host; job containers can still reach S3 over
  the container network.

### Example

The container can bind unprivileged ports while Docker maps host ports `80` and `443` to them:

```yaml
services:
  aruna:
    image: ghcr.io/arunaengine/aruna:<tag>
    ports:
      - "443:8443"
      - "80:8080"
      - "3001:3001/udp"
      - "127.0.0.1:3002:3002"
    volumes:
      - aruna-data:/data
      - ./tls:/tls:ro
    environment:
      HTTPS_SOCKET_ADDRESS: 0.0.0.0:8443
      HTTPS_CERTIFICATE_PATH: /tls/fullchain.pem
      HTTPS_KEY_PATH: /tls/privkey.pem
      REDIRECT_SOCKET_ADDRESS: 0.0.0.0:8080
      API_PUBLIC_URL: https://api.example.org
      S3_PUBLIC_URL: https://s3.example.org
      S3_HOST: s3.example.org
      PORTAL_PUBLIC_URL: https://portal.example.org
      CORS_ALLOWED_ORIGINS: https://portal.example.org
      PORTAL_MODE: artifact
      SOCKET_ADDRESS: 0.0.0.0:3000
      S3_ADDRESS: 0.0.0.0:1337
      PORTAL_SOCKET_ADDRESS: 127.0.0.1:3003
      OPS_SOCKET_ADDRESS: 0.0.0.0:3002
      P2P_SOCKET_ADDRESS: 0.0.0.0:3001
```

## Settings to check

| Setting | What to know |
| --- | --- |
| First start | On an empty data folder, leaving `ONBOARDING_SECRET` unset creates a new realm, while setting it joins an existing realm. Changing the setting later does not move the node; to start over, use a fresh empty data folder. |
| Durability | By default Aruna favors throughput, so the last few writes can be lost on sudden power loss. Set `ARUNA_FJALL_PERSIST_MODE=sync_all` to sync every commit to disk. |
| Database cache | `ARUNA_FJALL_CACHE_MIB` sets the node database block cache (default `256` MiB). Hosts with ample RAM and slower disks read less from disk with a larger cache. |
| Free disk space | Importing a large dataset temporarily requires roughly twice its size. |
| Notebook networks | Notebook sessions run in isolated networks so they can reach only your data. Make sure `ARUNA_COMPUTE_DOCKER_SESSION_SUBNET` does not overlap with other host networks. |
| Git | Authenticate to a dataset's Git repository using an Aruna access token as the password. Pull before pushing, and store large files with Git LFS. See the [native Git guide](../scripts/arc-native/README.md). |

## Backups, restore and upgrades

- **Live backup.** `aruna-doctor backup <data folder> <target file>` creates a consistent snapshot
  of a running node's database.
  - Unix only; refuses to overwrite an existing file.
  - Stored files (`CONTENT_DIR` and external storage backends) are excluded and must be backed up
    separately.
- **Full copy.** To back up everything together, stop the node and copy the entire data folder.
  - That folder holds the node identity key, which protects stored secrets such as access tokens.
  - A node restored without it cannot decrypt those secrets.
- **Restore.** `aruna-doctor restore <backup file> <new folder>` builds a new data folder from a
  backup.
  - The target folder must not exist yet. Start the node with `DATABASE_DIR` pointed at it.
  - On startup, the node checks every bucket; `GET /data/buckets/{bucket}/storage/check` lists
    versions whose backing file is missing.
- **Upgrade.** Stop the node, run `aruna-doctor migrate <data folder>` with the new version, then
  start the new version.
  - Running the migration more than once is safe.
  - Keep the pre-upgrade backup until the new version has run without issues.

## Encrypted buckets

A group admin can enable encryption on a bucket in the portal or via
`PUT /data/buckets/{bucket}/storage/encryption`. All new files uploaded to that bucket are stored
encrypted.

### Modes and key holders

| Mode | Behavior |
| --- | --- |
| `node_managed` | The node retains the bucket key and opens it automatically after a restart, so reads and background jobs work without manual unlocking. |
| `vault_locked` | The node stores no key. A key holder must unlock the bucket in the portal. The key stays in node memory only until the bucket is locked again, a timer expires, or the node restarts. |

- **Key holders.** The bucket creator, group admins, and explicitly granted users each hold a
  sealed copy of the bucket key.
- **Recovery safety.** Keep at least two key holders, or one holder with a recovery key, so losing
  one person's key never locks out the data.

### While a bucket is locked

- Uploads, listings, and object metadata queries keep working.
- Users with an explicit key grant for a folder or file can still read it in the portal while the
  bucket remains locked.
- Plain S3 tools, compute jobs, cross-bucket copies, and storage moves require an unlocked bucket.
  S3 returns `403 AccessDenied` with the header `x-aruna-bucket-locked: true`.

### Token credentials

A key holder can issue an S3 credential that reads chosen buckets even while they are locked:

1. List the target buckets in `encrypted_buckets` when calling `POST /access/credentials`. Each
   bucket must be unlocked at that moment.
2. Save the returned `session_token` right away; it is shown once and the node does not keep it.
3. Configure it as `aws_session_token` alongside the access key and secret (for example in
   `~/.aws/credentials`).

Limits of token credentials:

- The token works in signed request headers only; presigned URLs are not supported.
- It stops working if the credential is revoked, if its creator stops being a key holder, or after
  a key rotation.
- `GET /data/buckets/{bucket}/storage/encryption/tokens` lists the token credentials of a bucket.

### S3 clients

- Encrypted buckets report `AES256` server-side encryption.
- `PutBucketEncryption` with `AES256` enables `node_managed` mode. Turning encryption off is
  possible only through the REST API.
- Other encryption headers (such as KMS or customer-provided keys) are rejected.

### What encryption does not cover

- **Earlier plaintext.** Enabling encryption does not remove earlier plaintext: prior backups, old
  disk blocks, and copies on other systems stay as they were.
- **Deletes.** Deleting a file is not cryptographic erasure.
- **Jobs and notebooks.** Working directories are removed when a job or session finishes. Logs,
  reports, and files written elsewhere by your own code stay unencrypted; only files written to an
  encrypted bucket are encrypted.
- **Content hashes.** For deduplication, the node keeps content hashes of encrypted objects. These
  plaintext fingerprints can reveal when two files have identical content.

### Copies and sync to other nodes

- When the target bucket is encrypted, every incoming copy is sealed to the target bucket's key.
- When both buckets are encrypted, the source node re-grants each encrypted file directly to the
  target bucket's key, so the target never sees the source key.
- While the source bucket is locked, outgoing copies pause and run after the next unlock. Sync
  status reports how many are waiting.
- The target verifies the content of an encrypted copy when its own bucket is next unlocked.
- An unencrypted target bucket accepts copies from an encrypted source only when the request sets
  `plaintext: true` and the requester holds the source bucket's key.

## Your own storage

A group can keep its files in its own S3 storage instead of the node's storage. Register the
endpoint and keys in the group's Storage tab (no bucket name needed there), then add rules:

| Rule | What it does |
| --- | --- |
| **Default rule** | Sends new uploads for all of the group's buckets into one bucket on your storage using Aruna's own layout. Aruna finds or creates the bucket when you save the rule and never reads existing files back from it. A group has at most one default rule. |
| **Linked buckets** | Maps a bucket (or folder) in Aruna to a bucket (or folder) in your storage in both directions. Import runs index files found there, and new uploads are stored there under their own names. Aruna never deletes them. |

- **Back to node storage.** Choosing "Use as default" on Aruna storage routes new uploads back to
  the node. Existing files remain where they are until you move them.
- **No overlaps.** Two linked rules cannot share folders inside the same bucket, and no linked rule
  may use the default rule's bucket. Paths in external storage are capped at 1024 bytes.
- **Moving files.** Moving a bucket copies stored files to whichever backend current rules select,
  then deletes the old copies. A new linked rule can move existing files in that folder
  immediately. Encrypted buckets cannot be moved yet.
- **Broken files.** Running a storage check finds objects whose underlying copy is missing (for
  example after a storage backend was removed) and lists them; cleanup deletes those entries.

API routes:

| Route | Use |
| --- | --- |
| `PUT /data/groups/{group_id}/storage/routing` | Set the default rule |
| `/data/groups/{group_id}/storage/imports` | Linked rules |
| `/data/buckets/{bucket}/storage/move` | Count and move stored files |
| `/data/buckets/{bucket}/storage/check` | Find and delete broken files |

## Referenced files

An import records a file in one of two ways:

- a **snapshot**: Aruna copies the bytes once into its own storage,
- a **reference**: Aruna records where the file lives and reads it from there on demand.

A reference version records what the source reported at import time: size, ETag, timestamp, and
checksums.

- **HEAD requests.** A HEAD against an external storage reference returns the recorded metadata
  without contacting the source. A reference pointing to another Aruna node does contact that node,
  so missing permissions or an unreachable node fails HEAD just like GET.
- **Changed sources.** If a GET on the current version detects that the source file changed, Aruna
  records a new version and serves it. This advances at most 100 times per reference, after which
  reads return `409 ReferenceAdvanceExhausted` and the reference must be written again.
- **Checksum mismatch.** If a file no longer matches its recorded checksums, reads return
  `412 PreconditionFailed`.
- **Older versions.** Reading an older version (`versionId`) whose underlying file changed returns
  `404 NoSuchVersion`, since its bytes were never copied.
- **Ranges** are read from the source with the same checks. When checksum verification is required,
  Aruna reads the full source object first and slices the requested range.
- **Snapshots** are independent of their source, so later source changes or deletions never affect
  them.

Error responses:

| Response | Meaning |
| --- | --- |
| `404 NoSuchKey` | The file is missing (with multiple sources, none of them has it). |
| `403 AccessDenied` | The source refused the read. |
| `503 ServiceUnavailable` | The source is unreachable, failing, or changing mid-read. Retrying may succeed. |

## Local and NFS folders

A node operator can let listed groups import an existing local or NFS folder on the node in place.
Approve the folder in the backends file (`BLOB_BACKENDS_PATH`, which must still define a default
`[backend.<name>]`):

```toml
[import_root.projects]
path = "/mnt/nfs/projects"      # absolute path on this node
groups = ["01JABCDEF0123456789ABCDEFG"]
writable = false                # the default; true lets Aruna write new files here
```

- **Containers.** When the node runs in a container, bind-mount the folder into the container
  first; `path` is the path inside the container.
- **Groups.** Only listed groups see the root.
  - A group lists its roots with `GET /data/groups/{group_id}/storage/import-roots`, which never
    exposes paths.
  - It adds a storage of kind `fs` naming `root` and an optional subfolder beneath it (such as
    `raw/2026/`).
- **Imports only.** An `fs` storage acts only as the source of linked rules; it cannot be the
  default rule or a bucket routing target. A read-only root requires another writable storage for
  new uploads.
- **Safety.** Aruna never follows symlinks below the root and skips special files. A missing folder
  logs a warning at startup instead of blocking boot, so a late mount does not stop the node.
  Setting `[egress] serve_group_backends = false` withdraws these storages too.

NFS requirements:

- Mount NFSv4 with `hard` (avoid `soft`) and keep file locking enabled (avoid `nolock`).
- Export the share from the server with `sync`.
- Aruna writes new files under a temporary name and links or renames them into place, so the share
  must support hard links.
- Scanning a large share hashes every new or changed file once, so schedule runs during quiet
  hours.

## Native filesystem mounts (SMB and NFS)

While [Local and NFS folders](#local-and-nfs-folders) bring an external directory into Aruna,
native mounts work in reverse: the node serves local Aruna buckets, folders, and job workspaces as
standard SMB 3.1.1 or NFSv4.1 shares.

### How edits become objects

- While a client holds a file open for writing, edits go to a local staging file under
  `ARUNA_VFS_STAGE_DIR` (default `<DATABASE_DIR>/vfs-stage`).
- Once the last writer closes the file, the node publishes the staged bytes into the bucket as a
  normal object version.
- `ARUNA_VFS_NODE_STAGE_BYTES` (default 4 GiB) and `ARUNA_VFS_GROUP_STAGE_BYTES` (default 1 GiB)
  cap staging space.

### Live permissions

- Every SMB and NFS operation checks the live S3 access key, user status, group grants, and bucket
  state.
- Revoking an S3 key, removing a user's access, or locking a `vault_locked` encrypted bucket takes
  effect immediately, including on mounts that are already open.
- Only ordinary local buckets on this node are served.

### SMB 3.1.1 (direct and HTTPS tunnel)

- **Direct LAN or VPN.** Clients connect to `//<node-host>/<bucket>` with a local S3 access key as
  username and its secret key as password.
- **HTTPS tunnel.** Set `ARUNA_VFS_SMB_TUNNEL=enabled` for public internet mounts without opening TCP
  port `445`. `aruna-cli mount` opens an authenticated binary WebSocket to
  `GET /api/v1/data/vfs/smb/tunnel` (preflight `HEAD /api/v1/data/vfs/smb/tunnel`) backed by the
  same embedded SMB 3.1.1 server, per-peer connection limits, and live revocation bridge.
- **Windows Cloud Files.** On Windows 10 and Windows 11, `aruna-cli mount --driver cloud-files`
  exposes a native Windows Cloud Files sync root backed directly by S3.
- **Job input views.** Captured job inputs are served read-only at `//<node-host>/in-<job-id>`
  (lowercase job ID).

### NFSv4.1 hosts and mounts

NFS clients authenticate by enrolled host certificate (mTLS) and source IP CIDR. Client UID and
GID values (`AUTH_SYS`) are ignored for identity.

| Task | Route |
| --- | --- |
| Enroll a host | `POST /data/nfs/hosts` |
| List or inspect hosts | `GET /data/nfs/hosts`, `GET /data/nfs/hosts/{host_id}` |
| Rotate a host's certificate fingerprints | `PUT /data/nfs/hosts/{host_id}` |
| Revoke a host | `DELETE /data/nfs/hosts/{host_id}` |
| Bind a bucket, folder or read-only job input view to a host | `POST /data/nfs/mounts` |
| List or inspect bindings | `GET /data/nfs/mounts`, `GET /data/nfs/mounts/{mount_id}` |
| Revoke a mount | `DELETE /data/nfs/mounts/{mount_id}` |

Clients mount `<node-host>:/m/<mount_id>` with `-o vers=4.1,xprtsec=mtls`.

### Quota retries and stage recovery

If a closed file cannot be published right away (for example because a group quota is full or
permissions changed while the file was open), the node keeps the staged checkpoint instead of
dropping the edits.

- Quota-blocked checkpoints are retried automatically in the background.
- Bucket admins can also manage retained stages directly:

| Task | Route |
| --- | --- |
| List retained stages | `GET /data/buckets/{bucket}/nfs/stages` |
| Publish a retained stage | `POST /data/buckets/{bucket}/nfs/stages/{stage_id}/publish` |
| Discard a retained stage | `DELETE /data/buckets/{bucket}/nfs/stages/{stage_id}` |

### Retention and cleanup

- Retained stages expire after `ARUNA_VFS_STAGE_RETENTION_SECS` (default 7 days).
- Stale-handle tombstones expire after `ARUNA_VFS_TOMBSTONE_RETENTION_SECS` (default 24 hours).
- Keep `ARUNA_VFS_STAGE_DIR` on persistent local storage across restarts so crash recovery can
  settle pending writes.

## Realm registry

By default, a public realm lists itself in the global registry at
`https://registry.aruna-engine.org` so portals of other realms can discover it.

- **What it sends.** A registration signed with the realm key, renewed every 6 hours, containing
  only public facts (realm ID, name, description, public API URL, and portal URL) plus three
  aggregate counts (live datasets, groups, and configured nodes). No user accounts, data, or
  metadata are included.
- **Automatic setup.** When a realm has no federation settings yet, a management node creates them
  on startup from `REALM_DESCRIPTION`, `API_PUBLIC_URL`, `PORTAL_PUBLIC_URL`, the default registry
  URL, and registration enabled. Existing settings are never overwritten.
- **Public realms only.** No settings are created if either URL is missing or points to a loopback
  or private address. Local `just` recipes never register.
- **Opting out.** Before first start, set `FEDERATION_REGISTRY_URL` to another registry URL, or
  leave it empty to disable the default.
- **Changing it later.** Once created, a realm admin can update settings with
  `PUT /api/v1/system/realm/federation`. Turning registration off sends up to three withdrawal
  notices; removing the registry URL sends nothing further and the entry expires after 72 hours.

## Trust between nodes

Nodes in a realm read, copy, and forward data on behalf of users. The receiving node always
decides what the sender is allowed to do:

| Sender | What it may do |
| --- | --- |
| **Infrastructure nodes** | A server or management node configured in the realm may specify which user a copy, read, or forwarded request acts for, along with that user's restrictions. The receiving node independently checks that user's permissions and restrictions, so a peer can do no more than the user could. |
| **Devices** | A user node may act for a user only if that user is its configured owner in the realm configuration. Devices never send copies to other nodes and are never told where other copies live. |
| **Bearer tokens** | Any configured realm node (including a user node) may forward a user's valid bearer token, for example for search or graph queries. The receiving node validates the token itself and serves the token's owner regardless of who owns the sending node. |

> [!WARNING]
> A compromised infrastructure node can act as any user in its realm. Protect node keys with the
> same care as realm administrator credentials.

- **Copies stay bound to their source.** A node accepts a reference update only from the node that
  originally sent it, and only for the same source.
- **Unknown nodes and other realms are rejected.** Requests from an unconfigured node, or naming
  another realm, are refused before any data is read.
- **Users of other realms.** Users from another realm are served as themselves with only the roles
  this realm granted.
