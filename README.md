<!-- Project readme: what Aruna is, how to get started as a user or operator, and where the guides are. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

<p align="center">
  <img alt="" src="./img/icon-mark.png" width="240">
  <br>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./img/wordmark-white.png">
    <source media="(prefers-color-scheme: light)" srcset="./img/wordmark.png">
    <img alt="Aruna" src="./img/wordmark.png" width="320">
  </picture>
</p>

<h1 align="center">A FAIR, federated data orchestration engine</h1>

<p align="center">
  <a href="https://www.rust-lang.org/"><img src="https://img.shields.io/badge/built_with-Rust-335DC6?style=flat-square&amp;logo=rust&amp;logoColor=F8FAFC&amp;labelColor=1E293B" alt="Built with Rust"></a>
  <a href="https://github.com/arunaengine/aruna/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/arunaengine/aruna/ci.yml?branch=main&amp;style=flat-square&amp;logo=githubactions&amp;logoColor=F8FAFC&amp;label=CI&amp;labelColor=1E293B" alt="CI"></a>
  <a href="https://codecov.io/gh/arunaengine/aruna"><img src="https://img.shields.io/codecov/c/github/arunaengine/aruna/main?style=flat-square&amp;logo=codecov&amp;logoColor=F8FAFC&amp;label=coverage&amp;labelColor=1E293B" alt="Coverage"></a>
  <a href="LICENSE-APACHE"><img src="https://img.shields.io/badge/license-Apache--2.0-335DC6?style=flat-square&amp;labelColor=1E293B" alt="License: Apache-2.0"></a>
  <a href="LICENSE-MIT"><img src="https://img.shields.io/badge/license-MIT-335DC6?style=flat-square&amp;labelColor=1E293B" alt="License: MIT"></a>
</p>

<p align="center">
  <a href="#features">Features</a> ·
  <a href="#for-users">For users</a> ·
  <a href="#for-operators">For operators</a> ·
  <a href="#concepts">Concepts</a> ·
  <a href="https://v3.aruna-engine.org/app/docs/v1">Portal docs</a> ·
  <a href="https://api.node-1.v3.aruna-engine.org/swagger-ui/">API</a>
</p>

> [!NOTE]
> **Aruna v3 is now in public preview.** [Try it online](https://v3.aruna-engine.org) and share
> feedback in [GitHub issues](https://github.com/arunaengine/aruna/issues). Aruna v2 remains
> available on the [v2 branch](https://github.com/arunaengine/aruna/tree/v2).

Aruna helps research teams store, describe, share, and reuse their data across institutions.

Each organization runs its own node and keeps control over its storage and access rules. Nodes
connect directly to one another, so researchers can discover and work with data across sites
without handing it to a central service.

Aruna is built for research groups, data stewards, institutes, consortia, and computing centers.

## Features

- **Web portal**: browse files, edit datasets, manage access, and follow runs in the browser.
- **S3 interface**: every node speaks [S3](https://docs.aws.amazon.com/AmazonS3/latest/API/Welcome.html),
  so standard S3 tools and workflow engines work without changes.
- **Network folders**: mount buckets, folders, and job workspaces over SMB 3.1.1 (direct LAN or
  VPN, or tunneled over HTTPS via `aruna-cli mount`), Windows Cloud Files (`aruna-cli mount` on
  Windows 10/11), or NFSv4.1 over TLS.
- **RO-Crate datasets**: describe data with [RO-Crate](https://www.researchobject.org/ro-crate/).
  Metadata profiles check that descriptions meet your requirements.
- **Native Git and ARC**: every dataset is also a Git repository in the [ARC](https://arc-rdm.org/)
  layout, with Git LFS for large files.
- **History**: inspect past versions of a dataset, compare changes, and merge drafts.
- **Federated search**: find datasets across all connected nodes, filtered by your access
  permissions.
- **Access control**: manage permissions by user, group, and role. Group admins can view group
  statistics and revoke group tokens.
- **Offline edits**: changes made on disconnected nodes merge automatically when they reconnect.
- **Persistent identifiers**: datasets resolve through `https://w3id.org/aruna/<id>`.
- **Publishing**: publish datasets with a DOI to [Zenodo](https://zenodo.org/) and other
  [InvenioRDM](https://inveniordm.docs.cern.ch/) repositories.
- **Workflows and Studio**: compose workflows in the portal's Studio, or run Nextflow, Snakemake,
  CWL, WDL, Argo, and Galaxy workflows. Every run records its provenance as an RO-Crate.
- **Automations**: trigger workflows, copies, dataset updates, notifications, or approvals when
  data arrives, a run finishes, an applet form is submitted, or a schedule fires, filtered by
  custom conditions.
- **Compute and notebooks**: run analysis containers from the portal or through
  [GA4GH TES](https://www.ga4gh.org/product/task-execution-service-tes/) and
  [WES](https://www.ga4gh.org/product/workflow-execution-service-wes/), and work in Jupyter
  notebooks directly in the portal.
- **AI assistants**: connect assistants through [MCP](https://modelcontextprotocol.io/), acting
  within your permissions.
- **Hosted applets**: publish small web apps for your group, such as upload forms or result
  viewers. Once approved, each applet runs on its own origin.
- **Plugins**: react to events, schedules, and webhooks with WebAssembly plugins written in Rust,
  Python, or JavaScript. See the [plugin guide](plugins/PLUGIN_GUIDE.md).
- **Flexible storage**: use local disks, your own S3 storage, or local and NFS folders imported in
  place.
- **Encrypted buckets**: store new files encrypted while keeping keys with the people you choose.
- **Share links**: share a bucket, folder, or file with a link, an expiry date, and an optional
  password.
- **Notifications**: track changes in the portal, over email, or via webhooks.
- **Verified transfers**: checksums check files on upload and during cross-node copies.
- **Open standards**: [OIDC](https://openid.net/connect/) sign-in,
  [GA4GH DRS](https://www.ga4gh.org/product/data-repository-service-drs/),
  [OAI-PMH](https://www.openarchives.org/pmh/), and SPARQL queries over metadata.
- **Command line client**: copy, sync, search, mount folders, and submit jobs from the terminal.
  See [Command line client](#command-line-client).
- **Desktop app**: sync a local folder with a bucket and run jobs on your computer. See
  [Desktop app](#desktop-app).
- **Single-binary deployment**: run one binary or one container per node, with live backups built
  in.

## Getting started

### For users

#### Try it online

1. Open the [public v3 portal](https://v3.aruna-engine.org).
2. Follow the [portal documentation](https://v3.aruna-engine.org/app/docs/v1) for step-by-step
   guides.
3. Explore the REST API in the [Swagger UI](https://api.node-1.v3.aruna-engine.org/swagger-ui/).

#### Command line client

`aruna-cli` lets you work with a realm from the terminal over a node's REST and S3 APIs, with no
local node required. Install with Rust 1.99.1 or newer, or download a prebuilt archive from the
[releases page](https://github.com/arunaengine/aruna/releases):

```bash
cargo install --locked --git https://github.com/arunaengine/aruna aruna-cli
```

Create a Bearer token in the portal under **Settings > Access > Sign-ins**, then sign in against
your node's API URL:

```bash
aruna-cli login --api https://node.example --token <TOKEN>
aruna-cli whoami
```

Common commands:

```bash
aruna-cli buckets ls
aruna-cli cp results.csv my-bucket/run-42/
aruna-cli sync ./run-42 my-bucket/run-42 --dry-run
aruna-cli meta search "proteomics"
aruna-cli jobs submit task.json
aruna-cli share my-bucket/run-42/ --expires 7d
```

For `cp` and `sync`, the source determines transfer direction: a local path uploads, and a remote
path downloads. See the [CLI guide](apps/cli/README.md) for environment variables, local checkout
installs, and details, or run `aruna-cli --help`.

#### Desktop app

[Aruna Desktop](https://github.com/arunaengine/aruna-desktop) connects your computer to a realm by
running a local Aruna node and bundling the web portal. With it you can sign in with your realm's
identity providers, browse and share data in the built-in portal, keep a local folder synced with a
bucket (one-way or two-way), run local jobs with Docker (or Apptainer on Linux), and pause sync or
jobs at any time.

Installers are published as pre-releases on the
[Aruna Desktop releases page](https://github.com/arunaengine/aruna-desktop/releases):

| System | Files |
| --- | --- |
| Linux | `.deb`, `.rpm`, `.AppImage` |
| Windows | `-setup.exe` |
| macOS (Apple silicon) | `.dmg` |

Choose the release matching your realm's version. See the
[Aruna Desktop readme](https://github.com/arunaengine/aruna-desktop#how-to-install) for setup and
adding your computer as a device, or the
[release workflow](https://github.com/arunaengine/aruna-desktop/blob/main/.github/workflows/release.yml)
to build from source.

### For operators

#### Run a node with Docker

You need Docker and an OIDC identity provider (such as Keycloak). The container image runs on
`linux/amd64`.

**1. Pull the image.**

```bash
docker pull ghcr.io/arunaengine/aruna:v3
```

The `v3` tag tracks the latest v3 release. For a persistent server, pin a specific release tag. See
the [production deployment guide](docs/deployment.md#releases-and-image-tags) for tag details, the
embedded portal, and building the image from source.

**2. Configure the node.** Create `aruna.env` and substitute your OIDC provider's values (see
[`.env.example`](.env.example) for every variable and its default):

```bash
DATABASE_DIR=/data
SOCKET_ADDRESS=0.0.0.0:3000
P2P_SOCKET_ADDRESS=0.0.0.0:3001
OPS_SOCKET_ADDRESS=0.0.0.0:3002
S3_ADDRESS=0.0.0.0:1337
S3_HOST=127.0.0.1:1337
API_PUBLIC_URL=http://127.0.0.1:3000
S3_PUBLIC_URL=http://127.0.0.1:1337
REALM_DESCRIPTION="My realm"
OIDC_PROVIDER_IDS=main
OIDC_MAIN_ISSUER=https://id.example.org/realms/aruna
OIDC_MAIN_AUDIENCE=aruna-api
OIDC_MAIN_DISCOVERY_URL=https://id.example.org/realms/aruna/.well-known/openid-configuration
```

**3. Start the node** and verify it is ready:

```bash
docker run -d --name aruna \
  -p 3000:3000 -p 1337:1337 -p 3001:3001/udp -p 127.0.0.1:3002:3002 \
  -v aruna-data:/data \
  -v "$PWD/backups:/backups" \
  -v "$PWD/aruna.env:/run/.env:ro" \
  ghcr.io/arunaengine/aruna:v3
curl http://127.0.0.1:3002/readyz
```

The first run initializes a new realm (or joins an existing one when `ONBOARDING_SECRET` is set)
and exposes these endpoints:

| Service | Address |
| --- | --- |
| REST API and Swagger UI | `http://127.0.0.1:3000/swagger-ui` |
| S3 | `http://127.0.0.1:1337` |
| Health and metrics | `http://127.0.0.1:3002` (unauthenticated; keep it bound to loopback) |

**4. Create the first admin token.** The embedded database allows only one writer at a time, so
stop the container briefly to generate the bootstrap secret:

```bash
docker stop aruna
SECRET=$(docker run --rm -v aruna-data:/data -v "$PWD/aruna.env:/run/.env:ro" \
  ghcr.io/arunaengine/aruna:v3 /run/aruna-doctor recover-admin | tail -n 1)
docker start aruna

export ARUNA_OIDC_PASSWORD='<password of your OIDC user>'
docker exec -e ARUNA_OIDC_PASSWORD aruna /run/aruna-doctor create-token \
  --oidc-username <your OIDC user> --bootstrap-secret "$SECRET"
```

The last line of output is your admin token. Because `create-token` uses the OIDC password grant,
your OIDC client must allow Direct Access Grants.

**5. Production setup, backups, and upgrades.**

- [Production deployment guide](docs/deployment.md): release pinning, Docker Compose with native
  HTTPS or a reverse proxy, DNS and firewall ports, OIDC, storage backends, network folders,
  applets, backups (`aruna-doctor backup`), and upgrades (`aruna-doctor migrate`).
- [Node administration guide](docs/operations.md): day-to-day configuration, restore, encrypted
  buckets, your own storage, local and NFS imports, network folders, the realm registry, and trust
  between nodes.

#### Run a local test realm

On Linux, you can launch a three-node test realm as local processes with a test login server and a
web portal for each node. Prerequisites: Rust (see [rust-toolchain.toml](rust-toolchain.toml)),
[`just`](https://github.com/casey/just), `curl`, `ss`, and Docker (for the login server).

```bash
just preview          # three nodes, a login server, and a portal per node
just local-cluster    # three nodes without login server and portal
just stop             # stop everything, even if the original terminal was closed
```

`just preview` prints each node's addresses, test logins, and admin credentials. Press Ctrl-C to
shut everything down. For a single-node Docker Compose stack with Prometheus and Grafana (Linux
host networking), run `just local`.

## Concepts

| Term | Meaning |
| --- | --- |
| **Node** | One organization's server. It controls where data lives and enforces local access rules. |
| **Realm** | Nodes that trust each other, such as an institute or consortium. Joining a realm grants no data access on its own; access always comes from groups, roles, and permissions. |
| **Direct connections** | Nodes connect directly to each other, even behind firewalls. A node keeps working while peers are offline and shares its changes once they reconnect. |
| **Datasets** | Files and their descriptions travel together. Crates can reference other crates so you can trace how a result was produced. |

The goal is FAIR research data (findable, accessible, interoperable, and reusable) while each
institution stays responsible for its own data.

## Learn more

- [Portal documentation](https://v3.aruna-engine.org/app/docs/v1): using Aruna in the browser.
- [Swagger UI](https://api.node-1.v3.aruna-engine.org/swagger-ui/): full REST API reference.
- [CLI guide](apps/cli/README.md): installing, signing in, and using `aruna-cli`.
- [Production deployment guide](docs/deployment.md): running a persistent server node.
- [Node administration guide](docs/operations.md): managing nodes, storage, backups, and trust.
- [Native Git guide](scripts/arc-native/README.md): working with datasets as Git repositories.
- [Plugin guide](plugins/PLUGIN_GUIDE.md): writing, publishing, and installing plugins.
- [Repository structure](REPO_STRUCTURE.md): how the source code is organized.

## Feedback and contributions

Open an [issue](https://github.com/arunaengine/aruna/issues) for bugs or feature ideas, or open a
pull request. Feedback from the v3 public preview directly shapes what we prioritize.

Read the [contributor guide](./CONTRIBUTING.md) and the [Code of Conduct](./CODE_OF_CONDUCT.md)
before contributing.

## License

Aruna is licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option. Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in Aruna by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
