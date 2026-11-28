<!-- Project readme: what Aruna is, how to run a node, and where the guides are. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

<div align="center">
  <br>
  <img alt="" src="./img/icon-mark.png" width="240">
  <br>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./img/wordmark-white.png">
    <source media="(prefers-color-scheme: light)" srcset="./img/wordmark.png">
    <img alt="Aruna" src="./img/wordmark.png" width="320">
  </picture>
  <br><br>
  <p>
    <a href="https://www.rust-lang.org/"><img src="https://img.shields.io/badge/built_with-Rust-335DC6?style=flat-square&amp;logo=rust&amp;logoColor=F8FAFC&amp;labelColor=1E293B" alt="Built with Rust"></a>
    <a href="https://github.com/arunaengine/aruna/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/arunaengine/aruna/ci.yml?branch=main&amp;style=flat-square&amp;logo=githubactions&amp;logoColor=F8FAFC&amp;label=CI&amp;labelColor=1E293B" alt="CI"></a>
    <a href="https://codecov.io/gh/arunaengine/aruna"><img src="https://img.shields.io/codecov/c/github/arunaengine/aruna/main?style=flat-square&amp;logo=codecov&amp;logoColor=F8FAFC&amp;label=coverage&amp;labelColor=1E293B" alt="Coverage"></a>
    <a href="LICENSE-APACHE"><img src="https://img.shields.io/badge/license-Apache--2.0-335DC6?style=flat-square&amp;labelColor=1E293B" alt="License: Apache-2.0"></a>
    <a href="LICENSE-MIT"><img src="https://img.shields.io/badge/license-MIT-335DC6?style=flat-square&amp;labelColor=1E293B" alt="License: MIT"></a>
  </p>
</div>

<h1 align="center">A FAIR, federated data orchestration engine</h1>

<p align="center">
  <a href="#features">Features</a> ·
  <a href="#getting-started">Getting started</a> ·
  <a href="#command-line-client">CLI</a> ·
  <a href="#desktop-app">Desktop app</a> ·
  <a href="#concepts">Concepts</a> ·
  <a href="#operations">Operations</a> ·
  <a href="https://v3.aruna-engine.org/app/docs/v1">Portal docs</a> ·
  <a href="https://api.node-1.v3.aruna-engine.org/swagger-ui/">API</a>
</p>

> [!NOTE]
> **Aruna v3 is in public testing.** [Try it online](https://v3.aruna-engine.org) and share
> feedback in [GitHub issues](https://github.com/arunaengine/aruna/issues). Aruna v2 stays
> available on the [v2 branch](https://github.com/arunaengine/aruna/tree/v2).

Aruna helps research teams store, describe, share and reuse their data.

Each organization runs its own node and keeps control of its storage and access rules. Nodes
connect directly to each other, so researchers can find and use data across institutions.

Aruna is built for research groups, data stewards, institutes, consortia and computing centers
that want to share data without handing it to a central service.

## Features

### Store and access data

- **Web portal**: browse files, edit datasets, manage access and follow runs in the browser.
- **S3 interface**: every node speaks [S3](https://docs.aws.amazon.com/AmazonS3/latest/API/Welcome.html),
  so common tools and workflow systems work as they are.
- **Network folders**: mount buckets, folders and job workspaces over SMB 3.1.1 (macOS, Windows,
  Linux) or NFSv4.1 over TLS.
- **Flexible storage**: use local disks, your own S3 storage, or local and NFS folders imported in
  place.
- **Encrypted buckets**: new files are stored encrypted, with keys held by the people you choose.
- **Share links**: share a bucket, folder or file with a link, an expiry date and an optional
  password.

### Describe and version datasets

- **RO-Crate datasets**: describe data with [RO-Crate](https://www.researchobject.org/ro-crate/).
  Profiles check that a description is complete.
- **Native Git and ARC**: every dataset is also a Git repository in the [ARC](https://arc-rdm.org/)
  layout, with Git LFS for large files.
- **History**: see every version of a dataset, compare versions and merge drafts.
- **Persistent identifiers**: datasets resolve through `https://w3id.org/aruna/<id>`.

### Analyze and automate

- **Workflows and Studio**: compose workflows in the portal's Studio, or run Nextflow, Snakemake,
  CWL, WDL, Argo and Galaxy workflows. Runs keep their provenance as RO-Crate.
- **Automations**: start workflows, copies, dataset updates, notifications and approvals when data
  arrives, a run finishes, an applet form is sent or a schedule fires. Conditions limit when they
  start.
- **Compute and notebooks**: run analysis containers from the portal or through
  [GA4GH TES](https://www.ga4gh.org/product/task-execution-service-tes/) and
  [WES](https://www.ga4gh.org/product/workflow-execution-service-wes/), and write Jupyter
  notebooks in the portal.
- **AI assistants**: connect assistants through [MCP](https://modelcontextprotocol.io/). They act
  with your permissions.

### Extend Aruna

- **Hosted applets**: publish small web apps for your group, such as upload forms or result views.
  Each one runs on its own origin after approval.
- **Plugins**: react to events, schedules and webhooks with WebAssembly plugins written in Rust,
  Python or JavaScript. See the [plugin guide](plugins/PLUGIN_GUIDE.md).

### Find, publish and connect

- **Federated search**: find datasets on all connected nodes, limited to what you may see.
- **Offline edits**: edits made on different nodes merge when the nodes reconnect.
- **Publishing**: send datasets with a DOI to [Zenodo](https://zenodo.org/) or other
  [InvenioRDM](https://inveniordm.docs.cern.ch/) repositories.
- **Notifications**: follow changes in the portal, by email or by webhook.
- **Access control**: permissions for people, groups and roles. Group admins see group statistics
  and can revoke group tokens.
- **Open standards**: [OIDC](https://openid.net/connect/) sign-in,
  [GA4GH DRS](https://www.ga4gh.org/product/data-repository-service-drs/),
  [OAI-PMH](https://www.openarchives.org/pmh/) and SPARQL queries over metadata.

### Clients

- **Command line client**: copy, sync, search and submit jobs from the terminal. See
  [Command line client](#command-line-client).
- **Desktop app**: sync a local folder with a bucket and run jobs on your computer. See
  [Desktop app](#desktop-app).

### Running a node

- **One program per node**: one binary or one container, with live backups.
- **Safe transfers**: files are checked when they are stored and copied.

## Getting started

### Try it online

1. Open the [public v3 portal](https://v3.aruna-engine.org).
2. Follow the [portal documentation](https://v3.aruna-engine.org/app/docs/v1) for step-by-step
   guides.
3. Explore the REST API in the [Swagger UI](https://api.node-1.v3.aruna-engine.org/swagger-ui/).

### Run one node with Docker

You need Docker and an OIDC login server, such as Keycloak. The image runs on `linux/amd64`.

**1. Pull the image.**

```bash
docker pull ghcr.io/arunaengine/aruna:v3
```

The `v3` tag follows the newest v3 release. For a server you keep, pin a release tag instead. The
[production deployment guide](docs/deployment.md#releases-and-image-tags) explains tags, the
embedded portal and how to build the image yourself.

**2. Write the settings.** Create a file `aruna.env` and replace the OIDC values with those of your
login server:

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

**3. Start the node** and check that it is ready:

```bash
docker run -d --name aruna \
  -p 3000:3000 -p 1337:1337 -p 3001:3001/udp -p 127.0.0.1:3002:3002 \
  -v aruna-data:/data \
  -v "$PWD/backups:/backups" \
  -v "$PWD/aruna.env:/run/.env:ro" \
  ghcr.io/arunaengine/aruna:v3
curl http://127.0.0.1:3002/readyz
```

The first start creates a new realm. You then find:

| Service | Address |
| --- | --- |
| REST API and Swagger UI | `http://127.0.0.1:3000/swagger-ui` |
| S3 | `http://127.0.0.1:1337` |
| Health and metrics | `http://127.0.0.1:3002` (no sign-in, so keep it on loopback) |

**4. Create the first admin token.** The database allows one writer, so stop the node while you
create the bootstrap secret:

```bash
docker stop aruna
SECRET=$(docker run --rm -v aruna-data:/data -v "$PWD/aruna.env:/run/.env:ro" \
  ghcr.io/arunaengine/aruna:v3 /run/aruna-doctor recover-admin | tail -n 1)
docker start aruna

export ARUNA_OIDC_PASSWORD='<password of your OIDC user>'
docker exec -e ARUNA_OIDC_PASSWORD aruna /run/aruna-doctor create-token \
  --oidc-username <your OIDC user> --bootstrap-secret "$SECRET"
```

The last line printed is the admin token. `create-token` signs in with the OIDC password grant, so
the OIDC client must allow direct access grants.

**Next steps:** the [production deployment guide](docs/deployment.md) covers HTTPS, DNS, firewall
ports, the web portal, storage, backups and upgrades.

### Run a local test realm

This starts three connected nodes as local processes, with a test login server and a portal per
node. It runs on Linux.

You need Rust (see [rust-toolchain.toml](rust-toolchain.toml)),
[`just`](https://github.com/casey/just), `curl`, `ss` and Docker for the login server. The first
run builds the workspace and downloads the latest portal prerelease.

```bash
just preview          # three nodes, a login server and a portal per node
just local-cluster    # three nodes without login server and portal
just stop             # stop everything, also after the terminal was closed
```

The command prints each node's address, test logins and admin credentials. Press Ctrl-C to stop
it. The local nodes run compute jobs with Docker by default.

For development, `just local` builds the image and starts one node with a test login server,
Prometheus and Grafana in Docker Compose. It uses host networking, so it needs Linux.

## Command line client

`aruna-cli` works with a realm from the terminal. It talks to a node's REST and S3 APIs and needs
no local node. With it you can:

- list buckets and objects, and create buckets,
- copy files and sync folders, with multipart uploads that resume,
- search the realm and create, import, validate and export RO-Crate metadata,
- submit and follow compute jobs through GA4GH TES,
- create share links and print S3 credentials for other tools,
- create, build and publish plugins.

### Install

Install it with Rust 1.99.1 or newer, from a checkout of this repository or straight from Git:

```bash
cargo install --locked --path apps/cli
cargo install --locked --git https://github.com/arunaengine/aruna aruna-cli
```

Release builds for Linux, macOS (Apple silicon) and Windows will be attached to each v3 release on
the [releases page](https://github.com/arunaengine/aruna/releases).

### Sign in

Create a token in the portal under Settings, API sessions. Then sign in with your node's API
address:

```bash
aruna-cli login --api https://node.example --token <TOKEN>
aruna-cli whoami
```

- `login` creates a CLI session and keeps its token in the OS keyring.
- Without `--token`, it reads the token from standard input.
- Without a keyring, and in scripts, set `ARUNA_API` and `ARUNA_TOKEN` instead.

### Examples

```bash
aruna-cli buckets ls
aruna-cli cp results.csv my-bucket/run-42/
aruna-cli sync ./run-42 my-bucket/run-42 --dry-run
aruna-cli meta search "proteomics"
aruna-cli jobs submit task.json
aruna-cli share my-bucket/run-42/ --expires 7d
```

For `cp` and `sync`, the source sets the direction: a local source uploads, a remote one
downloads. `aruna-cli --help` describes every command.

### Third-party notice

On Linux, `aruna-cli` includes a copy of libdbus, built from source, to reach the Secret Service
keyring. libdbus, part of the freedesktop.org D-Bus project, is offered under the Academic Free
License version 2.1 or the GPL version 2; `aruna-cli` uses it under the
[Academic Free License version 2.1](https://spdx.org/licenses/AFL-2.1.html). Its copyright and
license notices are in the `vendor/dbus` folder of the `libdbus-sys` crate.

## Desktop app

[Aruna Desktop](https://github.com/arunaengine/aruna-desktop) connects your computer to a realm. It
runs a small Aruna node on your computer and shows the same portal as the web. With it you can:

- sign in with your realm account, through the login providers of your realm,
- browse, upload and share data in the built-in portal,
- link a local folder to a bucket and keep both in sync, one way or both ways,
- run jobs on your computer with Docker, or Apptainer on Linux,
- pause the device, which stops sync and local jobs until you resume.

### Download

Installers will appear as pre-releases on the
[Aruna Desktop releases page](https://github.com/arunaengine/aruna-desktop/releases):

| System | Files |
| --- | --- |
| Linux | `.deb`, `.rpm`, `.AppImage` |
| Windows | `-setup.exe` |
| macOS (Apple silicon) | `.dmg` |

Pick the release whose version matches the version your realm runs. The
[Aruna Desktop readme](https://github.com/arunaengine/aruna-desktop#how-to-install) explains how
to install it and how to add your computer as a device.

### Build from source

Aruna Desktop is a [Tauri](https://tauri.app/) app. A build bundles an `aruna` node from this
repository and the portal, both at the versions pinned in its `versions.json`. The
[release workflow](https://github.com/arunaengine/aruna-desktop/blob/main/.github/workflows/release.yml)
shows every step.

## Concepts

| Term | Meaning |
| --- | --- |
| **Node** | One organization's server. It decides where the data lives and who may access it. |
| **Realm** | Nodes that trust each other, such as an institute or a consortium. Joining a realm gives no access to data: access always comes from groups, roles and permissions. |
| **Direct connections** | Nodes connect to each other, also from behind firewalls. A node keeps working while others are offline and shares its changes once they are back. |
| **Datasets** | Files and their descriptions move together. Crates can reference other crates, so you can trace how a result was produced. |

The goal is FAIR research data: findable, accessible, interoperable and reusable. Each institution
stays responsible for its own data.

## Operations

| Topic | What to know |
| --- | --- |
| Configuration | The node reads environment variables and a `.env` file. [`.env.example`](.env.example) lists every variable with its default. |
| Keys | The node creates its realm and node keys on the first start. The tracked `.env` holds published demo keys, and a node refuses to start with them. |
| First start | An empty data folder creates a new realm. With `ONBOARDING_SECRET`, the node joins an existing realm instead. This works only on the first start. |
| Backups | `aruna-doctor backup` copies the database of a running node. Copy the stored files separately. |
| Upgrades | Take a backup, stop the node, run `aruna-doctor migrate` with the new version, then start it. |
| Realm registry | A realm with public addresses lists itself in the global registry. Set `FEDERATION_REGISTRY_URL=` (empty) before the first start to opt out. |
| Release check | `bash scripts/alpha_check.sh --image ghcr.io/arunaengine/aruna:v3` installs an image on one host, uses the API and S3, restarts the node and starts a new container on a copy of its data. It needs `docker`, `curl` and `python3`. |

Back up a running Docker node:

```bash
docker exec aruna /run/aruna-doctor backup /data /backups/aruna.bak
```

Upgrade a Docker node after a backup, then start it again with the `docker run` command from
[Getting started](#run-one-node-with-docker):

```bash
docker pull ghcr.io/arunaengine/aruna:v3
docker stop aruna && docker rm aruna
docker run --rm -v aruna-data:/data ghcr.io/arunaengine/aruna:v3 /run/aruna-doctor migrate /data
```

For more, read the two operator guides:

- [Production deployment guide](docs/deployment.md): release tags, Docker Compose with native HTTPS
  or a reverse proxy, DNS and firewall ports, OIDC, storage backends, network folders, applets,
  backups and upgrades.
- [Operations guide](docs/operations.md): day-to-day settings, restore, encrypted buckets, your own
  storage, local and NFS imports, network folders, the registry and trust between nodes.

## Learn more

- [Portal documentation](https://v3.aruna-engine.org/app/docs/v1): how to use Aruna in the browser.
- [Swagger UI](https://api.node-1.v3.aruna-engine.org/swagger-ui/): the full REST API.
- [Production deployment guide](docs/deployment.md): run a persistent server node.
- [Operations guide](docs/operations.md): run nodes and manage storage day to day.
- [Native Git guide](scripts/arc-native/README.md): work with datasets as Git repositories.
- [Plugin guide](plugins/PLUGIN_GUIDE.md): write, publish and install plugins.
- [Repository structure](REPO_STRUCTURE.md): how the source code is organized.

## Feedback and contributions

Open an [issue](https://github.com/arunaengine/aruna/issues) for bugs and ideas, or send a pull
request. Reports from the v3 public test phase show us what works and what needs attention.

Read the [contributor guide](./CONTRIBUTING.md) and the [Code of Conduct](./CODE_OF_CONDUCT.md)
before you contribute.

## License

Aruna is licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option. Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in Aruna by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.
