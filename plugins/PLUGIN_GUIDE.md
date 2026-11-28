<!-- Plugin author guide: how to write, test, build, publish, and operate Aruna WASM plugins. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Plugin guide

An Aruna plugin is a WebAssembly component (`aruna:plugin@0.3.0`). It can:

- react to events in a group,
- run on a schedule,
- handle signed webhooks,
- run on demand from a form.

How a plugin gets its rights:

1. The manifest only declares what the plugin asks for. It grants nothing by itself.
2. A realm admin publishes the built `.wasm` artifact.
3. A group admin previews it and installs it into one group, with explicit data grants, settings
   and vault secret bindings.

If this guide disagrees with the code, the code wins. Update the guide in the same change.

## Quick start

### 1. Create a project

Pick Rust (default), Python or JavaScript:

```sh
aruna-cli plugin new dataset-announcer --language rust
aruna-cli plugin new dataset-announcer --language python
aruna-cli plugin new dataset-announcer --language javascript
```

`aruna-cli plugin build` needs these toolchains:

| Language | Build tool |
| --- | --- |
| `rust` | `cargo` with target `wasm32-unknown-unknown` and the `aruna-plugin` crate |
| `python` | `uv` (runs `componentize-py`) |
| `javascript` | `npx` (runs `jco componentize`) |

### 2. Build and verify

```sh
aruna-cli plugin build dataset-announcer
```

`plugin build`:

- compiles the component and embeds the checked manifest,
- checks that the registered handlers match `on` in `plugin.toml` one to one,
- rejects disallowed imports,
- writes one `.wasm` artifact with its `sha256:` digest.

### 3. Publish to the realm

This needs realm admin rights:

```sh
aruna-cli plugin publish dataset-announcer/dataset-announcer.wasm
aruna-cli plugin list --name dataset-announcer
```

### 4. Preview and install into a group

This needs group admin rights. First preview the grants, secret bindings, external services,
container tasks and warnings:

```sh
aruna-cli plugin install dataset-announcer \
  --group <group-id> \
  --setting endpoint=https://example.org \
  --grant 'read=data/*' \
  --secret api=group:my-api-token \
  --preview
```

Then activate it with the install id and digest that the preview shows:

```sh
aruna-cli plugin install dataset-announcer \
  --group <group-id> \
  --id <install-id> \
  --version <sha256-digest> \
  --setting endpoint=https://example.org \
  --grant 'read=data/*' \
  --secret api=group:my-api-token
```

About grants:

- Every install is scoped to one group.
- Without `--grant read=...` or `--grant write=...`, the install gets access across the whole
  group, within the plugin's declared `access` level.
- `--grant write=` removes write access.

## Manifest (`plugin.toml`)

You write a compact `plugin.toml`. `plugin build` expands and checks it into the embedded manifest
(at most 64 KiB, at most 32 entries per section).

```toml
name = "map-reads"
version = "0.1.0"
title = "Map FASTQ reads to a reference"
on = ["manual", "job_finished"]
access = "write"

[settings]
results = { title = "Output prefix", default = "results" }

[manual]
dataset = { title = "Dataset", type = "dataset" }
reads = "Prefix containing .fastq.gz files"
reference = "RefSeq accession (e.g. GCF_000005845.2)"

[tasks.map]
image = "ghcr.io/example/mapper@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
command = ["map", "--ref", "{reference}", "/in/reads", "/out/results"]
cpu = 2
memory = "4 GiB"
time = "2h"
network = "none"
report = "/out/report.json"

[tasks.map.parameters]
reference = "GCF_[0-9]{9}\\.[0-9]+"
```

### Top-level fields

| Field | Required | Notes |
| --- | --- | --- |
| `name` | yes | 1 to 64 chars of `a-z`, `0-9`, `-`; starts with a letter, cannot end with `-` |
| `version` | yes | Semantic version (`major.minor.patch`, optional `-`/`+` suffix) |
| `title` | no | Human-readable label (1 to 128 chars) |
| `on` | yes | Non-empty list of trigger names (no duplicates) |
| `access` | no | `"read"` (default) or `"write"` |

What each access level requests:

| Declaration | Permissions |
| --- | --- |
| `access = "read"` | `metadata.read`, `objects.read`, `transfers.upload` |
| `access = "write"` | Adds `metadata.write`, `metadata.create`, `objects.copy`, `transfers.download` |
| `[secrets]` | Adds `secrets.value` |
| `[tasks.*]` | Requires `access = "write"` and adds `jobs.run` |

### Triggers (`on`)

| Trigger | Extra table | Required read permission |
| --- | --- | --- |
| `manual` | optional `[manual]` form fields | none |
| `timer` | required `[timer]` with `every = "<N><m\|h\|d>"` (`1m` to `366d`) | none |
| `webhook` | required `[webhook]` with `secret` and optional `delivery_id` | none |
| `dataset_created` | none | `metadata.read` |
| `dataset_updated` | none | `metadata.read` |
| `data_uploaded` | none | `objects.read` |
| `sync_completed` | none | `objects.read` |
| `sync_failed` | none | `objects.read` |
| `job_finished` | none | none |

### Settings (`[settings]`) and manual forms (`[manual]`)

Each entry is either a plain title string, which makes a required `string` field, or a table
`{ title, type, default, choices }`.

- **`type` in `[settings]`:** `string` (default), `integer`, `boolean`, `url`, `choice` (needs
  `choices`).
- **Extra `type` values in `[manual]` forms:** `dataset` and `object`. The portal shows a picker,
  and the host resolves the selection before it calls the handler.
- **`url` settings** must be `https://` origins without credentials, query strings or fragments.

### External services (`[services.<name>]`)

Plugins cannot open raw sockets. All outbound HTTP traffic goes through named services:

```toml
[services.elab]
url = "{elab_url}/api/v2/experiments"
methods = ["GET", "POST", "PATCH"]
secret = { title = "eLabFTW API key", kind = "header" }
```

- **`url`:** a fixed `https://host/prefix`, or `{url_setting}/prefix` that references a `url`
  setting.
- **`methods`:** an optional subset of `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, `DELETE`. The default
  is all six.
- **`secret`:** an optional vault slot bound at install time. `"Title"` defaults to
  `kind = "bearer"`; the table form is `{ title, kind = "bearer" | "basic" | "header" }`.
- The host adds the credential to every call. Plugin code never sees the secret bytes.

### Incoming webhooks (`[webhook]`)

```toml
[webhook]
secret = "Webhook signing key"
delivery_id = "x-delivery-id"
```

- **`secret`** defaults to `kind = "hmac"`. It also accepts `bearer` or `header`; `basic` is not
  valid for verification.
- The host verifies every request before it calls the plugin. Plugin code never reads the
  verifying secret.
- **`delivery_id`** is an optional lowercase header name. It removes duplicates of retried webhook
  deliveries.

### Readable secrets (`[secrets]`)

Use `[services.<name>].secret` or `[webhook].secret` whenever you can.

Declare `[secrets.<name>]` only when the plugin code itself must read secret fields, with
`aruna::secret("name")` or `aruna.secret("name")`:

- Secret slots under `[secrets]` are marked readable and raise an explicit warning in the install
  preview.
- Secrets are bound at install time from the vault as `group:<name>`, `realm:<name>` or
  `node:<name>`.

### Container tasks (`[tasks.<name>]`)

Plugins can start isolated compute jobs from fixed, reviewable recipes. This needs
`access = "write"`.

| Field | Default | Rules |
| --- | --- | --- |
| `image` | required | Must be pinned by `@sha256:<64 lowercase hex>` digest |
| `command` | image entrypoint | Up to 64 arguments (max 4,096 bytes each); `{param}` placeholders are substituted once |
| `cpu` | `1` | Positive integer |
| `memory` | `"2 GiB"` | Positive size in `MiB` or `GiB` |
| `time` | `"1h"` | Positive duration in `m`, `h`, or `d` |
| `network` | `"none"` | `"none"` or `"open"` (`"open"` raises an install preview warning) |
| `parameters` | `{}` | Regex per `{param}` in `command`; defaults to `[A-Za-z0-9][A-Za-z0-9._:-]{0,127}` (blocks leading `-`) |
| `report` | none | Optional absolute container file path read back into `job.report_json()`, never exported |

Container tasks cannot receive secrets yet. A `secrets` entry inside a `[tasks.<name>]` block is
rejected at build time.

## Writing handlers

Register one handler function per trigger listed in `on`. On success, return a JSON-serializable
value, or nothing.

### Rust

```rust
use aruna::Result;

fn hello() -> Result<String> {
    Ok(format!("hello from {}", aruna::run().install))
}

aruna::plugin! { manual => hello }
```

Main modules and functions of the `aruna` crate (`aruna-plugin`):

- `aruna::run()`, `aruna::settings()`, `aruna::secret(name)`, `aruna::log!(...)`
- `aruna::datasets`, `aruna::objects`, `aruna::jobs`, `aruna::state`
- `aruna::service(name)`, `aruna::task(name)`
- `aruna::fail(...)` (permanent failure) and `aruna::retry(...)` (transient, retryable failure)

### Python

```python
import aruna


@aruna.on("manual")
def hello():
    return f"hello from {aruna.run.install}"
```

Main SDK surface (`import aruna`):

- `aruna.run`, `aruna.settings`, `aruna.secret(name)`, `aruna.log`
- `aruna.datasets`, `aruna.objects`, `aruna.jobs`, `aruna.state`
- `aruna.service(name)`, `aruna.task(name)`
- Exceptions: `InvalidInput`, `Fail`, `Retry`, `ServiceError`, `NotAllowed`, `NotFound`,
  `Conflict`, `Unavailable`, `LimitReached`, `UnknownOutcome`

### JavaScript

```js
import aruna from "aruna";

aruna.on("manual", () => `hello from ${aruna.run.install}`);
```

`plugins/sdk/javascript/aruna.d.ts` has the full TypeScript declaration: `service`, `datasets`,
`objects`, `jobs`, `state`, `settings`, `run`, `Fail`, `Retry`, `InvalidInput`.

## Bulk data, container tasks and durable state

Never stream large objects through WebAssembly memory. Ask the host to move the bytes, or process
them in a container task:

- **External transfers.** Use `service.download(..., to=...)` and
  `service.upload(source, path=..., version=...)`. The node then moves bytes directly between Aruna
  storage and the declared service.
- **Object copies.** Copy objects with `aruna.objects`, without loading bytes into the guest.
- **Compute jobs.** Start a declared task with
  `aruna.task("name").start(parameters=..., inputs=..., files=..., outputs=...)`. Store correlation
  state in `aruna.state[f"job/{job.id}"]`, and handle completion in a `job_finished` handler.
- **Crash-safe state cleanup.** Save external updates and dataset changes first, then delete the
  `aruna.state` entry last. A run that crashes or is retried can then still find its correlation
  record.

## Sandbox and runtime limits

Plugins run in a closed WASI 0.2 sandbox. There is no filesystem, no environment variables, no
CLI arguments and no direct network socket.

Default ceilings per run. Node configuration may lower them; a plugin cannot raise them.

| Limit | Default ceiling |
| --- | --- |
| Guest linear memory | 256 MiB |
| Compute fuel | 2,000,000,000 units |
| Wall time (including host calls) | 60 s |
| Started-write grace window | 30 s |
| Counted host calls | 1,000 calls |
| Total host-call bytes (in + out) | 16 MiB |
| Single host-call payload | 1 MiB |
| Concurrent in-flight host calls | 8 |
| Run input (settings, form, webhook) | 1 MiB |
| Handler output | 64 KiB |
| Log line length | 1,024 bytes |
| Artifact / manifest size | 64 MiB / 64 KiB |

A run can time out or fail while a write is in flight, with an outcome that cannot be determined
automatically. The run then needs attention: an operator checks the external state and settles it
with `aruna-cli plugin resolve`.

## Operating installs

```sh
# Inspect installs and update grants or version
aruna-cli plugin installs --group <group-id>
aruna-cli plugin grants <install-id> --grant 'read=data/*' --grant 'write=results/*'
aruna-cli plugin update <install-id> <sha256-digest>

# Pause, resume, or remove (deactivates the install's service account)
aruna-cli plugin pause <install-id>
aruna-cli plugin resume <install-id>
aruna-cli plugin remove <install-id>

# Trigger manually and inspect runs, logs, and event delivery
aruna-cli plugin run <install-id> --input '{"reference":"GCF_000005845.2"}'
aruna-cli plugin runs <install-id>
aruna-cli plugin runs <install-id> <run-id>
aruna-cli plugin delivery <install-id>

# Recover failed runs or drop held job completions
aruna-cli plugin resolve <install-id> <run-id> --done true
aruna-cli plugin retry <install-id> <run-id>
aruna-cli plugin drop <install-id> <job-id>
```

## Testing and examples

### Tests

- **Python unit tests.** `aruna.testing.Fake(settings=..., manifest="plugin.toml")`
  (`plugins/sdk/python/aruna/testing.py`) runs handlers directly in plain Python. It uses
  in-memory datasets, objects, service replies, secrets, jobs and state.
- **Rust and integration tests.** `runtime/wasm-host/tests/` holds end-to-end host tests against
  compiled examples.

### Reference examples

All examples live in `plugins/examples/`:

| Example | Shows |
| --- | --- |
| `announcer` | Rust and JavaScript webhook and event announcements |
| `elabftw`, `elabftw-python` | Two-way sync with an external service: timers, manual conflict resolution and header-injected API keys |
| `map-reads` | Manual form with a dataset picker, pinned container task, `job_finished` handler, report parsing and durable `aruna.state` cleanup |
| `zenodo-deposit` | Bulk upload to an external repository with `service.upload` |

Focused single-purpose patterns: `archive-uploads`, `fetch-reads`, `fill-defaults`,
`fill-license`, `import-record`, `link-objects`, `link-uploads`, `nightly-report`, `object-report`,
`orcid-names`, `release-datasets`, `set-keywords`, `sync-alerts`, `tag-updates`, `upload-counter`.
