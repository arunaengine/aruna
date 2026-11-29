<!-- Plugin author guide: how to write, test, build, publish, and operate Aruna WASM plugins. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Plugin guide

An Aruna plugin is a WebAssembly component (`aruna:plugin@0.3.0`) that can react to group events,
run on a schedule, handle signed webhooks, or run on demand from a form.

Permissions follow three steps:

1. The manifest declares what the plugin requests; it grants nothing on its own.
2. A realm admin publishes the compiled `.wasm` artifact.
3. A group admin reviews the preview and installs the plugin into one group with explicit data
   grants, settings, and vault secret bindings.

If this guide ever disagrees with the implementation, the code wins; update the guide in the same
change.

## Quick start

### 1. Create a project

Scaffold a new plugin in Rust (default), Python, or JavaScript:

```sh
aruna-cli plugin new dataset-announcer --language rust
aruna-cli plugin new dataset-announcer --language python
aruna-cli plugin new dataset-announcer --language javascript
```

`aruna-cli plugin build` requires the matching toolchain:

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

- compiles the component and embeds the validated manifest,
- checks that registered handlers match `on` in `plugin.toml` one-to-one,
- rejects disallowed imports,
- writes a single `.wasm` artifact along with its `sha256:` digest.

### 3. Publish to the realm

Requires realm admin rights:

```sh
aruna-cli plugin publish dataset-announcer/dataset-announcer.wasm
aruna-cli plugin list --name dataset-announcer
```

### 4. Preview and install into a group

Requires group admin rights. Start with `--preview` to review grants, secret bindings, external
services, container tasks, and any warnings:

```sh
aruna-cli plugin install dataset-announcer \
  --group <group-id> \
  --setting endpoint=https://example.org \
  --grant 'read=data/*' \
  --secret api=group:my-api-token \
  --preview
```

Then activate it with the install ID and digest shown by the preview:

```sh
aruna-cli plugin install dataset-announcer \
  --group <group-id> \
  --id <install-id> \
  --version <sha256-digest> \
  --setting endpoint=https://example.org \
  --grant 'read=data/*' \
  --secret api=group:my-api-token
```

How grants work:

- Every install is scoped to one group.
- Omitting `--grant read=...` or `--grant write=...` grants access across the whole group, up to
  the plugin's declared `access` level.
- Passing `--grant write=` removes write access.

## Manifest (`plugin.toml`)

Write a concise `plugin.toml`. `plugin build` expands and validates it into the embedded manifest
(at most 64 KiB total and at most 32 entries per section).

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

Permissions requested by each declaration:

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

Each entry can be either a plain title string (creating a required `string` field) or an inline
table `{ title, type, default, choices }`.

- **`type` in `[settings]`:** `string` (default), `integer`, `boolean`, `url`, or `choice`
  (requires `choices`).
- **Additional `type` values in `[manual]` forms:** `dataset` and `object`. The portal shows a
  picker, and the host resolves the selection before calling your handler.
- **`url` settings** must be `https://` origins without credentials, query strings, or fragments.

### External services (`[services.<name>]`)

Plugins cannot open raw sockets. All outbound HTTP traffic goes through declared services:

```toml
[services.elab]
url = "{elab_url}/api/v2/experiments"
methods = ["GET", "POST", "PATCH"]
secret = { title = "eLabFTW API key", kind = "header" }
```

- **`url`:** either a fixed `https://host/prefix` or `{url_setting}/prefix` referencing a `url`
  setting.
- **`methods`:** optional subset of `GET`, `HEAD`, `POST`, `PUT`, `PATCH`, and `DELETE` (all six
  are allowed by default).
- **`secret`:** optional vault slot bound at install time. A plain `"Title"` defaults to
  `kind = "bearer"`; the table form accepts `{ title, kind = "bearer" | "basic" | "header" }`.
- The host injects the credential on every call, so plugin code never sees the secret bytes.

### Incoming webhooks (`[webhook]`)

```toml
[webhook]
secret = "Webhook signing key"
delivery_id = "x-delivery-id"
```

- **`secret`** defaults to `kind = "hmac"` and also accepts `bearer` or `header` (`basic` is not
  valid for webhook verification).
- The host verifies every request before calling the plugin, so plugin code never reads the signing
  secret.
- **`delivery_id`** is an optional lowercase header name used to deduplicate retried deliveries.

### Readable secrets (`[secrets]`)

Prefer `[services.<name>].secret` or `[webhook].secret` whenever you can.

Declare `[secrets.<name>]` only when plugin code itself must read secret values with
`aruna::secret("name")` or `aruna.secret("name")`:

- Secret slots under `[secrets]` are marked readable and raise an explicit warning in the install
  preview.
- At install time, secrets bind to vault entries as `group:<name>`, `realm:<name>`, or
  `node:<name>`.

### Container tasks (`[tasks.<name>]`)

Plugins can start isolated compute jobs from fixed, reviewable recipes (requires
`access = "write"`).

| Field | Default | Rules |
| --- | --- | --- |
| `image` | required | Must be pinned by `@sha256:<64 lowercase hex>` digest |
| `command` | image entrypoint | Up to 64 arguments (max 4,096 bytes each); `{param}` placeholders are substituted once |
| `cpu` | `1` | Positive integer |
| `memory` | `"2 GiB"` | Positive size in `MiB` or `GiB` |
| `time` | `"1h"` | Positive duration in `m`, `h`, or `d` |
| `network` | `"none"` | `"none"` or `"open"` (`"open"` raises an install preview warning) |
| `parameters` | `{}` | Regex per `{param}` in `command`; defaults to `[A-Za-z0-9][A-Za-z0-9._:-]{0,127}` (blocks leading `-`) |
| `report` | none | Optional absolute path inside the container read back into `job.report_json()`; never exported |

Container tasks cannot receive secrets yet. A `secrets` entry inside `[tasks.<name>]` is rejected
at build time.

## Writing handlers

Register one handler function for each trigger listed in `on`. A handler can return any
JSON-serializable value, or return nothing.

### Rust

```rust
use aruna::Result;

fn hello() -> Result<String> {
    Ok(format!("hello from {}", aruna::run().install))
}

aruna::plugin! { manual => hello }
```

Key modules and functions in the `aruna` crate (`aruna-plugin`):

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

Key SDK entries (`import aruna`):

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

See `plugins/sdk/javascript/aruna.d.ts` for the full TypeScript declarations (`service`,
`datasets`, `objects`, `jobs`, `state`, `settings`, `run`, `Fail`, `Retry`, and `InvalidInput`).

## Bulk data, container tasks and durable state

Avoid streaming large objects through WebAssembly memory. Let the host move bytes directly or
process them in a container task:

- **External transfers.** Call `service.download(..., to=...)` or
  `service.upload(source, path=..., version=...)` so the node transfers bytes directly between
  Aruna storage and the declared service.
- **Object copies.** Copy objects through `aruna.objects` without loading file contents into guest
  memory.
- **Compute jobs.** Start a declared task with
  `aruna.task("name").start(parameters=..., inputs=..., files=..., outputs=...)`. Store correlation
  state in `aruna.state[f"job/{job.id}"]` and handle completion in a `job_finished` handler.
- **Crash-safe state cleanup.** Commit external updates and dataset edits before deleting the
  `aruna.state` entry. If a run crashes or retries, it can still recover its correlation record.

## Sandbox and runtime limits

Plugins execute in a closed WASI 0.2 sandbox with no filesystem, environment variables, CLI
arguments, or raw network sockets.

These default ceilings apply per run. Node configuration may lower them; a plugin can never raise
them.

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

If a run times out or fails mid-write and its outcome cannot be determined automatically, it is
flagged for operator attention. After checking the external state, settle it with
`aruna-cli plugin resolve`.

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
  (`plugins/sdk/python/aruna/testing.py`) runs handlers directly in plain Python against in-memory
  datasets, objects, service responses, secrets, jobs, and state.
- **Rust and integration tests.** `runtime/wasm-host/tests/` runs end-to-end host tests against
  compiled examples.

### Reference examples

All examples live under `plugins/examples/`:

| Example | Shows |
| --- | --- |
| `announcer` | Rust and JavaScript webhook and event announcements |
| `elabftw`, `elabftw-python` | Two-way sync with an external service: timers, manual conflict resolution, and header-injected API keys |
| `map-reads` | Manual form with a dataset picker, pinned container task, `job_finished` handler, report parsing, and durable `aruna.state` cleanup |
| `zenodo-deposit` | Bulk upload to an external repository with `service.upload` |

Smaller single-purpose examples: `archive-uploads`, `fetch-reads`, `fill-defaults`, `fill-license`,
`import-record`, `link-objects`, `link-uploads`, `nightly-report`, `object-report`, `orcid-names`,
`release-datasets`, `set-keywords`, `sync-alerts`, `tag-updates`, and `upload-counter`.
