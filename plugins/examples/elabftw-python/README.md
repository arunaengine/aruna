<!-- Setup and behavior of the Python eLabFTW example that syncs experiments and datasets. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# eLabFTW sync example in Python

`elabftw-python` links eLabFTW experiments with Aruna datasets and syncs title, tags, and body in
both directions. eLabFTW stores its uploads in an Aruna bucket through Aruna's S3 API, and each
upload appears in the dataset as a `File` entity.

This is a compact, easy-to-read reference example. For field-by-field merging and full daily
reconciliation, see the Rust example `elabftw-sync` in `plugins/examples/elabftw`.

Requires eLabFTW 6.0 or later. Because eLabFTW 6.0 has no webhooks, the plugin polls every five
minutes.

## What it syncs

- Any experiment tagged `aruna` (setting `tag`) gets a dataset under `meta/elabftw/`.
- Datasets created in Aruna do not create experiments; links always start in eLabFTW.
- Each link is tracked in plugin state, in the dataset's `identifier.elabftw`, and in the
  experiment's "Aruna dataset" and "Aruna dataset id" extra fields.
- Leave `identifier.elabftw` alone; the plugin restores it on the next pass.

## Files

| File | Content |
| --- | --- |
| `plugin.py` | Plugin handlers and host calls via WIT imports |
| `sync.py` | Single-link sync: comparison, copying, enrollment, resolution, uploads, and budget guard |
| `walk.py` | Walk over datasets and tagged experiments, plus report generation |
| `elab.py` | eLabFTW API calls and response size checks |
| `tests/` | Fake eLabFTW and Aruna hosts plus unit tests |

## Requirements

- **One Aruna node** must host the S3 credential, eLabFTW's bucket, and the plugin's receiver.
- **A dedicated eLabFTW sync user**, such as `aruna-sync`: a regular team member with a read-write
  API key.
- **A group service account** for eLabFTW's S3 storage (do not reuse the plugin's own account).

## Setup

Replace `<realm>`, `<group>`, `<node>`, `<bucket>`, and `<prefix>` with your own values.

1. **Create the group secret** holding the sync user's API key (kind `header`):

   ```json
   POST /api/v1/data/groups/<group>/secrets
   { "name": "elab-key", "kind": "header", "settings": { "header": "Authorization" },
     "fields": { "value": "<api key>" } }
   ```

2. **Build, publish, and install the plugin:**

   ```sh
   aruna-cli plugin build plugins/examples/elabftw-python
   aruna-cli plugin publish plugins/examples/elabftw-python/elabftw-python-0.1.0.wasm
   aruna-cli plugin install elabftw-python --group <group> \
     --setting elab_url=https://elab.example.org --setting sync_user=<sync user id> \
     --setting aruna_url=https://portal.example.org \
     --setting bucket=/<realm>/g/<group>/data/<node>/<bucket> --setting prefix=<prefix> \
     --grant 'read=/<realm>/g/<group>/data/<node>/<bucket>/<prefix>/**' \
     --grant 'write=/<realm>/g/<group>/meta/elabftw/**' \
     --secret elab=group:elab-key
   ```

3. **Create the bucket and the storage account's S3 credential** on the receiver node, scoped to
   eLabFTW's prefix. Omitting `--expires` creates a key that never expires.

   ```sh
   aruna-cli s3 credential create --group <group> --account <account id> \
     --path '<bucket>/<prefix>/**' --expires 365d
   ```

4. **Point eLabFTW at the bucket.**
   - Set `ELAB_AWS_ACCESS_KEY` and `ELAB_AWS_SECRET_KEY` to the key pair.
   - In Sysconfig under the "Uploads" tab, enable S3 storage with the receiver's endpoint,
     path-style requests, bucket `<bucket>`, and prefix `<prefix>`.

5. **Mark the experiments to sync.** Add the sync tag and grant the sync user write access (list
   it in `canwrite`, or set `canwrite_base` to Team or wider). Without write access, the plugin
   syncs one-way from eLabFTW to Aruna and marks the link `no_write`.

Bucket notes:

- Every run lists `<bucket>/<prefix>/` first; a missing bucket fails the run with a hint.
- You can share the bucket with other uses, though any group member with `WRITE` on the prefix can
  overwrite eLabFTW's objects. Restrict `WRITE` on the prefix to the storage account where
  possible.

## How changes are synced

- **Fingerprints.** The plugin stores one fingerprint per link covering title, tags (excluding the
  sync tag), body, and body format.
- **One side changed.** Its entire record is copied to the other side.
- **Both sides changed.** The link is marked `conflict` and nothing is written until a manual run
  picks a side, even when each side edited a different field.
- **Interrupted writes.** Before making changes, the plugin records a pending marker on the link.
  If a run stops mid-write, the next visit re-links equal records and marks differing ones
  `conflict`, so a revert made in the meantime is never overwritten.
- **Bodies.** After writing to eLabFTW, the plugin copies eLabFTW's stored body back to the
  dataset as `text` (and plain text as `description`). eLabFTW's HTML sanitizer may alter the
  markup. Editing only `description` in Aruna is not synced.
- **Dataset creation.** Each experiment gets one dataset keyed by `elabftw/<id>`. If initial
  creation is cut short and the experiment changes in the meantime, the link is marked `conflict`.
- **Uploads** become `File` entities with `@id` `elabftw/uploads/<id>`. Properties added in Aruna
  (such as `license`) stay when an upload changes, and unrelated file entities are left alone.
- **Deletes** are never propagated. A link whose experiment, sync tag, or dataset disappears is
  marked `gone`. A dataset counts as gone only after a direct read finds it missing.

## The walk

Each timer run resumes a single walk from where the previous run stopped:

1. through the group's datasets,
2. through the tagged experiments,
3. then back to the start for the next cycle.

- A run stops picking up new links after 40 seconds or when its host budget runs low, saving its
  position for the next run.
- Edits made in eLabFTW reach Aruna when the walk visits that link; edits made in Aruna go out
  immediately via the `dataset_updated` event.
- A link that repeatedly interrupts its run is marked `failed` and skipped for the rest of the
  cycle so it cannot hold up other links.

## Manual runs

Start manual actions with `aruna-cli plugin run <install id> --input '<json>'`. The JSON fills the
`[manual]` form in `plugin.toml`; omitted fields keep their defaults (`false`, `0`, or empty),
which means unset.

| Input | Effect |
| --- | --- |
| `{"report": true}` | Marked and unlinked entries (at most 48 KiB per page), with `next` while more follow |
| `{"report": true, "next": "<next>"}` | Next page of the report (`next` is the cursor returned by the previous page) |
| `{"resolve": <experiment id>, "keep": "elabftw"}` | eLabFTW's record wins; `"aruna"` lets Aruna's win |
| `{"experiment": <id>}` | Syncs one experiment now, or enrolls it |

### Marks

| Mark | Meaning |
| --- | --- |
| `conflict` | Both sides changed, or an interrupted write left differing records |
| `too_large` | The experiment or its writes exceed size limits |
| `gone` | The experiment, sync tag, or dataset is gone |
| `no_write` | The sync user lacks write access |
| `blocked` | A link field clashes with a user field of another type |
| `failed` | Sync failed, with the reason |
| `unlinked` | In the report only: an entry without a link |
| `unfinished` | In the report only: an enrollment that did not finish |

## Size limits

The plugin runtime allows 1 MiB per request or response, and 16 MiB total and 1000 host calls per
run.

- **Bodies.** Because eLabFTW returns the body twice (`body` and `body_html`), bodies up to a few
  hundred KiB fit and sync; larger experiments are marked `too_large`, even though eLabFTW's own
  limit is much higher.
- **Pre-write checks.** Before sending a body to eLabFTW, the plugin estimates the response size
  and skips writes whose response would not fit in 1 MiB.
- **Growing bodies.** eLabFTW's HTML sanitizer can enlarge a body several times over (for example
  by repeating formatting elements around each block), and Markdown is rendered into `body_html`.
  - A body that grows past the 1 MiB host limit is marked `too_large` until someone shortens it in
    eLabFTW.
  - A manual run with `"keep": "elabftw"` then clears the mark.
- **Large changes.** A link whose writes exceed one run's budget (such as a very large tag update)
  is marked `too_large`.

## Accepted overwrite windows

Because eLabFTW has no conditional updates:

- A user edit made in the few seconds between the plugin's read and write of the same experiment
  is overwritten.
- Two plugin runs touching the same link at the same moment can result in a `conflict` mark, which
  a manual run settles.

## Tests

Run the unit tests from this directory with `uv`:

```sh
uv run --no-project --python 3.12 python -m unittest discover -s tests -t . -p 'test_*.py'
```

`runtime/wasm-host/tests/elabftw_python.rs` builds the plugin and runs it in the WASM runtime. It
is ignored by default; run it with:

```sh
cargo test -p aruna-wasm-host --test integration -- --ignored elabftw_python::
```
