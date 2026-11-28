<!-- Setup and behavior of the eLabFTW example plugin that syncs experiments and datasets. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# eLabFTW sync example

`elabftw-sync` connects eLabFTW experiments with Aruna datasets and keeps them in sync both ways.
eLabFTW stores its uploads in an Aruna bucket through Aruna's S3 API, so file bytes are stored
only once.

Requires eLabFTW 6.0 or later. Because eLabFTW 6.0 has no webhooks, the plugin polls every five
minutes.

## What it syncs

- **From eLabFTW.** Any experiment tagged `aruna` (setting `tag`) gets a matching dataset at
  `meta/elabftw/<id>`.
- **From Aruna.** Any dataset created under `meta/elabftw/` gets a matching experiment with that
  tag.
- **Both directions.** Title, tags, and body.
- **eLabFTW to Aruna only.** Status, creation date, and owner, mapped to `creativeWorkStatus`,
  `dateCreated`, and `author`. Each upload becomes a `File` entity.

### Files from other sources

- Files added to the dataset outside eLabFTW are not listed back in the experiment.
- The "Aruna dataset" extra field links to the dataset in the portal, which lists all of its files
  with paging.
- Everything the plugin writes into an experiment stays constant in size regardless of how many
  files the dataset contains.

### Where the link is stored

Each link is tracked in three places:

- plugin state,
- the dataset's `identifier.elabftw`,
- the experiment's "Aruna dataset" and "Aruna dataset id" extra fields.

These fields are written once per link and left untouched afterward. Any "Aruna files" field from
an earlier build is preserved as it is.

## Requirements

- **One Aruna node** must host the S3 credential, eLabFTW's bucket, and the plugin's receiver. A
  credential works only on the node that issued it, and the plugin reads object metadata only on
  its receiver.
- **A dedicated eLabFTW sync user**, such as `aruna-sync`: a regular team member without admin
  rights, holding a read-write API key.
- **A group service account** for eLabFTW's S3 storage (do not reuse the plugin's own service
  account).

## Setup

These steps require group admin rights. Replace `<realm>`, `<group>`, `<node>`, and `<bucket>`
with your own values. `<prefix>` is eLabFTW's storage prefix without leading or trailing slashes
(such as `elabftw`).

1. **Create the group secret** holding the sync user's API key (kind `header`):

   ```json
   POST /api/v1/data/groups/<group>/secrets
   { "name": "elab-key", "kind": "header", "settings": { "header": "Authorization" },
     "fields": { "value": "<api key>" } }
   ```

2. **Build, publish, and install the plugin.** The grants confine it to its own namespace within
   the group:

   ```sh
   aruna-cli plugin build plugins/examples/elabftw
   aruna-cli plugin publish target/wasm32-unknown-unknown/release/elabftw-sync-0.1.0.wasm
   aruna-cli plugin install elabftw-sync --group <group> \
     --setting elab_url=https://elab.example.org --setting sync_user=<sync user id> \
     --setting aruna_url=https://portal.example.org --setting writers=3,group:4 \
     --setting bucket=/<realm>/g/<group>/data/<node>/<bucket> --setting prefix=<prefix> \
     --grant 'read=/<realm>/g/<group>/data/<node>/<bucket>/<prefix>/**' \
     --grant 'write=/<realm>/g/<group>/meta/elabftw/**' \
     --secret elab=group:elab-key
   ```

   - Experiments created by the plugin are readable by the team (`canread_base` Team).
   - They are writable by their owner, the sync user (`canwrite_base` User), and anyone listed in
     `writers` (eLabFTW user IDs and `group:<id>` entries for team groups).
   - Outbound traffic is restricted to `/api/v2/experiments` on `elab_url` using `GET`, `POST`,
     and `PATCH`.

3. **Find the receiver node** with `aruna-cli plugin installs --group <group>`. The receiver is
   the first eligible holder of the group's root metadata bucket. If `<node>` in your `bucket`
   setting points to a different node, remove the install and reinstall using the receiver node.

4. **Create the bucket and the storage account's S3 credential** on the receiver node. The
   account's role needs `WRITE` on `/<realm>/g/<group>/data/<node>/<bucket>/<prefix>/**`.

   ```sh
   aruna-cli s3 credential create --group <group> --account <account id> \
     --path '<bucket>/<prefix>/**' --expires 365d
   ```

   - The credential is scoped to `<bucket>/<prefix>/**` with `WRITE` (which also allows reads).
   - With an empty prefix, use `<bucket>/**` to cover the whole bucket.
   - Omitting `--expires` creates a key that never expires.
   - Save the access key and secret immediately; they are shown only once.

5. **Point eLabFTW at the bucket.**
   - Set `ELAB_AWS_ACCESS_KEY` and `ELAB_AWS_SECRET_KEY` in eLabFTW's container environment.
   - In Sysconfig under the "Uploads" tab, enable S3 storage with the receiver's S3 endpoint,
     path-style requests, bucket `<bucket>`, and path prefix `<prefix>`.
   - Restart eLabFTW.

6. **Mark the experiments to sync.** Add the sync tag and grant the sync user write access (list
   it in `canwrite`, or set `canwrite_base` to Team or wider). Without write access, the plugin
   syncs one-way from eLabFTW to Aruna and marks the link `no_write`.

To rotate the credential before expiry: create a new key, update eLabFTW's container secrets,
restart eLabFTW, and revoke the old key.

Every run lists `<bucket>/<prefix>/` first. If the bucket is missing or lives on another node, the
run fails with a message naming the expected receiver.

## Shared buckets

You can share the bucket with other uses, keeping a few limits in mind:

- Any group member with `WRITE` on `<bucket>/<prefix>` can overwrite or delete objects that
  eLabFTW references, causing eLabFTW to serve different bytes or broken downloads under the old
  name.
- Where possible, restrict `WRITE` on the prefix to the storage account through a role or request
  policy.
- Daily reconciliation compares each upload's size against the stored object and marks the link
  `changed_in_storage` if they differ. It cannot compare hashes.

## How changes are synced

- **One run per link.** Each run reserves a link in plugin state before changing anything so two
  runs never modify the same link concurrently. If another run already holds a link, the second
  run skips it.
- **Field by field.** Each field is compared against a snapshot of what both sides held after the
  last sync. A field changed on only one side is copied to the other, changes to different fields
  merge, and tags changed on both sides merge tag by tag.
- **Conflicts.** If both sides change the same field to different values, nothing is overwritten.
  The link is marked `conflict` until a manual run resolves it.
- **Deletes** are never propagated. A link whose experiment, tag, or dataset disappears is marked
  `gone`.
- **File entities** are merged in place instead of rebuilt, so properties added in Aruna (such as
  `license`) survive upload updates.
- **Retried creates.** Dataset creation is keyed by `elabftw/<experiment id>`, so a retry returns
  the same dataset. An experiment creation with an unknown outcome, or whose run stopped before
  saving the result, waits until a lookup finds the experiment or an operator settles it manually.

## Bodies

Experiment bodies are stored on the dataset using three properties:

- `text`: the raw body as eLabFTW stores it,
- `description`: plain text,
- `encodingFormat`: `text/html` or `text/markdown`.

How body updates behave:

- eLabFTW sanitizes HTML bodies on every save. After writing a body, the plugin copies eLabFTW's
  stored form back to the dataset so `text` and `description` stay aligned.
- Markup-only changes (such as attribute order or quote style) are ignored as cosmetic. Changes to
  text, whitespace, links, or formatting count as real changes. Markdown is compared byte for
  byte.
- Editing only `description` in Aruna replaces the eLabFTW body with that plain text (paragraphs
  and line breaks for HTML, or verbatim for Markdown), discarding earlier formatting.
- When both `text` and `description` change and disagree, `text` wins.

## Accepted overwrite windows

Because eLabFTW has no conditional updates, the plugin reads an experiment right before writing. A
user edit made between that read and the write can be overwritten for:

- the title, during a title write;
- the body, during a body write (eLabFTW may retain a revision of the previous body, though not
  after a small change to a recently edited experiment);
- extra fields on the experiment, once per link when the plugin initializes its link fields with
  `metadatamerge` (or again if someone deletes one).

Tags and other fields are not affected.

- If someone holds an experiment open in exclusive edit mode, the plugin's write is blocked and
  retried later.
- If a user-defined extra field shares a link field's name with an incompatible type, the link is
  marked `blocked` until the experiment changes.

## Reconciliation and reports

Once a day, the plugin checks every linked pair in small chunks across runs. When values differ
even though neither side changed since the last sync, the link is marked `out_of_sync` along with
the differing fields. Each pass writes one summary line to the run log.

### Manual runs

Start manual actions with `aruna-cli plugin run <install id> --input '<json>'`. The JSON fills the
`[manual]` form in `plugin.toml`; omitted fields keep their defaults (`false`, `0`, or empty),
which means unset.

| Input | Effect |
| --- | --- |
| `{"report": true, "after": 0}` | One page of marked links (at most 100), totals per mark, and `next` while more follow |
| `{"resolve": <experiment id>, "keep": "elabftw"}` | Marked fields take eLabFTW's values; `"aruna"` takes Aruna's |
| `{"resolve_create": "<dataset id>", "experiment": <id>}` | Links an experiment found after an unknown create |
| `{"resolve_create": "<dataset id>", "absent": true}` | Allows a new create after you verified eLabFTW has none |
| `{"reconcile": true}` | Starts a full reconciliation now |
| `{"experiment": <id>}` | Syncs one experiment now |

### Marks

| Mark | Meaning |
| --- | --- |
| `conflict` | The same field changed on both sides |
| `out_of_sync` | Values differ even though neither side changed |
| `changed_in_storage` | An upload's size differs from the stored object |
| `too_large` | A body, API response, or entity exceeds size limits |
| `gone` | The experiment, tag, or dataset is gone |
| `blocked` | A user field clashes with a link field |
| `no_write` | The sync user lacks write access |
| `unknown_create` | An experiment create has an unknown outcome |
| `failed` | Sync failed with a reason; retried after 15 minutes |
| `unfinished` | The run's budget ran out mid-link; the next run resumes |

## Limits

- **Request and response size.** Each eLabFTW request or response and each dataset read or write
  must fit within 1 MiB. Because eLabFTW returns the body twice (`body` and `body_html`), bodies
  up to a few hundred KiB fit and sync; larger ones are marked `too_large`, even though eLabFTW's
  own limit is much higher.
- **Run budget.** Every run stays within roughly 900 host calls and 15 MiB (below the runtime's
  1000-call and 16 MiB ceiling). Failed links, the quick pass, and reconciliation share this
  budget and pause where it runs out: the quick pass saves its listing offset, dataset file
  pages accumulate in state across runs, and storage checks save their position.
- **File pages.** Dataset file pages are read across runs. Only the plugin's own file entities
  (one per eLabFTW upload) are stored in state, split into parts of at most 64 KiB each; unrelated
  files are skipped.
  - A single own entity larger than 64 KiB gets its own state entry.
  - One larger than the 256 KiB state value limit marks the link `too_large`.
  - Every part counts toward the 16 MiB plugin state cap per install.
- **State per link.** Plugin state uses about 500 bytes per link plus its tag set (while below
  8 KiB), fitting roughly 30,000 links within the 16 MiB per-install limit.
- **Metadata profiles.** `text`, `description`, `encodingFormat`, `creativeWorkStatus`,
  `dateCreated`, `author`, and file `sha256` are schema.org and RO-Crate terms. If a group
  metadata profile rejects any of them, dataset writes will fail; check the profile before
  installing.
