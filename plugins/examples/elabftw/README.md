<!-- Setup and behavior of the eLabFTW example plugin that syncs experiments and datasets. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# eLabFTW sync example

`elabftw-sync` links eLabFTW experiments with Aruna datasets and keeps them in step both ways.
eLabFTW stores its uploads in an Aruna bucket through Aruna's S3 API, so file bytes exist once.

It needs eLabFTW 6.0 or later. It polls every five minutes, because eLabFTW 6.0 has no webhooks.

## What it syncs

- **From eLabFTW.** An experiment with the tag `aruna` (setting `tag`) gets a dataset at
  `meta/elabftw/<id>`.
- **From Aruna.** A dataset made in Aruna below `meta/elabftw/` gets an experiment with that tag.
- **Both ways.** Title, tags and body.
- **To the dataset only.** Status, date and owner, as `creativeWorkStatus`, `dateCreated` and
  `author`. Each upload becomes a `File` entity.

### Files from other sources

- Files that reach the dataset another way are not listed in the experiment.
- The "Aruna dataset" field links to the dataset in the portal, which lists all its files with
  paging.
- Everything the plugin writes into an experiment keeps a constant size, however many files the
  dataset has.

### Where the link is kept

- in the plugin state,
- in the dataset's `identifier.elabftw`,
- in the experiment's extra fields "Aruna dataset" and "Aruna dataset id".

These fields are written once per link and keep their values. An "Aruna files" field from an
earlier build is left as it is.

## Requirements

- **One Aruna node** holds the S3 credential, eLabFTW's bucket and the plugin's receiver. A
  credential works only on the node that issued it, and the plugin reads object information only
  on its receiver.
- **An eLabFTW user for the sync**, such as `aruna-sync`: a normal team member without admin rights,
  with a read-write API key.
- **A group service account** for eLabFTW's storage, never the plugin's own account.

## Setup

These steps are for a group admin.

- `<realm>`, `<group>`, `<node>` and `<bucket>` stand for your values.
- `<prefix>` is eLabFTW's path prefix: a folder name without slashes at its ends, such as
  `elabftw`.

1. **Create the group secret** with the sync user's API key, of kind `header`:

   ```json
   POST /api/v1/data/groups/<group>/secrets
   { "name": "elab-key", "kind": "header", "settings": { "header": "Authorization" },
     "fields": { "value": "<api key>" } }
   ```

2. **Publish and install the plugin.** The grants keep it to its own part of the group:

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

   - Experiments the plugin creates are readable by the team (`canread_base` Team).
   - They are writable by their owner, the sync user (`canwrite_base` User), and by `writers`:
     eLabFTW user ids, and `group:<id>` for team groups.
   - The connection reaches only `/api/v2/experiments` of `elab_url`, with GET, POST and PATCH.

3. **Find the receiver** with `aruna-cli plugin installs --group <group>`. The receiver is the first
   eligible holder of the group's root metadata bucket. When `<node>` in the `bucket` setting is
   another node, remove the install and install again with the receiver's node.

4. **Create the bucket and the storage account's credential** on the receiver. The account's role
   needs WRITE on `/<realm>/g/<group>/data/<node>/<bucket>/<prefix>/**`.

   ```sh
   aruna-cli s3 credential create --group <group> --account <account id> \
     --path '<bucket>/<prefix>/**' --expires 365d
   ```

   - The credential is confined to `<bucket>/<prefix>/**` with WRITE, which also allows reads.
   - With an empty prefix, the pattern is `<bucket>/**`: the whole bucket.
   - Without `--expires`, the key never expires.
   - The access key and the secret are shown once.

5. **Point eLabFTW at the bucket.**
   - Set the container environment `ELAB_AWS_ACCESS_KEY` and `ELAB_AWS_SECRET_KEY` to the key pair.
   - In Sysconfig, tab "Uploads", choose S3 storage with the receiver's S3 endpoint, path-style
     requests, the bucket name `<bucket>` and the path prefix `<prefix>`.
   - Restart eLabFTW.

6. **Mark the experiments to sync.** Give each one the tag, and write access for the sync user:
   list it in `canwrite`, or set `canwrite_base` to Team or wider. Without write access, the plugin
   syncs only from eLabFTW to Aruna and marks the link `no_write`.

To rotate the credential before it expires: create a new one, update the container secrets,
restart eLabFTW and revoke the old one.

Every run lists `<bucket>/<prefix>/` first. A bucket on another node, or a missing one, fails the
run with a message that names the receiver.

## Shared buckets

The bucket may be shared with other uses.

- Every group member with WRITE on `<bucket>/<prefix>` can replace or delete objects that eLabFTW
  points to. eLabFTW then serves other bytes, or none, under the old name.
- Where the group can, leave WRITE on the prefix to the storage account only, through a role or a
  request policy.
- The daily reconciliation compares each upload's size with the stored object, and marks the link
  `changed_in_storage` when they differ. It cannot compare hashes.

## How changes are synced

- **One run per link.** Every run reserves a link in the plugin state before it changes anything,
  so two runs never change one link at once. A run that finds a link reserved by another run
  leaves it.
- **Field by field.** Each field is compared with a snapshot of what both sides held after the last
  sync. A field changed on one side goes to the other. Changes to different fields merge. Tags
  changed on both sides merge one tag at a time.
- **Conflicts.** The same field changed on both sides to different values is not written. The link
  is marked `conflict` until a manual run settles it.
- **Deletes** are not propagated. A link whose experiment, tag or dataset is gone is marked `gone`.
- **File entities** are merged, never rebuilt. Properties an Aruna user added, such as a `license`,
  stay when an upload changes.
- **Retried creates.** A dataset create is keyed by `elabftw/<experiment id>`, so a retried create
  gives the same dataset. An experiment create whose outcome is unknown, or whose run stopped before
  it saved the outcome, waits until a lookup finds the experiment or a person settles it.

## Bodies

The body is kept in the dataset as:

- `text`, as eLabFTW stores it,
- `description`, as plain text,
- `encodingFormat`, `text/html` or `text/markdown`.

How body changes are handled:

- eLabFTW filters HTML bodies on every save. After the plugin writes a body, the stored form goes
  back to the dataset, so `text` and `description` agree again.
- A change only in markup, such as attribute order or quotes, is cosmetic and is not written
  anywhere. Changed text, whitespace, links or formatting is a change. Markdown is compared byte
  for byte.
- Editing only the `description` in Aruna replaces the eLabFTW body with that text: paragraphs and
  line breaks for HTML, the text as it is for Markdown. Earlier formatting is lost.
- When `text` and `description` both change and disagree, `text` wins.

## Accepted overwrite windows

eLabFTW has no conditional update. The plugin reads an experiment right before it writes. A
person's edit that lands between that read and the write can be lost:

- the title, by the plugin's title write;
- the body, by the plugin's body write. eLabFTW may keep a revision of the earlier body, but not
  after a small change to a recently changed experiment;
- every extra field of the experiment, once per link, when the plugin creates its link fields with
  `metadatamerge` (again after a person deleted one).

Tags and other fields are not affected.

- A person in exclusive edit mode blocks the plugin's writes instead. The link is retried later.
- A user field named like a link field, but with another type, marks the link `blocked` until the
  experiment changes.

## Reconciliation and reports

Once a day, the plugin compares every linked pair, in small chunks across runs. Values that differ
while neither side changed since the last sync mark the link `out_of_sync` with the fields. The run
log gets one summary line per pass.

### Manual runs

Start them with `aruna-cli plugin run <install id> --input '<json>'`. The input fills the
`[manual]` form of plugin.toml. A field left out keeps its default (false, 0 or empty), which means
not given.

| Input | Effect |
| --- | --- |
| `{"report": true, "after": 0}` | One page of marked links (at most 100), the totals per mark, and `next` while more follow |
| `{"resolve": <experiment id>, "keep": "elabftw"}` | The marked fields take the eLabFTW values; `"aruna"` takes Aruna's |
| `{"resolve_create": "<dataset id>", "experiment": <id>}` | Links an experiment found after an unknown create |
| `{"resolve_create": "<dataset id>", "absent": true}` | Allows a new create after you checked eLabFTW |
| `{"reconcile": true}` | Starts a full reconciliation now |
| `{"experiment": <id>}` | Syncs one experiment now |

### Marks

| Mark | Meaning |
| --- | --- |
| `conflict` | The same field changed on both sides |
| `out_of_sync` | Values differ while neither side changed |
| `changed_in_storage` | An upload's size differs from the stored object |
| `too_large` | A body, answer or entity does not fit the limits |
| `gone` | The experiment, tag or dataset is gone |
| `blocked` | A user field clashes with a link field |
| `no_write` | The sync user has no write access |
| `unknown_create` | An experiment create has an unknown outcome |
| `failed` | Failed with the reason; retried after 15 minutes |
| `unfinished` | The run's budget ran out inside the link; the next run goes on |

## Limits

- **Request size.** An eLabFTW answer or request, and a dataset read or write, must each fit 1 MiB.
  The eLabFTW answer holds the body twice (`body` and `body_html`), so bodies of a few hundred KiB
  sync. Larger ones are marked `too_large`. eLabFTW's own limit is far higher.
- **Run budget.** Every run keeps to one budget of about 900 host calls and 15 MiB, below the
  runtime's 1000 calls and 16 MiB. Failed links, the quick pass and the reconciliation share it.
  Each stops where the budget ends: the quick pass keeps its listing offset, a dataset's file pages
  build up in state across runs, and a storage check keeps its position.
- **File pages.** A dataset's file pages are read across runs. Only the plugin's own file entities
  (one per eLabFTW upload) are kept, in parts of at most 64 KiB, each its own state value. Other
  files are read past.
  - A single own entity larger than a part gets a part of its own.
  - One larger than a state value (256 KiB) marks the link `too_large`.
  - Every part counts toward the 16 MiB of plugin state per install.
- **State per link.** Plugin state holds about 500 bytes per link plus its tag set while that stays
  below 8 KiB. About 30 000 links fit in the 16 MiB per install.
- **Metadata profiles.** `text`, `description`, `encodingFormat`, `creativeWorkStatus`,
  `dateCreated`, `author` and the file `sha256` are schema.org and RO-Crate terms. A group metadata
  profile that refuses them on a dataset makes the writes fail. Check the profile before you
  install.
