<!-- Native Git, Git LFS and ARCitect guide: setup, behavior and limits. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Native Aruna Git, LFS and ARCitect

Every metadata document automatically gets an ARC Git repository during metadata materialization.
You can clone it, push commits, and store large files with Git LFS.

How it works:

- Aruna's own REST listener serves both Git and Git LFS.
- The node combines Git's HTTP backend, an Aruna receive helper, and a pinned version of ARCtrl
  for ISA conversion.
- LFS bytes flow through Aruna's regular authorization, routing, quota, checksum, and
  versioned-object operations.

## Get started

### Find the repository

Repository creation is asynchronous, with the initial commit appearing once accepted metadata
finishes converting. Older documents without a repository are also initialized automatically on
authorized Git access.

Fetch a document's Git URLs and conversion status:

```bash
curl --fail-with-body \
  -H "Authorization: Bearer $ARUNA_TOKEN" \
  "$ARUNA_API_URL/api/v1/metadata/$ARUNA_DOCUMENT_ID/git"
```

The response contains:

| Field | Meaning |
| --- | --- |
| `clone_url` | The Git URL |
| `lfs_url` | The LFS URL |
| `bucket` | The bucket that holds LFS objects |
| `revision` | The source revision |
| `commit` | The snapshot commit |
| `error` | Any conversion error |

Missing required fields or local data surfaces as an error instead of producing an invalid
snapshot.

Git URLs follow this format:

```text
https://node.example/api/v1/git/<document-id>.git
```

### Sign in

- Use a Git credential manager with username `aruna` and an Aruna bearer token as the password.
- Native Git accepts bearer tokens only; S3 access secrets do not work here.
- Always use HTTPS outside loopback.

### Access and buckets

- The node creates a group-local `datasets-<group-id>` bucket through ordinary bucket operations.
- LFS objects pushed before this naming convention existed remain readable in their recorded
  `arc-<group-id>` bucket.
- Your token needs matching `READ` or `WRITE` grants on the document and on the repository's
  `git-lfs/<document-id>/` prefix in its bucket.
- Restricted tokens keep all of their restrictions.

## What the server accepts

| Supported | Refused |
| --- | --- |
| Multiple branches | Non-fast-forward branch replacement |
| Merges through normal fast-forward ref updates | Replacing an existing tag |
| Lightweight and annotated commit tags | Deleting `main` |
| Atomic pushes | Writes to the reserved `aruna` branch, which holds server-generated metadata snapshots |
| Branch and tag deletion | Tags that do not resolve to commits |
| | Symlinks, submodules, and alternate `.lfsconfig` endpoints |

### Limits

| Limit | Value |
| --- | --- |
| Git request and response bodies | 64 MiB |
| LFS uploads | The node's RO-Crate source-size limit; uploads stream to storage |
| Distinct commits per push (new commits plus updated ref targets) | 128 |
| Paths per tree | 10,000 |

Store large files with Git LFS. A dataset that needs more paths gets no snapshot, and the `error` of
its repository status says so.

### Checks before a push becomes visible

Before ref updates become visible, validation checks:

- ISA workbooks, required investigation sections, and values,
- study and assay registrations,
- local data references,
- the CWL v1.2 schema,
- that referenced LFS objects are available.

What validation does not cover:

- The CWL reference validator permits ARC-local imports only; it does not run workflows or fetch
  external resources.
- External-resource availability, scientific correctness, and readiness for publication or
  reproduction are not certified.

LFS mappings pin exact `VersionId`s even when S3 key heads advance, though an administrative
version purge can still remove those bytes. Git repository maintenance and publication validation
are handled separately.

## Holders and history

Git state is replicated across document holders instead of living on a single node:

- Every push, server snapshot, and LFS lock is stored as a Git record on the metadata document's
  topic, alongside its metadata events.
- Git packs are stored as Aruna objects.
- Each document holder keeps a disposable cache under `storage_path/git` and rebuilds it from the
  replicated records, so any holder can serve clones, fetches, pushes, and LFS downloads.

### Competing pushes

- A ref update applies when its old value matches or it fast-forwards.
- If two holders accept competing updates to one ref, every holder converges on the same winner.
- The losing update is kept under `refs/conflicts/<ref>/<record id>` (for example
  `refs/conflicts/heads/main/<record id>`) so nothing pushed is dropped. Fetch and merge it to
  resolve the race.

### Files and locks

- A `File` entity whose `contentUrl` names an exact Aruna object version appears in the ARC as an
  LFS pointer to that object. Downloading it requires `READ` on the object.
- Objects the snapshot's author cannot read stay out of the ARC files while their metadata entities
  remain intact.
- LFS locks use the standard Git LFS lock API under `/git/{repository}/info/lfs/locks`. A lock is
  a replicated claim where the earliest claim on a path wins on every holder.
- Any push modifying a path locked by another user is rejected until that lock is released.

### History size

Neither metadata nor Git history has a hard cap:

- **Metadata events** are grouped into windows of 1024 events or 16 MiB per document. Before a
  window fills, a holder writes a checkpoint event with the current graph state, and the next
  window begins there.
- **Writers.** Each node writes to a document through a single CRDT actor, so vector clocks scale
  only with the number of writing nodes regardless of how many edits occur.
- **Git records** follow the same pattern: after 256 new records, a holder writes a Git checkpoint
  with the current refs and locks plus the packs and records added since the previous checkpoint.

## Versions API

You can inspect and update the same history as plain JSON under `/api/v1/metadata/{document_id}`
without Git:

- A version corresponds to one commit.
- `main` holds live metadata, `aruna` holds server-generated graph snapshots, and other branches
  are drafts.
- URL-encode branch and tag names in URL paths.

| Endpoint | Purpose |
| --- | --- |
| `GET /versions?branch=&since=&limit=&cursor=` | Versions on a branch, newest first; `since=main` excludes commits already on `main` |
| `GET /versions/{version}` | One version and the files it changed |
| `GET /versions/{version}/rocrate` | ISA-derived RO-Crate of a version |
| `GET /compare?from=&to=` | Changed entities, properties, and files between two versions; without `from`, everything counts as added |
| `GET`, `POST /branches`; `DELETE /branches/{name}` | List branches with their head version, create and delete them |
| `PUT /branches/{name}/rocrate` | Save new metadata on a draft branch as a new version |
| `POST /branches/{name}/merge` | Merge into another branch; merging into `main` updates live metadata |
| `GET`, `POST /tags`; `DELETE /tags/{name}` | List, create, and delete tags |
| `GET /conflicts`; `POST /conflicts/{id}/merge`; `DELETE /conflicts/{id}` | Review, merge, or discard kept conflicts; a kept tag can only be discarded |

### Writes and errors

- Write endpoints accept `If-Match` with the branch head (or tag version) you last saw and return
  `412` if it has moved.
- Error responses carry a `code`: `not_holder`, `not_found`, `branch_missing`, `stale`, `exists`,
  `locked`, `refused`, or `git_unavailable`.

### Merges

- A merge returns `409` if both sides changed the same metadata property to different values or
  edited the same non-metadata file. Nothing changes on a `409`; update the draft to the desired
  values and merge again.
- Conflicts in ISA workbooks and RO-Crate files are resolved automatically by merging the metadata
  and regenerating those files.
- Server-generated versions record the Aruna user in an `Aruna-User` commit trailer, exposed as
  `author.user_id`. Only commits created by this node are trusted for it.

## Metadata representation

The implementation follows DataPLANT's
[ISA RO-Crate mapping](https://github.com/nfdi4plants/isa-ro-crate-profile/blob/release/profile/isa_ro_crate_mapping.md)
and the
[ARC 2.1 specification](https://github.com/nfdi4plants/ARC-specification/blob/2.1/ARC%20specification.md).
The ISA RO-Crate profile is a draft, and the converter is pinned to ARCtrl 3.2.1.

| ISA concept | RO-Crate representation |
| --- | --- |
| Investigation, study, assay | `Dataset`, distinguished by `additionalType`, linked with `hasPart` |
| Title, description, identifier | `name`, `description`, `identifier` |
| Public release date, people | `datePublished`, `creator` with `Person` entities |
| Experimental process and protocol | `LabProcess` and `LabProtocol`, with inputs, results, and protocol links |
| Sources, samples and materials | `Sample` entities |
| Data files | `File` entities |
| Ontology annotations | `DefinedTerm` and ontology identifiers |
| Parameters, characteristics, factors, units | `PropertyValue`, including property and unit identifiers |

### Creating and exporting metadata

- `POST /api/v1/metadata` creates an RO-Crate from scaffold fields or accepts supplied RO-Crate
  JSON-LD.
  - Scaffold creation uses RO-Crate 1.3; supplied 1.2 and 1.3 crates preserve their original
    version.
  - Every document has a root `Dataset` linked to its data and contextual entities.
- `GET /api/v1/metadata/{document_id}/rocrate` exports that document's metadata graph.

### From the graph to the ARC

- **Materialization** converts the selected metadata into ISA workbooks and a derived
  `ro-crate-metadata.json`. Generic crates become investigation-only ARCs with their supplied
  fields; no studies, assays, or experimental facts are invented.
- **`aruna-metadata.json`** keeps the exact selected Aruna JSON-LD, including its original 1.2 or
  1.3 context, identifiers, and fields outside ISA. The ARCtrl-derived representation uses its
  supported RO-Crate 1.2 context, so no source information is discarded.
- **The protected `aruna` branch** records snapshots, each naming its source event in an
  `Aruna-Revision` trailer. `main` fast-forwards automatically while it still matches the previous
  snapshot.
- **After a client edits `main`,** subsequent graph edits arrive as a merge commit with parents
  `main` and `aruna`:
  - `aruna-metadata.json` and the derived `ro-crate-metadata.json` are updated.
  - ISA workbooks are replaced only when their ISA meaning differs from the graph.
  - Client files, data, and LFS pointers stay untouched.
  - In a plain RO-Crate, an LFS pointer that is still the one Aruna wrote follows the dataset: it is
    replaced with the file and removed when the file is taken out of the dataset.
  - Pull before pushing again, as with any shared Git branch.

### From a push to the graph

- **Pushing to `main`** merges changes back into the metadata document:
  - Only values changed between the old and new `main` are applied, drawing from ISA workbooks and
    `aruna-metadata.json`.
  - Graph fields that ISA cannot express (such as keywords or custom properties) stay intact.
  - ISA IDs such as `#Person_Ada_Lovelace` are matched against existing graph entities.
  - Pushes whose metadata cannot be merged are refused.
- **Timing.** The merge runs as the pushing user right after the push is recorded, onto the live
  graph so concurrent edits are kept. If a node stops before finishing it, it applies the merge on
  restart. REST merges into `main` work the same way.
- **Commit IDs and bytes.** Pushing preserves incoming commit IDs and raw spreadsheet bytes.
- **Current ISA-derived metadata** for any branch, tag, or commit comes from
  `GET /api/v1/metadata/{id}/git/rocrate?revision=main`, which names the exact resolved commit.
  Any stale `ro-crate-metadata.json` committed by a client is ignored.
- **Other branches are drafts.** They never alter the live metadata document until merged into
  `main`.
- **LFS uploads** store raw bytes and exact versions, while ISA annotations determine their
  scientific role.

### Data references

- Referenced local data must come through Git or Git LFS.
- Generation can reuse files already present on `main`; it never invents empty payloads or
  downloads arbitrary URLs.
- A structurally valid working ARC may still lack contacts, assays, workflows, or evidence needed
  for publication.

## Runtime requirements

- Native hosting requires Unix, Git, and Python 3.13 with `runtime/blob/arc-requirements.txt`.
- The container image includes Git, Python, ARCtrl, and the CWL validator.
- Generated commits are not signed yet. They use the service author `Aruna <git@aruna.local>` with
  matching author and committer timestamps.
- If runtime or storage infrastructure is missing, work stays pending for retry.

## ARCitect client patch

`arcitect.patch` applies to ARCitect revision `ce986322028973b59cbcb93b462dcb614741e385` (package
version 1.7.0) and adds only the client changes needed for authenticated custom remotes:

- Enable Commit and DataHUB Sync without a GitLab login.
- Read the configured Git author identity when no DataHUB user is logged in.
- Enable Push for a selected custom remote (the remote still authenticates every request).

### Use it

1. Apply it in a separate ARCitect checkout with `git apply /path/to/arcitect.patch`.
2. Configure the native Aruna URL as a custom remote and use a credential manager.
3. Open the local ARC in ARCitect.

DataHUB login and the discovery browser remain GitLab-specific.

### Dependency baseline

- The tested baseline is `@nfdi4plants/arctrl@3.0.0-beta.15`, matching ARCitect's manifest.
- A fresh install pulls the newer ARCtrl 3.2.1, which changes the contract API and breaks this
  ARCitect reader even for a local ARC.
- The test pins that declared baseline without changing Aruna's protocol or rewriting ARC
  contents.

## Reproduce the integration test

The ignored `git_native` test starts a temporary Aruna node and native REST listener and checks:

- automatic repository creation without an activation request,
- graph snapshots and ISA-derived commit exports,
- real Git and LFS transfers,
- historical content after an S3 overwrite,
- read-only token denial,
- invalid ARC branches and atomic rejection,
- branches and tags.

When `ARUNA_ARCITECT` is set, it also drives the patched Electron app with Playwright.

### Prepare ARCitect

1. Check out ARCitect at the revision above and apply the patch.
2. Install its dependencies plus `@nfdi4plants/arctrl@3.0.0-beta.15` and `playwright`.
3. Build it with its own npm recipes.
4. Provide Electron's checksum-verified runtime and Xvfb.
5. Set `ARUNA_ARCITECT` to that checkout and `ARUNA_XVFB` to the Xvfb executable.
6. Put Git LFS on `PATH`.

The test uses an isolated profile and Git configuration, preserves existing signing and safety
hooks, and assigns ephemeral ports to ARCitect's unused auxiliary services.

### Run it

```bash
CARGO_BUILD_JOBS=2 RUST_TEST_THREADS=2 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 \
  uv run --no-project --with-requirements scripts/arc-native/requirements.txt \
  sh -c 'export ARUNA_ARC_PYTHON="$(command -v python)"; \
    exec nice -n 19 ionice -c3 cargo test --locked -p aruna --no-default-features \
    --test regimes -- --ignored --nocapture metadata_regime::git_native::'
```

What the test covers:

- The Python helper only generates fixtures and drives clients; it does not serve Git or LFS or
  proxy Aruna requests.
- ARCitect itself performs the clone, LFS fetch, signed commit, and UI Push.
- Assertions check real remote refs and recovered payload bytes instead of trusting a success
  dialog.
- No external DataHUB account is used or modified.

## Access scope

- Repository `READ` covers the complete Git history, including ordinary Git files; choose the
  metadata document's reader scope accordingly. Public grants apply to signed-in readers as well.
- Downloading LFS content also requires object `READ`.
- Native hosting currently requires Unix.
- GitLab-compatible login and discovery APIs are not implemented.
