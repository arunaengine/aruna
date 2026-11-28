<!-- Native Git, Git LFS and ARCitect guide: setup, behavior and limits. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Native Aruna Git, LFS and ARCitect

Every metadata document gets an ARC Git repository on its own during metadata materialization. You
can clone it, push to it and use Git LFS for large files.

How it works:

- Git and LFS are served by Aruna's own REST listener.
- The node uses Git's HTTP backend, an Aruna receive helper and pinned ARCtrl for ISA conversion.
- LFS bytes use Aruna's ordinary authorization, routing, quota, checksum and versioned-object
  operations.

## Get started

### Find the repository

Creation is asynchronous. The initial commit appears once the accepted metadata has been converted.
Older documents without a repository are also set up on authorized Git access.

Read a document's Git URLs and conversion status:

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

Missing required information or local data produces an error instead of an invalid snapshot.

Git URLs have this form:

```text
https://node.example/api/v1/git/<document-id>.git
```

### Sign in

- Use a credential manager with username `aruna` and an Aruna bearer token as password.
- Native Git passwords are bearer tokens. S3 access secrets do not work here.
- Use HTTPS outside loopback.

### Access and buckets

- The node creates a group-local `datasets-<group-id>` bucket through ordinary bucket operations.
- LFS objects pushed before this bucket name existed stay readable in their recorded
  `arc-<group-id>` bucket.
- The token needs the matching READ or WRITE grants on the document and on the repository's
  `git-lfs/<document-id>/` object prefix in its bucket.
- Restricted tokens stay restricted.

## What the server accepts

| Supported | Refused |
| --- | --- |
| Multiple branches | Non-fast-forward branch replacement |
| Merges through normal fast-forward ref updates | Replacing an existing tag |
| Lightweight and annotated commit tags | Deleting `main` |
| Atomic pushes | Writes to the reserved `aruna` branch, which holds server-made metadata snapshots |
| Branch and tag deletion | Tags that do not resolve to commits |
| | Symlinks, submodules and alternate `.lfsconfig` endpoints |

### Limits

| Limit | Value |
| --- | --- |
| Git request and response bodies | 64 MiB |
| LFS uploads | The node's RO-Crate source-size limit; uploads stream to storage |
| Distinct commits per push (new commits plus updated ref targets) | 128 |
| Paths per tree | 10,000 |

Store large data with LFS.

### Checks before a push becomes visible

Before refs become visible, validation checks:

- ISA workbooks, required investigation sections and values,
- study and assay registrations,
- local data references,
- the CWL v1.2 schema,
- that referenced LFS objects are available.

What validation does not do:

- The CWL reference validator allows only ARC-local imports. It does not run workflows or fetch
  external resources.
- External-resource accessibility, scientific correctness and readiness for publication or
  reproduction are not certified.

LFS mappings keep exact VersionIds when S3 key heads change. An administrative version purge can
still remove those bytes. Git repository maintenance and publication validation are separate work.

## Holders and history

Git state is not tied to one node.

- Every push, server snapshot and LFS lock is a Git record on the metadata document's topic, next
  to its metadata events.
- Packs are stored as Aruna objects.
- Each document holder keeps a disposable cache under `storage_path/git` and rebuilds it from the
  records. So any holder serves clones, fetches, pushes and LFS downloads.

### Competing pushes

- A ref update applies when its old value matches or it fast-forwards.
- When two holders accept competing updates to one ref, one wins on every holder.
- The other is kept as `refs/conflicts/<ref>/<record id>`, for example
  `refs/conflicts/heads/main/<record id>`. Fetch and merge it to resolve the race. Nothing pushed
  is dropped.

### Files and locks

- A `File` entity whose `contentUrl` names an exact Aruna object version appears in the ARC as an
  LFS pointer to that object. Downloading it needs READ on the object.
- An object the snapshot's author cannot read stays out of the ARC. Its entity still describes it.
- LFS locks use the standard Git LFS lock API under `/git/{repository}/info/lfs/locks`. A lock is a
  replicated claim: the earliest claim on a path wins on every holder.
- A push that changes a path locked by another user is rejected until the lock is released.

### History size

Neither history has a hard cap.

- **Metadata events** are counted in windows of 1024 events or 16 MiB per document. Before a window
  fills, a holder writes a checkpoint event with the current graph state, and the next window
  starts there.
- **Writers.** Each node writes a document through one CRDT actor, so vector clocks grow only with
  the number of writing nodes, however many edits there are.
- **Git records** use the same idea. After 256 new records, a holder writes a Git checkpoint with
  the current refs and locks, plus the packs and records added since the previous checkpoint.

## Versions API

The same history is available as plain JSON under `/api/v1/metadata/{document_id}`, without Git.

- A version is one commit.
- `main` holds the live metadata, `aruna` holds the graph snapshots, and other branches are drafts.
- Branch and tag names in paths are URL-encoded.

| Endpoint | Purpose |
| --- | --- |
| `GET /versions?branch=&since=&limit=&cursor=` | Versions of a branch, newest first; `since=main` leaves out main's versions |
| `GET /versions/{version}` | One version and the files it changed |
| `GET /versions/{version}/rocrate` | The ISA-derived RO-Crate of a version |
| `GET /compare?from=&to=` | Changed entities, properties and files between two versions; without `from`, everything counts as added |
| `GET`, `POST /branches`; `DELETE /branches/{name}` | List branches with their head version, create and delete them |
| `PUT /branches/{name}/rocrate` | Save new metadata on a draft branch as a new version |
| `POST /branches/{name}/merge` | Merge into another branch; merging into `main` updates the live metadata |
| `GET`, `POST /tags`; `DELETE /tags/{name}` | List, create and delete tags |
| `GET /conflicts`; `POST /conflicts/{id}/merge`; `DELETE /conflicts/{id}` | Review, merge or discard kept conflicts; a kept tag can only be discarded |

### Writes and errors

- Writes accept `If-Match` with the branch head (or tag version) the client last saw. They answer
  412 when it moved.
- Errors carry a `code`: `not_holder`, `not_found`, `branch_missing`, `stale`, `exists`, `locked`,
  `refused` or `git_unavailable`.

### Merges

- A merge answers 409 when both sides changed the same metadata property to different values, or
  the same non-metadata file. Nothing changes then. Edit the draft to the wanted values and merge
  again.
- Workbook and RO-Crate file conflicts are resolved by merging the metadata and generating those
  files again.
- Server-made versions name the Aruna user in an `Aruna-User` commit trailer, shown as
  `author.user_id`. Only commits this node made are trusted for it.

## Metadata representation

The implementation follows DataPLANT's
[ISA RO-Crate mapping](https://github.com/nfdi4plants/isa-ro-crate-profile/blob/release/profile/isa_ro_crate_mapping.md)
and the
[ARC 2.1 specification](https://github.com/nfdi4plants/ARC-specification/blob/2.1/ARC%20specification.md).
The ISA RO-Crate profile is a draft. The converter is pinned to ARCtrl 3.2.1.

| ISA concept | RO-Crate representation |
| --- | --- |
| Investigation, study, assay | `Dataset`, distinguished by `additionalType`, linked with `hasPart` |
| Title, description, identifier | `name`, `description`, `identifier` |
| Public release date, people | `datePublished`, `creator` with `Person` entities |
| Experimental process and protocol | `LabProcess` and `LabProtocol`, with inputs, results and protocol links |
| Sources, samples and materials | `Sample` entities |
| Data files | `File` entities |
| Ontology annotations | `DefinedTerm` and ontology identifiers |
| Parameters, characteristics, factors, units | `PropertyValue`, including property and unit identifiers |

### Creating and exporting metadata

- `POST /api/v1/metadata` creates an RO-Crate from scaffold fields, or accepts supplied RO-Crate
  JSON-LD.
  - Scaffold creation uses RO-Crate 1.3. Supplied 1.2 and 1.3 crates keep their version.
  - The document has a root Dataset and linked data and contextual entities.
- `GET /api/v1/metadata/{document_id}/rocrate` exports that document's metadata graph.

### From the graph to the ARC

- **Materialization** converts the selected metadata into ISA workbooks and a derived
  `ro-crate-metadata.json`. Generic crates become investigation-only ARCs with their supplied
  fields. No studies, assays or experimental facts are invented.
- **`aruna-metadata.json`** keeps the exact selected Aruna JSON-LD, including its original 1.2 or
  1.3 context, identifiers and fields outside ISA. The ARCtrl-derived representation uses its
  supported RO-Crate 1.2 context. No source information is discarded.
- **The protected `aruna` branch** records snapshots. Each commit names its source event in an
  `Aruna-Revision` trailer. `main` fast-forwards while it still equals the previous snapshot.
- **After a client changed `main`,** graph edits arrive as a merge commit with parents `main` and
  `aruna`.
  - It updates `aruna-metadata.json` and the derived `ro-crate-metadata.json`.
  - ISA workbooks are replaced only when their ISA meaning differs from the graph.
  - Client files, data and LFS pointers stay.
  - Pull before the next push, as with any shared Git branch.

### From a push to the graph

- **A push to `main`** merges into the metadata document.
  - Only values changed between the old and new `main` are applied, from the ISA workbooks and
    `aruna-metadata.json`.
  - Graph fields that ISA cannot express, such as keywords or custom properties, stay.
  - ISA ids such as `#Person_Ada_Lovelace` are matched to existing graph entities.
  - A push whose metadata cannot be merged is refused.
- **Timing.** The merge is applied as the pushing user right after the push is recorded, onto the
  current graph, so edits made in between are kept. A node that stops before applying it applies it
  when it runs again. REST merges into `main` work the same way.
- **Commit IDs and bytes.** A push keeps incoming commit IDs and spreadsheet bytes.
- **Current ISA-derived metadata** for any branch, tag or commit comes from
  `GET /api/v1/metadata/{id}/git/rocrate?revision=main`. The response names the exact resolved
  commit. A stale derived `ro-crate-metadata.json` committed by a client is not used.
- **Other branches are drafts.** They never change the metadata document until they are merged into
  `main`.
- **LFS uploads** store bytes and exact versions. ISA annotations decide their scientific role.

### Data references

- Referenced local data must come through Git or LFS.
- Generation can reuse files already present on `main`. It does not invent empty payloads or
  download arbitrary URLs.
- A valid working ARC can still lack the contacts, assays, workflows or evidence that publication
  needs.

## Runtime requirements

- Native hosting needs Unix, Git and Python 3.13 with `runtime/blob/arc-requirements.txt`.
- The image includes Git, Python, ARCtrl and the CWL validator.
- Generated commits are not signed yet. They have the service author `Aruna <git@aruna.local>` and
  matching author and committer timestamps.
- Missing runtime or storage infrastructure leaves work pending for retry.

## ARCitect client patch

`arcitect.patch` applies to ARCitect revision `ce986322028973b59cbcb93b462dcb614741e385` (package
version 1.7.0). It makes only the client changes needed for authenticated custom remotes:

- Enable Commit and DataHUB Sync without a GitLab login.
- Read the configured Git author identity when no DataHUB user is logged in.
- Enable Push for a selected custom remote. The remote still authenticates every request.

### Use it

1. Apply it in a separate ARCitect checkout with `git apply /path/to/arcitect.patch`.
2. Configure the native Aruna URL as a custom remote, and use a credential manager.
3. Open the local ARC in ARCitect.

Its DataHUB login and discovery browser stay GitLab-specific.

### Dependency baseline

- The tested baseline is `@nfdi4plants/arctrl@3.0.0-beta.15`, as named in ARCitect's manifest.
- A fresh install pulls the newer ARCtrl 3.2.1. It changes the contract API and breaks this
  ARCitect reader, even for a local ARC.
- The test pins the declared baseline without changing Aruna's protocol or rewriting ARC contents.

## Reproduce the integration test

The ignored `git_native` test starts a temporary Aruna node and native REST listener. It checks:

- automatic repository creation without an activation request,
- graph snapshots and ISA-derived commit exports,
- real Git and LFS transfer,
- historical content after an S3 overwrite,
- read-only token denial,
- invalid ARC branches and atomic rejection,
- branches and tags.

With `ARUNA_ARCITECT` set, it also runs the real patched Electron app with Playwright.

### Prepare ARCitect

1. Check out ARCitect at the revision above and apply the patch.
2. Install its dependencies plus `@nfdi4plants/arctrl@3.0.0-beta.15` and `playwright`.
3. Build it with its own npm recipes.
4. Provide Electron's checksum-verified runtime and Xvfb.
5. Set `ARUNA_ARCITECT` to that checkout and `ARUNA_XVFB` to the Xvfb executable.
6. Put Git LFS on `PATH`.

The test uses a private profile and Git configuration, keeps existing signing and safety hooks,
and gives ARCitect's unused auxiliary services ephemeral ports.

### Run it

```bash
CARGO_BUILD_JOBS=2 RUST_TEST_THREADS=2 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 \
  uv run --no-project --with-requirements scripts/arc-native/requirements.txt \
  sh -c 'export ARUNA_ARC_PYTHON="$(command -v python)"; \
    exec nice -n 19 ionice -c3 cargo test --locked -p aruna --no-default-features \
    --test regimes -- --ignored --nocapture metadata_regime::git_native::'
```

What the test does and does not do:

- The Python code in this test generates a fixture and drives clients. It does not serve Git or
  LFS, and it does not proxy Aruna requests.
- ARCitect itself performs the clone, LFS fetch, signed commit and UI Push.
- The test checks the real remote refs and recovered payload bytes, instead of trusting a success
  dialog.
- No external DataHUB account is used or changed.

## Access scope

- Repository READ covers the complete Git history, including ordinary Git files. Choose the
  metadata document's reader scope with that in mind. Public grants also apply to signed-in
  readers.
- LFS content also needs object READ.
- Native hosting currently needs Unix.
- GitLab-compatible login and discovery APIs are not implemented.
