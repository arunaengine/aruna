<!-- Contributor guide: where to report issues and how to work on the code. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Contributing

Thank you for your interest in Aruna. Please follow our [Code of Conduct](CODE_OF_CONDUCT.md).

## Report issues and ideas

Open a [GitHub issue](https://github.com/arunaengine/aruna/issues) for bug reports and feature
requests.

## Before you start

- Create an issue or a draft PR first, so contributors can discuss the approach.
- Automated contributors must have permission before they publish one.
- Read [REPO_STRUCTURE.md](REPO_STRUCTURE.md). It shows where new behavior belongs and follows the
  request and startup paths end to end.
- Read the root [STYLE.md](STYLE.md). It owns all naming, folder, comment and fixture rules: the
  folder threshold, the shared-prefix exception, term limits and hoisting. Apply it directly
  instead of keeping a local copy.

### Where behavior lives

| Behavior | Location |
| --- | --- |
| Bucket, object, multipart and access operations | `domain/ops-data/src/s3/<family>/` |
| Routes | `frontends/api/src/routes/{execution,access,storage}/` |
| Records | `domain/core/src/structs/{placement,identity,storage,execution}/` |
| Effect adapters | `runtime/runner/src/effect_adapters/` |

See [REPO_STRUCTURE.md](REPO_STRUCTURE.md) for the full map.

## Toolchains

- Builds use stable `1.99.1` from `rust-toolchain.toml`.
- Linting pins `nightly-2026-09-14`. Install it if it is missing:

  ```bash
  rustup toolchain install nightly-2026-09-14 -c rustfmt -c clippy
  ```

## Local checks

| Command | What it does |
| --- | --- |
| `just lint` | Style checker self-tests and checker, plus the same formatting and Clippy commands as CI |
| `just check` | Compiles every supported feature selection |
| `just test` | Runs the nextest and doctest commands (needs `cargo-nextest`) |

- During local work, run focused checks for the behavior you changed, then `just lint`.
- Do not run the general test suite per edit or commit.
- Documentation-only changes need reference and formatting checks.

## Run selected tests

Most crates with several `tests/` files consolidate them into one test binary:

- `integration` in library crates,
- `regimes` in `apps/node`, grouped under seven regime modules.

Run them with nextest, which starts every test in its own process.

- **One file of a consolidated binary.** Select it by module prefix with
  `-E 'test(/^<file>::/)'`. In `apps/node`, add the regime prefix:

  ```bash
  cargo nextest run -p aruna --test regimes -E 'test(/^storage_regime::s3_operations::/)'
  ```

- **Separate integration test targets.** Crates such as `elabftw-sync` select a file by target name
  instead:

  ```bash
  cargo nextest run -p elabftw-sync --test bodies
  ```

## Pull requests and CI

- After you submit a PR, the full checks run in parallel CI jobs against its final revision.
- All required PR checks must pass before merge.
- A failed, partial or earlier run is not a pass. Rerun affected checks after corrections.
- Use the pinned Rust toolchain, independent CI workspaces and bounded aggregate concurrency.

[CI](.github/workflows/ci.yml) is the upstream check reference. It also runs the S3 and Docker
backend checks, dependency and shell checks, and deployment recipe checks. The local recipes do not
cover the entire CI matrix.
