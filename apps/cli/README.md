<!-- Command line client readme: installation, authentication, and third-party notices for aruna-cli. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# aruna-cli

Command line client for an Aruna realm's REST and S3 APIs.

## Install

Install with Rust 1.100.1 or newer, either from a local checkout or directly from Git:

```bash
cargo install --locked --path apps/cli
cargo install --locked --git https://github.com/arunaengine/aruna aruna-cli
```

Prebuilt archives for Linux (`x86_64`), macOS (`aarch64`), and Windows (`x86_64`) are published on
the [releases page](https://github.com/arunaengine/aruna/releases).

## Sign in

Create a Bearer token in the portal under **Settings > Access > Sign-ins**, then sign in against
your node's API URL:

```bash
aruna-cli login --api https://node.example --token <TOKEN>
aruna-cli whoami
```

- `login` creates a CLI session and stores the token in your OS keyring.
- If you omit `--token`, `aruna-cli` reads the token from standard input.
- In scripts or environments without a keyring, set `ARUNA_API` and `ARUNA_TOKEN` instead.

Run `aruna-cli --help` for the full command list.

## Third-party notice

On Linux, `aruna-cli` bundles a copy of libdbus, built from source, to reach the Secret Service
keyring. libdbus, part of the freedesktop.org D-Bus project, is offered under the Academic Free
License version 2.1 or the GPL version 2; `aruna-cli` uses it under the
[Academic Free License version 2.1](https://spdx.org/licenses/AFL-2.1.html). Its copyright and
license notices are in the `vendor/dbus` folder of the `libdbus-sys` crate.
