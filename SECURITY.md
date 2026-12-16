<!-- Security policy: which versions receive fixes and how to report a vulnerability. -->
<!-- Copyright (c) 2026 The Aruna Contributors -->
<!-- SPDX-License-Identifier: MIT or Apache-2.0 -->

# Security policy

## Supported versions

Aruna v3 is in public preview. Security fixes go into `main` and ship with the next `3.0.0`
pre-release. Earlier pre-releases receive no separate fixes, so update to the latest one.

## Report a vulnerability

Report a vulnerability in private through GitHub: open the
[Security tab](https://github.com/arunaengine/aruna/security) of this repository and choose
"Report a vulnerability". Do not open a public issue for it.

A useful report names:

- the affected release or commit,
- the component: REST, MCP, S3, SMB, NFS, the peer transport, plugins, applets or the CLI,
- what an attacker can read, change or stop,
- the steps or the smallest input that reproduces it.

## Scope notes

- The attribute-based encryption in `domain/kpabe` has had no independent cryptographic review.
  Reports about it are welcome.
- The keys in the tracked `.env` file are published demonstration keys. A node refuses to start
  on them unless it is told to. Reports about these keys are out of scope.
