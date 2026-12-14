# Builds the workflow coordinator image: a Cargo release build, then a non-root runtime stage.
# Image: ghcr.io/arunaengine/aruna-coordinator
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

# The build context is the repository root, which holds the contract crate and its workspace.
FROM rust:1.100.1-trixie@sha256:df62ac7989cb1de3fe91497ed50fdb5148534baafcb75bdabef0a5f7b965f7a2 AS builder
WORKDIR /build
ENV CARGO_NET_GIT_FETCH_WITH_CLI=true
# mold and clang back `.cargo/config.toml`, which only applies to the gnu target.
RUN apt-get update \
    && apt-get install -y --no-install-recommends clang cmake mold git \
    && rm -rf /var/lib/apt/lists/*
COPY . .
RUN cargo build --release --locked --manifest-path apps/coordinator/Cargo.toml \
    && mkdir -p /opt/aruna \
    && ln -s /run/aruna-coordinator /opt/aruna/session-helper

FROM gcr.io/distroless/cc-debian13@sha256:d3060f1f46d2e4b2e11b5dfc1244df4402ec9f3e3cc2ecca5eae6bd1ee76890a
WORKDIR /run
COPY --from=builder /build/apps/coordinator/target/release/aruna-coordinator .
COPY --from=builder /opt/aruna /opt/aruna
# The node starts it with a read-only root and no network; it writes only below /tmp.
USER 65532:65532
ENTRYPOINT [ "/run/aruna-coordinator" ]
