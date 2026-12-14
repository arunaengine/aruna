# Builds the registry image: a Cargo release build, then a distroless runtime stage.
# Image: ghcr.io/arunaengine/aruna-registry
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

FROM rust:1.100.1-trixie@sha256:df62ac7989cb1de3fe91497ed50fdb5148534baafcb75bdabef0a5f7b965f7a2 AS builder
WORKDIR /build
ENV CARGO_NET_GIT_FETCH_WITH_CLI=true
# mold and clang back `.cargo/config.toml`, which only applies to the gnu target.
RUN apt-get update \
    && apt-get install -y --no-install-recommends clang cmake mold git \
    && rm -rf /var/lib/apt/lists/*
COPY . .
RUN cargo build --release --locked -p aruna-registry

FROM gcr.io/distroless/cc-debian13@sha256:d3060f1f46d2e4b2e11b5dfc1244df4402ec9f3e3cc2ecca5eae6bd1ee76890a
WORKDIR /run
COPY --from=builder /build/target/release/aruna-registry .
ENV ARUNA_REGISTRY_LISTEN=0.0.0.0:8080 ARUNA_REGISTRY_DATA=/data
EXPOSE 8080
CMD [ "/run/aruna-registry" ]
