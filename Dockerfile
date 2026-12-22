# Builds the node image: a Cargo release build, then a distroless runtime stage.
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0

# CI sets NODE_BINARIES=prebuilt to take both binaries from .prebuilt/ without the source tree.
ARG NODE_BINARIES=compiled

# iroh-doctor does not depend on this repository, so source changes keep this stage cached.
FROM rust:1.100.1-trixie@sha256:df62ac7989cb1de3fe91497ed50fdb5148534baafcb75bdabef0a5f7b965f7a2 AS iroh
# CI passes a cached build in .prebuilt/; the wildcards let the copy match nothing.
COPY .prebuil[t]/iroh-docto[r] /iroh/bin/
# The last release, 0.101.0, fails for every relay; this upstream revision holds the fix. Go back
# to a released version once one includes it.
RUN [ -x /iroh/bin/iroh-doctor ] \
    || cargo install --locked --force --root /iroh \
        --git https://github.com/n0-computer/iroh-doctor \
        --rev c2a70d97b0d84d587be89dc36e2c86ab1cdc9269 iroh-doctor

# glibc, not musl: musl's `cmsghdr` is 4-byte aligned, so noq-udp's receive
# timestamp decode trips its alignment assertion and aborts the process.
FROM rust:1.100.1-trixie@sha256:df62ac7989cb1de3fe91497ed50fdb5148534baafcb75bdabef0a5f7b965f7a2 AS tools
WORKDIR /build
ENV CARGO_NET_GIT_FETCH_WITH_CLI=true
# mold and clang back `.cargo/config.toml`, which only applies to the gnu target.
RUN apt-get update \
    && apt-get install -y --no-install-recommends clang cmake mold git gpg gpg-agent python3 python3-venv \
    && rm -rf /var/lib/apt/lists/*
# Install Python ARC dependencies and copy host runtime tools before `COPY . .`
# so Rust source edits keep these layers cached.
COPY runtime/blob/arc-requirements.txt runtime/blob/arc-requirements.txt
RUN python3 -m venv /opt/arctrl \
    && /opt/arctrl/bin/pip install --no-cache-dir -r runtime/blob/arc-requirements.txt
RUN mkdir -p /git-runtime/usr/bin /git-runtime/usr/lib/git-core \
    && cp /usr/bin/git /usr/bin/gpg /usr/bin/gpg-agent /usr/bin/gpgconf /git-runtime/usr/bin/ \
    && cp -L /usr/bin/python3 /git-runtime/usr/bin/python3 \
    && ln -s python3 /git-runtime/usr/bin/python3.13 \
    && mkdir -p /git-runtime/usr/lib \
    && cp -a /usr/lib/python3.13 /git-runtime/usr/lib/ \
    && cp /usr/lib/git-core/git-http-backend /git-runtime/usr/lib/git-core/ \
    && ldd /usr/bin/git /usr/lib/git-core/git-http-backend /usr/bin/gpg /usr/bin/gpg-agent \
       /usr/bin/gpgconf /usr/bin/python3 /usr/lib/python3.13/lib-dynload/*.so \
       | awk '/=> \// { print $3 }' | sort -u \
       | while read -r lib; do \
           dir="$(realpath "$(dirname "$lib")")" \
           && mkdir -p "/git-runtime$dir" && cp -L "$lib" "/git-runtime$dir/"; \
         done

FROM tools AS compiled
# Stage the website build in .portal-embed, as the image helper does.
# An absent staging directory produces a headless image; PORTAL_EMBED_DIR can override it.
ARG PORTAL_EMBED_DIR=.portal-embed
COPY . .
# One build for both binaries: separate builds unify features differently and rebuild shared crates.
# CI passes binaries it already built in .prebuilt/, so the image build skips the compile.
RUN if [ -x .prebuilt/aruna ] && [ -x .prebuilt/aruna-doctor ]; then \
        mkdir -p target/release && cp .prebuilt/aruna .prebuilt/aruna-doctor target/release/; \
    else \
        cargo build --release --locked -p aruna -p aruna-doctor; \
    fi
# The runtime image has no shell, so copy the staged portal in the builder.
RUN mkdir -p /portal ${PORTAL_EMBED_DIR} && cp -r ${PORTAL_EMBED_DIR}/. /portal/

# WORKDIR creates /portal; the wildcard fills it only when .portal-embed exists.
# Unlike the compiled stage, this one ignores PORTAL_EMBED_DIR.
FROM scratch AS prebuilt
WORKDIR /portal
COPY .portal-embe[d] /portal/
COPY .prebuilt/aruna .prebuilt/aruna-doctor /build/target/release/

FROM ${NODE_BINARIES} AS builder

FROM gcr.io/distroless/cc-debian13@sha256:d3060f1f46d2e4b2e11b5dfc1244df4402ec9f3e3cc2ecca5eae6bd1ee76890a
WORKDIR /run
COPY --from=tools /git-runtime/ /
COPY --from=tools /opt/arctrl/ /opt/arctrl/
ENV PATH=/opt/arctrl/bin:/usr/bin:/bin
COPY --from=builder /build/target/release/aruna .
COPY --from=builder /build/target/release/aruna-doctor .
COPY --from=iroh /iroh/bin/iroh-doctor .
COPY --from=builder /portal/ /run/portal/
# Leave PORTAL_MODE unset: process env would override mounted /run/.env and pin the portal off.
# PORTAL_DIR points at the embedded copy.
ENV PORTAL_DIR=/run/portal

CMD [ "/run/aruna" ]
