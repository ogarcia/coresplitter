# syntax=docker/dockerfile:1.7
#
# Three flavours, one per final stage: `full` (the default, with the web
# panel and MQTT), `mqtt` (the proxy and MQTT, no panel) and `slim` (the
# proxy alone, the smallest binary).
#
# Local build (compiles from source):
#   podman build -t coresplitter:dev .
#   podman build --target mqtt -t coresplitter:dev-mqtt .
#   podman build --target slim -t coresplitter:dev-slim .
#
# CI build (binaries pre-compiled into artifacts/<flavour>/<arch>/, arch =
# amd64|arm64 to match Docker's TARGETARCH; buildx picks the right one per
# platform):
#   podman build --build-arg BUILDER=prebuilt [--target slim] .
#
# Either way the result is a static musl binary on top of a minimal alpine,
# with no glibc or OpenSSL runtime dependency: SQLite is bundled.

# ARG before the first FROM so it is a global build argument. Default 'builder'
# (local compile); CI passes --build-arg BUILDER=prebuilt to use artifacts/.
ARG BUILDER=builder

# Base-image versions. Defaults mirror versions.env (the single source of
# truth); CI overrides them with --build-arg.
ARG ALPINE_VERSION=3.25
ARG RUST_VERSION=1

# ── Stage 1a: compile from source (default local path) ──────────────────────

# The binary is static, so which alpine the compiler runs on does not matter:
# the rust image's own, as it lags behind alpine's releases.
FROM docker.io/rust:${RUST_VERSION}-alpine AS source

# musl-dev pulls in the C toolchain bits libsqlite3-sys needs to bundle
# SQLite, and ring, MQTT's TLS, its own; the rest of the stack is pure Rust.
# NOTE: add `dbus-dev` here if building with --features ble.
RUN apk add --no-cache musl-dev

WORKDIR /app

# The commit the panel says it is built from: give it with
# --build-arg CORESPLITTER_COMMIT=$(git rev-parse --short HEAD), as the
# repository itself is not copied in.
ARG CORESPLITTER_COMMIT

COPY Cargo.toml Cargo.lock build.rs askama.toml ./
COPY assets ./assets
COPY src ./src

FROM source AS builder-full
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked --features panel,mqtt && \
    cp target/release/coresplitter /usr/bin/coresplitter && \
    strip /usr/bin/coresplitter

FROM source AS builder-mqtt
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked --features mqtt && \
    cp target/release/coresplitter /usr/bin/coresplitter && \
    strip /usr/bin/coresplitter

FROM source AS builder-slim
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked && \
    cp target/release/coresplitter /usr/bin/coresplitter && \
    strip /usr/bin/coresplitter

# ── Stage 1b: pre-built binaries injected from CI (artifacts/ in context) ────

# TARGETARCH (amd64/arm64) is set automatically by buildx per target platform;
# re-declare it here to use it in COPY. The artifacts/<flavour>/<arch>/ layout
# is produced by the release.yml build matrix.
FROM scratch AS prebuilt-full
ARG TARGETARCH
COPY --chmod=0755 artifacts/full/${TARGETARCH}/coresplitter /usr/bin/coresplitter

FROM scratch AS prebuilt-mqtt
ARG TARGETARCH
COPY --chmod=0755 artifacts/mqtt/${TARGETARCH}/coresplitter /usr/bin/coresplitter

FROM scratch AS prebuilt-slim
ARG TARGETARCH
COPY --chmod=0755 artifacts/slim/${TARGETARCH}/coresplitter /usr/bin/coresplitter

# ── Stage 1c: indirection — 'builder' or 'prebuilt' via build arg ───────────

FROM ${BUILDER}-full AS bins-full
FROM ${BUILDER}-mqtt AS bins-mqtt
FROM ${BUILDER}-slim AS bins-slim

# ── Stage 2: runtime ────────────────────────────────────────────────────────

FROM docker.io/alpine:${ALPINE_VERSION} AS runtime

RUN addgroup -S -g 10001 coresplitter && \
    adduser -S -G coresplitter -u 10001 coresplitter && \
    mkdir -p /etc/coresplitter /var/lib/coresplitter && \
    chown -R coresplitter:coresplitter /var/lib/coresplitter

USER coresplitter
WORKDIR /var/lib/coresplitter

EXPOSE 5000

ENV CORESPLITTER_DATA_DIR=/var/lib/coresplitter

ENTRYPOINT ["/usr/bin/coresplitter"]

# ── Stage 3: the three flavours ─────────────────────────────────────────────

FROM runtime AS slim
COPY --from=bins-slim /usr/bin/coresplitter /usr/bin/coresplitter

FROM runtime AS mqtt
COPY --from=bins-mqtt /usr/bin/coresplitter /usr/bin/coresplitter

# Last, so a build with no --target is this one. The panel listens on every
# address of the container: it is only reached where its port is published
# (CORESPLITTER_NO_PANEL=true turns it off).
FROM runtime AS full
COPY --from=bins-full /usr/bin/coresplitter /usr/bin/coresplitter
ENV CORESPLITTER_PANEL_LISTEN=0.0.0.0:5080
EXPOSE 5080
