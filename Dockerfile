FROM rust:1.97-bookworm AS dependencies
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates/home-core/Cargo.toml crates/home-core/Cargo.toml
COPY services/devices/Cargo.toml services/devices/Cargo.toml
COPY services/automations/Cargo.toml services/automations/Cargo.toml
COPY services/archive/Cargo.toml services/archive/Cargo.toml
COPY services/scheduler/Cargo.toml services/scheduler/Cargo.toml
# Cache dependencies independently of application source. This also works with
# Docker's classic builder; no local Cargo registry or build plugin is required.
RUN mkdir -p crates/home-core/src services/devices/src services/automations/src services/archive/src services/scheduler/src && \
    touch crates/home-core/src/lib.rs && \
    for service in devices automations archive scheduler; do printf 'fn main() {}\n' > services/$service/src/main.rs; done && \
    cargo build --release --locked --workspace

FROM dependencies AS build
COPY crates crates
COPY services services
ARG BUILD_REVISION=working-tree
ENV BUILD_REVISION=$BUILD_REVISION
# COPY can restore older source mtimes; touch local sources so Cargo always
# rebuilds the real services rather than reusing the dependency-stage stubs.
RUN touch crates/home-core/src/*.rs services/*/src/*.rs && cargo build --release --locked --workspace

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl && rm -rf /var/lib/apt/lists/*
RUN useradd --uid 10001 --create-home homeapp
COPY --from=build /app/target/release/devices /usr/local/bin/devices
COPY --from=build /app/target/release/automations /usr/local/bin/automations
COPY --from=build /app/target/release/archive /usr/local/bin/archive
COPY --from=build /app/target/release/scheduler /usr/local/bin/scheduler
USER homeapp
