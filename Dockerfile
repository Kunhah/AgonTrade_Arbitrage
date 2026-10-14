# syntax=docker/dockerfile:1.7
FROM rust:1-bookworm AS builder
# The release profile says codegen-units = 1, which makes LLVM optimize each
# crate on a single core: the backend's lib alone took ~8.5 min of a 15 min
# compile on a 12-core host, with the other cores idle. 16 units (Cargo's own
# default) parallelize that under the same thin LTO for a small runtime cost.
# Pass --build-arg CARGO_CODEGEN_UNITS=1 for the fully serial, max-opt build.
ARG CARGO_CODEGEN_UNITS=16
ENV CARGO_PROFILE_RELEASE_CODEGEN_UNITS=${CARGO_CODEGEN_UNITS}

WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY exchanges ./exchanges
COPY database ./database
COPY security ./security
# include_str!() in database/postgres.rs reads this at compile time.
COPY migrations ./migrations

# The crate registry and the build directory live in BuildKit cache mounts, so
# a source-only change reuses every already-downloaded crate and every already
# -compiled dependency instead of re-fetching and rebuilding the world. The
# mounts are not part of the image layer, so the binary has to be copied out
# of /app/target inside this same RUN - after the step ends the mount is gone.
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/app/target,sharing=locked \
    cargo build --release --bin epochalquant_arbitrage \
    && cp /app/target/release/epochalquant_arbitrage /usr/local/bin/epochalquant_arbitrage

FROM debian:bookworm-slim AS runner

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates curl \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Multi-tenant service mode by default: Axum API + per-profile workers backed
# by the shared EpochalQuant Postgres + Valkey.
ENV ARB_RUN_MODE=service
ENV ARB_API_BIND=0.0.0.0:8090
ENV RUST_LOG=epochalquant_arbitrage=info
# Belt-and-braces only: the binary sets jemalloc as its global allocator (see
# src/main.rs), so glibc's per-thread arena behaviour no longer governs this
# process's memory. Kept because it costs nothing and still applies to glibc
# allocations inside linked C libraries. Do not rely on it: measured on this
# process the cap did NOT hold - 213 arenas holding ~12 GB with the tunable
# verifiably set in /proc/1/environ - which is why the allocator was replaced
# rather than tuned.
ENV GLIBC_TUNABLES=glibc.malloc.arena_max=2
ENV MALLOC_ARENA_MAX=2

COPY --from=builder /usr/local/bin/epochalquant_arbitrage /usr/local/bin/epochalquant_arbitrage

EXPOSE 8090

CMD ["/usr/local/bin/epochalquant_arbitrage"]
