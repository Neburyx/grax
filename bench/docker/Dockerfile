# HTTP-path read-concurrency isolation image (max_read_concurrency / max_inflight_reads
# verification). Docker is the cross-platform equivalent of bench/run-in-cgroup.sh (which is
# systemd-run-based and Linux-only, so it cannot run on a macOS dev machine): one mechanism, same
# --cpuset-cpus/--memory pinning philosophy, works identically on macOS and the dedicated Linux
# host. Builds grax-serve/grax-load in a Linux builder stage, then runs both the server and the
# Python HTTP benchmark client together in one runtime container so the fixed loopback bind in
# bench/graxbench/src/bin/grax-serve.rs (127.0.0.1, allow_insecure_remote: false) needs no code
# change and no cross-container networking.
# syntax=docker/dockerfile:1
FROM rust:1-slim-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends \
    pkg-config protobuf-compiler ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /repo
COPY . .


FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /repo/target/release/grax-serve /usr/local/bin/grax-serve
COPY --from=builder /repo/target/release/grax-load /usr/local/bin/grax-load
COPY bench/py /bench/py
COPY bench/docker/entrypoint.sh /bench/entrypoint.sh
RUN chmod +x /bench/entrypoint.sh
ENTRYPOINT ["/bench/entrypoint.sh"]
