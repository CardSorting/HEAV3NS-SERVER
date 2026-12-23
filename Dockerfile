# [LAYER: INFRASTRUCTURE]
# syntax=docker/dockerfile:1.7

FROM --platform=$BUILDPLATFORM rust:1.88-bookworm AS builder

ARG BUILDARCH
ARG TARGETARCH

RUN set -eu; \
    { \
      echo "CARGO_TARGET_FLAG=''"; \
      echo "CARGO_OUT_BIN='target/release/heav3ns-server'"; \
    } > /etc/heav3ns-build.env; \
    if [ "${BUILDARCH}" != "${TARGETARCH}" ]; then \
      case "${TARGETARCH}" in \
        amd64) \
          apt-get update && apt-get install -y --no-install-recommends gcc-x86-64-linux-gnu libc6-dev-amd64-cross \
          && rm -rf /var/lib/apt/lists/* \
          && rustup target add x86_64-unknown-linux-gnu; \
          { \
            echo "CARGO_TARGET_FLAG='--target x86_64-unknown-linux-gnu'"; \
            echo "CARGO_OUT_BIN='target/x86_64-unknown-linux-gnu/release/heav3ns-server'"; \
            echo "export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc"; \
            echo "export CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc"; \
          } > /etc/heav3ns-build.env ;; \
        arm64) \
          apt-get update && apt-get install -y --no-install-recommends gcc-aarch64-linux-gnu libc6-dev-arm64-cross \
          && rm -rf /var/lib/apt/lists/* \
          && rustup target add aarch64-unknown-linux-gnu; \
          { \
            echo "CARGO_TARGET_FLAG='--target aarch64-unknown-linux-gnu'"; \
            echo "CARGO_OUT_BIN='target/aarch64-unknown-linux-gnu/release/heav3ns-server'"; \
            echo "export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc"; \
            echo "export CC_aarch64_unknown_linux_gnu=aarch64-linux-gnu-gcc"; \
          } > /etc/heav3ns-build.env ;; \
        *) echo "Unsupported cross-target architecture: ${TARGETARCH}" >&2; exit 1 ;; \
      esac; \
    fi

WORKDIR /app
COPY Cargo.toml Cargo.lock ./

RUN --mount=type=cache,id=heav3ns-cargo-reg-${TARGETARCH},target=/usr/local/cargo/registry \
    --mount=type=cache,id=heav3ns-cargo-git-${TARGETARCH},target=/usr/local/cargo/git \
    --mount=type=cache,id=heav3ns-cargo-target-${BUILDARCH}-${TARGETARCH},target=/app/target \
    set -eu; \
    . /etc/heav3ns-build.env; \
    mkdir -p src; \
    printf 'pub fn _stub() {}\n' > src/lib.rs; \
    printf 'fn main() {}\n' > src/main.rs; \
    cargo build --release --bin heav3ns-server ${CARGO_TARGET_FLAG}; \
    rm -rf src \
      target/release/heav3ns-server target/release/deps/heav3ns_server* target/release/deps/libheav3ns_server* \
      target/*/release/heav3ns-server target/*/release/deps/heav3ns_server* target/*/release/deps/libheav3ns_server*

COPY src ./src

RUN --mount=type=cache,id=heav3ns-cargo-reg-${TARGETARCH},target=/usr/local/cargo/registry \
    --mount=type=cache,id=heav3ns-cargo-git-${TARGETARCH},target=/usr/local/cargo/git \
    --mount=type=cache,id=heav3ns-cargo-target-${BUILDARCH}-${TARGETARCH},target=/app/target \
    set -eu; \
    . /etc/heav3ns-build.env; \
    cargo build --release --bin heav3ns-server ${CARGO_TARGET_FLAG}; \
    mkdir -p /out; \
    cp "${CARGO_OUT_BIN}" /out/heav3ns-server; \
    chmod 0755 /out/heav3ns-server

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --create-home --home-dir /var/lib/heav3ns heav3ns

WORKDIR /var/lib/heav3ns
COPY --from=builder /out/heav3ns-server /usr/local/bin/heav3ns-server

ENV HEAV3NS_BIND=0.0.0.0:8080
ENV HEAV3NS_DATA_DIR=/var/lib/heav3ns/data
ENV HEAV3NS_WORKERS=4
ENV HEAV3NS_ROLE=all

RUN mkdir -p /var/lib/heav3ns/data && chown -R heav3ns:heav3ns /var/lib/heav3ns
USER heav3ns

EXPOSE 8080
VOLUME ["/var/lib/heav3ns/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/healthz || exit 1

ENTRYPOINT ["/usr/local/bin/heav3ns-server", "serve"]
