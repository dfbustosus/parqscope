# The compiler runs natively and cross-compiles; emulating it for the other platform is ~10x slower.
FROM --platform=$BUILDPLATFORM rust:1.88-bookworm AS builder
ARG TARGETARCH
WORKDIR /src
COPY . .
RUN set -eu; \
    case "$TARGETARCH" in \
        amd64) arch=x86_64; gcc=x86-64-linux-gnu ;; \
        arm64) arch=aarch64; gcc=aarch64-linux-gnu ;; \
        *) echo "unsupported architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    target="$arch-unknown-linux-gnu"; \
    if [ "$TARGETARCH" != "$(dpkg --print-architecture)" ]; then \
        apt-get update; \
        apt-get install -y --no-install-recommends "gcc-$gcc" "g++-$gcc" "libc6-dev-$TARGETARCH-cross"; \
        rustup target add "$target"; \
        tool="$arch-linux-gnu"; \
        env_target=$(echo "$target" | tr - _); \
        export "CC_$env_target=$tool-gcc" "CXX_$env_target=$tool-g++" "AR_$env_target=$tool-ar"; \
        export "CARGO_TARGET_$(echo "$env_target" | tr a-z A-Z)_LINKER=$tool-gcc"; \
    fi; \
    cargo build --release --locked --target "$target"; \
    cp "target/$target/release/parqscope" /parqscope

FROM debian:bookworm-slim
# Lets the MCP Registry verify that this image belongs to the server in server.json.
LABEL io.modelcontextprotocol.server.name="io.github.dfbustosus/parqscope"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /parqscope /usr/local/bin/parqscope
# Fail the build if the binary does not run on this platform.
RUN parqscope --version
ENTRYPOINT ["parqscope"]
