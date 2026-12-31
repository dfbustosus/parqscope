FROM rust:1.88-bookworm AS builder
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
# Lets the MCP Registry verify that this image belongs to the server in server.json.
LABEL io.modelcontextprotocol.server.name="io.github.dfbustosus/parqscope"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /src/target/release/parqscope /usr/local/bin/parqscope
ENTRYPOINT ["parqscope"]
