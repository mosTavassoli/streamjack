# Builds unchanged Svix Bridge from the release v2.11.2, with the same Rust version as its own Dockerfile:
# https://github.com/svix/svix-webhooks/blob/v2.11.2/bridge/Dockerfile
FROM rust:1.98.1-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates cmake git libssl-dev perl pkg-config zlib1g-dev
WORKDIR /src
RUN git init -q . \
 && git fetch -q --depth 1 https://github.com/svix/svix-webhooks.git d9ec0e7861fbc98ec8b883303aca278635cd576c \
 && git checkout -q FETCH_HEAD
WORKDIR /src/bridge
# Few jobs at a time keep the memory low.
RUN cargo build --release --locked --jobs 3 --package svix-bridge

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 zlib1g
COPY --from=build /src/bridge/target/release/svix-bridge /usr/local/bin/svix-bridge
COPY bridge.yaml /bridge.yaml
ENV SVIX_BRIDGE_CFG_FILE=/bridge.yaml
USER 1000
CMD ["svix-bridge"]
