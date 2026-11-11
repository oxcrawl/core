FROM rust:1.99.1-trixie AS build
WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake g++ make pkg-config libclang-dev \
    && rm -rf /var/lib/apt/lists/*
ARG CARGO_BUILD_JOBS=4
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}
# The base image pins Rust; CI images do not need the editor lint components.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY scripts/io-contract.json ./scripts/io-contract.json
RUN --mount=type=cache,id=crawl4rs-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=crawl4rs-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=crawl4rs-cargo-target,target=/src/target,sharing=locked \
    cargo build --release --locked -p crawl4rs-cli \
    && install -D target/release/oxcrawl-worker /out/oxcrawl-worker

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /var/lib/crawl4rs
COPY --from=build /out/oxcrawl-worker /usr/local/bin/oxcrawl-worker
# Existing ECS revisions still invoke the pre-rename command.
RUN ln -s oxcrawl-worker /usr/local/bin/crawl4rs-worker
ENV OXCRAWL_DATA=/var/lib/crawl4rs
WORKDIR /var/lib/crawl4rs
EXPOSE 8080
ENTRYPOINT ["oxcrawl-worker", "serve", "--bind", "0.0.0.0:8080"]
LABEL org.opencontainers.image.source="https://github.com/crawl4rs/core"
