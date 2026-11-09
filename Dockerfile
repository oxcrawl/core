FROM rust:1.99.1-trixie AS build
WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake g++ make pkg-config libclang-dev \
    && rm -rf /var/lib/apt/lists/*
ARG CARGO_BUILD_JOBS=4
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}
COPY . .
RUN cargo build --release --locked -p crawl4rs-cli

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /var/lib/crawl4rs
COPY --from=build /src/target/release/oxcrawl-worker /usr/local/bin/oxcrawl-worker
ENV OXCRAWL_DATA=/var/lib/crawl4rs
WORKDIR /var/lib/crawl4rs
EXPOSE 8080
ENTRYPOINT ["oxcrawl-worker", "serve", "--bind", "0.0.0.0:8080"]
