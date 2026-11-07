FROM rust:1.99.1-bookworm AS build
WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake g++ make pkg-config libclang-dev \
    && rm -rf /var/lib/apt/lists/*
ARG CARGO_BUILD_JOBS=4
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}
COPY . .
RUN cargo build --release --locked -p crawl4rs-cli

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /var/lib/crawl4rs
COPY --from=build /src/target/release/crawl4rs-worker /usr/local/bin/crawl4rs-worker
ENV CRAWL4RS_DATA=/var/lib/crawl4rs
WORKDIR /var/lib/crawl4rs
EXPOSE 8080
ENTRYPOINT ["crawl4rs-worker", "serve", "--bind", "0.0.0.0:8080"]
