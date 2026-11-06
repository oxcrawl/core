FROM rust:1.99.1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p crawl4rs-cli

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/crawl4rs-server /usr/local/bin/crawl4rs-server
ENV CRAWL4RS_PUBLIC=1
EXPOSE 8080
ENTRYPOINT ["crawl4rs-server", "serve", "--public", "--bind", "0.0.0.0:8080"]
