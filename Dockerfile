ARG WORKER_BUILD_IMAGE=build
ARG CORE_BUILD_IMAGE=rust:1.100.0-trixie
FROM ${CORE_BUILD_IMAGE} AS toolchain
WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake g++ make pkg-config libclang-dev \
    && rm -rf /var/lib/apt/lists/*

FROM toolchain AS build
ARG CARGO_BUILD_JOBS=4
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}
# The base image pins Rust; CI images do not need the editor lint components.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ccache \
    && rm -rf /var/lib/apt/lists/*
COPY scripts/install-sccache.sh /tmp/install-sccache.sh
RUN sh /tmp/install-sccache.sh
ENV RUSTC_WRAPPER=sccache SCCACHE_DIR=/cache/sccache SCCACHE_CACHE_SIZE=8G \
    CCACHE_DIR=/cache/ccache CCACHE_MAXSIZE=750M \
    CC="ccache gcc" CXX="ccache g++" \
    CMAKE_C_COMPILER_LAUNCHER=ccache CMAKE_CXX_COMPILER_LAUNCHER=ccache
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY third_party ./third_party
COPY scripts/io-contract.json ./scripts/io-contract.json
RUN --mount=type=cache,id=crawl4rs-core-sccache,target=/cache/sccache,sharing=locked \
    --mount=type=cache,id=crawl4rs-core-ccache,target=/cache/ccache,sharing=locked \
    --mount=type=cache,id=crawl4rs-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=crawl4rs-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=crawl4rs-cargo-target,target=/src/target,sharing=locked \
    cargo build --release --locked --timings -p crawl4rs-cli \
    && install -D target/release/oxcrawl-worker /out/oxcrawl-worker \
    && cp Cargo.lock /out/Cargo.lock \
    && cargo tree --locked --package crawl4rs-cli --edges normal,build \
        --prefix none --color never --format "$(printf '{p}\t{l}')" > /out/production-dependencies.tsv \
    && ( . /etc/os-release \
        && printf 'builder_os: %s\n' "${VERSION_CODENAME:?}" \
        && printf 'builder_libc: ' && getconf GNU_LIBC_VERSION \
        && rustc -vV ) > /out/build-info.txt \
    && sccache --show-stats && ccache --show-stats

FROM ${WORKER_BUILD_IMAGE} AS release-binary

FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=release-binary /out/oxcrawl-worker /usr/local/bin/oxcrawl-worker
COPY LICENSE THIRD_PARTY_NOTICES.md NATIVE_CRYPTO_LICENSES.txt SUPPLEMENTAL_DEPENDENCY_LICENSES.txt /usr/share/doc/oxcrawl-worker/
RUN set -eu; \
    packages=$(LC_ALL=C dpkg-query -W \
        -f='${db:Status-Status}\t${Package}\t${Architecture}\t${Version}\t${source:Package}\t${source:Version}\n'); \
    { printf 'binary_package\tarchitecture\tbinary_version\tsource_package\tsource_version\tcopyright_file\n'; \
      printf '%s\n' "$packages" | LC_ALL=C awk -F '\t' '\
          BEGIN { OFS = FS } \
          $1 == "installed" { print $2, $3, $4, $5, $6, "/usr/share/doc/" $2 "/copyright" }'; \
    } > /usr/share/doc/oxcrawl-worker/debian-packages.tsv
# Existing ECS revisions still invoke the pre-rename command.
RUN ln -s oxcrawl-worker /usr/local/bin/crawl4rs-worker
EXPOSE 8080
ENTRYPOINT ["oxcrawl-worker", "serve", "--bind", "0.0.0.0:8080"]
LABEL org.opencontainers.image.source="https://github.com/crawl4rs/core" \
      org.opencontainers.image.licenses="AGPL-3.0-only"
