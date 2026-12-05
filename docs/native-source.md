# Rebuilding the native Core executable

The native Worker bundle includes `core-source.tar.gz`. The archive contains
the committed build inputs, the matching `Cargo.lock`, and the Rust
dependencies at the versions in that lockfile. The `commit` file identifies
the source revision. Verify the bundle's `SHA256SUMS` before extracting it.
The bundle verification command below also checks that the archive contains
the same commit, lockfile, project license, and third-party notices as the
files alongside the executable.

On Linux, preinstall the Rust toolchain from `rust-toolchain.toml`, a C/C++
toolchain, CMake, Make, pkg-config, and libclang. Use the architecture and
Ubuntu release recorded in the bundle's `build-info.txt` when targeting the
same runtime ABI. With the build tools available, Cargo uses the included
`.cargo/config.toml` and `vendor/` directory to build offline.

```sh
tar -xzf core-source.tar.gz
cd core-source
cargo build --frozen --release -p crawl4rs-cli
target/release/oxcrawl-worker --help
```

A matching source revision and lockfile identify the build inputs. Compiler,
system library, and linker differences can change the output bytes. This
archive covers the Core executable and its Cargo dependencies. Runtime
Ubuntu packages and Chromium use their own upstream source distributions.

To create the archive from a Git checkout, run
`bash scripts/package-native-source.sh "$(git rev-parse HEAD)" ./core-source.tar.gz`.
Cargo may download the locked dependencies during packaging. The script
validates that the archived source resolves offline with an empty Cargo cache.

## Verify a bundle build locally

Use this from the same Git checkout that produced the source archive. The
first command prepares the compiler image using the network. The rebuild
uses a read-only source tree and an empty Cargo cache in a container with
networking disabled.

```sh
docker build --platform linux/amd64 --target toolchain -t core-native-toolchain .
bash scripts/build-native-from-source.sh ./core-source.tar.gz ./core-native core-native-toolchain
python3 scripts/native-bundle.py verify ./core-native "$(git rev-parse HEAD)"
```

The **Verify native bundle** workflow runs this build and verification on a
GitHub-hosted runner. It uses the rebuilt executable to check the Worker
and Browser image builds and their Ubuntu package inventories.
