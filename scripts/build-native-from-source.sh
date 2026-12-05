#!/usr/bin/env bash
# Rebuild a native Core bundle from its source archive in a container without networking.
set -euo pipefail

if [[ $# != 3 ]]; then
    printf 'Usage: %s <source archive> <new bundle directory> <local toolchain image>\n' "$0" >&2
    exit 2
fi
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
source_archive=$(realpath -- "$1")
bundle=$(realpath -m -- "$2")
image=$3
runtime=${CORE_TEST_CONTAINER_RUNTIME:-docker}
case "$runtime" in
    docker) user_options=(--user "$(id -u):$(id -g)") ;;
    podman) user_options=(--userns=keep-id) ;;
    *) printf 'Unsupported container runtime: %s\n' "$runtime" >&2; exit 2 ;;
esac
image_id=$("$runtime" inspect --type image --format '{{.Id}}' "$image")
[[ ${image_id#sha256:} =~ ^[0-9a-f]{64}$ ]]
if [[ -e "$bundle" ]]; then
    printf 'Native bundle directory already exists: %s\n' "$bundle" >&2
    exit 1
fi

staging=$(mktemp -d -- "$(dirname -- "$bundle")/.core-native-rebuild.XXXXXXXX")
trap 'rm -r -- "$staging"' EXIT
tar -xzf "$source_archive" -C "$staging"
source="$staging/core-source"
output="$staging/bundle"
mkdir -- "$output"
revision=$(< "$source/commit")
[[ "$revision" =~ ^[0-9a-f]{40}$ ]]
channel=$(python3 -c 'import sys,tomllib; print(tomllib.load(open(sys.argv[1], "rb"))["toolchain"]["channel"])' \
    "$source/rust-toolchain.toml")

"$runtime" run --rm --pull=never --network none "${user_options[@]}" \
    --volume "$source:/src:ro,Z" --volume "$output:/out:Z" --workdir /src \
    --env "RUSTUP_TOOLCHAIN=$channel" --env HOME=/tmp \
    --env CARGO_HOME=/tmp/core-cargo --env CARGO_TARGET_DIR=/tmp/core-target \
    --entrypoint bash "$image_id" -c '
        set -euo pipefail
        . /etc/os-release
        test "$ID:$VERSION_ID" = ubuntu:26.04
        test ! -e "$CARGO_HOME"
        cargo build --frozen --release -p crawl4rs-cli --jobs 4
        install -m 0755 "$CARGO_TARGET_DIR/release/oxcrawl-worker" /out/oxcrawl-worker
        /out/oxcrawl-worker --help >/dev/null
        cargo tree --frozen --package crawl4rs-cli --edges normal,build \
            --prefix none --color never --format "$(printf "{p}\t{l}")" \
            > /out/production-dependencies.tsv
        {
            . /etc/os-release
            printf "builder_os: %s\nbuilder_libc: " "${VERSION_CODENAME:?}"
            getconf GNU_LIBC_VERSION
            rustc -vV
        } > /out/build-info.txt
    '

cp -- "$source"/{Cargo.lock,LICENSE,THIRD_PARTY_NOTICES.md,NATIVE_CRYPTO_LICENSES.txt,SUPPLEMENTAL_DEPENDENCY_LICENSES.txt,commit} "$output/"
cp -- "$source_archive" "$output/core-source.tar.gz"
printf 'builder_image_id: sha256:%s\n' "${image_id#sha256:}" >> "$output/build-info.txt"
python3 "$root/scripts/check-production-deps.py" --license-inventory \
    --tree-file "$output/production-dependencies.tsv" --tree-root /src \
    > "$output/production-licenses.json"
rm -- "$output/production-dependencies.tsv"
python3 "$root/scripts/check-native-abi.py" "$output/oxcrawl-worker" "$output/build-info.txt" \
    | tee -a "$output/build-info.txt"
python3 "$root/scripts/native-bundle.py" write "$output" "$revision"
mv -T -- "$output" "$bundle"
