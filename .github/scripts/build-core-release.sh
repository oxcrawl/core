#!/usr/bin/env bash
set -euo pipefail

case "$1" in
    both|browser) ;;
    *) exit 2 ;;
esac

[[ "$GITHUB_REF_TYPE" == tag ]]
[[ "$GITHUB_REF_NAME" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]]
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
build_dir=$(mktemp -d "$RUNNER_TEMP/core-release.XXXXXXXX")
export REGISTRY_AUTH_FILE="$build_dir/auth.json"
commit=$(git rev-parse HEAD)
builder="localhost/oxcrawl-core-build:$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
worker_pid=
cleanup() {
    if [[ -n "$worker_pid" ]]; then
        wait "$worker_pid" || :
    fi
    podman image rm "$builder" >/dev/null 2>&1 || :
    rm -- "$REGISTRY_AUTH_FILE" "$build_dir/worker.digest" "$build_dir/browser.digest" 2>/dev/null || :
    rmdir -- "$build_dir"
}
trap cleanup EXIT

SECONDS=0
podman build --layers --format docker --target build -t "$builder" .
printf 'Core compilation and builder image: %ss\n' "$SECONDS"
aws ecr get-login-password | podman login --username AWS --password-stdin "$ECR_REGISTRY"

publish() {
    local component="$1" repository="$2" dockerfile="$3"
    local image="$ECR_REGISTRY/$repository:$GITHUB_REF_NAME"
    local start="$SECONDS" digest
    podman build --layers --format docker -f "$dockerfile" \
        --build-arg "WORKER_BUILD_IMAGE=$builder" \
        --label "org.opencontainers.image.revision=$commit" -t "$image" .
    podman push --digestfile "$build_dir/$component.digest" "$image"
    digest=$(cat "$build_dir/$component.digest")
    [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || return 1
    printf '%s_image=%s/%s@%s\n' "$component" "$ECR_REGISTRY" "$repository" "$digest" >> "$GITHUB_OUTPUT"
    printf '%s packaging and push: %ss\n' "$component" "$((SECONDS - start))"
}

# Push the artifacts concurrently after packaging; both consume the same
# run-specific builder image, including when the compiler cache is cold.
if [[ "$1" == both ]]; then
    publish worker crawl4rs Dockerfile &
    worker_pid=$!
fi
publish browser crawl4rs-browser Dockerfile.browser
if [[ -n "$worker_pid" ]]; then
    wait "$worker_pid"
    worker_pid=
fi
