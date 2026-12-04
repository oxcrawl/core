# Shared lifecycle for disposable test containers.

fixture_init() {
  fixture_runtime=${CORE_TEST_CONTAINER_RUNTIME:-podman}
  fixture_rm_options=(-f --volumes)
  case "$fixture_runtime" in
    podman) fixture_rm_options+=(--time 1) ;;
    docker) ;;
    *) printf '%s\n' 'CORE_TEST_CONTAINER_RUNTIME must be podman or docker' >&2; return 2 ;;
  esac
  if ! command -v "$fixture_runtime" >/dev/null; then
    printf '%s is required to start the %s fixture.\n' "$fixture_runtime" "$1" >&2
    return 127
  fi
  fixture_dir=$(mktemp -d)
  fixture_cidfiles=()
  trap 'fixture_cleanup "$?"' EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
}

fixture_start() {
  local cidfile="$fixture_dir/$1.cid"
  shift
  fixture_cidfiles+=("$cidfile")
  # Record the container ID before starting it. A failed start still needs cleanup.
  "$fixture_runtime" create --cidfile "$cidfile" "$@" >/dev/null
  fixture_id=$(<"$cidfile")
  if [[ ! $fixture_id =~ ^[0-9a-f]{64}$ ]]; then
    printf '%s\n' 'The test runtime did not record a valid container ID.' >&2
    return 1
  fi
  "$fixture_runtime" start "$fixture_id" >/dev/null
}

fixture_loopback_address() {
  local address
  address=$("$fixture_runtime" port "$1" "$2/tcp") || return
  if [[ ! $address =~ ^127\.0\.0\.1:[0-9]{1,5}$ ]]; then
    printf '%s\n' 'The database fixture requires a single loopback port mapping.' >&2
    return 1
  fi
  printf '%s\n' "$address"
}

fixture_cleanup() {
  local status=$1 index cidfile id failed=0
  trap '' INT TERM
  for (( index = ${#fixture_cidfiles[@]} - 1; index >= 0; index-- )); do
    cidfile=${fixture_cidfiles[index]}
    [[ -s $cidfile ]] || continue
    id=$(<"$cidfile")
    if [[ ! $id =~ ^[0-9a-f]{64}$ ]] || ! timeout --kill-after=2s 10s \
      "$fixture_runtime" rm "${fixture_rm_options[@]}" "$id" >/dev/null; then
      failed=1
    fi
  done
  if (( failed )); then
    printf 'Could not clean up all test containers. Container IDs are stored in %s.\n' "$fixture_dir" >&2
    (( status != 0 )) || status=1
  else
    rm -r -- "$fixture_dir" || { (( status != 0 )) || status=1; }
  fi
  exit "$status"
}
