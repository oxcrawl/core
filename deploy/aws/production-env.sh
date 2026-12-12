# Load deployment identifiers for shell release hooks.
# Example values are committed. production.local.env and /etc/oxcrawl/production.env
# override them. Variables already set in the environment win.
_oxcrawl_production_load() {
  local dir=$1 file line key value
  dir=$(cd -- "$dir" && pwd)
  declare -A preset=()
  while IFS= read -r key; do
    [[ -n $key ]] || continue
    preset["$key"]=${!key}
  done < <(compgen -v OXCRAWL_ || true)

  _oxcrawl_apply() {
    file=$1
    [[ -f $file ]] || return 0
    while IFS= read -r line || [[ -n $line ]]; do
      [[ $line =~ ^[[:space:]]*# ]] && continue
      [[ $line =~ ^[[:space:]]*$ ]] && continue
      [[ $line == *=* ]] || continue
      key=${line%%=*}
      value=${line#*=}
      value=${value#\"}
      value=${value%\"}
      printf -v "$key" '%s' "$value"
      export "$key"
    done < "$file"
  }

  _oxcrawl_apply "$dir/production.example.env"
  if [[ -n ${preset[OXCRAWL_PRODUCTION_ENV]:-} && -f ${preset[OXCRAWL_PRODUCTION_ENV]} ]]; then
    _oxcrawl_apply "${preset[OXCRAWL_PRODUCTION_ENV]}"
  elif [[ -f /etc/oxcrawl/production.env ]]; then
    _oxcrawl_apply /etc/oxcrawl/production.env
  fi
  _oxcrawl_apply "$dir/production.local.env"
  for key in "${!preset[@]}"; do
    printf -v "$key" '%s' "${preset[$key]}"
    export "$key"
  done
  unset -f _oxcrawl_apply
  : "${OXCRAWL_AWS_ACCOUNT:?OXCRAWL_AWS_ACCOUNT is required}"
  : "${OXCRAWL_AWS_REGION:=ap-northeast-1}"
  OXCRAWL_ECR_REGISTRY="${OXCRAWL_AWS_ACCOUNT}.dkr.ecr.${OXCRAWL_AWS_REGION}.amazonaws.com"
  OXCRAWL_NATIVE_BUCKET="oxcrawl-native-release-${OXCRAWL_AWS_ACCOUNT}-tokyo"
  export OXCRAWL_ECR_REGISTRY OXCRAWL_NATIVE_BUCKET
}
_oxcrawl_production_load "$(dirname -- "${BASH_SOURCE[0]}")"
unset -f _oxcrawl_production_load
