#!/bin/bash
# Point one container at IMAGE, then wait until that revision is the steady primary.
# A DynamoDB row serializes deploys from different repositories and runners.
set -euo pipefail

: "${AWS_REGION:?}"
: "${ECS_CLUSTER:?}"
: "${ECS_SERVICE:?}"
: "${ECS_CONTAINER:?}"
: "${IMAGE:?}"

LOCK_TABLE="${LOCK_TABLE:-crawl4rs-deploy-lock}"
LOCK_OWNER="${LOCK_OWNER:-${GITHUB_REPOSITORY:-local}@${GITHUB_RUN_ID:-$$}}"
LOCK_HELD=0
WORKDIR="${RUNNER_TEMP:-/tmp}"

export AWS_PAGER=""
unset AWS_PROFILE AWS_DEFAULT_PROFILE || true

if [[ ! "$IMAGE" =~ @sha256:[0-9a-f]{64}$ ]]; then
  echo "IMAGE must be an ECR image pinned by digest, got: $IMAGE" >&2
  exit 1
fi

release_lock() {
  aws dynamodb delete-item \
    --region "$AWS_REGION" \
    --table-name "$LOCK_TABLE" \
    --key '{"pk":{"S":"ecs"}}' \
    --condition-expression "#owner = :owner" \
    --expression-attribute-names '{"#owner":"owner"}' \
    --expression-attribute-values "{\":owner\":{\"S\":\"${LOCK_OWNER}\"}}" \
    >/dev/null
}

cleanup() {
  if [[ "$LOCK_HELD" == 1 ]]; then
    release_lock || true
    LOCK_HELD=0
  fi
}
trap cleanup EXIT

acquire_lock() {
  local i now exp err
  for i in $(seq 1 160); do
    now=$(date +%s)
    exp=$((now + 2400))
    if err=$(aws dynamodb put-item \
      --region "$AWS_REGION" \
      --table-name "$LOCK_TABLE" \
      --item "{\"pk\":{\"S\":\"ecs\"},\"owner\":{\"S\":\"${LOCK_OWNER}\"},\"expires\":{\"N\":\"${exp}\"}}" \
      --condition-expression "attribute_not_exists(pk) OR expires < :now OR #owner = :owner" \
      --expression-attribute-names '{"#owner":"owner"}' \
      --expression-attribute-values "{\":now\":{\"N\":\"${now}\"},\":owner\":{\"S\":\"${LOCK_OWNER}\"}}" \
      2>&1 >/dev/null); then
      LOCK_HELD=1
      return 0
    fi
    if [[ "$err" != *ConditionalCheckFailed* ]]; then
      echo "$err" >&2
      return 1
    fi
    echo "deploy lock is held; waiting"
    sleep 15
  done
  echo "timed out waiting for the ECS deploy lock" >&2
  return 1
}

refresh_lock() {
  local now exp
  now=$(date +%s)
  exp=$((now + 2400))
  aws dynamodb update-item \
    --region "$AWS_REGION" \
    --table-name "$LOCK_TABLE" \
    --key '{"pk":{"S":"ecs"}}' \
    --update-expression "SET expires = :exp" \
    --condition-expression "#owner = :owner" \
    --expression-attribute-names '{"#owner":"owner"}' \
    --expression-attribute-values "{\":exp\":{\"N\":\"${exp}\"},\":owner\":{\"S\":\"${LOCK_OWNER}\"}}" \
    >/dev/null
}

acquire_lock

task_arn=$(aws ecs describe-services \
  --region "$AWS_REGION" \
  --cluster "$ECS_CLUSTER" \
  --services "$ECS_SERVICE" \
  --query 'services[0].taskDefinition' \
  --output text)

# Roll every crawl4rs worker role that shares this image: admit, fetch-*, or
# a legacy single "worker" container.
aws ecs describe-task-definition \
  --region "$AWS_REGION" \
  --task-definition "$task_arn" \
  --query taskDefinition \
  --output json \
  | jq --arg name "$ECS_CONTAINER" --arg image "$IMAGE" '
      del(.taskDefinitionArn, .revision, .status, .requiresAttributes, .compatibilities, .registeredAt, .registeredBy, .deregisteredAt)
      | .containerDefinitions |= map(
          if (.name == $name)
             or (.name == "admit")
             or (.name | startswith("fetch-"))
             or (.name == "worker")
          then .image = $image
            | .environment = (
                (.environment // [])
                | map(select(.name != "CRAWL4RS_ROBOTS_AUTHORIZED_URL_PREFIXES" and .name != "OXCRAWL_ROBOTS_AUTHORIZED_URL_PREFIXES"))
              )
          else .
          end
        )
    ' > "$WORKDIR/task.json"

if ! jq -e '
      any(.containerDefinitions[];
        .name == "admit"
        or (.name | startswith("fetch-"))
        or .name == "worker"
      )
    ' "$WORKDIR/task.json" >/dev/null; then
  echo "no admit/fetch/worker container in the task definition" >&2
  exit 1
fi

# Apply the same shutdown fix whichever repository initiates the rollout.
scripts_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
jq --rawfile supervisor "$scripts_dir/worker-supervisor.sh" \
  --from-file "$scripts_dir/optimize-task.jq" "$WORKDIR/task.json" > "$WORKDIR/task-optimized.json"
mv "$WORKDIR/task-optimized.json" "$WORKDIR/task.json"

new_arn=$(aws ecs register-task-definition \
  --region "$AWS_REGION" \
  --cli-input-json "file://${WORKDIR}/task.json" \
  --query 'taskDefinition.taskDefinitionArn' \
  --output text)

aws ecs update-service \
  --region "$AWS_REGION" \
  --cluster "$ECS_CLUSTER" \
  --service "$ECS_SERVICE" \
  --task-definition "$new_arn" \
  --query 'service.serviceName' \
  --output text >/dev/null

state=""
for _ in 1 2 3 4; do
  refresh_lock
  if aws ecs wait services-stable --region "$AWS_REGION" --cluster "$ECS_CLUSTER" --services "$ECS_SERVICE"; then
    state=COMPLETED
    break
  fi
  state=$(aws ecs describe-services \
    --region "$AWS_REGION" \
    --cluster "$ECS_CLUSTER" \
    --services "$ECS_SERVICE" \
    --query 'services[0].deployments[?status==`PRIMARY`].rolloutState | [0]' \
    --output text)
  echo "rollout ${state}"
  if [[ "$state" == "FAILED" ]]; then
    break
  fi
done

live=$(aws ecs describe-services \
  --region "$AWS_REGION" \
  --cluster "$ECS_CLUSTER" \
  --services "$ECS_SERVICE" \
  --query 'services[0].deployments[?status==`PRIMARY`].taskDefinition | [0]' \
  --output text)

if [[ "$live" != "$new_arn" || "$state" != "COMPLETED" ]]; then
  echo "deployment did not stay on ${new_arn} (primary ${live}, rollout ${state})" >&2
  exit 1
fi

echo "deployed ${ECS_CONTAINER} ${IMAGE}"
echo "task ${new_arn}"
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  printf '%s\n' "- ${ECS_CONTAINER} \`${IMAGE}\`" "- task \`${new_arn}\`" >> "$GITHUB_STEP_SUMMARY"
fi
