#!/bin/bash
# Terraform templatefile injects the cluster name.
set -euo pipefail

. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04
case "$(uname -r)" in
  7.0.*-*) ;;
  *) echo 'Ubuntu 26.04 hosts require Linux 7.0.' >&2; exit 1 ;;
esac

test "$(cat /proc/sys/kernel/io_uring_disabled)" = 0
systemctl cat ecs.service >/dev/null
install -d -m 0755 /etc/ecs
cfg=/etc/ecs/ecs.config
touch "$cfg"
sed -i -e '/^ECS_CLUSTER=/d' -e '/^ECS_IMAGE_PULL_BEHAVIOR=/d' "$cfg"
printf '%s\n' 'ECS_CLUSTER=${ecs_cluster}' 'ECS_IMAGE_PULL_BEHAVIOR=once' >> "$cfg"
systemctl enable --now docker.service ecs.service
