# ECS image publishing

Worker tag publication now requires `scripts/check-io-contract.py --strict`.
That gate currently fails on recorded unmigrated transports; no new strict
worker should be rolled out yet. See [regional migration](regional/README.md).
After this gate passes, pushing a tag builds and deploys the worker image. The self-hosted runner needs
`podman`, `jq`, and the AWS CLI; the workflows also search `$HOME/.local/bin`.
The image build keeps Cargo's registry, git, and target directories in Podman
build caches. These caches are local to the runner and can be rebuilt from
scratch if removed. The target cache is shared with the browser image build.

The live ECS service also runs a browser container. Publish its image separately
when needed, using an existing tag that contains this workflow:

```sh
gh workflow run browser-image.yml --ref <tag>
```

The AWS deployment role only trusts tag refs, so selecting a branch will fail.
Both image builds use the tagged source and push an image with that tag. The
browser workflow only publishes an image; it does not update the running
browser container. The worker rollout also does not update that container.
Browser and worker releases therefore need explicit compatibility checks.

These build changes do not change the ECS topology. The current service still
restarts its single task, including its databases and website, during a deploy.

Workers expose `/health` for liveness. `/ready` reads the job store, blob store,
regional contract and distributed frontier within two seconds, and rejects a
configured fetch engine whose shard receiver has stopped. It still does not
prove partition ownership, gateway routing, ring progress or end-to-end request
handling; complete the canary checks in the regional migration runbook.

## Faster task replacement

`ecs-host.sh` configures `ECS_IMAGE_PULL_BEHAVIOR=once`. ECS reuses images
already pulled on that host and still performs automatic image cleanup. Keep
all service images pinned by digest or immutable release tag; mutable tags
must not be used with this cache policy. Existing hosts require updating
`/etc/ecs/ecs.config` and restarting only the ECS agent, not Docker or the host.

Each repository's rollout applies `optimize-task.jq` before registering the
new revision. It replaces only the known worker startup retry command with a
signal-forwarding supervisor, preserving its binary, bind address and retries.
Custom commands are left untouched. On SIGTERM the supervisor stops retrying,
forwards SIGTERM to the active worker and waits for it to drain. Known workers
receive at least 60 seconds of stop timeout to cover their 30-second drain.
The task changes take effect on the next normal release; they do not require
rebuilding the existing worker/browser images. The rollout migration and
signal handling tests run before publishing deployment images.

This does not change the single-task, stop-before-start topology. Databases
still restart during releases. Cache and signal handling improvements do not
remove ECS scheduling or service stabilization time.
