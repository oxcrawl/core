# ECS image publishing

Worker and browser tag publication use the explicitly authorized migration-mode
release path: regression and production dependency gates run before publishing,
and tasks explicitly set `OXCRAWL_IO_POLICY=migration`. The strict completion
audit remains available and must fail while recorded owned I/O debt remains.
Pushing a tag builds and deploys the worker and browser images. The self-hosted runner needs
`podman`, `jq`, and the AWS CLI; the workflows also search `$HOME/.local/bin`.
The image build keeps Cargo's registry, git, and target directories in Podman
build caches. These caches are local to the runner and can be rebuilt from
scratch if removed. The target cache is shared with the browser image build.

The independent browser service is also built and deployed for release tags.
To rerun it explicitly, select an existing tag:

```sh
gh workflow run browser-image.yml --ref <tag>
```

The AWS deployment role only trusts tag refs, so selecting a branch will fail.
Both image builds use the tagged source and push an image with that tag. The
browser workflow updates only its independent ECS service. Worker releases
update only the worker service. Both retain the migration regression and production dependency gates.
Browser and worker releases therefore need explicit compatibility checks.

Application releases use independent worker, browser, gateway and web services.
The data service remains running. See [migration and rollback](independent/README.md).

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

Legacy task preparation uses `optimize-task.jq` before registering the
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
