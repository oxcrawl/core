# ECS image publishing

Pushing a tag builds and deploys the worker image. The self-hosted runner needs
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

Workers expose `/health` as liveness and `/ready` as a read-only control-plane
connectivity check. `/ready` returns 503 if the job store or distributed
frontier cannot be read within two seconds. It does not check the blob store,
fetch partition ownership, gateway, or end-to-end request handling; do not use
it as the sole gate for production traffic switching.
