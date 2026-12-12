# AWS deployment

Live account, instance, VPC, KMS, and bucket identifiers stay in the gitignored
file `production.local.env`. Copy [`production.example.env`](production.example.env)
and fill it in. A checkout uses that file. Release hooks installed on a host
read `/etc/oxcrawl/production.env` instead. Copy the same assignments there
before installing a hook from this revision.
GitHub Actions publish workflows read `OXCRAWL_AWS_ACCOUNT`, `OXCRAWL_AWS_REGION`,
and `OXCRAWL_PUBLISH_INSTANCE` from repository variables. Committed JSON under
this directory is an example. The matching live documents, when you keep them,
belong in the gitignored `local/` directory.

Tokyo runs native Core services. Use **Build native Core** on `main` to build,
publish, and stage a pinned binary on both Tokyo hosts. The workflow checks
mandatory I/O capabilities and probes Chromium inside the live native Browser
runtime. Production activation is a separate operation. See
[Fast application releases](fast-release/README.md) for staging and rollback.

The ECS image workflows were retired when Tokyo switched application services
to native units. The regional container templates and historical ECS
migration instructions remain in [regional](regional/README.md) and
[independent](independent/README.md).

Workers expose `/health` for liveness. `/ready` reads the job store, blob store,
regional contract and distributed frontier within two seconds, and rejects a
configured fetch engine whose shard receiver has stopped. It still does not
prove partition ownership, gateway routing, ring progress or end-to-end request
handling; complete the canary checks in the regional migration runbook.

## Ubuntu PD and TiKV images

Build the candidates with [the PD and TiKV Dockerfiles](../tikv). They copy
the pinned upstream 8.5.8 executables into Ubuntu 26.04 and preserve the
entrypoints used by the Tokyo ECS task. Core CI runs the regional admission
tests against the resulting images.

After rehearsal, supply the verified Tokyo ECR digests to
`python3 deploy/tikv/render-ecs-images.py --pd-image "$PD_IMAGE_BY_DIGEST" --tikv-image "$TIKV_IMAGE_BY_DIGEST"`
and pass an ECS describe-task-definition response for the active data task on
stdin. The generated candidate preserves the PostgreSQL container and the
existing storage configuration. Capture the prior revision and verify backups
and rollback before any production service update.
