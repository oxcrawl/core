# AWS deployment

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
