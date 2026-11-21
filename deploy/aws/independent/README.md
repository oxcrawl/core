# Independent ECS application deployments

This runbook describes the historical Tokyo split of application releases on
one host. For multi-AZ or dual-region deployment, use the
[regional ECS migration package](../regional/README.md).

Service ownership:
- `crawl4rs-data`: PD, TiKV and PostgreSQL; never updated by application CI.
- `crawl4rs-worker`: admit and the two HTTP fetch replicas.
- `crawl4rs-browser`: the browser fetch replica.
- `crawl4rs-gateway`: public API.
- `crawl4rs-web`: public site and reverse proxy.

Tasks use host networking and are explicitly pinned to the existing EC2
instance. They continue to communicate over the existing loopback ports. Each
service remains a singleton with minimum healthy percent 0 and maximum percent
100: replacing an application can briefly interrupt that application, but no
longer restarts databases or unrelated applications. This is not a multi-host
or zero-downtime migration. Independent service locks permit parallel releases.

`topology.py` derives task definitions from the live revision. It preserves
images, host volume paths, secrets, environments and kernel capabilities,
removes dependencies outside each service, and attaches only owned volumes.
Application image overrides must include curl for five-second ECS readiness
checks. Web probes its local TLS virtual host using an explicit loopback host
mapping. Certificate verification is disabled only for this loopback health
probe because the origin certificate is issued for the CDN, not public clients.

## Migration

Freeze releases and obtain approval before production mutations. Plan output
is private operator state; keep the directory and snapshot identifiers for
rollback. The migration backs up the current service, task definition and IAM
policy. EBS multi-volume snapshots include all instance disks and are
crash-consistent, not application-consistent; databases may replay WAL on
recovery. Existing volumes are reused during migration and ordinary rollback.

```
python3 migrate.py plan --directory /private/path/plan
python3 migrate.py images --directory /private/path/plan --images /private/path/application-images.json
python3 migrate.py backup --directory /private/path/plan
python3 migrate.py apply --directory /private/path/plan
```

Prepare curl-enabled application images and a digest-pinned image map keyed
by `worker`, `browser` and `gateway`, then use the `images` action before apply. The
stored original task and rollback files must remain untouched. Do not reuse
mutable image tags in task definitions.

Apply first verifies completed snapshots and an unchanged original service.
It takes the legacy lock and all application locks, creates paused split
services, and restricts CI UpdateService permission to application services.
It then stops the original service and waits for its captured task IDs to
actually reach STOPPED before any new process can open the same volume. Data
starts first; after it is healthy, applications start in parallel. The original
service remains present with desired count zero for rollback. Never delete the
original service, snapshots or saved plan immediately after migration.

Application CI cannot resurrect the legacy service, modify data service or
update a task with unexpected container membership. Unchanged image and runtime
configuration skip task registration and deployment entirely. Rust builds run
on dedicated persistent native release runners; PR CI uses a separate label; ECS waits run on GitHub-hosted runners so the
compiler runner can start another build.

For an approved-source pool, set the GitHub repository variable
`APPROVED_SOURCE_MANIFEST_REF` to the same regional Secrets Manager reference
used in the task definitions (`secret-arn:::version-id`) and
`APPROVED_SOURCE_POLICY_FINGERPRINT` to the reviewed digest. Both worker image
workflows check the existing definitions against those values before task
registration. Every core container must have the required flag set to `1` and
use the same pinned manifest and fingerprint across both core services. Leave
both repository variables unset for a general-purpose pool. Change both
reviewed values together with the task definitions during the
[approved-source rollout](../regional/README.md#approved-source-rollout).

## Rollback

```
python3 migrate.py rollback --directory /private/path/plan
```

Rollback holds both lock generations, restores the original CI policy, stops
split application services before data, waits for all writers to stop, then
restarts the exact saved monolithic task on its original volumes. It never
blindly restores snapshots over live data. If the disks themselves need
recovery, restore snapshots to new volumes and verify the databases before
reattaching; that is a separate, explicitly approved data recovery operation.
The original release tag can be rerun after rollback because its service and
IAM permissions have been restored. Empty split services remain for inspection.

## Validation

Run `python3 test_topology.py` and each repository's
`python3 .github/scripts/test-independent-rollout.py` before migration. Afterwards
check all five service tasks are HEALTHY, all worker `/ready` endpoints return
200, gateway `/health` returns 200, and public site/API checks succeed. Confirm
containers have their expected images and original mounts. Record data task
ARN, deploy one app and verify the data task ARN does not change. Repeat an
identical release and verify no revision is registered and no task restarts.

## Release completion criteria

CI uses the AWS CLI `services-stable` count/cardinality condition plus exact
revision, RUNNING desired status and task HEALTHY checks. The same task must
pass two observations separated by five seconds. Gateway and web additionally
verify their public HTTPS health endpoints. This reports when the application
is serving healthily, not when the ECS control-plane `rolloutState` text finally
changes to COMPLETED. ECS circuit-breaker rollback remains enabled. The final
ECS rollout state is printed explicitly, so pending finalization is visible.
Reference: https://docs.aws.amazon.com/cli/latest/reference/ecs/wait/services-stable.html

## Web assets without a container replacement

The web runtime mounts `/var/lib/crawl4rs-web` read-only at `/usr/share/nginx`.
Normal frontend releases extract validated assets from the digest-pinned web
image and atomically switch `html` to a release directory. Existing hashed
asset URLs remain accessible through `__releases`; at most twenty recent
versions plus active/previous releases are retained. Symbolic links supplied
by an image, special files, oversized images and oversized asset trees are
rejected. Only the publisher creates its known version-directory symlink.
A failed origin check restores the previously visible directory.

The nginx base is pinned by digest. A fingerprint of Dockerfile and nginx
configuration identifies runtime changes. Ordinary source/HTML/CSS changes do
not restart nginx. A changed runtime requires an ECS update first, followed by
origin verification and asset activation. The publisher verifies the running
runtime image against its recorded identity, so an out-of-band runtime change
cannot silently inherit an unrelated fingerprint.

SSM exposes only `crawl4rs-publish-web-assets`, a fixed document executing the
root-owned publisher. CI can invoke that document only on the pinned host;
its image parameter accepts only a web repository digest, with bounded numeric
serial and fingerprint inputs. CI cannot send arbitrary RunShellScript commands.
The command checks local HTTPS inside the container, bypassing neither public
TLS configuration nor edge security. Public site checks remain a separate check.

For a new host, install `publish_web_assets.py` at
`/usr/local/libexec/crawl4rs/publish_web_assets.py`, create the supplied SSM
document, prepare `web-base-layers.json` from the pinned nginx image and
`web-runtime-key` from the workflow fingerprint algorithm in the private plan.
Then run `python3 bootstrap_static_web.py --directory /private/path/plan` after
completed backups. The bootstrap verifies base layer identity before adding
the read-only mount. It saves the previous web task definition for rollback.
This initialization is a one-time container replacement.

To roll back static assets, publish a previous allowed web image with a newer
workflow serial, keeping the current runtime fingerprint. To roll back this
mount migration, restore `web-before-static.json` as the web service revision;
that image serves its packaged files and does not mount the static root.
Full monolithic rollback also ignores the static root and uses the original
saved image. Do not restore database snapshots for a frontend rollback.
