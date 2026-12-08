# Fast application releases

The native Core build workflow uses the same runner pool as the Core PR
runtime tests and can stage a verified binary without activating it. The application host probes the
candidate in the Chromium runtime used by a running native Browser slot.
That probe uses the installed root-owned `smoke-native-browser.sh` referenced
by the `oxcrawl-stage-native-core` Systems Manager document. Update that
script in place when changing the probe. Before staging an Ubuntu 26.04
native build, prepare the Browser slot root from a reviewed Ubuntu 26.04
Browser image digest. Rehearse the slot transition and retain the prior
runtime for rollback. Staging checks the host and Browser runtime versions.
Compare cached and incremental compilation using separate Cargo target
directories.

## Core runner pool

Both Core jobs use the repository runner label `core-linux-x64`. Prepare an
Ubuntu 26.04.1 LTS amd64 base VM with the GitHub Actions runner, Rust via rustup,
Python 3.14 with venv support, rootless Podman, strace, binutils, GCC and G++,
CMake, make, pkg-config, libclang development headers, mold, ccache and
sccache. Install Rust from `rust-toolchain.toml` and put rustup and the build
tools on the runner account's PATH. The native release uses that same Rust
version inside the Ubuntu 26.04 toolchain image.

The same laptop or EC2 host can run both jobs. Create a fresh VM from the
trusted base for each job, register its GitHub runner for `crawl4rs/core`
using `./config.sh --ephemeral --labels core-linux-x64` with the repository
URL and a fresh registration token, then start `./run.sh`. Destroy the VM
after the job. Keep writable workspaces, tool caches, and container storage
inside the VM and keep host home directories, credentials, and container
sockets outside it. Check runner access in GitHub settings before enabling
the pool. [GitHub ephemeral runner guidance](https://docs.github.com/en/actions/reference/runners/self-hosted-runners#ephemeral-runners-for-autoscaling)

Before switching workflows, run `bash scripts/check-core-runner.sh` and
`bash scripts/trace-worker-ingress-io.sh` from a Core checkout as the guest
runner account. For a GitHub smoke test, run a same-repository PR and dispatch
an incremental trial build from `main` after the workflow lands. The trial
uploads an artifact to GitHub. The build artifact includes the executable,
the builder's `Cargo.lock`, `LICENSE`, `THIRD_PARTY_NOTICES.md`,
`NATIVE_CRYPTO_LICENSES.txt`, `SUPPLEMENTAL_DEPENDENCY_LICENSES.txt`,
`production-licenses.json` generated from the builder's resolved Cargo tree
with package sources, `core-source.tar.gz` for
[offline Core builds](../../../docs/native-source.md), and `build-info.txt` with
the base image tag and immutable `base_image_ref` for `linux/amd64`, build image
ID, Ubuntu codename, glibc version, Rust compiler details, and incremental build
mode. The build uses the exact base image reference recorded there. To reuse
that base, pass `base_image_ref` as Dockerfile build argument `CORE_BUILD_IMAGE`.
`SHA256SUMS` covers these files and the source commit record. The glibc version
describes the builder environment. `required_glibc` records the highest required
glibc version from the executable's ELF version requirements. Builds fail if
that version exceeds the recorded builder baseline. Staging also runs the
executable's runtime probes.

After downloading a bundle, run the same verification as the publisher from a
checkout at the source commit that built the bundle. Use the full commit SHA
from the trusted workflow run record.

```bash
python3 scripts/native-bundle.py verify /path/to/core-native "$EXPECTED_COMMIT"
```

The command prints the executable's SHA-256 digest on success. It also checks
that the recorded commit matches the expected commit and that the checksums
match all required bundle files.

For normal builds, a GitHub-hosted publisher verifies the bundle before
uploading the binary to versioned S3. The existing GitHub-hosted staging job
then uses that S3 version.

## Tokyo builder

The dedicated builder runs in an isolated Tokyo VPC on Ubuntu 26.04. Use
`bootstrap-runner.sh` as launch-template user data. It installs rootless
Podman, prepares four independent Unix accounts and protects instance
metadata from their build jobs. The builder uses an SSM-only instance
profile and has no inbound security group rules.

After SSM reports online, provision one short-lived GitHub repository
registration token per lane as a SecureString under
`/oxcrawl/build-runner/bootstrap/<lane>`. Grant the builder read access only
to those four parameters during enrollment. Run `register-runner.sh`
through SSM, then remove the parameter access and delete the tokens.
The legacy bootstrap registers `oxcrawl-tokyo-core`, `oxcrawl-tokyo-gateway`,
`oxcrawl-tokyo-edge` and `oxcrawl-tokyo-web`. Use the Core runner pool above
for the Core workflows. Verify each remaining runner label and its permissions
before registering a replacement.
The bootstrap validation uses a rootless container build with a persistent
cache mount and verifies the native Edge Rust version.

## Static Web path

Keep the existing Web runtime and read-only static mount during adoption.
Install `publish_web_assets.py` and register
`publish-web-static-document.json` as `crawl4rs-publish-web-static`. Put the
regional bucket name in root-owned `/etc/crawl4rs/web-static-bucket`. The host
reads only `web-static/<digest>.tar.gz`. Give the build role write access to that
prefix and the production environment role permission to invoke only this
document on the Web host and read the command result. Set the Web repository
variables `WEB_STATIC_BUCKET`, `WEB_STATIC_BUILD_ROLE_ARN` and
`WEB_STATIC_RELEASE_ROLE_ARN` after verifying these resources in rehearsal.
The Web workflow requires the static bucket and publishes to the native Edge.

Static bundles are checked against their SHA-256 and bounded before extraction.
The host switches the existing static symlink only after staging the new files.
It verifies the local asset hashes and both public hosts, then commits or
restores the prior pointer. An interrupted publication is reverted before the
next attempt. Retained content-addressed asset paths serve older clients.

## Host transaction and timed rehearsals

These templates and adapters are for isolated rehearsals. Use the existing
staging workflow for production artifacts while the activation path is being verified.

The controller is a foundation for service migration. The production host
requires a root-owned state directory initialized from the verified active
slots and root-owned per-component adapters in `/usr/local/libexec/crawl4rs/release.d`.
Copy `host_release.py`, `release_manifest.py` and `ssm_release.sh` to
`/usr/local/libexec/crawl4rs`. The SSM command reads
`stack-release/<digest>.json` from the bucket configured in
`/etc/crawl4rs/stack-release-bucket`. Scope invocation to the reviewed document
and host. Install the recovery timer on each host before enabling activation.

A manifest uses the digest of the host's current release as `base` and an
`artifacts` object keyed by component. Each artifact has a full Git `commit` and
an `artifact` reference pinned by SHA-256. Version 2 supports native binaries
from the Tokyo release bucket and pins the S3 `version_id`. Native Browser
also requires a `runtime_digest` for Chromium. Native Worker, Admit, Browser
and signer entries in a manifest share one Core executable. Gateway and
Pingora entries share a repository commit. Manifests containing only legacy
artifact references can continue using version 1.

The controller consumes one manifest per host. Use the seeded `last_release`
digest for its first transaction. The dedicated signer uses its own manifest
and retains its separate deployment identity.

Each adapter must implement these operations for the supplied `blue` or
`green` slot and artifact identity.

- `prepare` starts and verifies the standby without routing traffic or
  claiming background work. It refuses to reuse a slot still draining.
- `switch` activates the specified slot. It verifies the exact artifact before
  switching and is idempotent so it can restore the prior routing after a
  timeout or crash.
- `discard` stops a standby after the route has been restored. It is safe to
  repeat if preparation or rollback was interrupted.

For native Fetch and Browser, launch the candidate with
`OXCRAWL_FETCH_STANDBY=1` and verify its own readiness before sending
`SIGUSR2` to the candidate's main process. This starts frontier claims.
Use the regular shutdown signal to stop claims and drain already leased
work. A shutdown while waiting for activation does not start claims.
The Admit process uses its own activation step after Fetch and Browser.
Set the blue and green binds to `127.0.0.1:18181` and `127.0.0.1:18182`.
Bootstrap `/var/lib/oxcrawl-routing/admit-slot` with `ecs` plus a newline in a
root-owned directory readable by Gateway. Configure Gateway's
`OXCRAWL_ADMIT_SLOT_FILE` with that path. List each live selector-reading
Gateway's loopback address in root-owned `/etc/oxcrawl/admit-gateway-probes`.
The Admit adapter confirms all listed readers observed the selector change
before asking the old native slot to drain.
The `oxcrawl-native-fetch@.service` template takes one instance per lane
and slot. Each root-managed slot directory under
`/opt/oxcrawl/core/fetch-slots` points at a verified staged release.
Provide a root-only environment file in `/etc/oxcrawl/native-fetch` with
`OXCRAWL_SLOT_BIND`, the worker lane and its regional dependency settings.
The unit starts in standby on every launch. With no pending release, the
recovery timer calls `ensure` for the recorded native Browser, Worker and Admit
slots. The adapter must start a missing instance, wait for readiness and
activate it. Repeating `ensure` on an already active slot must be safe.
During a pending release the controller leaves slot ownership with the
transaction. Verify adapter recovery before enabling the units in production.


### Isolated native release rehearsal

Keep Gateway and Admit on the same host and set up their shared Unix socket
directory and slot paths before staging. Use the independent Browser smoke
for the pinned Chromium runtime. [Socket configuration](../../../docs/local-admit-rpc.md)

From a checkout of the candidate commit on the isolated Ubuntu host, put the
bundle somewhere its sandboxed service identity can read outside home
directories. As the host's release administrator, record the candidate evidence:

```sh
bash deploy/aws/fast-release/verify-native-candidate.sh "$bundle" "$commit" > native-evidence.log
```

The verifier checks bundle integrity, records the host kernel and unit template
digests, verifies strict source and production dependency gates, and runs
Admit and HTTP Fetch probes in transient systemd units and an ingress syscall
trace. Then start the actual staging slots using the release controller and
disposable TiKV/PD and S3 resources. Record the effective unit settings and
drop-in digests without printing the contents of credential files.
Rehearse blue → green → blue through Gateway, submitting and reading a page
and resuming subscriptions from the last delivered sequence. Stop the
selected Admit and verify the transport error. Restart it and verify socket
cleanup and recovery using Gateway's actual service identity.
Run the Browser smoke and record the pinned runtime digest separately.
Exercise worker restarts and temporary TiKV/PD and S3 loss with an active
delivery and verify that reissued leases reject old tokens.

Confirm only after the component and public probes pass. An unconfirmed
activation is reverted by the recovery timer. Component adapters, source
routing and the Gateway state transfer must pass the production-equivalent
rehearsal before wiring this controller into production tag jobs. The
independent signer keeps its own roles, probes and deployment boundary.

### Direct HTTP page canary

For a synchronous single-page canary, configure `OXCRAWL_DIRECT_FETCH_SLOTS=1`
on an HTTP Fetch slot bound to loopback and set `OXCRAWL_DIRECT_FETCH_PEER` on
the Admit slot to that worker's numeric loopback bind. Use the same internal
token in both services. The worker reserves the slots from its configured
drain concurrency and starts accepting direct requests after activation.
Configure the peer against the slot that will serve the canary. Repoint or
remove it from Admit when switching or retiring that Fetch slot.

General-purpose synchronous HTTP and HTTP-first Auto requests can take this
path. Tracked submit/wait, batch, Browser-first and approved-source requests
use their existing paths. Known pre-dispatch failures and capacity declines
use queued admission. On a lost execution reply, Admit uses the same crawl ID
to check for a committed crawl when its deadline allows. If it cannot confirm
admission, it returns the ID for lookup. The regional worker loop can recover
a committed lease after expiry.

Compare the `synchronous direct page latency` and `synchronous page latency`
events under comparable traffic. Join the crawl ID to lease, acquisition and
publication events to separate scheduling from site response time. Remove
`OXCRAWL_DIRECT_FETCH_PEER` from Admit to roll back new requests to queued
admission, then remove Fetch's slot reservation during its normal rollout.

### Direct offers for durable crawls

Set `OXCRAWL_DIRECT_OFFERS=1` on canary Admit and Fetch instances, and point
`OXCRAWL_DIRECT_FETCH_PEER` and `OXCRAWL_DIRECT_BROWSER_PEER` to the configured
loopback workers for each lane. Reserve slots with `OXCRAWL_DIRECT_FETCH_SLOTS`
on each receiving instance. Admit offers initial seeds after admission
commits. Fetch offers discovered pages and committed HTTP-to-Browser
handoffs. Each offer can claim only the named durable page and consumes
the same regional host budget as a queued pull. An unaccepted offer
remains available through the ordinary frontier path.

On the paired Gateway candidate, `OXCRAWL_DIRECT_WEBHOOKS=1` enables local event
subscription and immediate wake after outbox registration or progress.
The existing delivery lease, cursor, event ID and retry backoff still govern
the webhook. Disable the Gateway flag and the Core offer flag during rollback,
and restore the prior active service slots using the saved configs and binary
identities. Any issued leases remain recoverable through normal lease expiry.

For validation, compare one same-version control group with flags unset and
one treatment with the flags enabled. Exercise tracked idempotent submission,
multi-seed batches, link discovery, Browser-first, HTTP-to-Browser escalation,
and webhook receiver retries independently. Use a real Chromium runtime
for both browser groups. Record first-wire and first-result latency from
durable submission, and webhook acknowledgement latency from event commit.
Separate accepted offers from queue fallbacks and record per-operation
success, duplicate delivery, and fallback counts alongside the percentiles.

The signer validates the role ARN of its rotating credentials. The native build
can read them from a scoped loopback provider. The production KMS key admits only the signer task role, restricted
to the dedicated egress IP, and the signing EC2 profile explicitly denies
`kms:Sign`. A native-binary artifact can be verified using a read-only mount
in a one-shot ECS signer task. Before moving the service to systemd, verify
a workload-scoped rotating identity, the pinned key, the mTLS client path and
lease fencing. Keep the signing deny on the generic instance profile.

Use `python3 deploy/aws/fast-release/measure_releases.py REPO/RUN_ID ...` for
the baseline and the final set of at least 30 distinct regular release runs.
For acceptance, pass `--verification-step "JOB/STEP"` with the exact final
public verification step. Each run must have completed that step successfully.
Use a separate set for cold dependency or browser runtime releases. Archive
the actual named step timings, total duration and failed releases.

## Native Core S3 credentials

The optional `oxcrawl-native-s3-credentials.service` runs the
`native-s3-credentials` worker command. Stage a verified build at
`/opt/oxcrawl/core/credentials/oxcrawl-worker`. Provision a root-owned 64-byte
lowercase hexadecimal token with no trailing newline at
`/etc/oxcrawl/native-core-credentials/token`. Use systemd `LoadCredential` to
give the helper and each authorized worker unit its own protected copy.

Set `AWS_CONTAINER_CREDENTIALS_FULL_URI=http://127.0.0.1:19673/credentials`
and `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE=%d/core-s3-token` in each authorized
worker unit. Keep the loopback endpoint in the same network namespace. Clear
higher-priority AWS credential sources and keep `127.0.0.1` in `NO_PROXY`
when a proxy is configured. The existing
`object_store` client reads the token and fetches the document through its
container credential provider.

The helper reads the instance account from the IMDSv2 identity document. It
uses Tokyo STS to assume `oxcrawl-native-core-runtime` in that account for
15 minutes and checks the account, role, and session in the returned ARN. The
instance profile needs permission to assume the role, and the role must trust
that profile. During rehearsal, verify both prerequisites and the actual
systemd ring capabilities.
The listener is loopback-only, serves only authenticated requests and returns
503 before a session is available or when it is within one minute of expiry.
