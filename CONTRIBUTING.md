# Contributing to Core

## Local setup

Use Linux, Git, Bash, and Python 3. Install Rust through rustup so Cargo selects
the toolchain, rustfmt, and Clippy from `rust-toolchain.toml`. Install a C/C++
toolchain, CMake, make, pkg-config, and libclang for native dependencies.
Running a worker requires the mandatory io_uring operations. The database
fixtures use containers, and the syscall checks use strace.

From the repository root, build the worker and probe its admission path. The probe uses local fixtures and works without cloud credentials, TiKV, S3, or Chromium.

```bash
cargo build --locked -p oxcrawl-cli
OXCRAWL_ROLE=admit ./target/debug/oxcrawl-worker probe-io
```

Run the probe in the intended container to verify that its own kernel and runtime configuration expose the required capabilities. Browser workers additionally need Chromium and must probe their own startup path.

The worker writes startup diagnostics to stderr and uses a non-zero exit status when startup fails. The probe commands write their reports to stdout after successful verification. When testing a worker lifecycle, exercise readiness and send SIGTERM to check that the listener and background work drain together.

## Before opening a pull request

Run the same checks that GitHub CI uses for formatting, strict Clippy, Rust
API documentation and doctests, production I/O and dependencies, and the
selected library and startup tests.

```bash
bash scripts/check-core.sh
```

This check needs no cloud credentials, databases, Chromium, or working
io_uring backend. It compares local I/O allowances against `HEAD` by
default. If your changes are already committed, pass the commit before your
changes. For a pull request, CI checks its merge commit against the target
branch parent. For a push to main, it compares against the previous main tip,
including all commits in the push. When main is first created, it runs the
strict source checks against the initial snapshot. In an unpacked source
archive, run the command without a baseline ref. It runs the same strict
checks against the contract included in the archive. Comparing the contract
with an earlier commit requires a Git checkout.
The contributor check and named database checks require a passing test for
each filter. Update the corresponding script when renaming or moving tests.

Hosted CI also checks all workspace targets and features with the minimum Rust
version declared in `Cargo.toml`, using patch zero when only a major and minor
version are listed. Formatting, Clippy, and Cargo lint checks use the pinned
toolchain in `rust-toolchain.toml`.

The integration suites below exercise databases or the actual kernel.
The database fixture scripts record container IDs before startup and use those
IDs for cleanup. A cleanup failure reports the directory holding the IDs.

On Linux with the required io_uring operations, run the loopback HTTP and
publisher policy tests without a database or Chromium.

```bash
OXCRAWL_ROBOTS_REDIS_URL= cargo test --locked -p oxcrawl --test http_crawl --test compliance
```

Run the browser cases explicitly on Linux with Chromium on `PATH` and the
mandatory io_uring operations available. The cases use loopback fixtures
for rendered Markdown, iframe and shadow DOM projection, and request policy.
The private runtime CI runs the same functional suite.

```bash
OXCRAWL_ROBOTS_REDIS_URL= cargo test --release --locked -p oxcrawl \
  --test http_crawl --test compliance --test child_frame --test rendered_text \
  -- --ignored --skip crawl_latency_fixtures --test-threads=1
```

Run the latency fixture separately with
`OXCRAWL_ROBOTS_REDIS_URL= cargo test --release --locked -p oxcrawl --test http_crawl -- --ignored --exact crawl_latency_fixtures --nocapture`
to print cold and repeat navigation measurements.

Run the cross-replica robots cache test with the same disposable Redis
fixture as hosted CI.

```bash
bash scripts/test-robots-redis.sh
```

The fixture defaults to Podman. Set `CORE_TEST_CONTAINER_RUNTIME=docker` to use
Docker as CI does. To use an existing disposable Redis instance, set
`OXCRAWL_TEST_ROBOTS_REDIS_URL` and run
`bash scripts/test-robots-redis.sh --existing`. Each test run uses a unique
cache namespace.

Run the same PostgreSQL suite as hosted CI with a disposable container. The
suite covers transaction and accounting tests and selected worker tests with
in-memory object storage and fetchers.

```bash
bash scripts/test-local-postgres.sh --ci
```

The fixture defaults to Podman. Set `CORE_TEST_CONTAINER_RUNTIME=docker` to use
Docker as CI does. To use a dedicated test database you already run, set
`OXCRAWL_TEST_POSTGRES` to its DSN and run
`bash scripts/test-local-postgres.sh --existing --ci`. The tests create separate
schemas and accept private IPv4 addresses for this test connection.

Run the full Rust suites on a runtime runner with io_uring and the test fixtures.

```bash
bash scripts/test-local-postgres.sh cargo test --workspace --locked --lib --bins
cargo test --workspace --locked --test '*'
```

For regional state changes, run
`CORE_TEST_CONTAINER_RUNTIME=docker bash scripts/test-regional-tikv.sh --state-only`
to reproduce the hosted checks for the regional contract, concurrent worker
admission, and delivery fencing. This subset needs no worker ring or Chromium.
Omit the environment variable to use Podman.

Run `bash scripts/test-regional-tikv.sh` on a Linux runtime runner with the
mandatory io_uring operations and Chromium on `PATH` for the full suite.
It also exercises direct HTTP and browser delivery over loopback. The browser
test uses a disposable page with JavaScript and verifies durable publication
when the direct response is lost. Both modes start isolated TiKV fixtures.

The full suite also runs `bash scripts/test-regional-tikv.sh --restart`. This
case commits a direct delivery, kills the disposable TiKV process, then starts
it on the same volume. A fresh client checks that admission and the live lease
survived. The test ages the lease to exercise redelivery, stale-token fencing,
and publication of exactly one terminal result.

`bash scripts/test-regional-tikv.sh --failover` starts three disposable TiKV
stores and waits for three healthy voting replicas. After direct admission
commits, it locates the Region that owns the committed lease key, kills its
leader, and waits for a surviving store to take over. This fixture uses a
single PD instance.

`bash scripts/test-regional-tikv.sh --pd-failover` starts three PD members
with three TiKV stores. After admission commits, it kills the PD leader and
waits for a surviving member of the same PD cluster to take over. The test
checks reads through both the original and a fresh Core client configured
with all three endpoints. The original client renews the lease before the
test checks expiry, fencing, and terminal publication.
All three fault tests run in the full suite.

For transport changes, run the relevant `scripts/trace-*-io.sh` checks. For
changes to the Rust batch APIs, run
`cargo test --locked -p oxcrawl --test batch_stream` to check cancellation and
invalid inputs with an injected fetcher. The repository's
`.github/workflows/ci.yml` lists the fixtures and checks run for each pull request.

The private runtime CI job checks Web Bot Auth signatures at a local TLS
origin. Run the same fixture on a runner with io_uring and Chromium. It
verifies robots requests, both sides of a redirect, and browser resources
with billing enabled and disabled.

```bash
python3 scripts/run-selected-rust-tests.py -p oxcrawl --lib --ignored --exact \
  signed_wire_tests::worker_web_bot_auth_on_robots_documents_redirects_and_browser_resources
```

Use the native handoff rehearsal on Linux with io_uring, Podman or Docker,
OpenSSL, Python 3, and curl. Select an HTTPS test page that allows both the
crawl and an added query parameter. Core applies its normal public destination
and robots policy. Use the `browser` lane with Chromium on `PATH`.

```bash
cargo build --locked -p oxcrawl-cli --bin oxcrawl-worker
bash scripts/test-native-worker-handoff.sh target/debug/oxcrawl-worker http "$FIXTURE_URL"
```

The rehearsal starts disposable TiKV, a loopback S3 fixture and an mTLS
signer with a fresh test key. It submits a job, stops the active Fetch worker
while a signature is in flight, and activates the standby. It verifies one
stored page for that job and for a second job submitted after the first
worker has exited. Use a URL without credentials or a fragment.

The private runtime CI job runs the public HTTPS smoke tests in a dedicated step. To run that step locally, use `cargo test --locked -p oxcrawl --test https_live -- --ignored --skip authorized_9to5linux_feed_over_https`. The 9to5Linux case requires explicit publisher authorization.

## CI runners

The **Rust quality** job runs on GitHub-hosted Linux for pushes to `main`
and pull requests from the repository and from forks. It covers source gates,
Rust checks, billing and injected-fetcher tests, cross-replica robots caching
against disposable Redis, PostgreSQL regressions, and regional state and
admission on disposable TiKV. These checks use the Core source and fixtures.
In the public source tree, the job also checks relative documentation links
and heading anchors without reaching out to external sites.

**Verify native bundle** runs on GitHub-hosted Linux on pushes to `main`
and when a pull request changes Core source or another release input. It can
also run on demand. It packages the checked-out revision, then rebuilds the
Worker in an Ubuntu 26.04 container with networking disabled
and an empty Cargo cache. The job checks the resulting executable's ABI,
dependency inventory, and bundle checksums. It builds both runtime images
from that executable, verifies its checksum inside each image, regenerates
the Ubuntu package inventory inside each image, and checks that Chromium
reports its version in the Browser image. The test bundle stays on the runner.

Private repositories also run rollout configuration tests in **Rust quality**
and Terraform tests with mocked providers in **regional infrastructure**. The
**ci** job runs on the runtime runner for same-repository pull requests in a
private repository. It covers real io_uring and syscall checks, disposable
databases, and external comparisons. The native release workflow also
requires a private repository.

Before making the repository public, restrict persistent runtime and release runners to private repositories in GitHub settings. Job conditions control routing. Repository and runner group settings control access. [GitHub runner guidance](https://docs.github.com/en/actions/how-tos/manage-runners/self-hosted-runners/manage-access)

Keep changes focused and document protocol, persistence, and configuration changes alongside their implementation. Explain ownership and cancellation invariants where they are enforced, especially around ring submissions and lease-protected state changes. See the [execution contract](AGENTS.md) and [architecture guide](docs/architecture.md) for the production boundaries.

## Developer Certificate of Origin

Contributions use the [Developer Certificate of Origin](https://developercertificate.org/), version 1.1.
Add a `Signed-off-by` trailer to each commit. `git commit -s` writes it:

```
Signed-off-by: Your Name <your.email@example.com>
```

The trailer certifies that you can submit the change under the project license, Apache-2.0.

## Dependency license inventory

The Rust quality job attaches two inventories of Cargo license declarations.
Use Cargo's pinned toolchain to recreate them.

- `production-rust-licenses` covers the locked worker's normal and build dependency tree on the Linux build platform.
- `workspace-rust-licenses` covers the entire locked workspace, including optional features, development dependencies, benchmarks, and dependencies marked for other targets. Use it as the starting point when reviewing the source tree for publication.

```bash
python3 scripts/check-production-deps.py --license-inventory > production-licenses.json
python3 scripts/check-production-deps.py --workspace-license-inventory > workspace-licenses.json
```

The inventory's `source` field distinguishes same-name, same-version
packages. Local packages use paths relative to the workspace, crates.io
packages use `crates.io`, and Git or alternative registries retain Cargo's
source label. Use `Cargo.lock` for full Git revisions and registry URLs.
A `null` license means Cargo provided no license expression.

For the Linux x86_64 worker, use the same lockfile to gather license texts for
review. `cargo fetch` populates the cache before the offline scan.

```bash
cargo install --locked --features cli --version 0.9.3 cargo-about
cargo fetch --locked
cargo about generate --locked --offline --fail --manifest-path crates/cli/Cargo.toml \
  --config scripts/about-production.toml --format json > production-license-review.json
```

Compare the crate names and versions in the generated report with the
production inventory. Inspect license text and copyright notices at the exact
locked revision. A license entry with a missing `source_path` can contain a
generic SPDX text. Recover any required original notices from the exact
upstream source before preparing the distribution notices. The scan covers
Cargo packages. Review embedded inputs and native code separately, including
the PDF glyph maps under `third_party/pdftotext-rs` and the AWS-LC sources
under `aws-lc-sys`.

The built-in PDF parser uses the pinned native `pdftotext-rs` library under
`third_party/pdftotext-rs/`. When changing it, preserve the upstream file
notices and Adobe data attribution, update
`SUPPLEMENTAL_DEPENDENCY_LICENSES.txt`, and run
`cargo test --locked -p oxcrawl-core --lib content::document_tests`.
The suite covers the 8 MiB UTF-8 output budget, incomplete ToUnicode maps,
font-specific encodings, password handling, and nested Form XObjects.
Verify any change to extraction order and text boundaries against
representative documents.
[PDF dependency and upstream revision](third_party/pdftotext-rs/README.md) ·
[Cargo About output format](https://embarkstudios.github.io/cargo-about/cli/generate/output.html)

Compared with the previous parser, RFC 9110 produced the same character
sequence after NFKC normalization and removal of whitespace. The attention
paper retained the same normalized character counts with a small ordering
difference. The replacement recovered CJK text from the Chinese LaTeX guide
where the previous parser panicked. The new parser inserts a blank line
between nonempty pages. Download these fixtures separately when comparing
text fidelity.
[RFC 9110 PDF](https://www.rfc-editor.org/rfc/rfc9110.pdf) ·
[Attention Is All You Need](https://arxiv.org/abs/1706.03762) ·
[Chinese LaTeX introduction](https://ctan.org/pkg/lshort-zh-cn)

Review OS packages in the exact Worker and Browser images selected for
release. Read `/usr/share/doc/oxcrawl-worker/ubuntu-packages.tsv` in each image
and use its source package and version columns to retrieve the exact Ubuntu
source. With the corresponding `deb-src` indexes enabled, use
`apt-get source SOURCE_PACKAGE=SOURCE_VERSION`. Use Ubuntu Snapshot for
versions superseded on the active mirrors. The Browser image records its
Chromium package version from the xtradeb Resolute archive. Image builds check
that every listed package has a readable copyright file at the recorded
path. [Ubuntu `dpkg-query` fields](https://manpages.ubuntu.com/manpages/resolute/en/man1/dpkg-query.1.html) ·
[Ubuntu Snapshot](https://snapshot.ubuntu.com/) ·
[xtradeb Chromium source index](https://ppa.launchpadcontent.net/xtradeb/apps/ubuntu/dists/resolute/main/source/)

## Preparing a public repository

The public tree is this repository, including `deploy/aws` and the existing
history, after the checks below pass. `scripts/export-public-source.sh` still
builds an optional source snapshot. It is not the publication path.

Before the first public push:

- Run `python3 scripts/check-public-identifiers.py`. Committed files keep the
  example account and resource ids from `deploy/aws/production.example.env`.
  Live values stay in the gitignored `deploy/aws/production.local.env`.
- Rewriting history is required before that push. The current history still
  contains the live identifiers. Build a replacement list from
  `production.local.env` on the operator machine, keep that list untracked,
  and rewrite only after the maintainers agree. Do not force-push the private
  remote as part of ordinary review.
- Scan the tree and the history selected for publication with
  `gitleaks dir --redact=100`. Review each match in context.
- Confirm `LICENSE`, `NOTICE`, and `THIRD_PARTY_NOTICES.md`.
- On GitHub, enable private vulnerability reporting, secret scanning, and
  push protection. Require pull requests and the project checks on `main`.
  Restrict self-hosted runners to workflows from this repository. Set
  `OXCRAWL_AWS_ACCOUNT`, `OXCRAWL_AWS_REGION`, and `OXCRAWL_PUBLISH_INSTANCE`
  as repository variables before running a publish workflow.
  [GitHub private vulnerability reporting](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/configure-vulnerability-reporting/configure-for-a-repository)

The optional snapshot records its origin in `SOURCE_REVISION`. Give the
command a directory that does not yet exist.

```bash
bash scripts/export-public-source.sh "$(git rev-parse HEAD)" ../core-public-preview
```

## Rust conventions

Follow the [Google Rust style guide](https://google.github.io/styleguide/rustguide.html) for first-party code. Where that guide is silent, follow the public [Rust style guide](https://doc.rust-lang.org/stable/style-guide/) and [Rust API guidelines](https://rust-lang.github.io/api-guidelines/checklist.html). `rustfmt.toml` and `clippy.toml` turn on every stable check the guide names. `imports_granularity` and `format_macro_matchers` are nightly-only; the guide says to skip them on a stable toolchain.

The guide's own `[chrome]` and `[Fuchsia]` labels stay in those projects: flat `rust_library` layout, no `async`, no standard-library threads, `fuchsia_sync::Mutex`, and `rust_gtest_interop`. This repository is a Cargo workspace, uses Tokio, and uses Cargo tests. Lock poison is a bug: `expect` states the invariant, and `PoisonError::into_inner` is denied.

- A non-leaf module only declares submodules and re-exports. `Crawler`, `TikvStore`, `RobotsCache`, and `Plane` each live in a leaf module. `pub use submodule::*` is the allowed non-leaf re-export. Do not add a new prelude. `use super::*` belongs in an inline `mod tests`. Import types unqualified. Call free functions through their module path.
- Prefer `&str`, `&[T]`, and `Option<&T>` over `&String`, `&Vec<T>`, and `&Option<T>`. Return `Result` or `Option` for recoverable failures. Panic only for a broken invariant, and use `expect` with the invariant stated. Do not turn a panic into `Ok` or `Err`. `oxcrawl_core::fault::isolate` only carries a panic from a CPU worker so the caller can `resume_unwind`. The io_uring ingress thread catches only to abort before destructors drop kernel-visible buffers.
- Document observable behavior, errors, and panic or safety preconditions on public entry points. Give user-facing APIs a runnable example when a call sequence needs one. Each unsafe operation needs a local safety explanation covering the actual preconditions. For io_uring submissions, document the owner and how completion or cancellation ends kernel access. Justify performance-only unsafe with measurements. Use a reasoned item-level `#[expect]` when a lint conflicts with an existing interface or invariant.
- Run formatting, strict Clippy, and the relevant tests locally before review. [Apache Iggy contributor guide](https://github.com/apache/iggy/blob/master/CONTRIBUTING.md#quality-checks)

## Ubuntu 26.04 baseline

Build and deploy Core on Ubuntu 26.04 LTS. The x86-64 host baseline is the
Ubuntu Linux 7.0 kernel series, including security and ABI updates within that
series. Run the existing I/O capability probes inside the deployed runtime
with its actual seccomp and service settings. Use measurements to qualify
optional SQPOLL, NAPI busy polling and kTLS before enabling them.

Require the `Ubuntu 26.04 baseline`, `Ubuntu PD and TiKV`, and existing CI checks through the GitHub
`main` branch ruleset. Require pull requests, require checks on the current
merge candidate, and configure an empty bypass list. GitHub must enforce
these settings to block direct pushes and merges on failed or missing checks.
