# Contributing to Core

## Local setup

Use Linux, Git, Bash, and Python 3. Install Rust through rustup so Cargo selects
the toolchain, rustfmt, and Clippy from `rust-toolchain.toml`. Install a C/C++
toolchain, CMake, make, pkg-config, and libclang for native dependencies.
Running a worker requires the mandatory io_uring operations. The database
fixtures use containers, and the syscall checks use strace.

From the repository root, build the worker and probe its admission path. The probe uses local fixtures and works without cloud credentials, TiKV, S3, or Chromium.

```bash
cargo build --locked -p crawl4rs-cli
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
`cargo test --locked -p crawl4rs --test batch_stream` to check cancellation and
invalid inputs with an injected fetcher. The repository's
`.github/workflows/ci.yml` lists the fixtures and checks run for each pull request.

The private runtime CI job checks Web Bot Auth signatures at a local TLS
origin. Run the same fixture on a runner with io_uring and Chromium. It
verifies robots requests, both sides of a redirect, and browser resources
with billing enabled and disabled.

```bash
python3 scripts/run-selected-rust-tests.py -p crawl4rs --lib --ignored --exact \
  signed_wire_tests::worker_web_bot_auth_on_robots_documents_redirects_and_browser_resources
```

Use the native handoff rehearsal on Linux with io_uring, Podman or Docker,
OpenSSL, Python 3, and curl. Select an HTTPS test page that allows both the
crawl and an added query parameter. Core applies its normal public destination
and robots policy. Use the `browser` lane with Chromium on `PATH`.

```bash
cargo build --locked -p crawl4rs-cli --bin oxcrawl-worker
bash scripts/test-native-worker-handoff.sh target/debug/oxcrawl-worker http "$FIXTURE_URL"
```

The rehearsal starts disposable TiKV, a loopback S3 fixture and an mTLS
signer with a fresh test key. It submits a job, stops the active Fetch worker
while a signature is in flight, and activates the standby. It verifies one
stored page for that job and for a second job submitted after the first
worker has exited. Use a URL without credentials or a fragment.

The private runtime CI job runs the public HTTPS smoke tests in a dedicated step. To run that step locally, use `cargo test --locked -p crawl4rs --test https_live -- --ignored --skip authorized_9to5linux_feed_over_https`. The 9to5Linux case requires explicit publisher authorization.

## CI runners

The **Rust quality** job runs on GitHub-hosted Linux for pushes to `main`
and pull requests from the repository and from forks. It covers source gates,
Rust checks, billing and injected-fetcher tests, cross-replica robots caching
against disposable Redis, PostgreSQL regressions, and regional state and
admission on disposable TiKV. These checks use the Core source and fixtures.

**Verify native bundle** runs on GitHub-hosted Linux when release inputs change
in a pull request, and can also be started manually. It packages the checked-out
revision, then rebuilds the Worker in a Debian container with networking disabled
and an empty Cargo cache. The job checks the resulting executable's ABI,
dependency inventory, and bundle checksums. The test bundle stays on the runner.

Private repositories also run rollout configuration tests in **Rust quality**
and Terraform tests with mocked providers in **regional infrastructure**. The
**ci** job runs on the runtime runner for same-repository pull requests in a
private repository. It covers real io_uring and syscall checks, disposable
databases, and external comparisons. The native release workflow also
requires a private repository.

Before making the repository public, restrict persistent runtime and release runners to private repositories in GitHub settings. Job conditions control routing. Repository and runner group settings control access. [GitHub runner guidance](https://docs.github.com/en/actions/how-tos/manage-runners/self-hosted-runners/manage-access)

Keep changes focused and document protocol, persistence, and configuration changes alongside their implementation. Explain ownership and cancellation invariants where they are enforced, especially around ring submissions and lease-protected state changes. See the [execution contract](AGENTS.md) and [architecture guide](docs/architecture.md) for the production boundaries.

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
PDF glyph and font data in `pdf-extract` and the AWS-LC sources under
`aws-lc-sys`.

The locked `adobe-cmap-parser` 0.4.1, `pdf-extract` 0.12.1, and
`type1-encoding-parser` 0.1.1 declare MIT in their manifests. Their crates and
matching upstream commits lack standalone license texts.
`SUPPLEMENTAL_DEPENDENCY_LICENSES.txt` records the Adobe and Apache PDFBox
glyph list notices and the Adobe Core 14 font metrics terms for the
`pdf-extract` tables. Resolve these remaining data origins before publishing
binaries, images, or the vendored source archive.

- **Extended glyph list.** The `glyphlist-extended.txt` input in the locked
  crate is byte-for-byte identical to the HTFGEN copy. It contains LCDF
  Typetools 2.33 data, plus a section labeled as additions by Michal Hoftich
  and changes elsewhere in the table. The LCDF 2.33 README offers GPL version
  2 or any later version. HTFGEN's pinned tree has no license file, and the
  glyph list states no terms for the extra mappings. Verify those terms
  separately from the LCDF and Adobe inputs.
  [HTFGEN glyph list](https://github.com/michal-h21/htfgen/blob/bdc31a45e1b8dc412ab417fe6bb56d850479ec65/glyphlists/glyphlist-extended.txt) ·
  [LCDF 2.33 terms](https://github.com/kohler/lcdf-typetools/blob/f8f36d3789b41ef33feecaf93cb96013b800f380/README)
- **TeX glyph list.** The generator also imports `texglyphlist.txt`. The
  later LCDF list contains matches in the locked Rust table that are absent
  from its pre-2006 license-change revision. The later upstream README
  specifies GPL version 2 only, and the data file gives no separate terms.
  Establish terms permitting use of the later mappings in the AGPL build or
  replace the affected input. The older grant does not establish terms for
  later additions.
  [TeX glyph list](https://github.com/kohler/lcdf-typetools/blob/46fa0a9f2fe86fbd0eb11ac1fc83a1ad43a20615/texglyphlist.txt) ·
  [LCDF license change](https://github.com/kohler/lcdf-typetools/commit/51c8265a778d2748a6c97489412382bec06d542f) ·
  [GNU license compatibility FAQ](https://www.gnu.org/licenses/gpl-faq.html#AllCompatibility)
- **Standalone encodings.** All seven 256-entry tables in
  `src/encodings.rs` match Xpdf 3.04 and the compared Poppler revision
  entry for entry, including unused positions. The `pdf-extract` commit
  introducing the tables leaves their source unspecified. Xpdf 3.04
  distributes the matching file with a Glyph & Cog copyright and offers
  GPL version 2 or 3 in its README. Confirm the direct source and applicable
  terms before settling the attribution.
  [pdf-extract encoding import](https://github.com/jrmuizel/pdf-extract/commit/63827d9d020cbc3562f71f4c2c9e20f2dd6ae91c) ·
  [Xpdf 3.04 source archive](https://dl.xpdfreader.com/old/xpdf-3.04.tar.gz) ·
  [Poppler encoding tables](https://skia.googlesource.com/third_party/poppler/+/d2b283de005c2d0eed99102bc285ddc624039ca9/poppler/FontEncodingTables.cc)

[PDF glyph list generator at the locked revision](https://github.com/jrmuizel/pdf-extract/blob/47b792ba04c5f3b6e478072b2efb8e1a2a06ec7e/src/glyphlist-export.py) ·
[Cargo About output format](https://embarkstudios.github.io/cargo-about/cli/generate/output.html)

When evaluating a PDF backend, run
`cargo test --locked -p crawl4rs-core --lib content::document_tests`.
The large-page case uses 1 KiB text operands in a PDF below the input limit
and requires the explicit 8 MiB output-limit error. Returning an error after
assembling the full page does not bound extraction memory. In an isolated
test, `pdf_oxide` 0.3.78 with only `legacy-crypto` tried to allocate 2 GiB
before returning text for a comparable single-page input. Review Adobe
CID mappings and any bundled fonts separately from a replacement crate's
license declaration.
[PDFOxide 0.3.78 extraction implementation](https://github.com/yfedoseev/pdf_oxide/blob/ad49c4cb3638dc950a29350ef882161372fde473/src/document.rs)

Hayro 0.9.0's interpreter can deliver glyph runs as it walks a page.
Its `Device` interface has no return value that can stop interpretation.
In an isolated test with its bundled fonts and CMaps enabled, Hayro
continued processing the page after the text device reached its limit.
With both features disabled, it emitted no glyphs for the unembedded
Helvetica fixtures. A replacement using this interpreter would need a way
to stop interpretation and a verified source for its required font data.
[Hayro 0.9.0 device interface](https://docs.rs/hayro-interpret/0.9.0/hayro_interpret/trait.Device.html) ·
[Hayro font data notices](https://docs.rs/hayro-font/0.5.0/hayro_font/)

A local prototype based on `pdftotext-rs` 0.1.0 disabled `lopdf` default
features and returned explicit errors when text decoding or content stream
inflation exceeded its budget. An isolated Core integration passed the
document regression suite and returned a separate error for excessive
Form XObject nesting. Its content-stream mode retained the source order,
crop-box-external text, repeated draws, and invisible OCR text in the
comparison fixtures. Whitespace still differed between some runs and at
page boundaries. Before adopting this backend, verify those differences
against downstream callers, expand the fidelity checks to representative
PDFs, and include the original Adobe data notices in the distribution.
[pdftotext-rs 0.1.0](https://docs.rs/crate/pdftotext-rs/0.1.0) ·
[pdftotext-rs third-party material](https://docs.rs/crate/pdftotext-rs/0.1.0/source/THIRD_PARTY.md)

The isolated integration was also exercised through
`BuiltinDocumentParser` with RFC 9110, *Attention Is All You Need*, and the
Chinese LaTeX introduction. After Unicode NFKC normalization and removal of
whitespace, RFC 9110 produced the same character sequence in both engines.
The paper retained the same character counts with a small ordering
difference. The replacement extracted CJK text from the LaTeX guide, where
the existing engine panicked while decoding an incomplete font mapping.
The built-in parser now reports such panics as PDF parse errors. Download
these fixtures separately when comparing text fidelity.
[RFC 9110 PDF](https://www.rfc-editor.org/rfc/rfc9110.pdf) ·
[Attention Is All You Need](https://arxiv.org/abs/1706.03762) ·
[Chinese LaTeX introduction](https://ctan.org/pkg/lshort-zh-cn)

Review OS packages in the exact Worker and Browser images selected for
release. Read `/usr/share/doc/oxcrawl-worker/debian-packages.tsv` in each image
and use its source package and version columns to identify the corresponding
Debian source. The inventory also points to the package's copyright file in
that image. [Debian `dpkg-query` fields](https://manpages.debian.org/trixie/dpkg/dpkg-query.1.en.html)

## Preparing a public repository

Prepare a reviewable source tree from one committed revision with the public
GitHub workflows. Give the command a directory that does not yet exist.

```bash
bash scripts/export-public-source.sh "$(git rev-parse HEAD)" ../core-public-preview
```

The snapshot records its origin in `SOURCE_REVISION` and contains the source,
contributor checks, and protocol documentation. Review it before initializing
a new Git repository. The command leaves the private repository and Git
history in place. The source snapshot references the locked Rust dependencies;
the vendored archive is created separately for native binaries.

- Confirm the project license and required third-party notices before distributing source or binaries.
- Decide which history and deployment files to publish. Review the selected Git history and current tree for credentials and private operational details, including values embedded in workflows.
- Verify GitHub runner access and deployment credential trust in the private release repository before enabling public contributions. Enable and test the public repository's private reporting channel before documenting it in `SECURITY.md`. [GitHub private vulnerability reporting](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/configure-vulnerability-reporting/configure-for-a-repository)

## Rust conventions

- Use the pinned rustfmt with its default settings. Follow Rust API naming conventions and document observable behavior, errors, and panic or safety preconditions on public entry points. Give user-facing APIs runnable examples where a call sequence benefits from one. [Rust Style Guide](https://doc.rust-lang.org/stable/style-guide/), [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/checklist.html)
- Return typed errors for recoverable failures. Keep error sources or stable classification codes when callers need to act on them. Use pattern matching to establish invariants before accessing enum contents. [Google Rust Style Guide](https://google.github.io/styleguide/rustguide.html)
- Isolate platform calls and SIMD behind safe interfaces. Each unsafe operation needs a local safety explanation covering the actual preconditions. For io_uring submissions, document the owner and how completion or cancellation ends kernel access. Justify performance-only unsafe with measurements. Use a reasoned item-level `#[expect]` when a lint conflicts with an existing interface or invariant. [Microsoft Pragmatic Rust Guidelines](https://microsoft.github.io/rust-guidelines/)
- Run formatting, strict Clippy, and the relevant tests locally before review. [Apache Iggy contributor guide](https://github.com/apache/iggy/blob/master/CONTRIBUTING.md#quality-checks)
