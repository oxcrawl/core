# Contributing to Core

## Local setup

Use Linux with a kernel that exposes the mandatory io_uring operations to the worker. Install Rust through rustup so Cargo selects the version, rustfmt, and Clippy from `rust-toolchain.toml`. A C/C++ toolchain and CMake are needed to build native dependencies. Python 3 runs the repository's source checks. Podman runs the disposable PostgreSQL and TiKV fixtures, and strace runs the syscall checks.

From the repository root, build the worker and probe its admission path. The probe uses local fixtures and works without cloud credentials, TiKV, S3, or Chromium.

```bash
cargo build --locked -p crawl4rs-cli
OXCRAWL_ROLE=admit ./target/debug/oxcrawl-worker probe-io
```

Run the probe in the intended container to verify that its own kernel and runtime configuration expose the required capabilities. Browser workers additionally need Chromium and must probe their own startup path.

The worker writes startup diagnostics to stderr and uses a non-zero exit status when startup fails. The probe commands write their reports to stdout after successful verification. When testing a worker lifecycle, exercise readiness and send SIGTERM to check that the listener and background work drain together.

## Before opening a pull request

```bash
cargo fmt --all -- --check
cargo clippy --workspace --locked --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --locked --no-deps
python3 scripts/test-io-contract.py
python3 scripts/check-io-contract.py --strict
python3 scripts/test-production-deps.py
python3 scripts/check-production-deps.py
bash scripts/test-local-postgres.sh cargo test --workspace --locked --lib --bins
cargo test --workspace --locked --test '*'
cargo test --workspace --locked --doc
```

For regional state changes, run `bash scripts/test-regional-tikv.sh` to exercise the regional contract and delivery fencing. For transport changes, run the relevant `scripts/trace-*-io.sh` checks. For changes to the Rust batch APIs, run `cargo test --locked -p crawl4rs --test batch_stream` to check cancellation and invalid inputs with an injected fetcher. The [CI workflow](.github/workflows/ci.yml) lists the fixtures and checks run for each pull request.

CI runs the public HTTPS smoke tests in a dedicated step. To run that step locally, use `cargo test --locked -p crawl4rs --test https_live -- --ignored --skip authorized_9to5linux_feed_over_https`. The 9to5Linux case requires explicit publisher authorization.

## CI runners

The **Rust quality** job runs on GitHub-hosted Linux for branches and fork pull requests. It covers source gates, Rust checks and injected-fetcher tests. The **regional infrastructure** job runs Terraform tests with mocked providers on the repository runner.

The **ci** job runs for same-repository pull requests on the private runtime runner. It covers the real io_uring and syscall checks, disposable databases and external comparisons. A skipped private job provides no runtime verification.

Before making the repository public, keep persistent runtime and release runners inaccessible from workflows in the public repository. The job condition configures normal routing. Runner access is controlled in GitHub settings. [GitHub runner guidance](https://docs.github.com/en/actions/reference/security/secure-use#hardening-for-self-hosted-runners)

Keep changes focused and document protocol, persistence, and configuration changes alongside their implementation. Explain ownership and cancellation invariants where they are enforced, especially around ring submissions and lease-protected state changes. See the [execution contract](AGENTS.md) and [architecture guide](docs/architecture.md) for the production boundaries.

## Rust conventions

- Use the pinned rustfmt with its default settings. Follow Rust API naming conventions and document observable behavior, errors, and panic or safety preconditions on public entry points. Give user-facing APIs runnable examples where a call sequence benefits from one. [Rust Style Guide](https://doc.rust-lang.org/stable/style-guide/), [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/checklist.html)
- Return typed errors for recoverable failures. Keep error sources or stable classification codes when callers need to act on them. Use pattern matching to establish invariants before accessing enum contents. [Google Rust Style Guide](https://google.github.io/styleguide/rustguide.html)
- Isolate platform calls and SIMD behind safe interfaces. Each unsafe operation needs a local safety explanation covering the actual preconditions. For io_uring submissions, document the owner and how completion or cancellation ends kernel access. Justify performance-only unsafe with measurements. Use a reasoned item-level `#[expect]` when a lint conflicts with an existing interface or invariant. [Microsoft Pragmatic Rust Guidelines](https://microsoft.github.io/rust-guidelines/)
- Run formatting, strict Clippy, and the relevant tests locally before review. [Apache Iggy contributor guide](https://github.com/apache/iggy/blob/master/CONTRIBUTING.md#quality-checks)
