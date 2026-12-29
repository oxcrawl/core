# core execution contract

These constraints apply to every core-owned process. Chromium, TiKV/PD and
other independently operated services are outside the process boundary.
Third-party client/SDK transport internals are outside the migration scope;
use existing upstream clients without forking them for io_uring. Approved
integration call sites and their limits are in scripts/io-contract.json.

- Process orchestration (Admit/Fetch scheduling, timers, join sets, signals) runs
  on compio via `oxcrawl-async`. Do not reintroduce a process-wide multi-thread
  Tokio runtime for worker orchestration. Optional `OXCRAWL_PIN_CORES=1` pins the
  orchestration thread after worker pools start, and pins fetch-uring shards;
  measure before enabling.
- Core-owned direct socket and filesystem payload I/O must use io_uring.
  Do not add Tokio/Mio sockets, synchronous file/network I/O, blocking DNS, or wrap I/O in
  spawn_blocking. Async syntax alone does not establish compliance.
- Excluded third-party transports (TiKV, S3, Redis, CDP, hyper-rustls wire/webhooks)
  stay on bounded Tokio islands (`oxcrawl_async::island`). Report them as excluded,
  never as io_uring-certified.
- CPU work belongs on a bounded CPU executor. Ring creation and thread joining
  may block the orchestrator solely for startup/teardown synchronization; never
  send request payloads or file operations through that exception.
- Bound admission, queues, connections, buffers, task fan-out and retries.
  Cancellation must not release ownership of kernel-visible memory early.
- Probe mandatory capabilities in the actual container. Missing mandatory
  capabilities are startup failures; never silently change I/O backends.
  SQPOLL, NAPI busy polling and kTLS require measurement before enabling.
- Production state belongs to a regional TiKV cluster and regional S3. Workers
  are disposable. No SQLite or local disk as distributed task truth.
- Regional contract is immutable: region, 256 partitions, protocol version.
  Every delivery has a unique lease token. Validate it atomically with state
  mutations; stale workers cannot renew, acknowledge or publish results.
- Task identifiers preserve their owning region. No automatic cross-region
  replay of existing work. Publisher request budgets must be shared within
  each region and explicitly divided across regions.
- Test fixtures and benchmarks may use ordinary sockets/files. Keep exceptions
  inside test modules or the bench crate, never in production implementations.
- Existing migration debt is recorded in scripts/io-debt.json. Do not add or
  disguise violations, increase an allowance, or declare the project compliant
  while owned debt remains. The migration CI gate prevents new debt; the strict
  gate must fail until owned findings and owned transport gaps are removed.
  Explicitly authorized migration-mode releases may retain recorded debt;
  release workflows must reject new debt and forbidden dependencies, and
  worker tasks must explicitly set OXCRAWL_IO_POLICY=migration. Mandatory ring
  capabilities must still pass in the deployment container.
  Dependency exclusions must name exact existing call sites; they cannot
  exempt direct sockets, DNS, files, queues, or payload work in blocking workers.
  Report third-party I/O as excluded, never as io_uring-certified.
- Before release, run source/dependency gates, syscall verification, protocol,
  cancellation, fencing and failover tests. Do not equate compilation or a
  small local benchmark with 128-replica capacity verification.
- Preserve unrelated worktree changes. No production AWS apply, service update,
  host upgrade or data migration before concrete plans, backups, rollback and
  user approval. Read-only inspection is allowed.
- Direct commits and merges to `main` are allowed at the current stage; do not
  create separate feature branches or pull requests unless explicitly requested.
