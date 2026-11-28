# Investigate a crawl failure

Collect the `request_id`, the UTC time window, and the failure stage and code. A
failed page includes these in its document when available. Single-page HTTP
errors may carry `x-oxcrawl-request-id`, `x-oxcrawl-failure-stage`, and
`x-oxcrawl-failure-code`. An SSE `error` frame includes `request_id` and
`failure` alongside its error message when a crawl ID is known. For batch and
recursive jobs, the ID from the submit response is the crawl ID. Use the page
sequence to disambiguate failed pages in the same job. Errors before admission
can have a failure code without a crawl ID. Older documents can have only the
failure description.

## Find the timeline

Use the region before `~` in the ID. For a legacy ID without a region prefix,
use the region that accepted the request. Select the Core log group
`/ecs/<regional-stack-name>` for a regional stack, or the configured worker
log group for an older deployment. On native Tokyo, query the systemd journal
for the active Admit, Fetch, Browser and Gateway units. Include the admit, HTTP and browser log
streams. Include the Gateway log group for errors that occurred while Gateway
was waiting for or reading the result. Select a narrow time window around the
request and expand it to cover queue delays and redelivery if needed.

In CloudWatch Logs Insights, replace the sample ID with the actual crawl ID.

```text
fields @timestamp, @logStream, @message
| parse @message /(?:^|[\s{])crawl_id="?(?<crawl>[A-Za-z0-9_~-]+)/
| filter crawl = "ap-northeast-1~f47ac10b-58cc-4372-a567-0e02b2c3d479"
| parse @message /(?:^|[\s{])logical_page_id="?(?<logical_page>[A-Za-z0-9_-]+)/
| parse @message /(?:^|[\s{])delivery=(?<delivery_number>[0-9]+)/
| parse @message /(?:^|\s)event="?(?<event_name>[A-Za-z0-9_]+)/
| parse @message /(?:^|\s)reason="?(?<reason_code>[A-Za-z0-9_]+)/
| sort @timestamp asc
| display @timestamp, @logStream, logical_page, delivery_number, event_name, reason_code, @message
| limit 1000
```

For the query syntax, see [CloudWatch Logs Insights parse](https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/CWL_QuerySyntax-Parse.html).

Follow `logical_page_id` through `from_item_id` and `item_id` for a browser
handoff. A delivery is identified by `item_id` and the one-based `delivery`
number. Compare completed fetch attempts, retry decisions, and phase timings
within that delivery. Fetch attempts measure pipeline dispatch. A browser
dispatch can include navigation redirects and subresources. Nested phase
durations overlap.

## Find the layer to fix

- **DNS, connection, TLS, or HTTP protocol**. Check the owning worker's resolver,
  network path, certificate chain or HTTP version. Compare attempt timings,
  whether a prior attempt completed, and whether the problem affects other
  crawls in the same lane or region.
- **HTTP status, robots, or access policy**. Check the recorded HTTP status and
  whether the last attempt was retried. For 429 or 503, inspect origin rate and
  availability alongside the retry budget. A batch page reserves at most one
  retry for a transient 503. Look for `fetch_retry_skipped` with
  `access_restricted`, `retry_budget_exhausted`, `wait_exceeds_deadline` or
  `policy_wait_exceeds_deadline`. The deadline reasons preserve the observed
  503 when the local or regional origin wait will not fit. For robots or policy
  denials, check the authorized crawl configuration and the target's published
  policy.
- **Browser, parsing, or extraction**. Compare the last HTTP attempt with the
  browser claim and browser attempt. For parsing or extraction, check the
  returned content format and requested processing options. A
  `page_execution_failed` event records the pipeline outcome before storage.
- **Artifact write or publication**. Check regional S3 for
  `artifact_write_failed` and `body_write_failed`, and TiKV for
  `publication_failed`. `publication_preparation_failed` occurred before the
  page write. `page_published` confirms durable publication and includes
  `page_seq`. Verify that sequence through the existing page read API.
- **Lease or discovery**. Check for a higher delivery number after a claim
  without completion. A rejected renewal or acknowledgement means the lease
  was missing, expired or superseded. An unknown outcome means the operation
  returned an error without a confirmed commit. For `discovery_failed`, inspect
  the sitemap or child scheduling step using its `reason` and optional
  `cause`. Discovery can fail independently of the seed page.
- **Result timeout, read failure, or missing result**. Check stored pages and
  current job status in the owning region. The deadline belongs to the reader
  and an accepted crawl may later publish a page. A terminal job without the
  expected page warrants inspection of the redelivery and publication events
  before any retry.

When evidence is sparse, check log retention, the log filter on the task and
the selected streams. The regional Terraform module configures 30 days of log
retention. Core uses the existing ECS log driver. If `RUST_LOG` is set, include
`crawl4rs_server=info,crawl4rs_core=info` to see queue, phase and attempt
records. A worker can exit before it emits its final line. An event write can
also fail after the page commits. Use the TiKV-backed job and page APIs to
confirm durable state, and treat an absent log or a commit outcome of
`unknown` as incomplete evidence.

## Measure crawl latency

- Group successful publications by requested and actual mode, and compare the
  result against failures and timeouts for the same request mix. Use Gateway
  timestamps for the first usable result and complete response. A transport
  first byte measures origin response time and can precede usable content.
- Compare `public_dns_validation`, `robots_cache_hit`/`robots_cache_miss`,
  `tdm_cache_hit`/`tdm_cache_miss`, their network probes, and
  `http_origin_budget_wait`. For `http_wire_latency`, include
  `crawl4rs_fetch_uring=info` in the existing filter. `connection` identifies
  a new socket, an idle pooled socket or a shared H2 socket. Missing TCP or
  TLS time on a reused socket is expected. `first_response_us` starts when
  the request is queued on the connection and ends at the first HTTP/1
  response bytes or the decoded final H2 response head. `transfer_us` ends
  when the parsed response completes. These measurements can overlap other
  phases, including the robots and TDM probes.
- For Browser, compare `browser_pool_wait`, `browser_launch`,
  `browser_main_navigation`, `browser_content_ready`, and
  `browser_dom_serialization`. Earlier persisted `wait_until: load` values
  are treated as explicit because the stored payload carries no indication
  of whether the client supplied them.
- Key `redelivered` by crawl ID and item ID. By lane, alert on the maximum
  `pending_crawl_age_ms` in each observation window. This is the oldest age
  among observed deliveries and does not require scanning the frontier.
  An empty window provides no age measurement. For stopped-delivery
  failures, check `error_class` before deciding whether a lease was rejected
  or the commit outcome is unknown. Confirm the outcome via the stored crawl.

### Tokyo latency canary and rollback

1. Run the strict source and dependency gates, the isolated regional TiKV
   test suite, the ring syscall scripts, and the loopback fixture below.
   Compare a pinned baseline and candidate with the same fixtures, Chromium,
   request options and publisher budget. Probe mandatory ring capabilities
   in the actual deployment runtime before activation.

   ```sh
   cargo test --locked -p crawl4rs --test http_crawl crawl_latency_fixtures -- --ignored --exact --nocapture
   ```

2. Record the SHA-256 of the running Admit, HTTP, Browser and Gateway
   executables, the Chromium runtime, the current slot selectors and the
   version-pinned rollback artifacts. Verify that the rollback slots start
   with their existing credentials. Record the current recovery point for
   regional TiKV and S3 and verify the restore procedure before requesting
   production approval. Use the existing native staging and slot procedure.
3. After approval, choose a low-traffic Tokyo window and activate Browser
   first. Submit serial, approved fixtures using an operator tenant. Compare
   first result and complete response with the baseline, including terminal
   outcomes, markdown completeness and content quality. Watch the affected
   expired crawl IDs for one full lease window and verify that repeat
   deliveries cease as their outstanding leases are recovered. Roll out
   HTTP Fetch, then Admit, after their standby probes pass. Continue only
   if the matched browser P95 improves by at least 20% with no drop in
   successful or complete results.
4. Roll back the active slots if correctness, readiness, or the latency
   gate fails. Restore the recorded selectors and verified executables
   using the native rollback procedure and drain the candidate. Keep
   committed regional job state and verify it through the result APIs.

## Verify before release

In the approved pre-release environment, exercise a failing fetch and a result
reader timeout. Check that the public ID joins the worker timeline and the
stored page when it eventually appears. Check the worker's mandatory ring
capabilities inside the deployed task image and security configuration. Roll
out Core before Gateway. During mixed versions, earlier workers may omit
failure fields, and earlier gateways continue to return their existing
failure description.
