# English-site crawl quality investigation

The completed corpus contains 30 English-language websites with three fixed URLs each, plus three separate Books/Quotes to Scrape controls: **93 URLs and 238 planned mode observations**. Every planned observation is recorded; none remains pending. This is a representative compatibility corpus, not a popularity ranking.

## Observed acquisition

- HTTP: 56/93 yielded nonempty Markdown; three additional HTTP responses contained empty Google Maps shells.
- Browser: 30/93 yielded nonempty Markdown, with 26 policy skips, 11 deadlines and 10 investigation-budget failures among the other observations.
- Auto: 25/52 yielded nonempty Markdown; three additional results were empty Google Maps shells. Auto was measured without flags that force browser dispatch.
- Controls are included in the mode totals above, but not counted as mainstream sites. Among the 90 mainstream URLs, HTTP produced nonempty Markdown for 54.
- “Nonempty” establishes acquisition only. Independent browser DOM screening was possible for 58 observations; other observations are explicitly unevaluated for those metrics.

## Evidence-backed changes

1. MDN definition lists contained literal Markdown links and flattened/escaped nested lists inside raw HTML blocks. Safe HTML serialization now preserves nested lists, code, emphasis and resolved links. Across 117 fixed processor inputs, HTML links inside definition blocks changed from 0 to 360; literal Markdown link references there changed from 358 to 0.
2. A robots-denied wikiHow advertising iframe discarded its allowed parent. Denied requests are still blocked first. A bounded CDP frame-tree lookup determines whether a denied Document is a child; main, unknown and unverifiable documents still fail closed. The local Chromium regression reads the allowed parent three times and verifies zero requests reached the prohibited endpoint. A separate live refetch of the wikiHow screenshot article succeeded in browser mode in 8.6 seconds, retaining 86,865 Markdown characters and recording five blocked optional requests. The original failure is retained; the refetch is not a same-source latency comparison.
3. Explicitly hidden, empty-alt 1×1 tracking pixels polluted Amazon Markdown. Their presentation references changed from 6 to 0 in the fixed snapshots. Media inventories remain intact; visible tiny images, descriptive images and lazy/responsive placeholders are protected by regression tests.
4. The six empty Maps observations now receive `empty_extracted_content` during processor replay. This uses the existing quality-warning interface and preserves acquisition-success compatibility. It does **not** fix large-shell Auto detection or establish successful Maps browser recovery.

In total, 16 of 117 replayed observations changed Markdown. Plain text, extracted links, media inventories and table data stayed identical. Six metadata changes add the expected empty-content warning; there were no other non-Markdown field changes. These checks and targeted rendering fixtures do not prove perfect extraction on every site.

## Requests, timing and resources

The resumable run journal records 243 HTTP dispatches (including robots and redirect traffic), 738 browser authorization proposals, 508 approved proposals and 60 budget denials. The initial interrupted run has a separate checkpoint ledger with at least 21 HTTP dispatches and 170 browser authorization proposals. Do not sum response hooks as unique requests: document headers and bodies can trigger separate hooks. Dispatches may be cancelled before a response; browser proposals are not exact on-wire requests. Full counters and these limitations are recorded in the JSON report.

Acquisition used two page tasks, one request per second per host, 30-second page deadlines, at most one retry and 96 browser authorization proposals per attempt. HTTP uses the core body cap and browser artifacts retain the 16 MiB cap. Aggregate Chromium subresource bytes are not bounded by those artifact caps.

After-change processor replay uses three warm iterations per input; the median of the 117 per-input medians was 103.563 ms in a debug build. Individual samples are saved. This is not a controlled before/after speed comparison. Partial monitoring collected 98 samples, with a maximum process-tree RSS sum of 3,522,484 KiB. RSS sums double count shared pages, monitoring began mid-run, and these measurements establish no replica-capacity claim.

## Verification and limits

- Original shared-worktree investigation validation: workspace library tests: 229 passed, two ignored. HTML tests: 43 passed. Browser library tests: 11 passed, one ignored. Local HTTP/Chromium integration tests: six passed, including the repeated iframe regression. Harness configuration test: one passed; report tests: four passed.
- Source regression and production dependency gates pass. The limited fetch-ring syscall check passes on one shard; it does not certify DNS, ingress, browser control or third-party transports.
- Strict release remains blocked by 60 owned source findings and four owned transport gaps. Six third-party dependency call sites remain excluded, not io_uring-certified. Existing debt allowances were not increased.
- Remaining observations include robots refusals/unavailability, access restrictions/cooldowns, five TLS failures, browser/task deadlines, publisher pacing limits, and investigation-budget failures. Google Maps Auto returns empty HTTP shells; browser attempts timed out. These failures remain visible and are not replaced by successful controls.
- No regional deployment, production AWS action, state migration, real-cluster failover validation or 128-replica capacity test was performed. Existing unrelated worktree changes were preserved.

## Websites and page-level evidence

The denominators below are planned observations, including explicit skips. All fixed page URLs and roles are in [the manifest](../crates/bench/quality/english-sites.json). Acquisition failures and diagnostic details are in [the versioned page-level results](english-site-results.json).

- [MDN](https://developer.mozilla.org/en-US/): http 3/3 nonempty; browser 1/3 nonempty. Other outcomes: browser_deadline, investigation_budget_exhausted.
- [Python Docs](https://docs.python.org/3/): http 3/3 nonempty; browser 3/3 nonempty.
- [Rust Docs](https://doc.rust-lang.org/): http 3/3 nonempty; browser 3/3 nonempty.
- [React](https://react.dev/): http 3/3 nonempty; browser 2/3 nonempty; auto 3/3 nonempty. Other outcomes: browser_deadline.
- [Node.js](https://nodejs.org/en): http 3/3 nonempty; browser 3/3 nonempty.
- [Wikipedia](https://en.wikipedia.org/wiki/Main_Page): http 3/3 nonempty; browser 3/3 nonempty.
- [Britannica](https://www.britannica.com/): http 1/3 nonempty; browser 0/3 nonempty. Other outcomes: access_restriction_cooldown, policy_wait_budget, skipped_policy.
- [Stack Overflow](https://stackoverflow.com/): http 0/3 nonempty; browser 0/3 nonempty. Other outcomes: robots_unavailable, skipped_policy.
- [Stack Exchange](https://stackexchange.com/): http 0/3 nonempty; browser 0/3 nonempty. Other outcomes: robots_unavailable, skipped_policy.
- [wikiHow](https://www.wikihow.com/Main-Page): http 3/3 nonempty; browser 2/3 nonempty. Other outcomes: robots_denied.
- [BBC](https://www.bbc.com/): http 3/3 nonempty; browser 0/3 nonempty; auto 2/3 nonempty. Other outcomes: investigation_budget_exhausted, tls.
- [CNN](https://www.cnn.com/): http 3/3 nonempty; browser 3/3 nonempty; auto 2/3 nonempty. Other outcomes: tls.
- [Reuters](https://www.reuters.com/): http 0/3 nonempty; browser 0/3 nonempty; auto 0/3 nonempty. Other outcomes: robots_denied, skipped_policy.
- [The Guardian](https://www.theguardian.com/international): http 2/3 nonempty; browser 3/3 nonempty. Other outcomes: tls.
- [NPR](https://www.npr.org/): http 2/3 nonempty; browser 3/3 nonempty. Other outcomes: tls.
- [GitHub](https://github.com/): http 3/3 nonempty; browser 0/3 nonempty; auto 3/3 nonempty. Other outcomes: browser_deadline, investigation_budget_exhausted.
- [Hacker News](https://news.ycombinator.com/): http 0/3 nonempty; browser 0/3 nonempty. Other outcomes: deadline, policy_wait_budget.
- [Reddit](https://www.reddit.com/): http 0/3 nonempty; browser 0/3 nonempty; auto 0/3 nonempty. Other outcomes: robots_denied, skipped_policy.
- [DEV Community](https://dev.to/): http 3/3 nonempty; browser 0/3 nonempty. Other outcomes: browser_deadline.
- [Hugging Face](https://huggingface.co/): http 3/3 nonempty; browser 1/3 nonempty; auto 3/3 nonempty. Other outcomes: access_restriction_cooldown.
- [Amazon](https://www.amazon.com/): http 3/3 nonempty; browser 0/3 nonempty; auto 3/3 nonempty. Other outcomes: access_restriction_cooldown.
- [eBay](https://www.ebay.com/): http 0/3 nonempty; browser 0/3 nonempty; auto 0/3 nonempty. Other outcomes: access_restriction_cooldown, deadline, policy_wait_budget, skipped_policy.
- [Etsy](https://www.etsy.com/): http 0/3 nonempty; browser 0/3 nonempty; auto 0/3 nonempty. Other outcomes: access_restriction, access_restriction_cooldown, skipped_policy.
- [IKEA](https://www.ikea.com/us/en/): http 3/3 nonempty; browser 0/3 nonempty; auto 3/3 nonempty. Other outcomes: investigation_budget_exhausted.
- [IMDb](https://www.imdb.com/): http 0/3 nonempty; browser 0/3 nonempty; auto 0/3 nonempty. Other outcomes: robots_denied, skipped_policy.
- [Unsplash](https://unsplash.com/): http 0/3 nonempty; browser 0/3 nonempty; auto 0/3 nonempty. Other outcomes: access_restriction, access_restriction_cooldown, skipped_policy.
- [Pexels](https://www.pexels.com/): http 1/3 nonempty; browser 0/3 nonempty; auto 0/3 nonempty. Other outcomes: access_restriction_cooldown, policy_wait_budget, skipped_policy.
- [YouTube](https://www.youtube.com/): http 3/3 nonempty; browser 0/3 nonempty; auto 2/3 nonempty. Other outcomes: access_restriction, access_restriction_cooldown, tls.
- [Vimeo](https://vimeo.com/): http 3/3 nonempty; browser 1/3 nonempty; auto 3/3 nonempty. Other outcomes: investigation_budget_exhausted.
- [Google Maps](https://www.google.com/maps/): http 0/3 nonempty; browser 0/3 nonempty; auto 0/3 nonempty. Other outcomes: browser_deadline, empty_content.

Reproduction instructions and request-budget definitions are in [the benchmark guide](../crates/bench/quality/README.md). Local artifacts are deliberately ignored by Git: [original snapshots and report](../target/english-live/report.json), [verification logs summary](../target/english-live/verification.json), [binary/source provenance](../target/english-live/provenance.json), and [wikiHow browser refetch](../target/english-refetch/wikihow-3/browser/result.json). The raw acquisition results are preserved; new empty-content warnings appear in the after-replay metadata rather than being backfilled into historical results.

The versioned JSON contains all page/mode outcomes and comparison summaries; original response bodies, screenshots and full journals remain local artifacts.

## Isolated merge validation

The merge is based on `5a8b568` and excludes unrelated shared-worktree changes. It includes the existing bounded browser event-pumping helper because denied iframe handling must continue while a configured render delay runs. The isolated version passed 27 HTML library tests, 13 HTML integration tests, 11 browser library tests, the harness configuration test, four Python report tests, and the real-Chromium iframe regression (three parent navigations with zero prohibited endpoint hits). All bench binaries compile; source/dependency regression gates and diff whitespace checks pass. One external-browser library test remains ignored in this isolated run.

The original live-corpus measurements above belong to the recorded investigation source hashes and shared worktree, not to an exact-commit capacity certification of the isolated merge. Response bodies and original journals are not published to Git.
