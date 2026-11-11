# Rendered text completeness

The default browser navigation wait is `load`, so async external scripts that
participate in page loading finish before HTML is captured. `dom_content_loaded`
is available for callers that prefer an earlier snapshot; frame completion does
not satisfy either document wait. Auto mode remains HTTP-first and upgrades thin
pages with external scripts through the existing bounded browser path. Explicit
HTTP mode returns only server-supplied HTML and does not execute scripts.

For content fetched after page load, use `wait_for` with a CSS selector or a
`js:` condition that identifies the completed content. Use `scan_full_page` for
scroll-triggered loading and `process_iframes` for frame content, within the
existing request limits. A page load event cannot guarantee completion of
arbitrary timers, infinite feeds, or content behind user interactions.

Markdown still follows the requested extraction settings. The default `cleaned`
source removes page chrome; `markdown_source: "raw"` converts the captured DOM
without that cleaning step. Neither mode includes script/style source as text.

Auxiliary browser targets remain paused until their Fetch request guard is acknowledged. After successful installation they resume, allowing a denied child-frame error page to finish without blocking the parent load event. A failed guard installation fails closed; guard installations are capped at 128.
