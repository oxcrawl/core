"""Time crawl4ai on the same localhost fixture crawl4rs-compare is serving.

Stdout is reserved for one `CRAWL4AI_JSON ` line. Library logs go to stderr.
"""

import asyncio
import json
import os
import sys

os.environ.setdefault("CRAWL4AI_NO_CLOUD_NOTICE", "1")
REAL_STDOUT = sys.stdout
sys.stdout = sys.stderr

from crawl4ai import (  # noqa: E402
    AsyncWebCrawler,
    BFSDeepCrawlStrategy,
    CacheMode,
    CrawlerRunConfig,
    DefaultMarkdownGenerator,
    HTTPCrawlerConfig,
)
from crawl4ai.async_crawler_strategy import AsyncHTTPCrawlerStrategy  # noqa: E402
from crawl4ai.__version__ import __version__ as CRAWL4AI_VERSION  # noqa: E402


def flatten(value):
    if type(value).__name__ == "CrawlResultContainer" or isinstance(value, list):
        return list(value)
    return [value]


def markdown_text(result):
    markdown = getattr(result, "markdown", None)
    raw = getattr(markdown, "raw_markdown", None)
    if raw:
        return raw
    return "" if markdown is None else str(markdown)


async def live_case(crawler, item):
    row = await live_once(crawler, item)
    if not row["ok"]:
        await asyncio.sleep(0.4)
        row = await live_once(crawler, item)
    return row


async def live_once(crawler, item):
    name = item["name"]
    kind = item["kind"]
    needle = item["needle"]
    prefix = item.get("final_prefix") or ""
    robots = bool(item.get("robots", False))
    try:
        if kind == "batch":
            cfg = run_config(robots=robots, timeout_ms=20000)
            elapsed, value = await timed(crawler.arun_many(item["urls"], config=cfg))
            expect = len(item["urls"])
        elif kind == "deep":
            expect = int(item["expect_pages"])
            cfg = run_config(deep=True, expect_pages=expect, robots=robots, timeout_ms=20000)
            elapsed, value = await timed(crawler.arun(item["url"], config=cfg))
        else:
            cfg = run_config(robots=robots, timeout_ms=20000)
            elapsed, value = await timed(crawler.arun(item["url"], config=cfg))
            expect = 1
        pages = flatten(value)
        text = "\n".join(markdown_text(page) for page in pages)
        finals = [final_url(page) for page in pages]
        errors = [page.error_message for page in pages if not page.success and page.error_message]
        prefix_ok = (not prefix) or all(url.startswith(prefix) for url in finals)
        if prefix and not prefix_ok:
            errors.append("final " + ", ".join(finals))
        row = scenario(
            len(pages) == expect
            and all(page.success for page in pages)
            and needle in text
            and prefix_ok,
            elapsed,
            len(pages),
            sum(1 for page in pages if page.success),
            needle in text,
            "; ".join(error for error in errors if error),
        )
        row["name"] = name
        return row
    except Exception as err:
        row = scenario(False, 0.0, 0, 0, False, str(err))
        row["name"] = name
        return row


def scenario(ok, elapsed_ms, pages, ok_pages, contains, error):
    return {
        "ok": ok,
        "ms": round(elapsed_ms, 3),
        "pages": pages,
        "ok_pages": ok_pages,
        "contains": contains,
        "error": error[:300],
    }


def final_url(page):
    redirected = getattr(page, "redirected_url", None)
    if redirected:
        return redirected
    return page.url or ""


def run_config(deep=False, expect_pages=1, robots=False, timeout_ms=15000):
    kwargs = dict(
        cache_mode=CacheMode.BYPASS,
        check_robots_txt=robots,
        verbose=False,
        delay_before_return_html=0,
        mean_delay=0,
        max_range=0,
        semaphore_count=8,
        page_timeout=timeout_ms,
        word_count_threshold=0,
    )
    if deep:
        kwargs["deep_crawl_strategy"] = BFSDeepCrawlStrategy(
            max_depth=1,
            include_external=False,
            max_pages=expect_pages,
        )
    return CrawlerRunConfig(**kwargs)


async def timed(coro):
    loop = asyncio.get_running_loop()
    started = loop.time()
    value = await coro
    return (loop.time() - started) * 1000.0, value


async def main():
    spec = json.loads(sys.stdin.read())
    needles = spec["needles"]
    iters = int(spec["markdown_iters"])
    strategy = AsyncHTTPCrawlerStrategy(
        browser_config=HTTPCrawlerConfig(
            verify_ssl=True,
            headers={"User-Agent": spec["ua"]},
        )
    )
    report = {"version": CRAWL4AI_VERSION}
    async with AsyncWebCrawler(crawler_strategy=strategy, verbose=False) as crawler:
        cfg = run_config()
        await crawler.arun(spec["single_url"], config=cfg)

        elapsed, value = await timed(crawler.arun(spec["single_url"], config=cfg))
        pages = flatten(value)
        text = "\n".join(markdown_text(page) for page in pages)
        errors = [page.error_message for page in pages if not page.success and page.error_message]
        report["single"] = scenario(
            all(page.success for page in pages) and needles["single"] in text,
            elapsed,
            len(pages),
            sum(1 for page in pages if page.success),
            needles["single"] in text,
            "; ".join(errors),
        )

        elapsed, value = await timed(crawler.arun_many(spec["batch_urls"], config=cfg))
        pages = flatten(value)
        text = "\n".join(markdown_text(page) for page in pages)
        errors = [page.error_message for page in pages if not page.success and page.error_message]
        report["batch"] = scenario(
            len(pages) == len(spec["batch_urls"])
            and all(page.success for page in pages)
            and needles["batch"] in text,
            elapsed,
            len(pages),
            sum(1 for page in pages if page.success),
            needles["batch"] in text,
            "; ".join(errors),
        )

        deep_cfg = run_config(deep=True, expect_pages=spec["expect_pages"])
        elapsed, value = await timed(crawler.arun(spec["deep_url"], config=deep_cfg))
        pages = flatten(value)
        text = "\n".join(markdown_text(page) for page in pages)
        errors = [page.error_message for page in pages if not page.success and page.error_message]
        report["deep"] = scenario(
            len(pages) == spec["expect_pages"]
            and all(page.success for page in pages)
            and needles["index"] in text
            and needles["leaf"] in text,
            elapsed,
            len(pages),
            sum(1 for page in pages if page.success),
            needles["index"] in text and needles["leaf"] in text,
            "; ".join(errors),
        )

        report["live"] = []
        for item in spec.get("live", []):
            report["live"].append(await live_case(crawler, item))

    generator = DefaultMarkdownGenerator()
    html = spec["markdown_html"]
    base = spec["single_url"]
    loop = asyncio.get_running_loop()
    started = loop.time()
    rendered = ""
    try:
        for _ in range(iters):
            rendered = generator.generate_markdown(html, base_url=base).raw_markdown
        elapsed = (loop.time() - started) * 1000.0
        report["markdown"] = scenario(
            needles["markdown"] in rendered,
            elapsed,
            iters,
            iters,
            needles["markdown"] in rendered,
            "",
        )
    except Exception as err:
        report["markdown"] = scenario(False, 0.0, 0, 0, False, str(err))

    REAL_STDOUT.write("CRAWL4AI_JSON " + json.dumps(report) + "\n")
    REAL_STDOUT.flush()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as err:
        REAL_STDOUT.write(
            "CRAWL4AI_JSON "
            + json.dumps({"version": "", "error": str(err)})
            + "\n"
        )
        REAL_STDOUT.flush()
        raise
