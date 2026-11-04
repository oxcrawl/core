"""Crawl a small fixed URL list with crawl4ai's HTTP strategy.

Stdout is one `CRAWL4AI_JSON ` line. This script is a diagnostic and is not
part of CI.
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
    CacheMode,
    CrawlerRunConfig,
    HTTPCrawlerConfig,
)
from crawl4ai.async_crawler_strategy import AsyncHTTPCrawlerStrategy  # noqa: E402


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


async def main():
    spec = json.loads(sys.stdin.read())
    ua = spec["ua"]
    strategy = AsyncHTTPCrawlerStrategy(
        browser_config=HTTPCrawlerConfig(verify_ssl=True, headers={"User-Agent": ua})
    )
    cfg = CrawlerRunConfig(
        cache_mode=CacheMode.BYPASS,
        check_robots_txt=True,
        verbose=False,
        delay_before_return_html=0,
        mean_delay=0,
        max_range=0,
        semaphore_count=4,
        page_timeout=20000,
        word_count_threshold=0,
    )
    rows = []
    async with AsyncWebCrawler(crawler_strategy=strategy, verbose=False) as crawler:
        for url in spec["urls"]:
            try:
                value = flatten(await crawler.arun(url, config=cfg))[0]
                md = markdown_text(value)
                rows.append(
                    {
                        "url": url,
                        "final_url": getattr(value, "redirected_url", None) or value.url or "",
                        "ok": bool(value.success),
                        "status": value.status_code,
                        "error": (value.error_message or "")[:300],
                        "markdown_chars": len(md),
                        "markdown_head": md[:180],
                    }
                )
            except Exception as err:
                rows.append(
                    {
                        "url": url,
                        "final_url": "",
                        "ok": False,
                        "status": None,
                        "error": str(err)[:300],
                        "markdown_chars": 0,
                        "markdown_head": "",
                    }
                )
    REAL_STDOUT.write("CRAWL4AI_JSON " + json.dumps({"pages": rows}) + "\n")
    REAL_STDOUT.flush()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as err:
        REAL_STDOUT.write("CRAWL4AI_JSON " + json.dumps({"error": str(err), "pages": []}) + "\n")
        REAL_STDOUT.flush()
        raise
