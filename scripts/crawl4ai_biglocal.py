"""Measure Crawl4AI on the loopback corpus served by crawl4rs-biglocal."""

import asyncio
import json
from importlib.metadata import version
import sys
from time import perf_counter

OUTPUT = sys.stdout
sys.stdout = sys.stderr

from crawl4ai import AsyncWebCrawler, CacheMode, CrawlerRunConfig, HTTPCrawlerConfig
from crawl4ai.async_crawler_strategy import AsyncHTTPCrawlerStrategy


async def main():
    spec = json.load(sys.stdin)
    urls = spec["urls"]
    concurrency = spec["concurrency"]
    strategy = AsyncHTTPCrawlerStrategy(
        browser_config=HTTPCrawlerConfig(headers={"User-Agent": spec["ua"]})
    )
    config = CrawlerRunConfig(
        cache_mode=CacheMode.BYPASS,
        check_robots_txt=True,
        verbose=False,
        mean_delay=0,
        max_range=0,
        semaphore_count=concurrency,
        page_timeout=20_000,
        word_count_threshold=0,
    )
    async with AsyncWebCrawler(crawler_strategy=strategy, verbose=False) as crawler:
        await crawler.arun_many(urls[:concurrency], config=config)
        started = perf_counter()
        pages = await crawler.arun_many(urls, config=config)
        elapsed = perf_counter() - started

    pending = set(urls)
    verified = failed = invalid_content = unexpected = markdown_bytes = 0
    for page in pages:
        if page.url not in pending:
            unexpected += 1
            continue
        pending.remove(page.url)
        if not page.success or page.status_code != 200:
            failed += 1
            continue
        markdown = getattr(page.markdown, "raw_markdown", None) or ""
        marker = f"page-token-{page.url.rsplit('/', 1)[-1]}。"
        if marker not in markdown:
            invalid_content += 1
            continue
        verified += 1
        markdown_bytes += len(markdown.encode())

    report = {
        "version": version("crawl4ai"),
        "requested": len(urls),
        "verified": verified,
        "failed": failed,
        "invalid_content": invalid_content,
        "missing": len(pending),
        "duplicate_or_unexpected": unexpected,
        "ms": elapsed * 1000,
        "verified_pages_per_second": verified / elapsed,
        "verified_markdown_bytes": markdown_bytes,
    }
    print("CRAWL4AI_JSON", json.dumps(report), file=OUTPUT, flush=True)


asyncio.run(main())
