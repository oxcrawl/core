"""Count input tokens in retained HTML and Markdown for content-checked pairs."""

import argparse
from collections import Counter
import hashlib
from importlib.metadata import version
import json
from pathlib import Path
from statistics import median

from paired_acquisition import write_json


LABELS = ("baseline", "candidate")


def capture_tokens(root, row, label, count):
    folder = root / label / row["id"] / row["mode"]
    file = folder / "result.json"
    if not file.is_file():
        return None, "missing_result"
    result = json.loads(file.read_text(encoding="utf-8"))
    if result["url"] != row["url"]:
        raise ValueError(f"{file} has a different requested URL from the scored row")
    if not result.get("success"):
        raise ValueError(f"{file} is marked verified in the score but failed in the capture")
    quality = result.get("content_quality") or {}
    if quality.get("input_format") != "html":
        return None, "non_html_source"
    warnings = quality.get("warnings") or []
    wire_truncated = any(
        name.lower() == "x-crawl4rs-truncated" for name, _ in (result.get("response_headers") or [])
    )
    only_fit_artifact_capped = "fit_html_truncated" in warnings and not any(
        "truncated" in warning and warning != "fit_html_truncated" for warning in warnings
    )
    if wire_truncated or (quality.get("truncated") and not only_fit_artifact_capped):
        return None, "truncated_content"
    html = result.get("html", "")
    markdown = (result.get("markdown") or {}).get("raw_markdown", "")
    if not html.strip() or not markdown.strip():
        return None, "missing_content"
    return {"html": count(html), "markdown": count(markdown)}, None


def aggregate(rows, label):
    html = sum(row[label]["html"] for row in rows)
    markdown = sum(row[label]["markdown"] for row in rows)
    return {
        "html_tokens": html,
        "markdown_tokens": markdown,
        "weighted_reduction": 1 - markdown / html if html else None,
        "median_page_reduction": median(
            1 - row[label]["markdown"] / row[label]["html"] for row in rows
        ) if rows else None,
    }


def measure(root, scored, count):
    if scored.get("capture_complete") is not True or scored.get("comparison_valid") is not True:
        raise ValueError("token comparison requires a completed paired acquisition score")
    exclusions = Counter()
    rows = []
    for row in scored["rows"]:
        if row["mode"] not in ("http", "auto") or Path(row["id"]).parts != (row["id"],) or row["id"] == "..":
            raise ValueError(f"invalid capture path for row {row['id']!r}/{row['mode']!r}")
        if row["control"]:
            exclusions["control"] += 1
            continue
        if not all(row[label]["content_evidence"] == "verified" for label in LABELS):
            exclusions["content_checks_not_verified_in_both"] += 1
            continue
        measurements = {}
        for label in LABELS:
            counts, reason = capture_tokens(root, row, label, count)
            if reason:
                exclusions[reason] += 1
                break
            measurements[label] = counts
        else:
            rows.append({"id": row["id"], "mode": row["mode"], **measurements})
    groups = {}
    for mode in ("http", "auto"):
        selected = [row for row in rows if row["mode"] == mode]
        groups[mode] = {"matched_pages": len(selected), **{
            label: aggregate(selected, label) for label in LABELS
        }}
    return {"groups": groups, "excluded_pairs": dict(exclusions), "rows": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture_root", type=Path)
    parser.add_argument("score", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--encoding", default="o200k_base")
    args = parser.parse_args()
    import tiktoken

    encoding = tiktoken.get_encoding(args.encoding)
    score = args.score.read_bytes()
    metrics = measure(args.capture_root, json.loads(score), lambda text: len(encoding.encode_ordinary(text)))
    write_json(args.output, {
        "tokenizer": {"name": "tiktoken", "version": version("tiktoken"), "encoding": args.encoding},
        "score_sha256": hashlib.sha256(score).hexdigest(),
        "scope": "Captured HTML vs raw Markdown on mainstream pairs with matching content checks",
        **metrics,
    })


if __name__ == "__main__":
    main()
