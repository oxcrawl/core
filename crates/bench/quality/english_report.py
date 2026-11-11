"""Summarize the fixed manifest, including denied, skipped and unevaluated pages.

Usage: python3 english_report.py MANIFEST ROOT BEFORE AFTER
Only immutable snapshots are compared; never use HTTP/browser disagreement as
proof of a parser defect. No network requests are made by this report.
"""
import json
import re
import sys
from collections import Counter
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin

from diagnose import diagnose
from evaluate import evaluate


def read(path, default=None):
    return json.loads(path.read_text()) if path.exists() else default


class Definitions(HTMLParser):
    """Count actual HTML links/structure in GFM's raw dl blocks, not MD labels."""
    def __init__(self, markdown):
        super().__init__(convert_charrefs=True)
        self.depth = 0
        self.counts = Counter()
        self.literal_markdown_links = 0
        self.feed(markdown)

    def handle_starttag(self, tag, attrs):
        if tag == 'dl':
            self.depth += 1
        if self.depth:
            if tag in ['dl', 'dt', 'dd', 'ul', 'ol', 'li', 'code', 'strong', 'em']:
                self.counts[tag] += 1
            if tag == 'a' and dict(attrs).get('href', '').startswith(('https://', 'http://')):
                self.counts['clickable_links'] += 1

    def handle_endtag(self, tag):
        if tag == 'dl':
            self.depth = max(0, self.depth - 1)

    def handle_data(self, text):
        if self.depth:
            self.literal_markdown_links += len(re.findall(r'\[[^\n]*?\]\(https?://', text))


class PixelInventory(HTMLParser):
    def __init__(self, html, base):
        super().__init__(convert_charrefs=True)
        self.base = base
        self.urls = set()
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == 'base' and a.get('href'):
            self.base = urljoin(self.base, a['href'])
        if tag != 'img' or a.get('width', '').strip() != '1' or a.get('height', '').strip() != '1' or a.get('alt', '').strip():
            return
        if any(a.get(k) for k in ['srcset', 'data-srcset', 'data-src', 'data-original', 'data-lazy-src']):
            return
        declarations = {k.strip().lower():v.strip().lower() for d in a.get('style','').split(';') if ':' in d for k,v in [d.split(':',1)]}
        if 'hidden' in a or declarations.get('display') == 'none' or declarations.get('visibility') == 'hidden':
            if a.get('src'):
                self.urls.add(urljoin(self.base, a['src']))


def category(result, directory):
    if result.get('success'):
        if not (result.get('markdown') or {}).get('raw_markdown', '').strip():
            return 'empty_content'
        return 'acquired'
    error = result.get('error_message', '').lower()
    if 'benchmark' in error and 'budget' in error:
        return 'investigation_budget_exhausted'
    if 'policy wait exceeds task timeout' in error:
        return 'policy_wait_budget'
    d = diagnose(result, directory)
    if d['category'] == 'deadline' and (result.get('execution') or {}).get('actual_mode') == 'browser':
        return 'browser_deadline'
    return d['category']


def compare(directory, before, after):
    a = read(directory / f'replay-{before}.json')
    b = read(directory / f'replay-{after}.json')
    if a is None or b is None:
        return None
    old = Definitions(a['markdown']['raw_markdown'])
    new = Definitions(b['markdown']['raw_markdown'])
    fields = ['plain_text', 'links', 'media', 'metadata', 'tables']
    unexpected = [k for k in fields if a.get(k) != b.get(k)]
    if 'metadata' in unexpected:
        old_meta, new_meta = dict(a['metadata']), dict(b['metadata'])
        old_warnings = set(filter(None, old_meta.pop('content_quality.warnings', '').split(',')))
        new_warnings = set(filter(None, new_meta.pop('content_quality.warnings', '').split(',')))
        if old_meta == new_meta and old_warnings <= new_warnings and new_warnings-old_warnings <= {'empty_extracted_content'}:
            unexpected.remove('metadata')
    result = read(directory / 'result.json')
    pixels = PixelInventory((directory/'page.html').read_text(), result['final_url']).urls
    old_md, new_md = a['markdown']['raw_markdown'], b['markdown']['raw_markdown']
    return {
        'same_saved_input': True,
        'changed_fields': [k for k in fields if a.get(k) != b.get(k)],
        'unexpected_changed_fields': unexpected,
        'diagnostic_warnings_before': a['metadata'].get('content_quality.warnings'),
        'diagnostic_warnings_after': b['metadata'].get('content_quality.warnings'),
        'markdown_changed': a['markdown'] != b['markdown'],
        'definitions_before': dict(old.counts),
        'definitions_after': dict(new.counts),
        'literal_definition_links_before': old.literal_markdown_links,
        'literal_definition_links_after': new.literal_markdown_links,
        'timing_after': b.get('timing'),
        'hidden_pixel_references_before': sum(url in old_md for url in pixels),
        'hidden_pixel_references_after': sum(url in new_md for url in pixels),
    }


def build(manifest, root, before, after):
    rows = []
    for site in manifest:
        for lane in ['http', 'browser'] + (['auto'] if site.get('dynamic') else []):
            directory = root / site['id'] / lane
            result = read(directory / 'result.json')
            skip = read(directory / 'skipped.json')
            row = {**site, 'mode': lane}
            if result is None:
                row.update(category='skipped_policy' if skip else 'pending', reason=skip)
            else:
                execution = result.get('execution') or {}
                network = result.get('network_requests') or []
                row.update(
                    category=category(result, directory), success=result.get('success'),
                    final_url=result.get('final_url'), status=result.get('status_code'),
                    error=result.get('error_message'), actual_mode=execution.get('actual_mode'),
                    upgrade_reason=execution.get('upgrade_reason'), attempts=execution.get('attempts'),
                    content_quality=result.get('content_quality'), process_us=result.get('process_us'),
                    elapsed_ms=max(0, execution.get('finished_at_ms', 0)-execution.get('started_at_ms', 0)),
                    comparison=compare(directory, before, after),
                    environment=read(directory / 'environment.json'),
                    observed_browser_request_events=sum(e.get('method') == 'Network.requestWillBeSent' for e in network),
                    blocked_optional_requests=[e for e in network if e.get('type') == 'policy_denied_subresource'],
                )
            rows.append(row)
    old = evaluate(root, before)
    new = evaluate(root, after)
    comparable = [r['comparison'] for r in rows if r.get('comparison')]
    request_counts = Counter()
    journals = sorted(root.glob('request-events-*.jsonl'))
    for journal in journals:
        for line in journal.read_text().splitlines():
            e = json.loads(line)
            request_counts[e['type']] += 1
            if e['type'] == 'browser_authorization' and e['allowed']:
                request_counts['browser_authorized'] += 1
    initial = read(root / 'requests-initial-aborted.json', [])
    for e in initial:
        request_counts['initial_' + e['type']] += 1
    samples = [json.loads(line) for line in (root/'resource-samples.jsonl').read_text().splitlines()] if (root/'resource-samples.jsonl').exists() else []
    return {
        'manifest_pages': len(manifest),
        'mainstream_sites': len({s['site'] for s in manifest if s['kind'] != 'control'}),
        'categories': dict(Counter(r['category'] for r in rows)),
        'request_observations': dict(request_counts),
        'browser_request_events_in_completed_results': sum(r.get('observed_browser_request_events', 0) for r in rows),
        'request_count_limits': [
            'HTTP dispatches include robots checks and redirects; a failed dispatch is not proof of bytes reaching a publisher.',
            'Browser authorization counts include proposed subrequests; they are not an exact on-wire request count.',
            'CDP Network.requestWillBeSent events in result.json provide a separate browser observation, including blocked proposals.',
            'Initial interrupted run used checkpointed audit: in-flight requests at interruption may be missing. Initial counts are lower bounds.',
            'Chromium is independently operated; its aggregate subresource byte volume is not certified by the core response-body cap.',
        ],
        'comparisons': {
            'pages': len(comparable),
            'markdown_changed': sum(c['markdown_changed'] for c in comparable),
            'non_markdown_changed': sum(bool(c['changed_fields']) for c in comparable),
            'unexpected_non_markdown_changed': sum(bool(c['unexpected_changed_fields']) for c in comparable),
            'definition_clickable_links_before': sum(c['definitions_before'].get('clickable_links', 0) for c in comparable),
            'definition_clickable_links_after': sum(c['definitions_after'].get('clickable_links', 0) for c in comparable),
            'literal_definition_links_before': sum(c['literal_definition_links_before'] for c in comparable),
            'literal_definition_links_after': sum(c['literal_definition_links_after'] for c in comparable),
            'hidden_pixel_references_before': sum(c['hidden_pixel_references_before'] for c in comparable),
            'hidden_pixel_references_after': sum(c['hidden_pixel_references_after'] for c in comparable),
        },
        'resource_samples': {
            'samples': len(samples),
            'peak_sampled_process_tree_rss_kib': max((s['process_tree_rss_kib'] for s in samples), default=None),
            'note': 'Monitoring began mid-run. Sum of process RSS double counts shared pages; this is a partial sampled bound, not peak private memory or capacity.',
        },
        'browser_metrics_before': old,
        'browser_metrics_after': new,
        'rows': rows,
    }


if __name__ == '__main__':
    manifest, root, before, after = sys.argv[1:]
    root = Path(root)
    report = build(read(Path(manifest)), root, before, after)
    (root / 'report.json').write_text(json.dumps(report, indent=2, ensure_ascii=False)+'\n')
    print(json.dumps({k:v for k,v in report.items() if k in ['manifest_pages','mainstream_sites','categories','request_observations','comparisons']},indent=2))
