"""Score immutable browser reference samples against processor replay outputs.

References come from browser DOM APIs, not HtmlProcessor. Automatic matches are
screening evidence; review.json records human adjudication and limitations.
"""
import json
import re
import sys
from pathlib import Path
from urllib.parse import urljoin, unquote
from html.parser import HTMLParser


def norm(text):
    return re.sub(r"\s+", " ", text).strip()


def url_key(value):
    # Preserve query and fragment: they can identify different content.
    return unquote(value)


def sample(items, n=20):
    return items if len(items) <= n else [items[i * (len(items)-1)//(n-1)] for i in range(n)]


def metric(expected, actual):
    expected = list(dict.fromkeys(expected))
    actual = set(actual)
    hits = [e for e in expected if e in actual]
    return {"hits": len(hits), "total": len(expected),
            "rate": len(hits)/len(expected) if expected else None,
            "missing": [e for e in expected if e not in actual]}


def ref_images(images):
    urls = []
    for image in images:
        urls.extend(image.get(k, '') for k in ['src', 'current', 'lazy'])
        # The source DOM itself is retained for manually checking responsive
        # URLs not selected by the browser at this viewport.
    return {url_key(u) for u in urls if u.startswith(('https://', 'http://'))}


class MediaInventory(HTMLParser):
    """Independent DOM-attribute inventory; includes hidden and responsive candidates."""
    def __init__(self, base):
        super().__init__(convert_charrefs=True)
        self.base = base
        self.urls = set()

    def handle_starttag(self, tag, attributes):
        if tag not in ['img', 'source']:
            return
        a = dict(attributes)
        for key in ['src','data-src','data-original','data-lazy-src']:
            if a.get(key):
                self.urls.add(url_key(urljoin(self.base, a[key])))
        for key in ['srcset', 'data-srcset']:
            # These live fixtures use whitespace-delimited URL/descriptor pairs.
            # Retain embedded URL commas; data URLs are not network images.
            text = a.get(key) or ''
            for token in re.findall(r'(?:^|,\s+)(\S+)', text):
                token = token.rstrip(',')
                if not token.startswith('data:'):
                    self.urls.add(url_key(urljoin(self.base, token)))


def evaluate(root, label):
    rows = []
    for site in sorted(root.iterdir()):
        if not site.is_dir():
            continue
        reference_file = site/'browser/reference.json'
        reference = json.loads(reference_file.read_text()) if reference_file.exists() else None
        for lane in ['http', 'browser', 'auto']:
            result_file = site/lane/'result.json'
            if not result_file.exists():
                continue
            result = json.loads(result_file.read_text())
            row = {"id":site.name,"mode":lane,"success":result['success'],
                   "url":result['url'],"final_url":result['final_url'],"status":result['status_code'],
                   "error":result['error_message'],"execution":result.get('execution')}
            replay_file = site/lane/f'replay-{label}.json'
            if not reference or not reference.get('root_found') or not replay_file.exists():
                row['evaluated'] = False
                rows.append(row)
                continue
            p = json.loads(replay_file.read_text())
            text = norm(p['plain_text'])
            blocks = reference['blocks']
            row.update(evaluated=True, title=reference['title'], title_match=norm(p['metadata'].get('title','')) == norm(reference['title']),
                       body={"hits":sum(norm(b) in text for b in blocks),"total":len(blocks),
                             "rate":sum(norm(b) in text for b in blocks)/len(blocks) if blocks else None,
                             "missing":[b for b in blocks if norm(b) not in text]},
                       noise_present=[b for b in reference['noise'] if norm(b) in text])
            output_links = list(dict.fromkeys(url_key(l['href']) for kind in ['internal','external'] for l in p['links'][kind]))
            ref_links = [url_key(l['href']) for l in reference['all_links']]
            row['block_occurrences'] = [text.count(norm(b)) for b in blocks]
            positions = [text.find(norm(b)) for b in blocks if norm(b) in text]
            row['body_order_preserved'] = positions == sorted(positions)
            row['link_recall'] = metric([url_key(l['href']) for l in reference['links']], output_links)
            row['link_precision'] = metric(sample(output_links), ref_links)
            output_images = list(dict.fromkeys(url_key(m['src']) for m in p['media']['images']))
            row['image_recall'] = metric([url_key(m['current'] or m['src']) for m in reference['images'] if (m['current'] or m['src']).startswith(('http://','https://'))], output_images)
            inventory = MediaInventory(reference['base'])
            inventory.feed((site/'browser/page.html').read_text())
            row['image_precision'] = metric(sample(output_images), inventory.urls)
            row['image_loaded_current_src_recall'] = metric([url_key(m['current']) for m in reference['images'] if m['loaded'] and m['current'].startswith(('http://','https://'))], output_images)
            row['image_samples'] = reference['images']
            row['output_image_count'] = len(output_images)
            rows.append(row)
    return {"label":label,"method":"browser DOM sampled references; precision requires review of responsive sources and GitHub semantic links", "pages":rows}


if __name__ == '__main__':
    root = Path(sys.argv[1])
    label = sys.argv[2]
    report = evaluate(root, label)
    path = root/f'metrics-{label}.json'
    path.write_text(json.dumps(report,ensure_ascii=False,indent=2))
    for p in report['pages']:
        if not p['evaluated']:
            print(p['id'],p['mode'],'NOT EVALUATED',p['error'])
            continue
        def pct(k):
            m=p[k]
            return '-' if m['rate'] is None else f"{m['hits']}/{m['total']}"
        print(p['id'],p['mode'],p['success'],*[f'{k}={pct(k)}' for k in ['body','link_recall','link_precision','image_recall','image_precision']])
    print(path)
