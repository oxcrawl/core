"""Build evidence-backed acquisition diagnostics, including failed/empty pages."""
import json
import sys
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit


def browser_resource_failures(events):
    requests = {}
    failures = []
    for event in events:
        params = event.get("params") or {}
        request_id = params.get("requestId")
        if not request_id:
            continue
        key = (event.get("sessionId"), request_id)
        method = event.get("method")
        if method == "Network.requestWillBeSent":
            requests[key] = (params.get("request") or {}).get("url")
        elif method == "Network.loadingFailed" and params.get("type") in ("Document", "Script", "XHR", "Fetch"):
            url = requests.pop(key, None)
            if url:
                try:
                    parts = urlsplit(url)
                    authority = parts.netloc.rsplit("@", 1)[-1]
                    url = (urlunsplit((parts.scheme, authority, parts.path, "", ""))
                           if parts.scheme in ("http", "https") else None)
                except ValueError:
                    url = None
            failures.append({
                "resource_type": params["type"],
                "url": url,
                "error": params.get("errorText"),
                "blocked_reason": params.get("blockedReason"),
                "canceled": params.get("canceled") is True,
            })
            if len(failures) == 32:
                break
    return failures


def diagnose(result, directory):
    execution = result.get('execution') or {}
    attempts = execution.get('attempts', [])
    error = result.get('error_message', '')
    previous = [a['error'] for a in attempts if a.get('error')]
    evidence = '\n'.join([error, *previous]).lower()
    if execution.get('error_code') == 'incomplete_body':
        category = 'incomplete_body'
    elif 'robots' in evidence:
        category = 'robots_denied' if 'denied' in evidence and 'unavailable' not in evidence else 'robots_unavailable'
    elif 'cooldown' in evidence:
        category = 'access_restriction_cooldown'
    elif any(s in evidence for s in ['access denied','access restricted','challenge','captcha']):
        category = 'access_restriction'
    elif 'buffer space' in evidence:
        category = 'receive_buffer_exhaustion'
    elif any(s in evidence for s in ['decrypt','tls','certificate']):
        category = 'tls'
    elif 'dns' in evidence or 'resolve' in evidence:
        category = 'dns'
    elif any(s in evidence for s in ['timeout','timed out','deadline']):
        category = 'deadline'
    elif not result.get('success'):
        category = execution.get('error_stage') or 'unclassified_failure'
    elif execution.get('upgrade_reason'):
        category = 'browser_recovered_javascript_shell'
    else:
        category = 'acquired'
    captures=[]
    for path in sorted(directory.glob('*.json')):
        if path.stem.startswith(('http-','browser-')):
            captures.append(json.loads(path.read_text()))
    markdown=(result.get('markdown') or {}).get('raw_markdown','')
    no_markdown_reason = None
    if not markdown.strip():
        no_markdown_reason = error or (
            'Acquisition succeeded but processing produced no Markdown; inspect saved response, selector configuration and content_quality warnings.'
            if result.get('success') else
            'The acquisition failed without a recorded error; this is a missing-diagnostics defect, not proof of empty source content.')
    return {
        'requested_url':result['url'], 'final_url':result.get('final_url') or next((a.get('final_url') for a in reversed(attempts) if a.get('final_url')),None),
        'success':result.get('success'), 'category':category,
        'stage':execution.get('error_stage') or ('complete' if result.get('success') else 'unknown'),
        'reason':error or 'Acquisition completed; extraction quality is evaluated separately.',
        'no_markdown_reason':no_markdown_reason,
        'reported_status':result.get('status_code'),
        'status_note':'Reported status may be a synthetic policy response; upstream status is only established by completed attempts or captured responses.',
        'elapsed_ms':max(0,execution.get('finished_at_ms',0)-execution.get('started_at_ms',0)),
        'requested_mode':execution.get('requested_mode'), 'actual_mode':execution.get('actual_mode'),
        'upgrade_reason':execution.get('upgrade_reason'),
        'attempts':attempts, 'captured_responses':captures,
        'browser_resource_failures': browser_resource_failures(result.get('network_requests') or []),
        'html_bytes_returned':len(result.get('html','').encode()),
        'markdown_characters':len(markdown),
        'quality':result.get('content_quality'),
        'uncertainty':('No completed upstream response is available; do not infer an HTTP status or a specific DNS/TLS cause from a deadline alone.' if not captures and not any(a.get('status') for a in attempts) else None)
    }


if __name__=='__main__':
    root=Path(sys.argv[1]); rows=[]
    for file in sorted(root.glob('*/*/result.json')):
        r=json.loads(file.read_text()); d=diagnose(r,file.parent)
        d.update(id=file.parent.parent.name,mode=file.parent.name)
        (file.parent/'diagnostic.json').write_text(json.dumps(d,ensure_ascii=False,indent=2))
        rows.append(d)
    (root/'diagnostics.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2))
    for d in rows:
        if not d['success']:
            print(f"{d['id']}/{d['mode']}: {d['category']} ({d['elapsed_ms']}ms); {d['reason']}")
