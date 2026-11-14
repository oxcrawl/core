#!/usr/bin/env python3
"""Add only public signing routes to the captured live template; never deploys."""
import argparse
import hashlib
import os
from pathlib import Path


def patch(baseline, routes):
    anchor = '    location = /api/health {'
    domain = '    server_name oxcrawl.com;'
    if baseline.count(domain) != 2:
        raise ValueError('expected reviewed HTTP and HTTPS domain servers')
    boundary = baseline.rindex(domain)
    prefix, selected = baseline[:boundary], baseline[boundary:]
    if selected.count(anchor) != 1:
        raise ValueError('expected exactly one insertion anchor in selected domain server')
    if any(marker in baseline for marker in ('oxcrawl-signing-keys', '/crawler-auth', 'oxcrawl-crawl-origins')):
        raise ValueError('signing routes already exist; review instead of overwriting')
    if 'zone=auth:' not in baseline or 'server_name oxcrawl.com;' not in baseline:
        raise ValueError('unexpected live nginx domain/rate-limit configuration')
    return prefix + selected.replace(anchor, routes + anchor, 1)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    baseline = args.baseline.read_bytes()
    routes = Path(__file__).with_name('public-routes.nginx').read_text()
    result = patch(baseline.decode(), routes).encode()
    fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, 'wb') as output:
        output.write(result)
    print('baseline_sha256=' + hashlib.sha256(baseline).hexdigest())
    print('candidate_sha256=' + hashlib.sha256(result).hexdigest())
