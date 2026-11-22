#!/usr/bin/env python3
"""Measure tag/dispatch to verified completion using GitHub Actions timing records."""
import argparse
from datetime import datetime
import json
from math import ceil
import re
import subprocess


def gh(*args):
    result = subprocess.run(['gh', *args], check=True, capture_output=True, text=True, timeout=25)
    return json.loads(result.stdout)


def elapsed(start, end):
    return (datetime.fromisoformat(end.replace('Z', '+00:00'))
            - datetime.fromisoformat(start.replace('Z', '+00:00'))).total_seconds()


def sample(repo, run_id, verification_step=None):
    run = gh('run', 'view', run_id, '-R', f'crawl4rs/{repo}',
             '--json', 'createdAt,updatedAt,status,conclusion,jobs')
    if run['status'] != 'completed':
        raise ValueError(f'{repo}/{run_id} is still running')
    jobs = [job for job in run['jobs'] if job['conclusion'] != 'skipped']
    if not jobs:
        raise ValueError(f'{repo}/{run_id} has no timed jobs')
    finished_jobs = [job for job in jobs if job['completedAt']]
    steps = [{
        'job': job['name'], 'step': step['name'], 'conclusion': step['conclusion'],
        'seconds': elapsed(step['startedAt'], step['completedAt']),
    } for job in jobs for step in job['steps']
        if step['startedAt'] and step['completedAt'] and step['conclusion'] not in {'skipped', 'cancelled'}]
    return {
        'repo': repo, 'run': run_id, 'conclusion': run['conclusion'],
        'queue_seconds': elapsed(run['createdAt'], min(job['startedAt'] for job in finished_jobs)),
        'total_seconds': elapsed(run['createdAt'], run['updatedAt']),
        'verified': run['conclusion'] == 'success' and verification_step is not None
        and any(f"{step['job']}/{step['step']}" == verification_step
                and step['conclusion'] == 'success' for step in steps),
        'steps': steps,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('runs', metavar='REPO/RUN_ID', nargs='+')
    parser.add_argument('--verification-step', metavar='JOB/STEP',
                        help='Exact final public verification step required for acceptance')
    args = parser.parse_args()
    runs = set()
    for run in args.runs:
        if not re.fullmatch(r'(core|crawl4rs-gateway|crawl4rs-web)/[0-9]+', run):
            parser.error(f'invalid run {run}')
        if run in runs:
            parser.error(f'duplicate run {run}')
        runs.add(run)
    results = [sample(*run.split('/'), args.verification_step) for run in args.runs]
    successful = sorted(result['total_seconds'] for result in results if result['conclusion'] == 'success')
    p95 = successful[ceil(.95 * len(successful)) - 1] if successful else None
    verified = sum(result['verified'] for result in results)
    print(json.dumps({'successful': len(successful), 'failed': len(results) - len(successful),
                      'p95_seconds': p95, 'publicly_verified': verified,
                      'meets_target': verified >= 30 and verified == len(results) and p95 <= 60,
                      'runs': results}, indent=2))


if __name__ == '__main__':
    main()
