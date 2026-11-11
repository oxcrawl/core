"""Sample a benchmark process tree; RSS sums include shared-page double counting.

Usage: python3 resource_monitor.py PID OUTPUT.jsonl
Samples are explicitly partial if monitoring starts after acquisition starts.
"""
import json
import sys
import time
from pathlib import Path


def sample(pid):
    pending = [pid]
    seen = set()
    rss = 0
    while pending and len(seen) < 256:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        try:
            directory = Path('/proc') / str(current)
            status = directory.joinpath('status').read_text()
            rss += next((int(line.split()[1]) for line in status.splitlines() if line.startswith('VmRSS:')), 0)
            pending.extend(map(int, directory.joinpath('task', str(current), 'children').read_text().split()))
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
    return {'unix_seconds': time.time(), 'processes': len(seen), 'process_tree_rss_kib': rss,
            'note': 'sampled RSS sum; shared pages counted multiple times; not a capacity measurement'}


if __name__ == '__main__':
    pid, output = int(sys.argv[1]), Path(sys.argv[2])
    identity = Path(f'/proc/{pid}/stat').read_text().split(')')[-1].split()[19]
    with output.open('a') as stream:
        for _ in range(1200):
            try:
                if Path(f'/proc/{pid}/stat').read_text().split(')')[-1].split()[19] != identity:
                    break
            except FileNotFoundError:
                break
            stream.write(json.dumps(sample(pid)) + '\n')
            stream.flush()
            time.sleep(5)
