#!/usr/bin/env python3
"""Durable release transaction for systemd-managed application slots."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
from tempfile import NamedTemporaryFile
import time

from release_manifest import COMPONENTS, DIGEST, parse

ROOT = Path('/var/lib/crawl4rs-release')
HOOKS = Path('/usr/local/libexec/crawl4rs/release.d')
ACTIVATION_TIMEOUT = 30
PREPARE_TIMEOUT = 120


class HostRelease:
    def __init__(self, root, hook, clock=time.time):
        self.root = root
        self.hook = hook
        self.clock = clock
        self.path = root / 'state.json'

    def save(self, state):
        with NamedTemporaryFile(mode='w', dir=self.root, prefix='.state-', delete=False) as temporary:
            path = Path(temporary.name)
            try:
                json.dump(state, temporary, sort_keys=True)
                temporary.write('\n')
                temporary.flush()
                os.fsync(temporary.fileno())
                os.replace(path, self.path)
                with open_directory(self.root) as fd:
                    os.fsync(fd)
            finally:
                if path.exists():
                    path.unlink()

    def rollback(self, state):
        pending = state['pending']
        pending['expires'] = self.clock()
        self.save(state)
        # A switch is journaled before it is attempted. Recovery therefore
        # includes switches that completed just before a crash or timeout.
        while pending['switches']:
            component = pending['switches'][-1]
            self.hook(component, 'switch', state['active'][component])
            pending['switches'].pop()
            self.save(state)
        while pending['candidates']:
            component, candidate = next(iter(pending['candidates'].items()))
            self.hook(component, 'discard', candidate)
            del pending['candidates'][component]
            self.save(state)
        state['pending'] = None
        self.save(state)

    def perform(self, action, release_id=None, base=None, artifacts=None):
        with (self.root / '.lock').open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = json.loads(self.path.read_text())
            pending = state['pending']
            if pending and pending['expires'] <= self.clock():
                self.rollback(state)
                pending = None
            if action == 'recover':
                if pending is None:
                    retiring = state.get('retiring_gateway')
                    if retiring is not None:
                        self.hook('gateway', 'discard', retiring)
                        del state['retiring_gateway']
                        self.save(state)
                    for component in ('browser', 'worker', 'admit'):
                        active = state['active'].get(component)
                        if active is not None and 'version_id' in active['artifact']:
                            self.hook(component, 'ensure', active)
                return
            if action == 'status':
                print(json.dumps(state, sort_keys=True))
                return
            if action == 'prepare':
                if pending:
                    if pending['release'] == release_id and pending['phase'] in {'ready', 'activated'}:
                        return
                    raise RuntimeError('An application release is already in progress')
                if state['last_release'] == release_id:
                    return
                if base != state['last_release']:
                    raise ValueError('Manifest base does not match the active host release')
                if 'gateway' in artifacts and state.get('retiring_gateway') is not None:
                    raise RuntimeError('Previous Gateway slot retirement is pending')
                if artifacts.keys() - state['active'].keys():
                    raise ValueError('Manifest contains a component without a bootstrapped host slot')
                candidates = {}
                for component, artifact in artifacts.items():
                    active = state['active'][component]
                    if artifact != active['artifact']:
                        slot = {'blue': 'green', 'green': 'blue'}[active['slot']]
                        candidates[component] = {'slot': slot, 'artifact': artifact}
                pending = {'release': release_id, 'phase': 'preparing', 'switches': [],
                           'candidates': candidates, 'expires': self.clock() + PREPARE_TIMEOUT}
                state['pending'] = pending
                self.save(state)
                try:
                    with ThreadPoolExecutor(max_workers=len(COMPONENTS)) as pool:
                        jobs = [pool.submit(self.hook, component, 'prepare', candidate)
                                for component, candidate in candidates.items()]
                        for job in jobs:
                            job.result()
                    if self.clock() >= pending['expires']:
                        raise TimeoutError('Application release exceeded its preparation deadline')
                    pending['phase'] = 'ready'
                    self.save(state)
                except Exception:
                    self.rollback(state)
                    raise
                return
            if action in {'activate', 'confirm'} and not pending and state['last_release'] == release_id:
                return
            if not pending or pending['release'] != release_id:
                raise ValueError('Release does not own the pending transaction')
            if action == 'rollback':
                self.rollback(state)
                return
            if action == 'activate':
                if pending['phase'] == 'activated':
                    return
                if pending['phase'] != 'ready':
                    raise RuntimeError('Release must be prepared before activation')
                pending['phase'] = 'switching'
                pending['expires'] = self.clock() + ACTIVATION_TIMEOUT
                self.save(state)
                try:
                    for component in COMPONENTS:
                        if component not in pending['candidates']:
                            continue
                        pending['switches'].append(component)
                        self.save(state)
                        self.hook(component, 'switch', pending['candidates'][component])
                        if self.clock() >= pending['expires']:
                            raise TimeoutError('Application release exceeded its activation deadline')
                    pending['phase'] = 'activated'
                    self.save(state)
                except Exception:
                    self.rollback(state)
                    raise
                return
            if action != 'confirm' or pending['phase'] != 'activated':
                raise RuntimeError('Only an activated release can be confirmed')
            if 'gateway' in pending['candidates']:
                previous_gateway = state['active']['gateway']
                if 'version_id' in previous_gateway['artifact']:
                    state['retiring_gateway'] = previous_gateway
            state.setdefault('previous', {}).update(
                {name: state['active'][name] for name in pending['candidates']})
            state['active'].update(pending['candidates'])
            state['last_release'] = release_id
            state['pending'] = None
            self.save(state)


@contextmanager
def open_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        yield fd
    finally:
        os.close(fd)


def run_hook(component, operation, candidate):
    if component not in COMPONENTS or candidate['slot'] not in {'blue', 'green'}:
        raise ValueError('Invalid host release slot')
    artifact = candidate['artifact']
    version = 2 if 'version_id' in artifact else 1
    parse(json.dumps({'version': version, 'base': '0' * 64, 'artifacts': {component: artifact}}).encode())
    command = [str(HOOKS / component), operation, candidate['slot'],
               artifact['artifact'], artifact['commit']]
    for field in ('version_id', 'runtime_digest'):
        if field in artifact:
            command.append(artifact[field])
    with subprocess.Popen(command, start_new_session=True) as process:
        try:
            code = process.wait(timeout=45)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise
        if code != 0:
            raise subprocess.CalledProcessError(code, command)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['prepare', 'activate', 'confirm', 'rollback', 'recover', 'status'])
    parser.add_argument('--release')
    parser.add_argument('--manifest', type=Path)
    args = parser.parse_args()
    if args.action not in {'status', 'recover'} and not DIGEST.fullmatch(args.release or ''):
        parser.error('a full release digest is required')
    if (args.action == 'prepare') != (args.manifest is not None):
        parser.error('prepare requires the local release manifest')
    base = artifacts = None
    if args.manifest is not None:
        with args.manifest.open('rb') as stream:
            payload = stream.read(16 * 1024 + 1)
        if hashlib.sha256(payload).hexdigest() != args.release:
            parser.error('release manifest digest mismatch')
        base, artifacts = parse(payload)
        for component in artifacts:
            hook = HOOKS / component
            status = hook.stat()
            if status.st_uid != 0 or status.st_mode & 0o022 or not os.access(hook, os.X_OK):
                parser.error(f'{component} needs an executable, root-owned release adapter')
    HostRelease(ROOT, run_hook).perform(args.action, args.release, base, artifacts)


if __name__ == '__main__':
    main()
