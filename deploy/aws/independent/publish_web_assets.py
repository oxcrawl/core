#!/usr/bin/env python3
"""Privileged host helper: publish only validated static assets from the web ECR repository."""
import argparse
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from production import config

ROOT = Path('/var/lib/oxcrawl-web')
IMAGE_PREFIX = f"{config.registry}/oxcrawl-web@sha256:"
IMAGE_PATTERN = re.escape(config.registry) + r"/oxcrawl-web@sha256:[a-f0-9]{64}"
MAX_BYTES = 64 * 1024 * 1024
MAX_TAR_BYTES = MAX_BYTES + 4096 * 1024 + 10240
BUNDLE_CONFIG = Path('/etc/oxcrawl/web-static-bucket')
DIGEST_PATTERN = r'[a-f0-9]{64}'


def run(*args, **kwargs):
    return subprocess.run(list(args), check=True, capture_output=True, timeout=kwargs.pop('timeout', 60), **kwargs)


def docker_json(*args):
    return json.loads(run('docker', *args).stdout)[0]


def save(path, value):
    temporary = path.with_name(path.name + '.new')
    temporary.write_text(json.dumps(value, sort_keys=True) + '\n')
    temporary.chmod(0o600)
    os.replace(temporary, path)


def validate_assets(directory):
    files = 0
    size = 0
    for path in directory.rglob('*'):
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise ValueError('Static images must not contain symlinks or special files')
        if path.is_file():
            size += path.stat().st_size
            files += 1
    if files > 4096 or size > MAX_BYTES:
        raise ValueError('Static asset limit exceeded')
    for required in ['index.html', 'site.js', 'site.css']:
        if not (directory / required).is_file() or (directory / required).stat().st_size == 0:
            raise ValueError('Missing required static asset: ' + required)
    if (directory / '__releases').exists():
        raise ValueError('Reserved static namespace')


def version_html(directory, digest):
    pattern = re.compile(r'(src|href)="/?(site\.js|admin\.js|site\.css|chunks/[A-Za-z0-9_-]+-[A-Z0-9]{8}\.js)(\?[^\"]*)?"')
    for path in directory.glob('*.html'):
        html = path.read_text()
        path.write_text(pattern.sub(lambda m: f'{m[1]}="/__releases/{digest}/{m[2]}{m[3] or ""}"', html))
    # This is the only symlink allowed, created after validating untrusted image files.
    # It exposes retained immutable asset versions, never the host state directory.
    (directory / '__releases').symlink_to('..', target_is_directory=True)


def activate(root, digest):
    link = root / 'html.new'
    if link.is_symlink():
        link.unlink()
    link.symlink_to('releases/' + digest, target_is_directory=True)
    os.replace(link, root / 'html')


def local_check(probe=True):
    ids = run('docker', 'ps', '--filter', 'label=com.amazonaws.ecs.container-name=web', '--format', '{{.ID}}').stdout.decode().split()
    if len(ids) != 1:
        raise ValueError('Expected exactly one running web container')
    if probe:
        def fetch(path):
            return run('docker', 'exec', ids[0], 'wget', '-T', '5', '-q', '--no-check-certificate', '-O', '-', 'https://oxcrawl.com' + path).stdout
        html = fetch('/').decode()
        assets = re.findall(r'(?:src|href)="(/__releases/[a-f0-9]{64}/(?:site[.]js|admin[.]js|site[.]css)\?v=([a-f0-9]{16}))"', html)
        if len(assets) < 2:
            raise ValueError('Origin HTML must reference versioned JS and CSS')
        for path, digest in assets:
            if hashlib.sha256(fetch(path)).hexdigest()[:16] != digest:
                raise ValueError('Origin asset content hash mismatch: ' + path)
    return docker_json('inspect', ids[0])


def extract(image, directory):
    try:
        details = docker_json('image', 'inspect', image)
    except subprocess.CalledProcessError:
        with tempfile.TemporaryDirectory(prefix='web-ecr-', dir='/run') as auth:
            env = dict(os.environ, DOCKER_CONFIG=auth)
            password = run('aws', 'ecr', 'get-login-password', '--region', 'ap-northeast-1').stdout
            run('docker', 'login', '--username', 'AWS', '--password-stdin', image.split('/')[0], input=password, env=env)
            run('docker', 'pull', image, env=env)
        details = docker_json('image', 'inspect', image)
    if details['Size'] > 512 * 1024 * 1024:
        raise ValueError('Web image exceeds extraction budget')
    cid = run('docker', 'create', '--entrypoint', '/bin/true', image).stdout.decode().strip()
    try:
        run('docker', 'cp', cid + ':/usr/share/nginx/html/.', str(directory))
    finally:
        run('docker', 'rm', cid)
    validate_assets(directory)
    return details


def extract_bundle(archive, directory):
    size = 0
    seen = set()
    with tarfile.open(archive, 'r:') as bundle:
        for member in bundle:
            parts = member.name.split('/')
            if (not member.isfile() or len(parts) > 8 or len(member.name) > 512
                    or any(part in {'', '.', '..'} for part in parts)
                    or member.name in seen or '\\' in member.name):
                raise ValueError('Invalid static bundle member')
            seen.add(member.name)
            size += member.size
            if len(seen) > 4096 or size > MAX_BYTES:
                raise ValueError('Static bundle exceeds extraction budget')
            target = directory.joinpath(*parts)
            target.parent.mkdir(parents=True, exist_ok=True)
            with bundle.extractfile(member) as source, target.open('xb') as output:
                shutil.copyfileobj(source, output)
    validate_assets(directory)


def check_public_bundle(digest):
    def verify(host):
        prefix = f'https://{host}'
        html = run('curl', '-fsS', '--max-time', '5',
                   f'{prefix}/?release={digest}').stdout
        pattern = rf'(?:src|href)="(/__releases/{digest}/(site[.]js|site[.]css)[?]v=([a-f0-9]{{16}}))"'
        assets = re.findall(pattern, html.decode())
        if {name for _, name, _ in assets} != {'site.js', 'site.css'}:
            raise ValueError(f'{host} did not serve JS and CSS from the expected release')
        for path, _, expected in assets:
            content = run('curl', '-fsS', '--max-time', '5',
                          '--max-filesize', str(MAX_BYTES), prefix + path).stdout
            if hashlib.sha256(content).hexdigest()[:16] != expected:
                raise ValueError(f'{host} served bytes that do not match the asset hash')
        run('curl', '-fsS', '--max-time', '5', '-o', '/dev/null', f'{prefix}/api/health')
        status = run('curl', '-sS', '--max-time', '5', '-o', '/dev/null', '-w', '%{http_code}',
                     f'{prefix}/api/internal/not-allowed').stdout
        if status != b'404':
            raise ValueError(f'{host} returned an unexpected private route status')

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(verify, ('oxcrawl.com', 'oxcrawl.ffgan.com')))


def download_bundle(digest, directory):
    bucket = BUNDLE_CONFIG.read_text().strip()
    if not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket):
        raise ValueError('Invalid configured static bundle bucket')
    object_key = f'web-static/{digest}.tar.gz'
    with tempfile.TemporaryDirectory(prefix='.bundle-', dir=ROOT) as working:
        archive = Path(working) / 'static.tar.gz'
        # A Range request bounds disk consumption even if an object is replaced
        # or an upload did not follow the expected size contract.
        run('aws', 's3api', 'get-object', '--bucket', bucket, '--key', object_key,
            '--range', f'bytes=0-{MAX_BYTES}', str(archive))
        if archive.stat().st_size > MAX_BYTES:
            raise ValueError('Compressed static bundle exceeds size limit')
        checksum = hashlib.sha256()
        with archive.open('rb') as source:
            for block in iter(lambda: source.read(1024 * 1024), b''):
                checksum.update(block)
        if checksum.hexdigest() != digest:
            raise ValueError('Static bundle did not match its digest')
        tar_path = Path(working) / 'static.tar'
        remaining = MAX_TAR_BYTES
        with gzip.open(archive, 'rb') as source, tar_path.open('wb') as output:
            for block in iter(lambda: source.read(1024 * 1024), b''):
                remaining -= len(block)
                if remaining < 0:
                    raise ValueError('Expanded tar exceeds size limit')
                output.write(block)
        extract_bundle(tar_path, directory)


def recover_pending(state_path, state, *, force=False):
    if state.get('bundle_pending') and (force or state.get('pending_until', 0) <= time.time()):
        previous = state['previous']
        if not re.fullmatch(r'releases/[a-f0-9]{64}', previous or ''):
            raise ValueError('Invalid prior static release in publication journal')
        activate(ROOT, previous.split('/')[-1])
        state['bundle_pending'] = False
        save(state_path, state)


def recover():
    if not ROOT.exists():
        return
    with (ROOT / '.publish.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        state_path = ROOT / 'state.json'
        if state_path.exists():
            recover_pending(state_path, json.loads(state_path.read_text()))


def publish(image, runtime_key, serial, bootstrap=False, base_layers=None, *, bundle_digest=None, defer=False):
    if bundle_digest is not None:
        if not re.fullmatch(DIGEST_PATTERN, bundle_digest) or bootstrap:
            raise ValueError('Invalid bundle publication identity')
    elif not re.fullmatch(IMAGE_PATTERN, image) or not re.fullmatch(DIGEST_PATTERN, runtime_key):
        raise ValueError('Invalid publication identity')
    ROOT.mkdir(mode=0o755, parents=True, exist_ok=True)
    (ROOT / 'releases').mkdir(mode=0o755, exist_ok=True)
    with (ROOT / '.publish.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state_path = ROOT / 'state.json'
        state = json.loads(state_path.read_text()) if state_path.exists() else {}
        recover_pending(state_path, state)
        if state.get('bundle_pending'):
            raise ValueError('Another static publication awaits confirmation')
        if not state and not bootstrap:
            raise ValueError('Static root must be bootstrapped by an operator first')
        if serial < state.get('serial', 0):
            raise ValueError('Refusing stale publication')
        current = local_check(probe=False)
        if bootstrap:
            if state:
                raise ValueError('Bootstrap is not repeatable over an existing release')
            details = docker_json('image', 'inspect', current['Config']['Image'])
            if current['Config']['Image'] != image or details['RootFS']['Layers'][:len(base_layers)] != base_layers:
                raise ValueError('Bootstrap runtime does not match the pinned base')
        elif not any(m['Destination'] == '/usr/share/nginx' and m['Source'] == str(ROOT) and not m['RW'] for m in current['Mounts']):
            raise ValueError('Running web container lacks the read-only static root mount')
        elif bundle_digest is not None:
            runtime_key = state['runtime_key']
        elif runtime_key != state['runtime_key'] or current['Config']['Image'] != state.get('runtime_image'):
            labels = docker_json('image', 'inspect', current['Config']['Image'])['Config'].get('Labels') or {}
            if current['Config']['Image'] != image or labels.get('io.oxcrawl.web.runtime') != runtime_key:
                print('RUNTIME_UPDATE_REQUIRED', flush=True)
                return 42
        digest = bundle_digest if bundle_digest is not None else image.rsplit(':', 1)[1]
        identity = {'bundle_digest': digest} if bundle_digest is not None else {'image': image}
        if serial == state.get('serial'):
            attempted = state.get('attempted_digest')
            if attempted is not None and digest != attempted:
                raise ValueError('Publication serial already belongs to another digest')
        previous = os.readlink(ROOT / 'html') if (ROOT / 'html').is_symlink() else None
        if previous == 'releases/' + digest and state.get('runtime_key') == runtime_key:
            for name in ['index.html', 'site.js', 'site.css']:
                if not (ROOT / 'html' / name).is_file():
                    raise ValueError('Active static files are missing')
            if bundle_digest is not None:
                if not defer:
                    check_public_bundle(digest)
            else:
                local_check()
            save(state_path, dict(state, serial=serial, attempted_digest=digest,
                                  runtime_image=current['Config']['Image'], **identity))
            print('UNCHANGED: assets already active; container was not restarted')
            return 0
        release = ROOT / 'releases' / digest
        if not release.exists():
            with tempfile.TemporaryDirectory(prefix='.prepare-', dir=ROOT) as staging:
                stage = Path(staging) / 'assets'
                stage.mkdir()
                if bundle_digest is not None:
                    download_bundle(digest, stage)
                else:
                    extract(image, stage)
                version_html(stage, digest)
                for path in stage.rglob('*'):
                    if not path.is_symlink():
                        path.chmod(0o755 if path.is_dir() else 0o644)
                stage.chmod(0o755)
                os.replace(stage, release)
        if bundle_digest is not None and not re.fullmatch(r'releases/[a-f0-9]{64}', previous or ''):
            raise ValueError('Static bundle activation requires a rollback release')
        try:
            # Reserve the serial before the atomic switch; a retry of the same
            # serial can recover if the machine stops between these operations.
            reserved = dict(state, runtime_key=runtime_key, runtime_image=current['Config']['Image'], serial=serial, previous=previous, attempted_digest=digest,
                            bundle_pending=bundle_digest is not None,
                            pending_until=int(time.time()) + 120 if defer else 0)
            save(state_path, reserved)
            activate(ROOT, digest)
            if defer:
                return 0
            if bundle_digest is not None:
                check_public_bundle(digest)
            elif not bootstrap:
                local_check()
            save(state_path, dict(reserved, bundle_pending=False, **identity))
        except Exception:
            if previous:
                activate(ROOT, previous.split('/')[-1])
            raise
        prune_releases(digest, previous)
        # Remove only unused artifact image references. Never force-remove an
        # image backing the running runtime container; shared layers are retained.
        if image is not None and current['Config']['Image'] != image:
            try:
                cleanup = subprocess.run(['docker', 'image', 'rm', image], capture_output=True, timeout=5)
                if cleanup.returncode:
                    print('Artifact image retained because it is still referenced', flush=True)
            except subprocess.TimeoutExpired:
                print('Artifact image cleanup deferred', flush=True)

        print('PUBLISHED:', bundle_digest or image, 'without restarting the web runtime', flush=True)
        return 0


def prune_releases(digest, previous):
    # Retain old physical asset URLs and bounded rollback history.
    retained = {digest}
    if previous:
        retained.add(previous.split('/')[-1])
    candidates = sorted((ROOT / 'releases').iterdir(), key=lambda p: p.stat().st_mtime, reverse=True)
    retained.update(p.name for p in candidates[:20])
    for path in candidates:
        if path.name not in retained and re.fullmatch('[a-f0-9]{64}', path.name) and not path.is_symlink():
            shutil.rmtree(path)


def finish_bundle(digest, serial, confirm):
    if not re.fullmatch(DIGEST_PATTERN, digest):
        raise ValueError('Invalid bundle digest')
    with (ROOT / '.publish.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        path = ROOT / 'state.json'
        state = json.loads(path.read_text())
        recover_pending(path, state)
        if not state.get('bundle_pending'):
            if not confirm or state.get('bundle_digest') == digest:
                return
            raise ValueError('Static publication expired before confirmation')
        if state['serial'] != serial or state['attempted_digest'] != digest:
            raise ValueError('Static publication ownership mismatch')
        if not confirm:
            recover_pending(path, state, force=True)
            return
        if os.readlink(ROOT / 'html') != 'releases/' + digest:
            raise ValueError('Active static release does not match confirmation')
        save(path, dict(state, bundle_pending=False, bundle_digest=digest))
        prune_releases(digest, state.get('previous'))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    artifact = parser.add_mutually_exclusive_group(required=True)
    artifact.add_argument('--image')
    artifact.add_argument('--bundle-digest')
    artifact.add_argument('--recover', action='store_true')
    parser.add_argument('--runtime-key')
    parser.add_argument('--phase', choices=['publish', 'activate', 'confirm', 'rollback'], default='publish')
    parser.add_argument('--serial', type=int)
    parser.add_argument('--bootstrap', action='store_true')
    parser.add_argument('--base-layers', type=Path)
    args = parser.parse_args()
    if args.recover:
        recover()
        raise SystemExit(0)
    if args.serial is None or args.serial < 0:
        parser.error('serial must be nonnegative')
    layers = json.loads(args.base_layers.read_text()) if args.base_layers else None
    if args.bootstrap and not layers:
        parser.error('bootstrap requires verified base layers')
    if args.image and args.runtime_key is None:
        parser.error('--image requires --runtime-key')
    if args.phase in {'confirm', 'rollback'}:
        finish_bundle(args.bundle_digest, args.serial, args.phase == 'confirm')
        raise SystemExit(0)
    raise SystemExit(publish(args.image, args.runtime_key, args.serial, args.bootstrap, layers,
                             bundle_digest=args.bundle_digest, defer=args.phase == 'activate'))
