#!/usr/bin/env python3
"""Privileged host helper: publish only validated static assets from the web ECR repository."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

ROOT = Path('/var/lib/crawl4rs-web')
IMAGE_PATTERN = r'123456789012[.]dkr[.]ecr[.]ap-northeast-1[.]amazonaws[.]com/crawl4rs-web@sha256:[a-f0-9]{64}'
MAX_BYTES = 64 * 1024 * 1024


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
    pattern = re.compile(r'(src|href)="/?(site\.js|admin\.js|site\.css)(\?[^\"]*)?"')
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


def publish(image, runtime_key, serial, bootstrap=False, base_layers=None):
    if not re.fullmatch(IMAGE_PATTERN, image) or not re.fullmatch('[a-f0-9]{64}', runtime_key):
        raise ValueError('Invalid publication identity')
    ROOT.mkdir(mode=0o755, parents=True, exist_ok=True)
    (ROOT / 'releases').mkdir(mode=0o755, exist_ok=True)
    with (ROOT / '.publish.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state_path = ROOT / 'state.json'
        state = json.loads(state_path.read_text()) if state_path.exists() else {}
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
        elif runtime_key != state['runtime_key'] or current['Config']['Image'] != state.get('runtime_image'):
            labels = docker_json('image', 'inspect', current['Config']['Image'])['Config'].get('Labels') or {}
            if current['Config']['Image'] != image or labels.get('io.crawl4rs.web.runtime') != runtime_key:
                print('RUNTIME_UPDATE_REQUIRED', flush=True)
                return 42
        digest = image.rsplit(':', 1)[1]
        previous = os.readlink(ROOT / 'html') if (ROOT / 'html').is_symlink() else None
        if previous == 'releases/' + digest and state.get('runtime_key') == runtime_key:
            for name in ['index.html', 'site.js', 'site.css']:
                if not (ROOT / 'html' / name).is_file():
                    raise ValueError('Active static files are missing')
            local_check()
            save(state_path, dict(state, serial=serial, image=image, runtime_image=current['Config']['Image']))
            print('UNCHANGED: assets already active; container was not restarted')
            return 0
        release = ROOT / 'releases' / digest
        if not release.exists():
            with tempfile.TemporaryDirectory(prefix='.prepare-', dir=ROOT) as staging:
                stage = Path(staging) / 'assets'
                stage.mkdir()
                extract(image, stage)
                version_html(stage, digest)
                for path in stage.rglob('*'):
                    if not path.is_symlink():
                        path.chmod(0o755 if path.is_dir() else 0o644)
                stage.chmod(0o755)
                os.replace(stage, release)
        try:
            # Reserve the serial before the atomic switch; a retry of the same
            # serial can recover if the machine stops between these operations.
            reserved = dict(state, runtime_key=runtime_key, runtime_image=current['Config']['Image'], serial=serial, previous=previous)
            save(state_path, reserved)
            activate(ROOT, digest)
            if not bootstrap:
                local_check()
            save(state_path, dict(reserved, image=image))
        except Exception:
            if previous:
                activate(ROOT, previous.split('/')[-1])
            raise
        # Retain old physical asset URLs and bounded rollback history.
        retained = {digest}
        if previous:
            retained.add(previous.split('/')[-1])
        candidates = sorted((ROOT / 'releases').iterdir(), key=lambda p: p.stat().st_mtime, reverse=True)
        retained.update(p.name for p in candidates[:20])
        for path in candidates:
            if path.name not in retained and re.fullmatch('[a-f0-9]{64}', path.name) and not path.is_symlink():
                shutil.rmtree(path)
        # Remove only unused artifact image references. Never force-remove an
        # image backing the running runtime container; shared layers are retained.
        if current['Config']['Image'] != image:
            try:
                cleanup = subprocess.run(['docker', 'image', 'rm', image], capture_output=True, timeout=5)
                if cleanup.returncode:
                    print('Artifact image retained because it is still referenced', flush=True)
            except subprocess.TimeoutExpired:
                print('Artifact image cleanup deferred', flush=True)

        print('PUBLISHED:', image, 'without restarting nginx', flush=True)
        return 0


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', required=True)
    parser.add_argument('--runtime-key', required=True)
    parser.add_argument('--serial', type=int, required=True)
    parser.add_argument('--bootstrap', action='store_true')
    parser.add_argument('--base-layers', type=Path)
    args = parser.parse_args()
    if args.serial < 0:
        parser.error('serial must be nonnegative')
    layers = json.loads(args.base_layers.read_text()) if args.base_layers else None
    if args.bootstrap and not layers:
        parser.error('bootstrap requires verified base layers')
    raise SystemExit(publish(args.image, args.runtime_key, args.serial, args.bootstrap, layers))
