"""Stable artifact selection shared by the release controller and its callers."""
import hashlib
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from production import config

REGISTRY = config.registry
DIGEST = re.compile(r'[0-9a-f]{64}')
SHA = re.compile(r'[0-9a-f]{40}')
S3_VERSION = re.compile(r'[A-Za-z0-9._+/-]{1,256}')
NATIVE_BUCKET = config.native_bucket
NATIVE_PREFIX = {'signer': 'core', 'browser': 'core', 'worker': 'core',
                 'admit': 'core', 'gateway': 'gateway', 'edge': 'pingora'}
# This order is also the activation order. Independent starts happen in parallel.
COMPONENTS = {
    'signer': ('core', 'oxcrawl'),
    'browser': ('core', 'oxcrawl-browser'),
    'worker': ('core', 'oxcrawl'),
    'admit': ('core', 'oxcrawl'),
    'gateway': ('oxcrawl-gateway', 'oxcrawl-gateway'),
    'edge': ('oxcrawl-gateway', 'oxcrawl-gateway'),
    'web': ('oxcrawl-web', None),
}


def parse(data):
    if len(data) > 16 * 1024:
        raise ValueError('Release manifest exceeds size limit')

    def unique_keys(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError('Duplicate release manifest key: ' + key)
            result[key] = value
        return result

    manifest = json.loads(data, object_pairs_hook=unique_keys)
    if (not isinstance(manifest, dict) or set(manifest) != {'version', 'base', 'artifacts'}
            or type(manifest['version']) is not int or manifest['version'] not in {1, 2}):
        raise ValueError('Unexpected release manifest version or fields')
    base = manifest['base']
    if not isinstance(base, str) or not DIGEST.fullmatch(base):
        raise ValueError('Expected full digest of the current host release')
    artifacts = manifest['artifacts']
    if not isinstance(artifacts, dict) or not artifacts or artifacts.keys() - COMPONENTS.keys():
        raise ValueError('Invalid release component selection')
    commits = {}
    core_identity = None
    for component, artifact in artifacts.items():
        repo, image = COMPONENTS[component]
        if not isinstance(artifact, dict) or not all(isinstance(value, str) for value in artifact.values()):
            raise ValueError(f'Invalid {component} release identity')
        native = 'version_id' in artifact
        expected = {'commit', 'artifact'}
        if native:
            expected.add('version_id')
            if component == 'browser':
                expected.add('runtime_digest')
        if set(artifact) != expected or not SHA.fullmatch(artifact['commit']):
            raise ValueError(f'Invalid {component} release identity')
        value = artifact['artifact']
        if native:
            prefix = NATIVE_PREFIX.get(component)
            if (manifest['version'] != 2 or not prefix
                    or not S3_VERSION.fullmatch(artifact['version_id'])
                    or artifact['version_id'] == 'null'):
                raise ValueError(f'Invalid {component} native artifact version')
            location = f"s3://{NATIVE_BUCKET}/{prefix}/{artifact['commit']}/"
            suffix = '.tar.gz' if component == 'gateway' else ''
            if not re.fullmatch(re.escape(location) + DIGEST.pattern + re.escape(suffix), value):
                raise ValueError(f'Unexpected native artifact location for {component}')
            if component == 'browser' and not DIGEST.fullmatch(artifact['runtime_digest']):
                raise ValueError('Native Browser requires a pinned runtime digest')
            if prefix == 'core':
                identity = (value, artifact['version_id'])
                if core_identity is not None and core_identity != identity:
                    raise ValueError('Native Core components must use the same executable')
                core_identity = identity
        else:
            prefix = f'{REGISTRY}/{image}@sha256:' if image else 'sha256:'
            if not value.startswith(prefix) or not DIGEST.fullmatch(value[len(prefix):]):
                raise ValueError(f'Unexpected artifact repository or digest for {component}')
        commit = commits.setdefault(repo, artifact['commit'])
        if commit != artifact['commit']:
            raise ValueError(f'Conflicting commits for {repo}')
    return base, {component: artifacts[component] for component in COMPONENTS if component in artifacts}


def encode(base, artifacts):
    version = 2 if any('version_id' in artifact for artifact in artifacts.values()) else 1
    payload = (json.dumps({'version': version, 'base': base, 'artifacts': artifacts}, sort_keys=True,
                          separators=(',', ':')) + '\n').encode()
    parse(payload)
    return hashlib.sha256(payload).hexdigest(), payload
