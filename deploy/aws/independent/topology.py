"""Render independent services from the deployed task; never reconstruct state settings."""
from copy import deepcopy
import re

GROUPS = {
    'data': {'pd', 'tikv', 'postgres'},
    'worker': {'admit', 'fetch-0', 'fetch-1'},
    'browser': {'browser'},
    'gateway': {'gateway'},
    'web': {'web'},
}
REGISTER_FIELDS = {
    'family', 'taskRoleArn', 'executionRoleArn', 'networkMode',
    'containerDefinitions', 'volumes', 'placementConstraints',
    'requiresCompatibilities', 'cpu', 'memory', 'pidMode', 'ipcMode',
    'proxyConfiguration', 'inferenceAccelerators', 'ephemeralStorage',
    'runtimePlatform', 'enableFaultInjection',
}
URLS = {'admit': '8081/ready', 'fetch-0': '8082/ready',
        'fetch-1': '8083/ready', 'browser': '8084/ready', 'gateway': '8080/health'}


def render(task, instance_id, images=None):
    if task.get('networkMode') != 'host':
        raise ValueError('This migration only supports the existing host-network topology')
    if not re.fullmatch(r'i-[0-9a-f]+', instance_id):
        raise ValueError('Invalid EC2 instance ID')
    containers = task['containerDefinitions']
    names = [c['name'] for c in containers]
    expected = set().union(*GROUPS.values())
    if len(names) != len(set(names)) or set(names) != expected:
        raise ValueError('Unexpected containers: update the migration plan explicitly')
    images = images or {}
    if set(images) - (set(GROUPS) - {'data'}):
        raise ValueError('Image overrides may only target application groups')
    for image in images.values():
        if not re.fullmatch(r'[^\s]+@sha256:[0-9a-f]{64}', image):
            raise ValueError('Migration images must be pinned by digest')
    rendered = {}
    for group, members in GROUPS.items():
        target = {k: deepcopy(v) for k, v in task.items() if k in REGISTER_FIELDS}
        target['family'] = 'crawl4rs-' + group
        target['containerDefinitions'] = [deepcopy(c) for c in containers if c['name'] in members]
        used_volumes = set()
        for c in target['containerDefinitions']:
            if c.get('volumesFrom'):
                raise ValueError('Cross-container volumesFrom requires explicit migration')
            c['dependsOn'] = [d for d in c.get('dependsOn', []) if d['containerName'] in members]
            used_volumes.update(m['sourceVolume'] for m in c.get('mountPoints', []))
            if group in images:
                c['image'] = images[group]
                # Image overrides must be built from Dockerfiles with curl installed.
                if c['name'] in URLS:
                    c['healthCheck'] = {
                        'command': ['CMD', 'curl', '--fail', '--silent', '--show-error',
                                    '--max-time', '2', 'http://127.0.0.1:' + URLS[c['name']]],
                        'interval': 5, 'timeout': 3, 'retries': 3, 'startPeriod': 30,
                    }
            if group == 'web':
                c['extraHosts'] = [h for h in c.get('extraHosts', []) if h['hostname'] != 'oxcrawl.com'] + [{'hostname': 'oxcrawl.com', 'ipAddress': '127.0.0.1'}]
                # Probe only the local origin. The production origin certificate
                # is trusted by the CDN, not the container's public CA bundle.
                c['healthCheck'] = {
                    'command': ['CMD', 'wget', '-q', '--no-check-certificate', '-O', '/dev/null', 'https://oxcrawl.com/health'],
                    'interval': 5, 'timeout': 3, 'retries': 3, 'startPeriod': 15,
                }
        target['volumes'] = [v for v in target.get('volumes', []) if v['name'] in used_volumes]
        target['placementConstraints'] = [{'type': 'memberOf', 'expression': 'ec2InstanceId == ' + instance_id}]
        rendered[group] = target
    return rendered
