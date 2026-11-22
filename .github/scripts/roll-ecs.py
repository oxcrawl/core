#!/usr/bin/env python3
"""Deploy exactly one independent ECS service, with semantic no-op detection."""
import copy
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import uuid
import urllib.request

TARGETS = {
    'crawl4rs-worker': {'admit', 'fetch-0', 'fetch-1'},
    'crawl4rs-browser': {'browser'},
    'crawl4rs-gateway': {'gateway'},
    'crawl4rs-web': {'web'},
}
READ_ONLY = {'taskDefinitionArn', 'revision', 'status', 'requiresAttributes',
             'compatibilities', 'registeredAt', 'registeredBy', 'deregisteredAt'}
CORE_SERVICES = {'crawl4rs-worker', 'crawl4rs-browser'}
GATEWAY_SERVICE = 'crawl4rs-gateway'
MANIFEST = 'OXCRAWL_APPROVED_SOURCES'
MANIFEST_REQUIRED = 'OXCRAWL_APPROVED_SOURCES_REQUIRED'
FINGERPRINT = 'OXCRAWL_APPROVED_SOURCE_POLICY_FINGERPRINT'
GATEWAY_FINGERPRINT = 'OXCRAWL_GATEWAY_SOURCE_POLICY_FINGERPRINT'
GATEWAY_COMPACTION = 'OXCRAWL_COMPACT_BILLING_SUBMISSIONS'
GATEWAY_REGION = 'OXCRAWL_GATEWAY_REGION'
SOURCE_SETTINGS = {
    MANIFEST, MANIFEST_REQUIRED, FINGERPRINT, 'OXCRAWL_CLUSTER_REGION',
    'OXCRAWL_ROLE', 'CRAWL4RS_ROLE', 'OXCRAWL_WORKER_ROLE', 'CRAWL4RS_WORKER_ROLE',
}
GATEWAY_DEPENDENCIES = {
    'OXCRAWL_WORKER_URL', 'OXCRAWL_INTERNAL_TOKEN',
    'OXCRAWL_DATABASE_URL', 'OXCRAWL_DATABASE_WRITER', 'OXCRAWL_DATABASE_CA_PEM',
}
GATEWAY_SOURCE_SETTINGS = GATEWAY_DEPENDENCIES | {
    GATEWAY_FINGERPRINT, GATEWAY_COMPACTION, GATEWAY_REGION,
    'OXCRAWL_PEER_WORKER_URL', 'OXCRAWL_PEER_WORKER_TOKEN',
}


def verify_source_manifest(containers, expected, expected_fingerprint=None):
    bindings = set()
    for container in containers:
        env = container.get('environment', [])
        secrets = container.get('secrets', [])
        required = [entry['value'] for entry in env if entry['name'] == MANIFEST_REQUIRED]
        refs = [entry['valueFrom'] for entry in secrets if entry['name'] == MANIFEST]
        fingerprints = [entry['value'] for entry in env if entry['name'] == FINGERPRINT]
        if (any(entry['name'] == MANIFEST for entry in env)
                or any(entry['name'] in {MANIFEST_REQUIRED, FINGERPRINT} for entry in secrets)):
            raise ValueError('Approved-source manifest requires a pinned secret and plain policy settings')
        if (not refs and required in ([], ['0']) and not fingerprints
                and not expected and not expected_fingerprint):
            bindings.add((None, None))
            continue
        regions = [entry['value'] for entry in env if entry['name'] == 'OXCRAWL_CLUSTER_REGION']
        pinned = re.fullmatch(
            r'arn:aws:secretsmanager:([a-z0-9-]+):[0-9]{12}:secret:'
            r'[A-Za-z0-9/_+=.@-]+-[A-Za-z0-9]{6}:::[^:\s]{32,64}',
            refs[0],
        ) if len(refs) == 1 else None
        if (required != ['1'] or not pinned or regions != [pinned[1]]
                or any(entry['name'] == 'OXCRAWL_CLUSTER_REGION' for entry in secrets)):
            raise ValueError(f"{container['name']} requires one same-region pinned approved-source manifest")
        if container.get('environmentFiles'):
            raise ValueError(f"{container['name']} has an environment file in an approved-source task")
        if expected and refs[0] != expected:
            raise ValueError(f"{container['name']} differs from the approved-source release manifest")
        if len(fingerprints) != 1 or not re.fullmatch(r'[0-9a-f]{64}', fingerprints[0]):
            raise ValueError(f"{container['name']} requires one approved-source fingerprint")
        if expected_fingerprint and fingerprints[0] != expected_fingerprint:
            raise ValueError(f"{container['name']} differs from the approved-source release fingerprint")
        bindings.add((refs[0], fingerprints[0]))
    if len(bindings) != 1:
        raise ValueError('Core containers must use the same approved-source manifest and fingerprint')
    return bindings.pop()


def desired_task(task, service, image, io_policy=None, storage=None, expected_manifest=None,
                 expected_fingerprint=None):
    if service not in TARGETS or task['family'] != service:
        raise ValueError('Refusing to deploy a legacy or unexpected task family')
    names = {c['name'] for c in task['containerDefinitions']}
    if names != TARGETS[service]:
        raise ValueError('Unexpected container set; deployment would cross service boundaries')
    if not re.fullmatch(r'[^\s]+@sha256:[0-9a-f]{64}', image):
        raise ValueError('IMAGE must be pinned by digest')
    if service in CORE_SERVICES:
        verify_source_manifest(task['containerDefinitions'], expected_manifest, expected_fingerprint)
    if io_policy is not None and (service not in {'crawl4rs-worker', 'crawl4rs-browser'}
                                  or io_policy not in {'strict', 'migration'}):
        raise ValueError('I/O policy overrides apply only to core worker/browser services')
    if storage is not None:
        if service not in {'crawl4rs-worker', 'crawl4rs-browser'} or set(storage) != {'bucket', 'region', 'task_role_arn'} or not all(storage.values()):
            raise ValueError('Regional S3 settings require a bucket, region and task role for core services')
    result = {k: copy.deepcopy(v) for k, v in task.items() if k not in READ_ONLY}
    if storage is not None:
        result['taskRoleArn'] = storage['task_role_arn']
    for c in result['containerDefinitions']:
        c['image'] = image
        if io_policy is not None:
            if any(secret['name'] == 'OXCRAWL_IO_POLICY' for secret in c.get('secrets', [])):
                raise ValueError('I/O policy cannot override a secret-backed configuration')
            c['environment'] = [entry for entry in c.get('environment', [])
                                if entry['name'] != 'OXCRAWL_IO_POLICY']
            c['environment'].append({'name': 'OXCRAWL_IO_POLICY', 'value': io_policy})
        if storage is not None:
            settings = {'OXCRAWL_S3_BUCKET': storage['bucket'], 'OXCRAWL_S3_REGION': storage['region']}
            if any(secret['name'] in settings for secret in c.get('secrets', [])):
                raise ValueError('S3 settings cannot override secret-backed configuration')
            c['environment'] = [entry for entry in c.get('environment', []) if entry['name'] not in settings]
            c['environment'].extend({'name': key, 'value': value} for key, value in settings.items())
    if io_policy is not None:
        for c in result['containerDefinitions']:
            configured = {entry['name']: entry['value'] for entry in c.get('environment', [])}
            secret_names = {entry['name'] for entry in c.get('secrets', [])}
            def setting(suffix):
                return configured.get('OXCRAWL_' + suffix, configured.get('CRAWL4RS_' + suffix))

            region = configured.get('OXCRAWL_CLUSTER_REGION')
            partitions = setting('PARTITIONS')
            protected = {'OXCRAWL_CLUSTER_REGION', 'OXCRAWL_PARTITIONS', 'CRAWL4RS_PARTITIONS'}
            if (region not in {'ap-northeast-1', 'ap-southeast-1'}
                    or partitions not in {None, '256'}
                    or secret_names.intersection(protected) or setting('S3_REGION') != region):
                raise ValueError(f"{c['name']} requires an existing explicit 256-partition regional contract and matching S3 region")
            if not setting('S3_BUCKET') and not secret_names.intersection({'OXCRAWL_S3_BUCKET', 'CRAWL4RS_S3_BUCKET'}):
                raise ValueError('Production worker requires regional S3 before replacing healthy tasks')
            if not setting('TIKV_PD') and not secret_names.intersection({'OXCRAWL_TIKV_PD', 'CRAWL4RS_TIKV_PD'}):
                raise ValueError(f"{c['name']} requires the regional TiKV PD endpoints")
            process = setting('ROLE')
            if process not in {'admit', 'fetch'}:
                raise ValueError(f"{c['name']} requires an explicit admit or fetch role")
            if process == 'fetch':
                if setting('WORKER_ROLE') not in {'http', 'browser'}:
                    raise ValueError(f"{c['name']} requires an explicit HTTP or browser fetch lane")
                rate = setting('ORIGIN_RPS_MILLI') or ''
                if (not re.fullmatch(r'[0-9]{1,4}', rate) or not 1 <= int(rate) <= 1000
                        or setting('ORIGIN_BURST') not in {None, '2'}):
                    raise ValueError(f"{c['name']} requires the shared regional origin allocation")
        if not result.get('taskRoleArn'):
            raise ValueError('Production worker requires an S3 task role before replacing healthy tasks')
    return result


def aws(*args):
    result = subprocess.run(['aws', *args, '--output', 'json', '--no-cli-pager'],
                            capture_output=True, text=True, check=True, timeout=100)
    return json.loads(result.stdout) if result.stdout.strip() else {}


def service_state(cluster, name):
    result = aws('ecs', 'describe-services', '--cluster', cluster, '--services', name)
    services = result.get('services', [])
    if len(services) != 1 or services[0]['status'] != 'ACTIVE':
        raise ValueError('Independent service does not exist; run the approved migration first')
    return services[0]


def healthy(state, arn, *, allow_retiring=False):
    desired = state['desiredCount']
    if (state['taskDefinition'] != arn or desired <= 0
            or state['runningCount'] != desired or state['pendingCount'] != 0):
        return False
    deployments = state['deployments']
    primary = next((item for item in deployments if item['status'] == 'PRIMARY'), {})
    if (primary.get('taskDefinition') != arn
            or primary.get('rolloutState') not in {'IN_PROGRESS', 'COMPLETED'}):
        return False
    if len(deployments) == 1:
        return True
    return (allow_retiring and desired == 1 and primary.get('runningCount') == 1
            and primary.get('pendingCount') == 0
            and all(item['status'] in {'ACTIVE', 'INACTIVE'}
                    and item.get('desiredCount') == item.get('runningCount') == item.get('pendingCount') == 0
                    for item in deployments if item is not primary))


def ready_tasks(cluster, name, arn, expected, approved=False):
    # ECS stability alone does not verify the revision or container health.
    arns = aws('ecs', 'list-tasks', '--cluster', cluster, '--service-name', name)['taskArns']
    if len(arns) != expected or len(set(arns)) != expected:
        return ()
    protected = GATEWAY_SOURCE_SETTINGS if name == GATEWAY_SERVICE else SOURCE_SETTINGS
    for start in range(0, expected, 100):
        batch = arns[start:start + 100]
        result = aws('ecs', 'describe-tasks', '--cluster', cluster, '--tasks', *batch)
        tasks = result['tasks']
        if result.get('failures') or len(tasks) != len(batch):
            return ()
        if any(task['taskDefinitionArn'] != arn or task['lastStatus'] != 'RUNNING'
               or task['desiredStatus'] != 'RUNNING' or task['healthStatus'] != 'HEALTHY'
               for task in tasks):
            return ()
        if approved:
            if {task.get('taskArn') for task in tasks} != set(batch):
                return ()
            for task in tasks:
                containers = task.get('containers', [])
                if ({container['name'] for container in containers} != TARGETS[name]
                        or any(container.get('lastStatus') != 'RUNNING'
                               or container.get('healthStatus') != 'HEALTHY'
                               for container in containers)):
                    return ()
                for override in task.get('overrides', {}).get('containerOverrides', []):
                    if (override.get('command') or override.get('environmentFiles')
                            or any(item['name'] in protected
                                   for item in override.get('environment', []))):
                        raise ValueError(f'{name} has a running task with approved-source overrides')
    return tuple(sorted(arns))


def stable_service_definition(cluster, name, region):
    state = service_state(cluster, name)
    arn = state['taskDefinition']
    if (not arn.startswith(f'arn:aws:ecs:{region}:') or not healthy(state, arn)
            or state['deployments'][0].get('rolloutState') != 'COMPLETED'):
        raise ValueError(f'{name} does not have a stable deployment in {region}')
    return state, task_definition(name, arn)


def approved_service_report(cluster, name, state, definition):
    if not ready_tasks(cluster, name, state['taskDefinition'], state['desiredCount'], approved=True):
        raise ValueError(f'{name} does not have the expected healthy approved-source replicas')
    return {'service': name, 'revision': definition['revision'],
            'healthy_replicas': state['desiredCount']}


def verify_approved_service(cluster, name, region, expected, expected_fingerprint):
    state, definition = stable_service_definition(cluster, name, region)
    manifest, fingerprint = verify_source_manifest(definition['containerDefinitions'], expected,
                                                   expected_fingerprint)
    if not manifest or not manifest.startswith(f'arn:aws:secretsmanager:{region}:'):
        raise ValueError(f'{name} has no same-region approved-source manifest')
    return manifest, fingerprint, approved_service_report(cluster, name, state, definition)


def verify_approved_pool(cluster, region, expected, expected_fingerprint=None):
    results = []
    manifest = expected
    fingerprint = expected_fingerprint
    for name in sorted(CORE_SERVICES):
        manifest, fingerprint, result = verify_approved_service(cluster, name, region, manifest,
                                                                fingerprint)
        results.append(result)
    return {'region': region, 'matched_supplied_reference': bool(expected),
            'matched_supplied_fingerprint': bool(expected_fingerprint), 'services': results}


def verify_approved_rollout(cluster, region, expected_manifest, expected_fingerprint):
    if not expected_manifest or not expected_fingerprint:
        raise ValueError('Supply the reviewed approved-source manifest reference and fingerprint')
    report = verify_approved_pool(cluster, region, expected_manifest, expected_fingerprint)
    state, definition = stable_service_definition(cluster, GATEWAY_SERVICE, region)
    container, = definition['containerDefinitions']
    if container.get('environmentFiles'):
        raise ValueError('Gateway has an environment file in an approved-source task')
    environment = container.get('environment', [])
    secrets = container.get('secrets', [])
    secret_names = {entry['name'] for entry in secrets}
    required = {
        GATEWAY_FINGERPRINT: expected_fingerprint,
        GATEWAY_COMPACTION: '1',
        GATEWAY_REGION: region,
    }
    for key, value in required.items():
        configured = [entry['value'] for entry in environment if entry['name'] == key]
        if configured != [value] or key in secret_names:
            raise ValueError(f'Gateway requires exactly one matching {key} setting')
    for key in sorted(GATEWAY_DEPENDENCIES):
        sources = [entry['value'] for entry in environment if entry['name'] == key]
        sources.extend(entry['valueFrom'] for entry in secrets if entry['name'] == key)
        if len(sources) != 1 or not sources[0].strip():
            raise ValueError(f'Gateway requires exactly one configured {key} source')
    report['services'].append(approved_service_report(cluster, GATEWAY_SERVICE, state, definition))
    return report


def task_definition(name, arn):
    definition = aws('ecs', 'describe-task-definition', '--task-definition', arn)['taskDefinition']
    containers = definition['containerDefinitions']
    if (definition['family'] != name or definition['taskDefinitionArn'] != arn
            or {container['name'] for container in containers} != TARGETS[name]):
        raise ValueError(f'{name} does not have the expected task definition')
    return definition


def verify_general_core_peer(cluster, name):
    peer, = CORE_SERVICES - {name}
    state = service_state(cluster, peer)
    definition = task_definition(peer, state['taskDefinition'])
    manifest, _ = verify_source_manifest(definition['containerDefinitions'], None)
    if manifest is not None:
        raise ValueError(f'{name} and {peer} must use the same approved-source mode')


def smoke_ok():
    url = os.environ.get('SMOKE_URL')
    if not url:
        return True
    if not url.startswith('https://'):
        raise ValueError('Public smoke checks must verify HTTPS')
    request = urllib.request.Request(url, headers={'Cache-Control': 'no-cache',
                                                  'User-Agent': 'crawl4rs-deployment-health/1.0'})
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            return response.status == 200
    except (OSError, TimeoutError):
        return False


def main():
    cluster, name, image = (os.environ[k] for k in ['ECS_CLUSTER', 'ECS_SERVICE', 'IMAGE'])
    if name not in TARGETS:
        raise ValueError('Application workflows cannot deploy data or the legacy service')
    region = os.environ['AWS_REGION']
    os.environ['AWS_DEFAULT_REGION'] = region
    table = os.environ.get('LOCK_TABLE', 'crawl4rs-deploy-lock')
    key = json.dumps({'pk': {'S': 'ecs:' + name}})
    owner = os.environ.get('GITHUB_REPOSITORY', 'local') + ':' + str(uuid.uuid4())
    acquired = False
    deadline = time.monotonic() + 1200
    def lease():
        now = int(time.time())
        aws('dynamodb', 'put-item', '--table-name', table,
            '--item', json.dumps({'pk': {'S': 'ecs:' + name}, 'owner': {'S': owner},
                                  'expires': {'N': str(now + 180)}}),
            '--condition-expression', 'attribute_not_exists(pk) OR expires < :now OR #owner = :owner',
            '--expression-attribute-names', '{"#owner":"owner"}',
            '--expression-attribute-values', json.dumps({':now': {'N': str(now)}, ':owner': {'S': owner}}))
    try:
        while time.monotonic() < deadline:
            try:
                lease()
                acquired = True
                break
            except subprocess.CalledProcessError as error:
                if 'ConditionalCheckFailed' not in error.stderr:
                    raise
                print('Waiting for deployment of', name, flush=True)
                time.sleep(5)
        if not acquired:
            raise TimeoutError('Service deployment lock')
        state = service_state(cluster, name)
        if state['desiredCount'] != 1:
            raise ValueError('Service is paused for maintenance; refusing to update it')
        current = aws('ecs', 'describe-task-definition', '--task-definition', state['taskDefinition'])['taskDefinition']
        storage = {key: os.environ.get(env) for key, env in [
            ('bucket', 'S3_BUCKET'), ('region', 'S3_REGION'), ('task_role_arn', 'S3_TASK_ROLE_ARN')]}
        if not any(storage.values()):
            storage = None
        expected_manifest = os.environ.get('APPROVED_SOURCE_MANIFEST_REF')
        expected_fingerprint = os.environ.get('APPROVED_SOURCE_POLICY_FINGERPRINT')
        desired = desired_task(current, name, image, os.environ.get("IO_POLICY"), storage,
                               expected_manifest, expected_fingerprint)
        approved = name in CORE_SERVICES and any(
            secret['name'] == MANIFEST
            for container in desired['containerDefinitions'] for secret in container.get('secrets', []))
        if approved:
            if not expected_manifest or not expected_fingerprint:
                raise ValueError('Approved-source releases require the reviewed manifest reference and fingerprint')
            verify_approved_pool(cluster, region, expected_manifest, expected_fingerprint)
        elif name in CORE_SERVICES:
            verify_general_core_peer(cluster, name)
        previous = {k: v for k, v in current.items() if k not in READ_ONLY}
        allow_retiring = name in CORE_SERVICES and not approved
        if (desired == previous and healthy(state, state['taskDefinition'], allow_retiring=allow_retiring)
                and ready_tasks(cluster, name, state['taskDefinition'], state['desiredCount'], approved)
                and smoke_ok()):
            print('Unchanged image and configuration; skipped deployment:', name)
            return
        with tempfile.TemporaryDirectory(prefix='ecs-deploy-') as directory:
            path = Path(directory) / 'task.json'
            path.write_text(json.dumps(desired))
            path.chmod(0o600)
            lease()
            arn = aws('ecs', 'register-task-definition', '--cli-input-json', 'file://' + str(path))['taskDefinition']['taskDefinitionArn']
        lease()
        aws('ecs', 'update-service', '--cluster', cluster, '--service', name, '--task-definition', arn)
        started = time.monotonic()
        last_lease = started
        observed = False
        previous_tasks = ()
        confirmations = 0
        while time.monotonic() < deadline:
            if time.monotonic() - last_lease >= 30:
                lease()
                last_lease = time.monotonic()
            state = service_state(cluster, name)
            primary = next((d for d in state['deployments'] if d['status'] == 'PRIMARY'), {})
            tasks = (ready_tasks(cluster, name, arn, state['desiredCount'], approved)
                     if healthy(state, arn, allow_retiring=allow_retiring) else ())
            if tasks and smoke_ok():
                confirmations = confirmations + 1 if tasks == previous_tasks else 1
                previous_tasks = tasks
                if confirmations >= 2:
                    rollout = primary.get('rolloutState')
                    print(f'Application ready: {name} in {time.monotonic() - started:.0f}s: {arn}; ECS finalization={rollout}')
                    return
            else:
                confirmations = 0
                previous_tasks = ()
            observed = observed or primary.get('taskDefinition') == arn
            if (primary.get('taskDefinition') == arn and primary.get('rolloutState') == 'FAILED') or (observed and primary.get('taskDefinition') != arn):
                raise RuntimeError('Deployment failed or rolled back; inspect ECS events')
            time.sleep(5)
        raise TimeoutError('ECS deployment')
    finally:
        if acquired:
            aws('dynamodb', 'delete-item', '--table-name', table, '--key', key,
                '--condition-expression', '#owner = :owner',
                '--expression-attribute-names', '{"#owner":"owner"}',
                '--expression-attribute-values', json.dumps({':owner': {'S': owner}}))


if __name__ == '__main__':
    if sys.argv[1:] == ['--verify-approved-source-rollout']:
        region = os.environ['AWS_REGION']
        os.environ['AWS_DEFAULT_REGION'] = region
        try:
            report = verify_approved_rollout(os.environ['ECS_CLUSTER'], region,
                                             os.environ.get('APPROVED_SOURCE_MANIFEST_REF'),
                                             os.environ.get('APPROVED_SOURCE_POLICY_FINGERPRINT'))
        except ValueError as error:
            sys.exit(str(error))
        print(json.dumps(report))
    elif len(sys.argv) == 1:
        main()
    else:
        sys.exit('Expected no arguments or --verify-approved-source-rollout')
