#!/usr/bin/env python3
"""Deploy exactly one independent ECS service, with semantic no-op detection."""
import copy
import json
import os
from pathlib import Path
import re
import subprocess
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


def desired_task(task, service, image, io_policy=None, storage=None):
    if service not in TARGETS or task['family'] != service:
        raise ValueError('Refusing to deploy a legacy or unexpected task family')
    names = {c['name'] for c in task['containerDefinitions']}
    if names != TARGETS[service]:
        raise ValueError('Unexpected container set; deployment would cross service boundaries')
    if not re.fullmatch(r'[^\s]+@sha256:[0-9a-f]{64}', image):
        raise ValueError('IMAGE must be pinned by digest')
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
            if not any(configured.get(key) or key in secret_names for key in ['OXCRAWL_S3_BUCKET', 'CRAWL4RS_S3_BUCKET']):
                raise ValueError('Production worker requires regional S3 before replacing healthy tasks')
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


def healthy(state, arn):
    return (state['taskDefinition'] == arn and state['desiredCount'] == state['runningCount'] == 1
            and state['pendingCount'] == 0 and len(state['deployments']) == 1
            and state['deployments'][0].get('rolloutState') in {'IN_PROGRESS', 'COMPLETED'})



def ready_tasks(cluster, name, arn):
    # AWS services-stable checks counts and deployment cardinality. Additionally
    # require the correct revision and ECS container health, not only RUNNING.
    arns = aws('ecs', 'list-tasks', '--cluster', cluster, '--service-name', name)['taskArns']
    if len(arns) != 1:
        return ()
    tasks = aws('ecs', 'describe-tasks', '--cluster', cluster, '--tasks', *arns)['tasks']
    if len(tasks) != 1:
        return ()
    task = tasks[0]
    if (task['taskDefinitionArn'] != arn or task['lastStatus'] != 'RUNNING'
            or task['desiredStatus'] != 'RUNNING' or task['healthStatus'] != 'HEALTHY'):
        return ()
    return tuple(arns)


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
        desired = desired_task(current, name, image, os.environ.get("IO_POLICY"), storage)
        previous = {k: v for k, v in current.items() if k not in READ_ONLY}
        if (desired == previous and healthy(state, state['taskDefinition'])
                and ready_tasks(cluster, name, state['taskDefinition']) and smoke_ok()):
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
            tasks = ready_tasks(cluster, name, arn) if healthy(state, arn) else ()
            if tasks and smoke_ok():
                confirmations = confirmations + 1 if tasks == previous_tasks else 1
                previous_tasks = tasks
                if confirmations >= 2:
                    rollout = state['deployments'][0].get('rolloutState')
                    print(f'Application ready: {name} in {time.monotonic() - started:.0f}s: {arn}; ECS finalization={rollout}')
                    return
            else:
                confirmations = 0
                previous_tasks = ()
            primary = next((d for d in state['deployments'] if d['status'] == 'PRIMARY'), {})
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
    main()
