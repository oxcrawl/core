#!/usr/bin/env python3
"""Plan, back up, migrate and roll back the single-host ECS service split.

Planning and verification are read-only. backup/apply/rollback are explicit
operator actions; never run them before approval of the generated plan.
"""
import argparse
import json
from pathlib import Path
import subprocess
import time
import uuid
from topology import GROUPS, render


def aws(*args):
    result = subprocess.run(['aws', *args, '--output', 'json', '--no-cli-pager'],
                            capture_output=True, text=True, check=True)
    return json.loads(result.stdout) if result.stdout.strip() else {}


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n')
    path.chmod(0o600)


def wait_until(check, description, seconds=600):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        print('Waiting:', description, flush=True)
        time.sleep(5)
    raise TimeoutError(description)


def service(cluster, name):
    result = aws('ecs', 'describe-services', '--cluster', cluster, '--services', name)
    services = result.get('services', [])
    return services[0] if services and services[0]['status'] == 'ACTIVE' else None


def stopped(cluster, name, known=()):
    current = service(cluster, name)
    arns = set(known)
    for status in ['RUNNING', 'STOPPED']:
        arns.update(aws('ecs', 'list-tasks', '--cluster', cluster,
                        '--service-name', name, '--desired-status', status)['taskArns'])
    tasks = []
    arns = list(arns)
    for start in range(0, len(arns), 100):
        tasks.extend(aws('ecs', 'describe-tasks', '--cluster', cluster,
                         '--tasks', *arns[start:start + 100])['tasks'])
    return (current['runningCount'] == current['pendingCount'] == 0
            and all(t['lastStatus'] == 'STOPPED' for t in tasks))


def stop_service(cluster, name):
    known = aws('ecs', 'list-tasks', '--cluster', cluster,
                '--service-name', name)['taskArns']
    aws('ecs', 'update-service', '--cluster', cluster, '--service', name, '--desired-count', '0')
    wait_until(lambda: stopped(cluster, name, known), name + ' containers fully stopped')


def stable(cluster, name, expected=None):
    current = service(cluster, name)
    steady = (current and current['runningCount'] == current['desiredCount'] == 1
              and current['pendingCount'] == 0 and len(current['deployments']) == 1
              and current['deployments'][0].get('rolloutState') == 'COMPLETED'
              and (expected is None or current['taskDefinition'] == expected))
    if not steady:
        return False
    arns = aws('ecs', 'list-tasks', '--cluster', cluster, '--service-name', name)['taskArns']
    if len(arns) != 1:
        return False
    tasks = aws('ecs', 'describe-tasks', '--cluster', cluster, '--tasks', *arns)['tasks']
    return len(tasks) == 1 and tasks[0]['lastStatus'] == 'RUNNING' and tasks[0]['healthStatus'] == 'HEALTHY'


def policy_for_split(policy, service_arn, instance_id=None):
    policy = json.loads(json.dumps(policy))
    readers = [s for s in policy['Statement'] if s.get('Sid') == 'EcsReadRegister']
    if len(readers) != 1:
        raise ValueError('Unexpected CI read policy')
    for action in ['ecs:ListTasks', 'ecs:DescribeTasks']:
        if action not in readers[0]['Action']:
            readers[0]['Action'].append(action)
    old = service_arn.rsplit('/', 1)[0] + '/'
    statements = [s for s in policy['Statement'] if s.get('Sid') == 'EcsUpdate']
    if len(statements) != 1 or statements[0]['Resource'] != service_arn:
        raise ValueError('Unexpected CI UpdateService policy; review before changing')
    statements[0]['Resource'] = [old + 'crawl4rs-' + group for group in GROUPS if group != 'data']
    if instance_id:
        parts = service_arn.split(':')
        region, account = parts[3:5]
        policy['Statement'] = [s for s in policy['Statement'] if s.get('Sid') not in {'PublishWebAssets', 'ReadWebPublication'}]
        policy['Statement'].extend([
            {'Sid': 'PublishWebAssets', 'Effect': 'Allow', 'Action': 'ssm:SendCommand',
             'Resource': [f'arn:aws:ssm:{region}:{account}:document/crawl4rs-publish-web-assets',
                          f'arn:aws:ec2:{region}:{account}:instance/{instance_id}']},
            {'Sid': 'ReadWebPublication', 'Effect': 'Allow', 'Action': 'ssm:GetCommandInvocation',
             'Resource': '*', 'Condition': {'StringEquals': {'aws:RequestedRegion': region}}},
        ])
    return policy


def lock(plan, owner):
    # Exclude both old global-lock workflows and new independent workflows.
    keys = ['ecs'] + ['ecs:crawl4rs-' + g for g in GROUPS if g != 'data']
    acquired = []
    now = int(time.time())
    try:
        for key in keys:
            aws('dynamodb', 'put-item', '--table-name', 'crawl4rs-deploy-lock',
                '--item', json.dumps({'pk': {'S': key}, 'owner': {'S': owner},
                                      'expires': {'N': str(now + 7200)}}),
                '--condition-expression', 'attribute_not_exists(pk) OR expires < :now',
                '--expression-attribute-values', json.dumps({':now': {'N': str(now)}}))
            acquired.append(key)
    except Exception:
        unlock(owner, acquired)
        raise
    return acquired


def unlock(owner, keys):
    for key in reversed(keys):
        aws('dynamodb', 'delete-item', '--table-name', 'crawl4rs-deploy-lock',
            '--key', json.dumps({'pk': {'S': key}}), '--condition-expression', '#owner = :owner',
            '--expression-attribute-names', '{"#owner":"owner"}',
            '--expression-attribute-values', json.dumps({':owner': {'S': owner}}))


def plan(args):
    directory = args.directory
    directory.mkdir(parents=True, exist_ok=False)
    current = service(args.cluster, 'crawl4rs')
    if not current or not stable(args.cluster, 'crawl4rs'):
        raise ValueError('Original service must be stable before planning')
    tasks = aws('ecs', 'list-tasks', '--cluster', args.cluster, '--service-name', 'crawl4rs')['taskArns']
    running = aws('ecs', 'describe-tasks', '--cluster', args.cluster, '--tasks', *tasks)['tasks']
    if len(running) != 1:
        raise ValueError('Expected exactly one original task')
    host = aws('ecs', 'describe-container-instances', '--cluster', args.cluster,
               '--container-instances', running[0]['containerInstanceArn'])['containerInstances'][0]
    instance = host['ec2InstanceId']
    task = aws('ecs', 'describe-task-definition', '--task-definition', current['taskDefinition'])['taskDefinition']
    role = aws('iam', 'get-role-policy', '--role-name', 'crawl4rs-gha-deploy', '--policy-name', 'deploy')['PolicyDocument']
    images = json.loads(args.images.read_text()) if args.images else {}
    for group, definition in render(task, instance, images).items():
        save(directory / (group + '.json'), definition)
    save(directory / 'original-service.json', current)
    save(directory / 'original-task.json', task)
    save(directory / 'original-policy.json', role)
    save(directory / 'split-policy.json', policy_for_split(role, current['serviceArn'], instance))
    metadata = {'cluster': args.cluster, 'instance': instance,
                'originalTask': current['taskDefinition'], 'originalDesiredCount': current['desiredCount']}
    save(directory / 'plan.json', metadata)
    print(json.dumps(metadata, indent=2))
    print('Plan only: no service, data or IAM changes were made.')


def backup(directory, metadata):
    # Snapshot all instance EBS volumes together before changing service ownership.
    # Running snapshots are crash-consistent; database WAL recovery may be required.
    result = aws('ec2', 'create-snapshots', '--instance-specification',
                 json.dumps({'InstanceId': metadata['instance'], 'ExcludeBootVolume': False}),
                 '--description', 'crawl4rs before independent ECS services')
    snapshots = [s['SnapshotId'] for s in result['Snapshots']]
    save(directory / 'snapshots.json', result)
    aws('ec2', 'wait', 'snapshot-completed', '--snapshot-ids', *snapshots)
    save(directory / 'backup-complete.json', {'snapshots': snapshots})


def apply(directory, metadata):
    if not (directory / 'backup-complete.json').exists():
        raise ValueError('Run backup and wait for completed snapshots first')
    snapshots = json.loads((directory / 'backup-complete.json').read_text())['snapshots']
    states = aws('ec2', 'describe-snapshots', '--snapshot-ids', *snapshots)['Snapshots']
    if not states or any(s['State'] != 'completed' for s in states):
        raise ValueError('Backup snapshots are not completed')
    for group in GROUPS:
        if group != 'data':
            definition = json.loads((directory / (group + '.json')).read_text())
            if not all(c.get('healthCheck') for c in definition['containerDefinitions'] if c.get('essential', True)):
                raise ValueError('Prepare readiness-capable application images before apply: ' + group)
    cluster = metadata['cluster']
    current = service(cluster, 'crawl4rs')
    if current['taskDefinition'] != metadata['originalTask'] or not stable(cluster, 'crawl4rs'):
        raise ValueError('Production changed since planning; regenerate the plan')
    if any(service(cluster, 'crawl4rs-' + g) for g in GROUPS):
        raise ValueError('Target services already exist; inspect state and use rollback')
    owner = 'service-split-' + uuid.uuid4().hex
    keys = lock(metadata, owner)
    try:
        # Recheck after obtaining the legacy deployment lock.
        if service(cluster, 'crawl4rs')['taskDefinition'] != metadata['originalTask']:
            raise ValueError('A release raced with migration; regenerate the plan')
        for group in GROUPS:
            registered = aws('ecs', 'register-task-definition', '--cli-input-json',
                             'file://' + str(directory / (group + '.json')))
            arn = registered['taskDefinition']['taskDefinitionArn']
            config = {'cluster': cluster, 'serviceName': 'crawl4rs-' + group,
                      'taskDefinition': arn, 'desiredCount': 0, 'launchType': 'EC2',
                      'deploymentConfiguration': {'minimumHealthyPercent': 0, 'maximumPercent': 100,
                                                  'deploymentCircuitBreaker': {'enable': True, 'rollback': True}},
                      'placementConstraints': [{'type': 'memberOf', 'expression': 'ec2InstanceId == ' + metadata['instance']}]}
            aws('ecs', 'create-service', '--cli-input-json', json.dumps(config))
        # Freeze legacy tags before allowing independent deployments.
        aws('iam', 'put-role-policy', '--role-name', 'crawl4rs-gha-deploy', '--policy-name', 'deploy',
            '--policy-document', 'file://' + str(directory / 'split-policy.json'))
        stop_service(cluster, 'crawl4rs')
        aws('ecs', 'update-service', '--cluster', cluster, '--service', 'crawl4rs-data', '--desired-count', '1')
        wait_until(lambda: stable(cluster, 'crawl4rs-data'), 'data service healthy and stable')
        for group in GROUPS:
            if group != 'data':
                aws('ecs', 'update-service', '--cluster', cluster, '--service', 'crawl4rs-' + group, '--desired-count', '1')
        for group in GROUPS:
            if group != 'data':
                wait_until(lambda: stable(cluster, 'crawl4rs-' + group), group + ' healthy and stable')
        save(directory / 'applied.json', {'complete': True})
    finally:
        unlock(owner, keys)
    print('Split complete. Run origin and application readiness checks before closing maintenance.')


def rollback(directory, metadata):
    cluster = metadata['cluster']
    owner = 'split-rollback-' + uuid.uuid4().hex
    keys = lock(metadata, owner)
    try:
        # Revoke split deploy permissions before stopping any split task, so no
        # concurrent new workflow can resurrect a writer during rollback.
        aws('iam', 'put-role-policy', '--role-name', 'crawl4rs-gha-deploy', '--policy-name', 'deploy',
            '--policy-document', 'file://' + str(directory / 'original-policy.json'))
        for group in reversed(GROUPS):
            name = 'crawl4rs-' + group
            if service(cluster, name):
                stop_service(cluster, name)
        aws('ecs', 'update-service', '--cluster', cluster, '--service', 'crawl4rs',
            '--task-definition', metadata['originalTask'], '--desired-count', str(metadata['originalDesiredCount']))
        wait_until(lambda: stable(cluster, 'crawl4rs', metadata['originalTask']), 'original service restored')
    finally:
        unlock(owner, keys)
    print('Original task and CI policy restored. Database volumes were not restored or overwritten.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['plan', 'images', 'backup', 'apply', 'rollback'])
    parser.add_argument('--directory', type=Path, required=True)
    parser.add_argument('--cluster', default='crawl4rs')
    parser.add_argument('--images', type=Path, help='Optional digest-pinned application image map; images must contain curl')
    args = parser.parse_args()
    args.directory = args.directory.resolve()
    if args.action == 'plan':
        plan(args)
    else:
        metadata = json.loads((args.directory / 'plan.json').read_text())
        if args.action == 'images':
            if args.images is None:
                parser.error('images action requires --images')
            original = json.loads((args.directory / 'original-task.json').read_text())
            for group, definition in render(original, metadata['instance'], json.loads(args.images.read_text())).items():
                save(args.directory / (group + '.json'), definition)
        else:
            {'backup': backup, 'apply': apply, 'rollback': rollback}[args.action](args.directory, metadata)
