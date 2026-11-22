import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('roll', Path(__file__).with_name('roll-ecs.py'))
roll = importlib.util.module_from_spec(spec)
spec.loader.exec_module(roll)
IMAGE = 'registry/web@sha256:' + 'a' * 64
FINGERPRINT = 'a' * 64

class IndependentRolloutTest(unittest.TestCase):
    def task(self):
        return {'family': 'crawl4rs-web', 'taskDefinitionArn': 'old', 'revision': 1,
                'containerDefinitions': [{'name': 'web', 'image': IMAGE,
                                          'environment': [{'name': 'KEEP', 'value': 'yes'}]}]}

    def state(self, arn='old'):
        return {'status': 'ACTIVE', 'desiredCount': 1, 'runningCount': 1,
                'pendingCount': 0, 'taskDefinition': arn,
                'deployments': [{'status': 'PRIMARY', 'taskDefinition': arn, 'rolloutState': 'COMPLETED'}]}

    def test_cannot_touch_data_or_a_monolithic_task(self):
        with self.assertRaises(ValueError):
            roll.desired_task(self.task(), 'crawl4rs-data', IMAGE)
        task = self.task()
        task['containerDefinitions'].append({'name': 'postgres', 'image': 'database'})
        with self.assertRaises(ValueError):
            roll.desired_task(task, 'crawl4rs-web', IMAGE)
        task = self.task()
        task['family'] = 'crawl4rs'
        with self.assertRaises(ValueError):
            roll.desired_task(task, 'crawl4rs-web', IMAGE)

    def test_migration_policy_is_explicit_and_scoped_to_workers(self):
        task = self.task()
        task['family'] = 'crawl4rs-worker'
        task['containerDefinitions'] = [
            {'name': name, 'image': IMAGE, 'environment': [
                {'name': 'KEEP', 'value': 'yes'}, {'name': 'OXCRAWL_IO_POLICY', 'value': 'strict'},
                {'name': 'OXCRAWL_CLUSTER_REGION', 'value': 'ap-northeast-1'},
                {'name': 'OXCRAWL_TIKV_PD', 'value': 'pd:2379'},
                {'name': 'OXCRAWL_ROLE', 'value': 'admit' if name == 'admit' else 'fetch'},
                {'name': 'OXCRAWL_WORKER_ROLE', 'value': 'http'},
                {'name': 'OXCRAWL_ORIGIN_RPS_MILLI', 'value': '500'}]}
            for name in ['admit', 'fetch-0', 'fetch-1']]
        storage = {'bucket': 'results', 'region': 'ap-northeast-1', 'task_role_arn': 'arn:aws:iam::123456789012:role/worker'}
        with self.assertRaises(ValueError):
            roll.desired_task(task, 'crawl4rs-worker', IMAGE, 'migration')
        desired = roll.desired_task(task, 'crawl4rs-worker', IMAGE, 'migration', storage)
        self.assertEqual(desired['taskRoleArn'], storage['task_role_arn'])
        for container in desired['containerDefinitions']:
            settings = {entry['name']: entry['value'] for entry in container['environment']}
            self.assertEqual(settings['KEEP'], 'yes')
            self.assertEqual(settings['OXCRAWL_IO_POLICY'], 'migration')
            self.assertEqual(settings['OXCRAWL_S3_BUCKET'], 'results')
            self.assertEqual(settings['OXCRAWL_S3_REGION'], 'ap-northeast-1')
        self.assertEqual(task['containerDefinitions'][0]['environment'][1]['value'], 'strict')
        self.assertEqual(roll.desired_task(task, 'crawl4rs-worker', IMAGE)['containerDefinitions'], task['containerDefinitions'])
        with self.assertRaises(ValueError):
            roll.desired_task(self.task(), 'crawl4rs-web', IMAGE, 'migration')
        with self.assertRaises(ValueError):
            roll.desired_task(task, 'crawl4rs-worker', IMAGE, 'auto')

    def test_strict_rollout_requires_existing_regional_configuration(self):
        task = self.task()
        task['family'] = 'crawl4rs-browser'
        container = task['containerDefinitions'][0]
        container['name'] = 'browser'
        container['environment'] = [
            {'name': 'OXCRAWL_ROLE', 'value': 'fetch'},
            {'name': 'OXCRAWL_WORKER_ROLE', 'value': 'browser'},
            {'name': 'OXCRAWL_TIKV_PD', 'value': 'pd:2379'},
            {'name': 'OXCRAWL_ORIGIN_RPS_MILLI', 'value': '500'},
            {'name': 'AWS_REGION', 'value': 'ap-northeast-1'},
            {'name': 'CRAWL4RS_PARTITIONS', 'value': '256'},
            {'name': 'OXCRAWL_IO_POLICY', 'value': 'migration'},
        ]
        storage = {'bucket': 'results', 'region': 'ap-northeast-1', 'task_role_arn': 'arn:aws:iam::123456789012:role/worker'}
        with self.assertRaisesRegex(ValueError, 'existing explicit 256-partition regional contract'):
            roll.desired_task(task, 'crawl4rs-browser', IMAGE, 'strict', storage)
        container['environment'].append({'name': 'OXCRAWL_CLUSTER_REGION', 'value': 'ap-northeast-1'})
        desired = roll.desired_task(task, 'crawl4rs-browser', IMAGE, 'strict', storage)
        env = {entry['name']: entry['value'] for entry in desired['containerDefinitions'][0]['environment']}
        self.assertEqual(env['OXCRAWL_IO_POLICY'], 'strict')
        self.assertEqual(env['OXCRAWL_CLUSTER_REGION'], 'ap-northeast-1')

    def test_core_image_rollout_preserves_the_expected_pinned_manifest(self):
        secret = 'arn:aws:secretsmanager:ap-northeast-1:123456789012:secret:manifest-abc123'
        pinned = secret + ':::' + 'a' * 32
        for service in ('crawl4rs-worker', 'crawl4rs-browser'):
            with self.subTest(service=service):
                task = {'family': service, 'containerDefinitions': [
                    {'name': name, 'image': 'previous', 'environment': [
                        {'name': 'OXCRAWL_CLUSTER_REGION', 'value': 'ap-northeast-1'},
                        {'name': roll.MANIFEST_REQUIRED, 'value': '1'},
                        {'name': roll.FINGERPRINT, 'value': FINGERPRINT},
                    ], 'secrets': [{'name': roll.MANIFEST, 'valueFrom': pinned}]}
                    for name in sorted(roll.TARGETS[service])
                ]}
                desired = roll.desired_task(task, service, IMAGE, expected_manifest=pinned)
                for current, updated in zip(task['containerDefinitions'], desired['containerDefinitions']):
                    self.assertEqual(updated['image'], IMAGE)
                    self.assertEqual(current['environment'], updated['environment'])
                    self.assertEqual(current['secrets'], updated['secrets'])

                entry = task['containerDefinitions'][0]['secrets'][0]
                for invalid in [secret, secret + '::AWSCURRENT:',
                                pinned.replace('ap-northeast-1', 'ap-southeast-1')]:
                    with self.subTest(invalid=invalid):
                        entry['valueFrom'] = invalid
                        with self.assertRaisesRegex(ValueError, 'same-region pinned'):
                            roll.desired_task(task, service, IMAGE)
                entry['valueFrom'] = secret + ':::' + 'b' * 32
                with self.assertRaisesRegex(ValueError, 'differs from'):
                    roll.desired_task(task, service, IMAGE, expected_manifest=pinned)
                if service == 'crawl4rs-worker':
                    with self.assertRaisesRegex(ValueError, 'must use the same'):
                        roll.desired_task(task, service, IMAGE)
                for container in task['containerDefinitions']:
                    del container['environment'][1:]
                    container['secrets'].clear()
                roll.desired_task(task, service, IMAGE)
                with self.assertRaisesRegex(ValueError, 'same-region pinned'):
                    roll.desired_task(task, service, IMAGE, expected_manifest=pinned)

    def test_unchanged_release_does_not_register_or_restart(self):
        calls = []
        def aws(*args):
            calls.append(args)
            if args[:2] == ('ecs', 'describe-services'):
                return {'services': [self.state()]}
            if args[:2] == ('ecs', 'describe-task-definition'):
                return {'taskDefinition': self.task()}
            if args[:2] == ('ecs', 'list-tasks'):
                return {'taskArns': ['task']}
            if args[:2] == ('ecs', 'describe-tasks'):
                return {'tasks': [{'taskDefinitionArn': 'old', 'lastStatus': 'RUNNING',
                                   'desiredStatus': 'RUNNING', 'healthStatus': 'HEALTHY'}]}
            if args[0] == 'dynamodb':
                return {}
            self.fail('Unexpected mutation: ' + repr(args))
        with patch.object(roll, 'aws', aws), patch.dict(roll.os.environ, {
                'ECS_CLUSTER': 'cluster', 'ECS_SERVICE': 'crawl4rs-web',
                'IMAGE': IMAGE, 'AWS_REGION': 'region', 'SMOKE_URL': ''}):
            roll.main()
        self.assertIn('ecs:crawl4rs-web', repr(calls))
        self.assertEqual(sum(c[1] == 'delete-item' for c in calls), 1)

    def test_new_revision_requires_repeated_healthy_http_observations(self):
        updated = []
        calls = []
        def aws(*args):
            calls.append(args)
            action = args[:2]
            if action == ('ecs', 'describe-services'):
                return {'services': [self.state('new' if updated else 'old')]}
            if action == ('ecs', 'describe-task-definition'):
                return {'taskDefinition': self.task()}
            if action == ('ecs', 'register-task-definition'):
                return {'taskDefinition': {'taskDefinitionArn': 'new'}}
            if action == ('ecs', 'update-service'):
                self.assertEqual(args[args.index('--service') + 1], 'crawl4rs-web')
                updated.append(True)
                return {}
            if action == ('ecs', 'list-tasks'):
                return {'taskArns': ['new-task']}
            if action == ('ecs', 'describe-tasks'):
                return {'tasks': [{'taskDefinitionArn': 'new', 'lastStatus': 'RUNNING',
                                   'desiredStatus': 'RUNNING', 'healthStatus': 'HEALTHY'}]}
            if args[0] == 'dynamodb': return {}
            self.fail(repr(args))
        with patch.object(roll, 'aws', aws), patch.object(roll, 'smoke_ok', side_effect=[False, True, True]) as probe, patch.object(roll.time, 'sleep') as wait, patch.dict(roll.os.environ, {
                'ECS_CLUSTER': 'cluster', 'ECS_SERVICE': 'crawl4rs-web',
                'IMAGE': IMAGE.replace('a' * 64, 'b' * 64), 'AWS_REGION': 'region'}):
            roll.main()
        self.assertEqual(probe.call_count, 3)
        self.assertEqual(wait.call_count, 2)
        self.assertEqual(len(updated), 1)

    def test_singleton_can_skip_empty_source_deployment_when_allowed(self):
        state = {
            'taskDefinition': 'new', 'desiredCount': 1, 'runningCount': 1, 'pendingCount': 0,
            'deployments': [
                {'status': 'ACTIVE', 'taskDefinition': 'old', 'desiredCount': 0,
                 'runningCount': 0, 'pendingCount': 0},
                {'status': 'PRIMARY', 'taskDefinition': 'new', 'runningCount': 1,
                 'pendingCount': 0, 'rolloutState': 'IN_PROGRESS'},
            ],
        }
        self.assertFalse(roll.healthy(state, 'new'))
        self.assertTrue(roll.healthy(state, 'new', allow_retiring=True))
        state['deployments'][0]['desiredCount'] = 1
        self.assertFalse(roll.healthy(state, 'new', allow_retiring=True))

    def test_running_old_or_unhealthy_tasks_do_not_pass_readiness(self):
        task = {'taskDefinitionArn': 'old', 'lastStatus': 'RUNNING',
                'desiredStatus': 'RUNNING', 'healthStatus': 'HEALTHY'}
        def aws(*args):
            return {'taskArns': ['task']} if args[1] == 'list-tasks' else {'tasks': [task]}
        with patch.object(roll, 'aws', aws):
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new', 1), ())
            task['taskDefinitionArn'] = 'new'
            task['healthStatus'] = 'UNHEALTHY'
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new', 1), ())
            task['healthStatus'] = 'HEALTHY'
            task['desiredStatus'] = 'STOPPED'
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new', 1), ())
            task['desiredStatus'] = 'RUNNING'
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new', 1), ('task',))

    def test_checks_every_replica_and_uses_stable_task_order(self):
        state = self.state('new')
        state.update(desiredCount=2, runningCount=2)
        self.assertTrue(roll.healthy(state, 'new'))
        healthy_task = {'taskDefinitionArn': 'new', 'lastStatus': 'RUNNING',
                        'desiredStatus': 'RUNNING', 'healthStatus': 'HEALTHY'}
        tasks = [healthy_task.copy(), healthy_task.copy()]
        with patch.object(roll, 'aws', side_effect=[
            {'taskArns': ['task-2', 'task-1']}, {'tasks': tasks},
            {'taskArns': ['task-1', 'task-2']}, {'tasks': [tasks[0], dict(tasks[1], healthStatus='UNHEALTHY')]},
        ]):
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new', 2), ('task-1', 'task-2'))
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new', 2), ())

    def test_approved_pool_verifies_both_running_services_and_rejects_drift(self):
        region = 'ap-northeast-1'
        pin = f'arn:aws:secretsmanager:{region}:123456789012:secret:manifest-abc123:::' + 'a' * 32
        definitions = {}
        services = {}
        replicas = {}
        for name in sorted(roll.CORE_SERVICES | {roll.GATEWAY_SERVICE}):
            arn = f'arn:aws:ecs:{region}:123456789012:task-definition/{name}:7'
            services[name] = self.state(arn)
            containers = sorted(roll.TARGETS[name])
            definitions[arn] = {'family': name, 'taskDefinitionArn': arn, 'revision': 7,
                                'containerDefinitions': [
                                    {'name': c, 'environment': [
                                        {'name': roll.MANIFEST_REQUIRED, 'value': '1'},
                                        {'name': roll.FINGERPRINT, 'value': FINGERPRINT},
                                        {'name': 'OXCRAWL_CLUSTER_REGION', 'value': region},
                                    ], 'secrets': [{'name': roll.MANIFEST, 'valueFrom': pin}]}
                                    for c in containers
                                ]}
            replicas[name] = {'taskArn': name, 'taskDefinitionArn': arn, 'lastStatus': 'RUNNING',
                              'desiredStatus': 'RUNNING', 'healthStatus': 'HEALTHY',
                              'containers': [{'name': c, 'lastStatus': 'RUNNING', 'healthStatus': 'HEALTHY'}
                                             for c in containers]}
        gateway = roll.GATEWAY_SERVICE
        gateway_container, = definitions[services[gateway]['taskDefinition']]['containerDefinitions']
        gateway_container['environment'] = [
            {'name': roll.GATEWAY_FINGERPRINT, 'value': FINGERPRINT},
            {'name': roll.GATEWAY_COMPACTION, 'value': '1'},
            {'name': roll.GATEWAY_REGION, 'value': region},
        ]
        dependencies = [{'name': key, 'valueFrom': f'fixture-{key}'}
                        for key in sorted(roll.GATEWAY_DEPENDENCIES)]
        gateway_container['secrets'] = dependencies.copy()

        def aws(service, action, *args):
            self.assertEqual(service, 'ecs')
            if action == 'describe-services':
                return {'services': [services[args[-1]]]}
            if action == 'describe-task-definition':
                return {'taskDefinition': definitions[args[-1]]}
            if action == 'list-tasks':
                return {'taskArns': [args[-1]]}
            if action == 'describe-tasks':
                return {'tasks': [replicas[args[-1]]]}
            self.fail(f'Unexpected AWS operation: {action}')

        worker = 'crawl4rs-worker'
        with patch.object(roll, 'aws', aws):
            audit = roll.verify_approved_pool('cluster', region, pin, FINGERPRINT)
            self.assertTrue(audit['matched_supplied_reference'])
            self.assertTrue(audit['matched_supplied_fingerprint'])
            self.assertNotIn(FINGERPRINT, repr(audit))
            self.assertEqual([row['service'] for row in audit['services']], sorted(roll.CORE_SERVICES))
            self.assertNotIn(pin, repr(audit))
            self.assertFalse(roll.verify_approved_pool('cluster', region, None)['matched_supplied_reference'])
            rollout = roll.verify_approved_rollout('cluster', region, pin, FINGERPRINT)
            self.assertEqual([row['service'] for row in rollout['services']],
                             sorted(roll.CORE_SERVICES) + [gateway])
            self.assertNotIn(FINGERPRINT, repr(rollout))
            with self.assertRaisesRegex(ValueError, 'Supply the reviewed'):
                roll.verify_approved_rollout('cluster', region, pin, None)
            for entry in gateway_container['environment']:
                value = entry['value']
                entry['value'] = 'unexpected'
                with self.assertRaisesRegex(ValueError, entry['name']):
                    roll.verify_approved_rollout('cluster', region, pin, FINGERPRINT)
                entry['value'] = value
            gateway_container['secrets'].append({'name': roll.GATEWAY_COMPACTION, 'valueFrom': 'duplicate'})
            with self.assertRaisesRegex(ValueError, roll.GATEWAY_COMPACTION):
                roll.verify_approved_rollout('cluster', region, pin, FINGERPRINT)
            gateway_container['secrets'] = dependencies[1:]
            with self.assertRaisesRegex(ValueError, dependencies[0]['name']):
                roll.verify_approved_rollout('cluster', region, pin, FINGERPRINT)
            gateway_container['secrets'] = dependencies
            replicas[gateway]['overrides'] = {'containerOverrides': [{'name': 'gateway', 'environment': [
                {'name': roll.GATEWAY_COMPACTION, 'value': '0'},
            ]}]}
            with self.assertRaisesRegex(ValueError, 'approved-source overrides'):
                roll.verify_approved_rollout('cluster', region, pin, FINGERPRINT)
            del replicas[gateway]['overrides']
            replicas[gateway]['containers'][0]['healthStatus'] = 'UNHEALTHY'
            with self.assertRaisesRegex(ValueError, 'healthy approved-source replicas'):
                roll.verify_approved_rollout('cluster', region, pin, FINGERPRINT)
            replicas[gateway]['containers'][0]['healthStatus'] = 'HEALTHY'

            override = {'containerOverrides': [{'name': 'admit', 'environment': [
                {'name': roll.MANIFEST_REQUIRED, 'value': '0'},
            ]}]}
            replicas[worker]['overrides'] = override
            with self.assertRaisesRegex(ValueError, 'approved-source overrides'):
                roll.verify_approved_pool('cluster', region, pin)
            del replicas[worker]['overrides']

            container = definitions[services[worker]['taskDefinition']]['containerDefinitions'][0]
            container['environmentFiles'] = [{'type': 's3', 'value': 'arn:aws:s3:::config/env'}]
            with self.assertRaisesRegex(ValueError, 'environment file'):
                roll.verify_approved_pool('cluster', region, pin)
            del container['environmentFiles']

            replicas[worker]['containers'][0]['healthStatus'] = 'UNHEALTHY'
            with self.assertRaisesRegex(ValueError, 'healthy approved-source replicas'):
                roll.verify_approved_pool('cluster', region, pin)
            replicas[worker]['containers'][0]['healthStatus'] = 'HEALTHY'

            fingerprint = next(entry for entry in container['environment'] if entry['name'] == roll.FINGERPRINT)
            fingerprint['value'] = 'b' * 64
            with self.assertRaisesRegex(ValueError, 'differs from the approved-source release fingerprint'):
                roll.verify_approved_pool('cluster', region, None)
            fingerprint['value'] = FINGERPRINT
            container['environment'].remove(fingerprint)
            with self.assertRaisesRegex(ValueError, 'requires one approved-source fingerprint'):
                roll.verify_approved_pool('cluster', region, pin, FINGERPRINT)
            container['environment'].append(fingerprint)
            container['secrets'][0]['valueFrom'] = pin[:-1] + 'b'
            with self.assertRaisesRegex(ValueError, 'differs from'):
                roll.verify_approved_pool('cluster', region, None)

    def test_approved_image_release_checks_pool_before_registering(self):
        name = 'crawl4rs-browser'
        region = 'ap-northeast-1'
        pin = f'arn:aws:secretsmanager:{region}:123456789012:secret:manifest-abc123:::' + 'a' * 32
        task = {'family': name, 'containerDefinitions': [
            {'name': 'browser', 'environment': [
                {'name': roll.MANIFEST_REQUIRED, 'value': '1'},
                {'name': roll.FINGERPRINT, 'value': FINGERPRINT},
                {'name': 'OXCRAWL_CLUSTER_REGION', 'value': region},
            ], 'secrets': [{'name': roll.MANIFEST, 'valueFrom': pin}]}
        ]}

        def aws(*args):
            if args[:2] == ('ecs', 'describe-task-definition'):
                return {'taskDefinition': task}
            if args[0] == 'dynamodb':
                return {}
            self.fail(f'Unexpected AWS operation: {args[:2]}')

        with patch.dict(roll.os.environ, {
                'ECS_CLUSTER': 'cluster', 'ECS_SERVICE': name, 'IMAGE': IMAGE,
                'AWS_REGION': region, 'APPROVED_SOURCE_MANIFEST_REF': pin,
                'APPROVED_SOURCE_POLICY_FINGERPRINT': FINGERPRINT}, clear=True), \
                patch.object(roll, 'aws', aws), \
                patch.object(roll, 'service_state', return_value=self.state()), \
                patch.object(roll, 'verify_approved_pool', side_effect=ValueError('pool drift')) as verify:
            with patch.dict(roll.os.environ, {'APPROVED_SOURCE_POLICY_FINGERPRINT': ''}):
                with self.assertRaisesRegex(ValueError, 'require the reviewed manifest reference and fingerprint'):
                    roll.main()
            verify.assert_not_called()
            with self.assertRaisesRegex(ValueError, 'pool drift'):
                roll.main()
            verify.assert_called_once_with('cluster', region, pin, FINGERPRINT)

    def test_core_release_without_reference_rejects_an_approved_peer(self):
        region = 'ap-northeast-1'
        pin = f'arn:aws:secretsmanager:{region}:123456789012:secret:manifest-abc123:::' + 'a' * 32
        for name in sorted(roll.CORE_SERVICES):
            with self.subTest(service=name):
                peer, = roll.CORE_SERVICES - {name}
                definitions = {
                    service: {
                        'family': service,
                        'taskDefinitionArn': service,
                        'containerDefinitions': [{'name': c, 'image': IMAGE}
                                                 for c in sorted(roll.TARGETS[service])],
                    }
                    for service in (name, peer)
                }
                peer_containers = definitions[peer]['containerDefinitions']
                for container in peer_containers:
                    container['environment'] = [
                        {'name': roll.MANIFEST_REQUIRED, 'value': '1'},
                        {'name': roll.FINGERPRINT, 'value': FINGERPRINT},
                        {'name': 'OXCRAWL_CLUSTER_REGION', 'value': region},
                    ]
                    container['secrets'] = [{'name': roll.MANIFEST, 'valueFrom': pin}]

                checked = []

                def aws(*args):
                    if args[:2] == ('ecs', 'describe-task-definition'):
                        checked.append(args[-1])
                        return {'taskDefinition': definitions[args[-1]]}
                    if args[0] == 'dynamodb':
                        return {}
                    self.fail(f'Unexpected AWS operation: {args[:2]}')

                with patch.dict(roll.os.environ, {
                        'ECS_CLUSTER': 'cluster', 'ECS_SERVICE': name, 'IMAGE': IMAGE,
                        'AWS_REGION': region}, clear=True), \
                        patch.object(roll, 'aws', aws), \
                        patch.object(roll, 'service_state', side_effect=lambda _, service: self.state(service)):
                    with self.assertRaisesRegex(ValueError, 'must use the same approved-source mode'):
                        roll.main()
                    self.assertEqual(checked, [name, peer])
                    for container in peer_containers:
                        del container['environment']
                        del container['secrets']
                    roll.verify_general_core_peer('cluster', name)

    def test_image_change_preserves_runtime_configuration(self):
        result = roll.desired_task(self.task(), 'crawl4rs-web', IMAGE.replace('a' * 64, 'b' * 64))
        self.assertNotIn('revision', result)
        self.assertEqual(result['containerDefinitions'][0]['environment'], self.task()['containerDefinitions'][0]['environment'])
        with self.assertRaises(ValueError):
            roll.desired_task(self.task(), 'crawl4rs-web', 'registry/web:latest')

if __name__ == '__main__':
    unittest.main()
