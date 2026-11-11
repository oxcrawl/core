import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('roll', Path(__file__).with_name('roll-ecs.py'))
roll = importlib.util.module_from_spec(spec)
spec.loader.exec_module(roll)
IMAGE = 'registry/web@sha256:' + 'a' * 64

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
                {'name': 'KEEP', 'value': 'yes'}, {'name': 'OXCRAWL_IO_POLICY', 'value': 'strict'}]}
            for name in ['admit', 'fetch-0', 'fetch-1']]
        storage = {'bucket': 'results', 'region': 'ap-northeast-1', 'task_role_arn': 'arn:aws:iam::123456789012:role/worker'}
        with self.assertRaises(ValueError):
            roll.desired_task(task, 'crawl4rs-worker', IMAGE, 'migration')
        desired = roll.desired_task(task, 'crawl4rs-worker', IMAGE, 'migration', storage)
        self.assertEqual(desired['taskRoleArn'], storage['task_role_arn'])
        for container in desired['containerDefinitions']:
            self.assertEqual(container['environment'], [
                {'name': 'KEEP', 'value': 'yes'}, {'name': 'OXCRAWL_IO_POLICY', 'value': 'migration'},
                {'name': 'OXCRAWL_S3_BUCKET', 'value': 'results'}, {'name': 'OXCRAWL_S3_REGION', 'value': 'ap-northeast-1'}])
        self.assertEqual(task['containerDefinitions'][0]['environment'][1]['value'], 'strict')
        self.assertEqual(roll.desired_task(task, 'crawl4rs-worker', IMAGE)['containerDefinitions'], task['containerDefinitions'])
        with self.assertRaises(ValueError):
            roll.desired_task(self.task(), 'crawl4rs-web', IMAGE, 'migration')
        with self.assertRaises(ValueError):
            roll.desired_task(task, 'crawl4rs-worker', IMAGE, 'auto')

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

    def test_running_old_or_unhealthy_tasks_do_not_pass_readiness(self):
        task = {'taskDefinitionArn': 'old', 'lastStatus': 'RUNNING',
                'desiredStatus': 'RUNNING', 'healthStatus': 'HEALTHY'}
        def aws(*args):
            return {'taskArns': ['task']} if args[1] == 'list-tasks' else {'tasks': [task]}
        with patch.object(roll, 'aws', aws):
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new'), ())
            task['taskDefinitionArn'] = 'new'
            task['healthStatus'] = 'UNHEALTHY'
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new'), ())
            task['healthStatus'] = 'HEALTHY'
            task['desiredStatus'] = 'STOPPED'
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new'), ())
            task['desiredStatus'] = 'RUNNING'
            self.assertEqual(roll.ready_tasks('cluster', 'service', 'new'), ('task',))

    def test_image_change_preserves_runtime_configuration(self):
        result = roll.desired_task(self.task(), 'crawl4rs-web', IMAGE.replace('a' * 64, 'b' * 64))
        self.assertNotIn('revision', result)
        self.assertEqual(result['containerDefinitions'][0]['environment'], self.task()['containerDefinitions'][0]['environment'])
        with self.assertRaises(ValueError):
            roll.desired_task(self.task(), 'crawl4rs-web', 'registry/web:latest')

if __name__ == '__main__':
    unittest.main()
