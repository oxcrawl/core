from copy import deepcopy
import unittest
from topology import GROUPS, render
from migrate import policy_for_split, stopped
from unittest.mock import patch

class TopologyTest(unittest.TestCase):
    def task(self):
        containers = []
        for group, names in GROUPS.items():
            for name in names:
                containers.append({'name': name, 'image': 'registry/' + name + '@sha256:' + 'a' * 64,
                                   'dependsOn': [{'containerName': 'postgres', 'condition': 'HEALTHY'}],
                                   'secrets': [{'name': 'PASSWORD', 'valueFrom': 'secret-reference'}],
                                   'mountPoints': [{'sourceVolume': name, 'containerPath': '/data'}],
                                   'linuxParameters': {'capabilities': {'add': ['IPC_LOCK']}}})
        return {'family': 'crawl4rs', 'networkMode': 'host', 'containerDefinitions': containers,
                'taskDefinitionArn': 'old', 'executionRoleArn': 'execution-role',
                'volumes': [{'name': c['name'], 'host': {'sourcePath': '/state/' + c['name']}}
                            for c in containers]}

    def test_preserves_state_secrets_capabilities_and_unique_ownership(self):
        original = self.task()
        saved = deepcopy(original)
        result = render(original, 'i-123abc')
        self.assertEqual(original, saved)
        all_names = []
        for group, task in result.items():
            self.assertEqual(task['executionRoleArn'], 'execution-role')
            self.assertNotIn('taskDefinitionArn', task)
            self.assertEqual(task['placementConstraints'][0]['expression'], 'ec2InstanceId == i-123abc')
            names = {c['name'] for c in task['containerDefinitions']}
            self.assertEqual(names, GROUPS[group])
            self.assertEqual({v['name'] for v in task['volumes']}, names)
            for c in task['containerDefinitions']:
                self.assertEqual(c['secrets'][0]['valueFrom'], 'secret-reference')
                self.assertEqual(c['linuxParameters']['capabilities']['add'], ['IPC_LOCK'])
                self.assertTrue(all(d['containerName'] in names for d in c['dependsOn']))
                all_names.append(c['name'])
        self.assertEqual(len(all_names), len(set(all_names)))

    def test_refuses_unknown_topology_and_mutable_images(self):
        task = self.task()
        task['containerDefinitions'].append({'name': 'unknown'})
        with self.assertRaises(ValueError): render(task, 'i-123abc')
        with self.assertRaises(ValueError): render(self.task(), 'i-123abc', {'worker': 'image:latest'})
        with self.assertRaises(ValueError): render(self.task(), 'i-123abc', {'data': 'image@sha256:' + 'a' * 64})

    def test_zero_service_count_does_not_mean_a_writer_has_stopped(self):
        state = {'status': 'ACTIVE', 'runningCount': 0, 'pendingCount': 0}
        last_status = ['STOPPING']
        def aws(*args):
            if args[1] == 'describe-services': return {'services': [state]}
            if args[1] == 'list-tasks': return {'taskArns': []}
            if args[1] == 'describe-tasks': return {'tasks': [{'lastStatus': last_status[0]}]}
            self.fail(repr(args))
        with patch('migrate.aws', aws):
            self.assertFalse(stopped('cluster', 'service', ['original-writer']))
            last_status[0] = 'STOPPED'
            self.assertTrue(stopped('cluster', 'service', ['original-writer']))

    def test_ci_cannot_update_data_or_legacy_service(self):
        arn = 'arn:aws:ecs:region:account:service/cluster/crawl4rs'
        policy = {'Statement': [{'Sid': 'EcsReadRegister', 'Action': ['ecs:DescribeServices']}, {'Sid': 'EcsUpdate', 'Resource': arn, 'Action': 'ecs:UpdateService'}]}
        result = policy_for_split(policy, arn)
        resources = result['Statement'][1]['Resource']
        self.assertEqual(len(resources), 4)
        self.assertNotIn(arn, resources)
        self.assertFalse(any(r.endswith('-data') for r in resources))
        self.assertEqual(policy['Statement'][1]['Resource'], arn)

if __name__ == '__main__': unittest.main()
