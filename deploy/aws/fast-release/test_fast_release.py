import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from host_release import ACTIVATION_TIMEOUT, PREPARE_TIMEOUT, HostRelease
from release_manifest import NATIVE_BUCKET, REGISTRY, encode, parse

BASE = '0' * 64
RELEASE = 'a' * 64


def artifact(repo, digit):
    return {'commit': digit * 40, 'artifact': f'{REGISTRY}/{repo}@sha256:{digit * 64}'}


class HostReleaseTest(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.events = []
        self.now = 10000
        self.bad_switch = None
        self.host = HostRelease(Path(self.directory.name), self.hook, clock=lambda: self.now)
        self.old = {'browser': {'slot': 'blue', 'artifact': artifact('crawl4rs-browser', '1')},
                    'worker': {'slot': 'blue', 'artifact': artifact('crawl4rs', '1')}}
        self.new = {'browser': artifact('crawl4rs-browser', '2'),
                    'worker': artifact('crawl4rs', '2')}
        self.host.save({'active': self.old, 'pending': None, 'last_release': BASE})

    def state(self):
        return json.loads(self.host.path.read_text())

    def hook(self, name, operation, candidate):
        event = (name, operation, candidate['slot'])
        self.events.append(event)
        if event == self.bad_switch:
            raise RuntimeError('candidate fault after changing the route')

    def test_recovery_restores_native_active_slot_only_when_no_release_is_pending(self):
        state = self.state()
        active = state['active']['worker']
        active['artifact'] = {
            'commit': '1' * 40,
            'artifact': f"s3://{NATIVE_BUCKET}/core/{'1' * 40}/{'2' * 64}",
            'version_id': 'release-A',
        }
        self.host.save(state)
        self.host.perform('recover')
        self.assertEqual(self.events, [('worker', 'ensure', 'blue')])
        self.host.perform('prepare', RELEASE, BASE, self.new)
        self.host.perform('activate', RELEASE)
        before = list(self.events)
        self.host.perform('recover')
        self.assertEqual(self.events, before)

    def test_confirmed_gateway_retirement_is_persistent_and_retries(self):
        def gateway(sha, digest):
            commit = sha * 40
            return {
                'commit': commit,
                'artifact': f"s3://{NATIVE_BUCKET}/gateway/{commit}/{digest * 64}.tar.gz",
                'version_id': f"version-{sha}",
            }

        state = self.state()
        previous = {'slot': 'blue', 'artifact': gateway('1', '2')}
        state['active']['gateway'] = previous
        self.host.save(state)
        self.host.perform('prepare', RELEASE, BASE, {'gateway': gateway('3', '4')})
        self.host.perform('activate', RELEASE)
        self.assertNotIn(('gateway', 'discard', 'blue'), self.events)
        self.host.perform('confirm', RELEASE)
        self.assertEqual(self.state()['retiring_gateway'], previous)

        recovered = HostRelease(self.host.root, self.hook, clock=lambda: self.now)
        self.bad_switch = ('gateway', 'discard', 'blue')
        with self.assertRaises(RuntimeError):
            recovered.perform('recover')
        self.assertEqual(self.state()['retiring_gateway'], previous)
        self.bad_switch = None
        recovered.perform('recover')
        self.assertNotIn('retiring_gateway', self.state())
        self.assertEqual(self.state()['active']['gateway']['slot'], 'green')
        self.assertEqual(self.state()['previous']['gateway'], previous)

    def test_switch_order_and_idempotent_confirmation(self):
        self.host.perform('prepare', RELEASE, BASE, self.new)
        self.assertEqual(self.state()['active'], self.old)
        self.assertCountEqual(self.events, [('browser', 'prepare', 'green'), ('worker', 'prepare', 'green')])
        self.host.perform('activate', RELEASE)
        self.assertEqual(self.events[-2:], [('browser', 'switch', 'green'), ('worker', 'switch', 'green')])
        self.host.perform('confirm', RELEASE)
        self.host.perform('confirm', RELEASE)
        self.host.perform('prepare', RELEASE, BASE, self.new)
        self.assertEqual(self.state()['previous'], self.old)
        self.assertEqual(self.state()['active']['browser']['artifact'], self.new['browser'])
        self.assertIsNone(self.state()['pending'])

    def test_expired_preparation_discards_candidates_without_switching(self):
        original_hook = self.host.hook

        def delayed_prepare(component, operation, candidate):
            original_hook(component, operation, candidate)
            if component == 'worker' and operation == 'prepare':
                self.now += PREPARE_TIMEOUT

        self.host.hook = delayed_prepare
        with self.assertRaisesRegex(TimeoutError, 'preparation deadline'):
            self.host.perform('prepare', RELEASE, BASE, self.new)
        self.assertCountEqual(self.events, [
            ('browser', 'prepare', 'green'), ('worker', 'prepare', 'green'),
            ('browser', 'discard', 'green'), ('worker', 'discard', 'green'),
        ])
        self.assertEqual(self.state()['active'], self.old)
        self.assertIsNone(self.state()['pending'])

    def test_failure_restores_both_routes_even_if_failing_switch_reached_host(self):
        self.host.perform('prepare', RELEASE, BASE, self.new)
        self.bad_switch = ('worker', 'switch', 'green')
        with self.assertRaisesRegex(RuntimeError, 'candidate fault'):
            self.host.perform('activate', RELEASE)
        self.assertEqual(self.events[4:6], [('worker', 'switch', 'blue'), ('browser', 'switch', 'blue')])
        self.assertEqual(self.state()['active'], self.old)
        self.assertIsNone(self.state()['pending'])

    def test_activation_which_expires_between_switches_rolls_back_immediately(self):
        self.host.perform('prepare', RELEASE, BASE, self.new)
        original_hook = self.host.hook

        def delayed_switch(component, operation, candidate):
            original_hook(component, operation, candidate)
            if (component, operation, candidate['slot']) == ('browser', 'switch', 'green'):
                self.now += ACTIVATION_TIMEOUT

        self.host.hook = delayed_switch
        with self.assertRaisesRegex(TimeoutError, 'activation deadline'):
            self.host.perform('activate', RELEASE)
        self.assertIn(('browser', 'switch', 'blue'), self.events)
        self.assertNotIn(('worker', 'switch', 'green'), self.events)
        self.assertEqual(self.state()['active'], self.old)
        self.assertEqual(self.state()['last_release'], BASE)
        self.assertIsNone(self.state()['pending'])

    def test_watchdog_rolls_back_unconfirmed_activation_and_rejects_stale_manifest(self):
        self.host.perform('prepare', RELEASE, BASE, self.new)
        with self.assertRaisesRegex(RuntimeError, 'already in progress'):
            self.host.perform('prepare', 'b' * 64, BASE, self.new)
        self.host.perform('activate', RELEASE)
        self.now += 31
        recovered_host = HostRelease(self.host.root, self.hook, clock=lambda: self.now)
        recovered_host.perform('recover')
        self.assertIsNone(self.state()['pending'])
        self.assertEqual(self.state()['active'], self.old)
        with self.assertRaisesRegex(ValueError, 'active host release'):
            recovered_host.perform('prepare', 'b' * 64, RELEASE, self.new)

    def test_manifest_pins_each_component_and_uses_one_commit_per_repo(self):
        digest, payload = encode(BASE, self.new)
        self.assertEqual(len(digest), 64)
        self.assertEqual(parse(payload), (BASE, self.new))
        with self.assertRaisesRegex(ValueError, 'Conflicting commits'):
            encode(BASE, dict(self.new, worker=artifact('crawl4rs', '3')))
        with self.assertRaisesRegex(ValueError, 'repository or digest'):
            encode(BASE, dict(self.new, worker=artifact('crawl4rs-browser', '2')))
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            parse(b'{"version":1,"version":1}')

    def test_native_manifest_pins_object_version_and_browser_runtime(self):
        core = {
            'commit': '2' * 40,
            'artifact': f"s3://{NATIVE_BUCKET}/core/{'2' * 40}/{'3' * 64}",
            'version_id': 'release-A+/2',
        }
        browser = dict(core, runtime_digest='4' * 64)
        gateway = {'commit': '7' * 40,
                   'artifact': f"s3://{NATIVE_BUCKET}/gateway/{'7' * 40}/{'8' * 64}.tar.gz",
                   'version_id': 'release-G'}
        artifacts = {'signer': core, 'browser': browser, 'worker': core, 'admit': core, 'gateway': gateway,
                     'web': {'commit': '5' * 40, 'artifact': 'sha256:' + '6' * 64}}
        digest, payload = encode(BASE, artifacts)
        self.assertEqual(len(digest), 64)
        self.assertEqual(json.loads(payload)['version'], 2)
        self.assertEqual(parse(payload), (BASE, artifacts))
        self.assertEqual(list(parse(payload)[1]), ['signer', 'browser', 'worker', 'admit', 'gateway', 'web'])
        with self.assertRaisesRegex(ValueError, 'same executable'):
            encode(BASE, dict(artifacts, worker=dict(core, version_id='release-B')))
        with self.assertRaisesRegex(ValueError, 'runtime digest'):
            encode(BASE, dict(artifacts, browser=dict(browser, runtime_digest='latest')))
        with self.assertRaisesRegex(ValueError, 'artifact location'):
            encode(BASE, dict(artifacts, worker=dict(core, artifact=core['artifact'].replace('/core/', '/pingora/'))))


if __name__ == '__main__':
    unittest.main()
