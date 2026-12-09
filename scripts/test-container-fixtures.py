#!/usr/bin/env python3
"""Check fixture ownership and teardown without requiring a container runtime."""

import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
DATABASE = "a" * 64
PD = "b" * 64
TIKV = "c" * 64
RUNTIME = """#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path

tool = Path(sys.argv[0]).name
args = sys.argv[1:]
mode = os.getenv('FIXTURE_MODE')
log = Path(os.environ['FIXTURE_LOG'])

def record(*entry):
    with log.open('a') as stream:
        print(json.dumps(entry), file=stream)

if tool == 'cargo':
    target = args[args.index('--test') + 1] if '--test' in args else None
    if target:
        record('test', target, args)
    elif '--lib' in args:
        record('test', 'lib', args)
    else:
        record('test')
    if mode == 'interrupt':
        Path(os.environ['FIXTURE_READY']).touch()
        time.sleep(30)
    elif mode == 'test-failed':
        sys.exit(23)
    elif mode == 'test-empty':
        print('running 0 tests')
        sys.exit(0)
    if '--exact' in args:
        for name in args[args.index('--exact') + 1:]:
            print(f'test {name} ... ok')
    elif target:
        print(f'test {target}::fixture ... ok')
    sys.exit(0)
if tool in ('curl', 'sleep'):
    sys.exit(0)

action = args[0]
if action == 'create':
    cidfile = Path(args[args.index('--cidfile') + 1])
    ids = {'database': 'a', 'pd-0': 'b', 'pd-1': 'd', 'pd-2': 'e',
           'tikv-0': 'c', 'tikv-1': 'f', 'tikv-2': '0'}
    container = ids[cidfile.stem] * 64
    record(action, container, str(cidfile))
    if mode == 'create-failed':
        sys.exit(125)
    cidfile.write_text('unexpected-name' if mode == 'invalid-id' else container + '\\n')
    if mode == 'create-failed-after-id':
        sys.exit(125)
elif action == 'start':
    record(action, args[-1])
    failed = {'second-start-failed': 'c' * 64, 'third-pd-start-failed': 'e' * 64}
    if mode == 'start-failed' or args[-1] == failed.get(mode):
        sys.exit(125)
elif action == 'exec':
    print('PONG' if mode != 'not-ready' else 'NOAUTH Authentication required')
elif action == 'port':
    print('0.0.0.0:29560' if mode == 'bad-port' else '127.0.0.1:29560')
elif action == 'rm':
    record(action, args[-1])
    if mode == 'cleanup-failed':
        sys.exit(1)
"""


class ContainerFixtures(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        stub = root / "runtime"
        stub.write_text(RUNTIME, encoding="utf-8")
        stub.chmod(0o700)
        for name in ("docker", "podman", "cargo", "curl", "sleep"):
            (root / name).symlink_to(stub)
        self.log = root / "events"
        self.ready = root / "ready"
        self.env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}", TMPDIR=str(root),
                        FIXTURE_LOG=str(self.log), FIXTURE_READY=str(self.ready))

    def events(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()]

    def run_fixture(self, script, options=(), *, mode="", runtime="docker", code=0):
        self.log.write_text("", encoding="utf-8")
        result = subprocess.run(["bash", ROOT / "scripts" / script, *options], cwd=ROOT,
                                env=dict(self.env, FIXTURE_MODE=mode, CORE_TEST_CONTAINER_RUNTIME=runtime),
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, code, result.stderr)
        return self.events(), result.stderr

    def test_successful_fixtures_remove_the_created_container(self):
        for script, options in [("test-local-postgres.sh", ("--ci",)), ("test-robots-redis.sh", ())]:
            for runtime in ("docker", "podman"):
                with self.subTest(script=script, runtime=runtime):
                    events, _ = self.run_fixture(script, options, runtime=runtime)
                    self.assertEqual(events[-1], ["rm", DATABASE])
                    self.assertFalse(Path(events[0][2]).parent.exists())
                    self.assertTrue(any(event[0] == "test" for event in events))

    def test_tikv_start_failure_releases_both_created_containers_in_reverse_order(self):
        events, _ = self.run_fixture("test-regional-tikv.sh", ("cargo",),
                                     mode="second-start-failed", code=125)
        self.assertEqual([event[:2] for event in events], [
            ["create", PD], ["start", PD], ["create", TIKV], ["start", TIKV],
            ["rm", TIKV], ["rm", PD],
        ])

    def test_pd_quorum_start_failure_releases_each_created_member(self):
        events, _ = self.run_fixture("test-regional-tikv.sh", ("--pd-failover",),
                                     mode="third-pd-start-failed", code=125)
        members = [PD, "d" * 64, "e" * 64]
        expected = [[action, member] for member in members for action in ("create", "start")]
        expected.extend(["rm", member] for member in reversed(members))
        self.assertEqual([event[:2] for event in events], expected)

    def test_regional_state_checks_use_separate_stores(self):
        events, _ = self.run_fixture("test-regional-tikv.sh", ("--state-only",))
        startup = [["create", PD], ["start", PD], ["create", TIKV], ["start", TIKV]]
        cleanup = [["rm", TIKV], ["rm", PD]]
        self.assertEqual([event[:2] for event in events], [
            *startup, ["test", "tikv_live"], *cleanup,
            *startup, ["test", "tikv_live"], *cleanup,
            *startup, ["test", "tikv_live"], *cleanup,
            *startup, ["test", "regional_admission"], *cleanup,
            *startup, ["test", "lib"], *cleanup,
        ])
        targets = [event[2] for event in events if event[:2] == ["test", "tikv_live"]]
        separate = "direct_admission_leases_atomically_and_recovers_after_expiry"
        self.assertEqual(targets[0][-2:], ["--skip", separate])
        self.assertIn("--exact", targets[1])
        self.assertEqual(targets[1][-1], "atomic_admission_and_publication_survive_replica_replacement")
        self.assertIn("--exact", targets[2])
        self.assertEqual(targets[2][-1], separate)
        stores = {Path(event[2]).parent for event in events if event[:2] == ["create", PD]}
        age_args = next(event[2] for event in events if event[:2] == ["test", "lib"])
        self.assertIn("--exact", age_args)
        self.assertEqual(age_args[-1], "tikv::store::tests::oldest_pending_age_tracks_lane_and_survives_legacy_dequeue")
        self.assertEqual(len(stores), 5)
        self.assertFalse(any(store.exists() for store in stores))

    def test_create_failure_after_recording_an_id_releases_the_container(self):
        events, _ = self.run_fixture("test-local-postgres.sh", ("--ci",),
                                     mode="create-failed-after-id", code=125)
        self.assertEqual([event[:2] for event in events], [["create", DATABASE], ["rm", DATABASE]])

    def test_failed_create_and_invalid_id_never_remove_other_containers(self):
        for mode, status in [("create-failed", 125), ("invalid-id", 1)]:
            with self.subTest(mode=mode):
                events, _ = self.run_fixture("test-robots-redis.sh", mode=mode, code=status)
                self.assertEqual([event[:2] for event in events], [["create", DATABASE]])

    def test_failed_health_check_port_or_test_preserves_failure_and_cleans_up(self):
        for mode, status in [("not-ready", 1), ("bad-port", 1), ("test-failed", 23), ("test-empty", 1)]:
            with self.subTest(mode=mode):
                events, _ = self.run_fixture("test-robots-redis.sh", mode=mode, code=status)
                self.assertEqual(events[-1], ["rm", DATABASE])
                self.assertFalse(Path(events[0][2]).parent.exists())

    def test_cleanup_failure_retains_container_id_for_diagnosis(self):
        events, error = self.run_fixture("test-robots-redis.sh", mode="cleanup-failed", code=1)
        cidfile = Path(events[0][2])
        self.assertEqual(cidfile.read_text().strip(), DATABASE)
        self.assertIn(str(cidfile.parent), error)

    def test_sigterm_still_cleans_up(self):
        with subprocess.Popen(["bash", ROOT / "scripts/test-robots-redis.sh"], cwd=ROOT,
                              env=dict(self.env, FIXTURE_MODE="interrupt", CORE_TEST_CONTAINER_RUNTIME="docker"),
                              start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as job:
            try:
                for _ in range(200):
                    if self.ready.exists():
                        break
                    time.sleep(0.01)
                self.assertTrue(self.ready.exists(), "fixture never reached the test process")
                os.killpg(job.pid, signal.SIGTERM)
                self.assertEqual(job.wait(timeout=5), 143)
                self.assertEqual(self.events()[-1], ["rm", DATABASE])
            finally:
                if job.poll() is None:
                    os.killpg(job.pid, signal.SIGKILL)


if __name__ == "__main__":
    unittest.main()
