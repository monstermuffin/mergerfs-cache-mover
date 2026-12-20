import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
CHILD_SCRIPT = """
import os
import runpy
import sys
from pathlib import Path

from cache_mover import instance_lock
from cache_mover.cleanup import CleanupManager

instance_lock._LOCK_ROOT = Path(os.environ['TEST_LOCK_ROOT'])

def hold_lock(self, *, age_only=False):
    Path(os.environ['TEST_READY']).touch()
    sys.stdin.read()

CleanupManager.run_cleanup = hold_lock
sys.argv.pop(0)
runpy.run_path(sys.argv[0], run_name='__main__')
"""


class InstanceLockTest(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.workspace = Path(workspace.name)
        self.lock_root = self.workspace / 'locks'
        self.lock_root.mkdir()
        self.cache = self.workspace / 'cache'
        self.cache.mkdir()
        self.backing = self.workspace / 'backing'
        self.backing.mkdir()
        self.config = self.workspace / 'config.yml'
        self.config.write_text(
            'Settings:\n'
            '  INSTANCE_ID: yaml-id\n'
            '  THRESHOLD_PERCENTAGE: 0\n'
            '  TARGET_PERCENTAGE: 0\n'
        )
        self.next_run = 0

    def start(self, instance_id=None, *, from_config=False, docker=False):
        self.next_run += 1
        ready = self.workspace / f'ready-{self.next_run}'
        env = os.environ.copy()
        env.pop('INSTANCE_ID', None)
        env.pop('DOCKER_CONTAINER', None)
        env.update(
            CACHE_PATH=str(self.cache),
            BACKING_PATH=str(self.backing),
            LOG_PATH=str(self.workspace / f'run-{self.next_run}.log'),
            THRESHOLD_PERCENTAGE='0',
            TARGET_PERCENTAGE='0',
            TEST_READY=str(ready),
            TEST_LOCK_ROOT=str(self.lock_root),
        )
        if instance_id is not None:
            env['INSTANCE_ID'] = instance_id
        if docker:
            env['DOCKER_CONTAINER'] = '1'

        command = [sys.executable, '-c', CHILD_SCRIPT, str(PROJECT_ROOT / 'cache-mover.py')]
        if from_config:
            command.extend(['--config', str(self.config), '--dry-run'])
        command.append('--console-log')
        process = subprocess.Popen(
            command, cwd=PROJECT_ROOT, env=env, text=True,
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        self.addCleanup(self.stop, process)
        return process, ready

    @staticmethod
    def stop(process):
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=5)

    def wait_until_moving(self, process, ready):
        deadline = time.monotonic() + 10
        while not ready.exists():
            if process.poll() is not None:
                _, stderr = process.communicate()
                self.fail(f'Mover exited before cleanup (status {process.returncode}): {stderr}')
            self.assertLess(time.monotonic(), deadline, 'Mover did not reach cleanup')
            time.sleep(0.01)

    def assert_blocked(self, process, ready):
        self.assertEqual(process.wait(timeout=10), 1)
        _, stderr = process.communicate()
        self.assertIn('Another instance is already running', stderr)
        self.assertFalse(ready.exists())

    def test_simultaneous_container_runs_allow_one_mover_and_release_on_kill(self):
        runs = [self.start(docker=True) for _ in range(2)]
        deadline = time.monotonic() + 10
        while all(process.poll() is None for process, _ in runs):
            self.assertLess(time.monotonic(), deadline, 'Neither mover rejected the overlapping run')
            time.sleep(0.01)

        winner = None
        for process, ready in runs:
            if process.poll() is None:
                self.wait_until_moving(process, ready)
                winner = process
            else:
                self.assert_blocked(process, ready)
        self.assertIsNotNone(winner)

        winner.kill()
        winner.communicate(timeout=5)
        replacement, ready = self.start(docker=True)
        self.wait_until_moving(replacement, ready)
        replacement.communicate(timeout=5)
        self.assertEqual(replacement.returncode, 0)

    def test_distinct_ids_can_overlap_and_unnamed_run_cannot(self):
        self.wait_until_moving(*self.start(from_config=True))
        self.assert_blocked(*self.start(instance_id='yaml-id'))
        self.wait_until_moving(*self.start(instance_id='other/id', from_config=True))
        self.assert_blocked(*self.start(instance_id='other/id'))
        self.assert_blocked(*self.start())

    def test_unnamed_run_blocks_named_run(self):
        self.wait_until_moving(*self.start(instance_id=''))
        self.assert_blocked(*self.start(instance_id='named'))

    def test_unusable_lock_directory_fails_before_cleanup(self):
        (self.lock_root / f'mergerfs-cache-mover-{os.geteuid()}').touch()
        process, ready = self.start()
        _, stderr = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 1)
        self.assertIn('Unable to acquire the instance lock', stderr)
        self.assertFalse(ready.exists())
