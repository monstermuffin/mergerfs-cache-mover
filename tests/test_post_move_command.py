import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

from cache_mover.config import load_config
from cache_mover.mover import move_files_concurrently

ROOT = Path(__file__).resolve().parents[1]
ENTRY_POINT = importlib.util.spec_from_file_location("cache_mover_cli", ROOT / "cache-mover.py")
cli = importlib.util.module_from_spec(ENTRY_POINT)
ENTRY_POINT.loader.exec_module(cli)


class PostMoveCommandTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        self.cache = self.root / "cache"
        self.backing = self.root / "backing"
        self.cache.mkdir()
        self.backing.mkdir()
        self.marker = self.root / "hook-output"
        self.script = self.root / "after move.sh"
        self.script.write_text('test -f "$1" || exit 9\nprintf "%s\\n" "$2" >> "$3"\n')
        self.argument = 'literal spaces, quotes " and $HOME; %'
        self.command = [
            "/bin/sh", str(self.script), str(self.backing / "first"),
            self.argument, str(self.marker)
        ]
        self.config_path = self.root / "config.yml"
        self.config = {
            "Paths": {
                "CACHE_PATH": str(self.cache),
                "BACKING_PATH": str(self.backing),
                "LOG_PATH": str(self.root / "mover.log"),
            },
            "Settings": {
                "THRESHOLD_PERCENTAGE": 0,
                "TARGET_PERCENTAGE": 0,
                "MAX_WORKERS": 1,
                "POST_MOVE_COMMAND": self.command,
            },
        }
        self.enterContext(patch.dict(os.environ, clear=True))

    def run_mover(self, *args):
        self.config_path.write_text(yaml.safe_dump(self.config))
        with (
            patch.object(sys, "argv", ["cache-mover.py", "--config", str(self.config_path), *args]),
            patch.object(cli, "display_art"),
            patch.object(cli, "setup_logging"),
            patch.object(cli, "is_script_running", return_value=(False, [])),
            patch.object(cli.signal, "signal"),
        ):
            cli.main()

    def test_yaml_env_override_and_disable(self):
        self.config_path.write_text(yaml.safe_dump(self.config))
        self.assertEqual(load_config(self.config_path)["Settings"]["POST_MOVE_COMMAND"], self.command)
        with patch.dict(os.environ, POST_MOVE_COMMAND=json.dumps(["echo", self.argument])):
            self.assertEqual(
                load_config(self.config_path)["Settings"]["POST_MOVE_COMMAND"],
                ["echo", self.argument],
            )
        with patch.dict(os.environ, POST_MOVE_COMMAND=""):
            self.assertEqual(load_config(self.config_path)["Settings"]["POST_MOVE_COMMAND"], [])

    def test_invalid_command(self):
        self.config_path.write_text(yaml.safe_dump(self.config))
        for value in ('echo hello', 'null', '[""]', '["echo", false]', '["echo", "\\u0000"]'):
            with (
                self.subTest(value=value),
                patch.dict(os.environ, POST_MOVE_COMMAND=value),
                self.assertRaisesRegex(ValueError, "POST_MOVE_COMMAND"),
            ):
                load_config(self.config_path)

    def test_runs_once_after_multiple_moves_and_skips_later_noop(self):
        for filename in ("first", "second"):
            (self.cache / filename).write_text(filename)
        self.run_mover()
        self.run_mover()
        self.assertEqual(self.marker.read_text(), self.argument + "\n")
        self.assertEqual((self.backing / "second").read_text(), "second")

    def test_dry_run_skips_hook(self):
        (self.cache / "first").write_text("first")
        self.run_mover("--dry-run")
        self.assertTrue((self.cache / "first").is_file())
        self.assertFalse(self.marker.exists())

    def test_partial_move_failure_skips_hook(self):
        (self.cache / "first").write_text("first")
        (self.cache / "blocked").write_text("blocked")
        (self.backing / "blocked").mkdir()
        with self.assertLogs(level="ERROR"):
            self.run_mover()
        self.assertTrue((self.backing / "first").is_file())
        self.assertTrue((self.cache / "blocked").is_file())
        self.assertFalse(self.marker.exists())

    def test_target_skip_is_successful(self):
        (self.cache / "first").write_text("first")
        (self.cache / "second").write_text("second")
        self.config_path.write_text(yaml.safe_dump(self.config))
        config = load_config(self.config_path)
        # Let the first worker move and report the target met to all later checks.
        with patch("cache_mover.mover.get_fs_usage", side_effect=[50, 0, 0]):
            moved, _, _, _, failed = move_files_concurrently(
                ([str(self.cache / "first"), str(self.cache / "second")], {}, {}), config
            )
        self.assertEqual((moved, failed), (1, 0))

    def test_interrupted_move_skips_hook(self):
        (self.cache / "first").write_text("first")
        original_cleanup = cli.CleanupManager.run_cleanup

        def interrupt_after_move(manager):
            result = original_cleanup(manager)
            cli.signal.signal.call_args_list[0].args[1](signal.SIGINT, None)
            return result

        with patch.object(cli.CleanupManager, "run_cleanup", interrupt_after_move):
            self.run_mover()
        self.assertTrue((self.backing / "first").is_file())
        self.assertFalse(self.marker.exists())

    def test_hook_failure_preserves_completed_move(self):
        for command, error in (
            (["/bin/sh", "-c", "exit 7"], "exited with status 7"),
            ([str(self.root / "missing")], "Could not execute"),
        ):
            with self.subTest(command=command):
                (self.cache / "first").write_text("first")
                self.config["Settings"]["POST_MOVE_COMMAND"] = command
                with self.assertRaisesRegex(RuntimeError, error):
                    self.run_mover()
                self.assertEqual((self.backing / "first").read_text(), "first")

    def test_sigterm_during_hook_reports_interruption(self):
        (self.cache / "first").write_text("first")
        self.config["Settings"]["POST_MOVE_COMMAND"] = [
            "/bin/sh", "-c", 'kill -TERM "$PPID"; exec /bin/sleep 30'
        ]
        self.config_path.write_text(yaml.safe_dump(self.config))
        result = subprocess.run(
            [sys.executable, str(ROOT / "cache-mover.py"), "--config", str(self.config_path)],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Post-move command interrupted", result.stderr)
        self.assertEqual((self.backing / "first").read_text(), "first")
