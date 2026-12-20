import logging
import os
import runpy
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from cache_mover.config import SECONDS_PER_DAY, load_config


class AgeThresholdTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        root = Path(workspace.name)
        self.cache = root / "cache"
        self.cache.mkdir()
        self.backing = root / "backing"
        self.backing.mkdir()
        self.config_path = root / "config.yml"
        self.now = 1_800_000_000
        env_patch = patch.dict(os.environ, {}, clear=True)
        env_patch.start()
        self.addCleanup(env_patch.stop)

    def write_config(self, settings=""):
        self.config_path.write_text(
            f"Paths:\n  CACHE_PATH: {self.cache}\n  BACKING_PATH: {self.backing}\n"
            f"Settings:\n  INSTANCE_ID: age-test\n{settings}"
        )

    def make_file(self, name, age):
        path = self.cache / name
        path.write_bytes(b"x" * 4096)
        mtime = self.now - age
        os.utime(path, (mtime, mtime))
        return path

    def run_cli(self, usage, *flags, usage_after_move=0):
        def disk_usage(path):
            if Path(path) == self.backing:
                return SimpleNamespace(total=10000, used=0, free=10000)
            used = usage if any(self.cache.iterdir()) else usage_after_move
            return SimpleNamespace(total=10000, used=used, free=10000 - used)

        cli = runpy.run_path(str(Path(__file__).resolve().parents[1] / "cache-mover.py"))
        main = cli["main"]
        with patch.dict(main.__globals__, {
            "display_art": lambda: None,
            "setup_logging": lambda *args: logging.getLogger(),
            "is_script_running": lambda *args: (False, []),
        }):
            with (
                patch.object(sys, "argv", ["cache-mover.py", "--config", str(self.config_path), *flags]),
                patch.object(shutil, "disk_usage", side_effect=disk_usage),
                patch("cache_mover.cleanup.time", return_value=self.now),
                patch("signal.signal"),
            ):
                main()

    def test_config_defaults_to_disabled_and_env_overrides_yaml(self):
        self.write_config()
        self.assertEqual(load_config(self.config_path)["Settings"]["AGE_THRESHOLD_DAYS"], 0)
        self.write_config("  AGE_THRESHOLD_DAYS: 1.5\n")
        self.assertEqual(load_config(self.config_path)["Settings"]["AGE_THRESHOLD_DAYS"], 1.5)
        with patch.dict(os.environ, AGE_THRESHOLD_DAYS="0"):
            self.assertEqual(load_config(self.config_path)["Settings"]["AGE_THRESHOLD_DAYS"], 0)

    def test_invalid_ages_are_rejected(self):
        for invalid in ["-1", ".nan", ".inf", "true", "soon", "null"]:
            with self.subTest(invalid=invalid):
                self.write_config(f"  AGE_THRESHOLD_DAYS: {invalid}\n")
                with self.assertRaisesRegex(ValueError, "AGE_THRESHOLD_DAYS"):
                    load_config(self.config_path)

    def test_disabled_age_preserves_below_threshold_exit(self):
        self.write_config()
        old = self.make_file("old", SECONDS_PER_DAY * 10)
        with self.assertRaises(SystemExit) as exit_result:
            self.run_cli(1000)
        self.assertEqual(exit_result.exception.code, 0)
        self.assertTrue(old.exists())

    def test_age_only_moves_eligible_groups_below_target(self):
        self.write_config("  AGE_THRESHOLD_DAYS: 1\n  EXCLUDED_DIRS: ignored\n")
        old = self.make_file("old", SECONDS_PER_DAY)
        recent = self.make_file("recent", SECONDS_PER_DAY - 1)
        future = self.make_file("future", -1)
        os.link(old, self.cache / "other-link")
        ignored = self.cache / "ignored"
        ignored.mkdir()
        excluded = self.make_file("ignored/old", SECONDS_PER_DAY * 2)
        symlink = self.cache / "link"
        symlink.symlink_to("old")
        os.utime(symlink, (self.now - SECONDS_PER_DAY,) * 2, follow_symlinks=False)

        self.run_cli(1000)
        self.assertTrue(recent.exists())
        self.assertTrue(future.exists())
        self.assertTrue(excluded.exists())
        self.assertEqual(set(os.listdir(self.backing)), {"old", "other-link", "link"})
        self.assertTrue(os.path.samefile(self.backing / "old", self.backing / "other-link"))
        self.assertEqual((self.backing / "link").readlink(), self.backing / "old")

    def test_dry_run_at_capacity_threshold_previews_age_only(self):
        self.write_config("  AGE_THRESHOLD_DAYS: 1\n")
        self.make_file("old", SECONDS_PER_DAY)
        self.make_file("recent", 0)
        with self.assertLogs(level="INFO") as logs:
            self.run_cli(7000, "--dry-run")
        self.assertEqual([Path(record.src).name for record in logs.records if hasattr(record, "src")], ["old"])
        self.assertEqual(set(os.listdir(self.cache)), {"old", "recent"})
        self.assertEqual(list(self.backing.iterdir()), [])

    def test_above_capacity_can_move_recent_files(self):
        self.write_config("  AGE_THRESHOLD_DAYS: 1\n")
        self.make_file("recent", 0)
        self.run_cli(7500, usage_after_move=2500)
        self.assertTrue((self.backing / "recent").exists())

    def test_empty_cache_mode_can_move_recent_files(self):
        self.write_config("  AGE_THRESHOLD_DAYS: 1\n  THRESHOLD_PERCENTAGE: 0\n  TARGET_PERCENTAGE: 0\n")
        self.make_file("recent", 0)
        self.run_cli(0)
        self.assertTrue((self.backing / "recent").exists())
