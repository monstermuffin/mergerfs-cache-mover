import os
import shutil
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from cache_mover import mover
from cache_mover.filesystem import gather_files_to_move, get_hardlink_groups


class MoverTests(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.cache = Path(workspace.name, "cache")
        self.backing = Path(workspace.name, "backing")
        self.cache.mkdir()
        self.backing.mkdir()
        self.config = {
            "Paths": {"CACHE_PATH": str(self.cache), "BACKING_PATH": str(self.backing)},
            "Settings": {
                "THRESHOLD_PERCENTAGE": 70,
                "TARGET_PERCENTAGE": 25,
                "MAX_WORKERS": 8,
                "EXCLUDED_DIRS": [],
            },
        }

    def make_file(self, name, mtime):
        path = self.cache / name
        path.write_bytes(b"x" * 4096)
        os.utime(path, (mtime, mtime))
        return str(path)

    def test_target_uses_used_bytes_with_reserved_space(self):
        usage = SimpleNamespace(total=10000, used=7500, free=2000)
        with patch.object(shutil, "disk_usage", return_value=usage):
            self.assertEqual(mover.get_bytes_to_free(self.config), 5000)
            usage.used = 2500
            self.assertEqual(mover.get_bytes_to_free(self.config), 0)
            usage.used = 2000
            self.assertEqual(mover.get_bytes_to_free(self.config), 0)

    def test_oldest_order_combines_files_hardlinks_and_symlinks(self):
        regular = self.make_file("regular", 300)
        first_link = self.make_file("first", 200)
        second_link = str(self.cache / "second")
        os.link(first_link, second_link)
        symlink = str(self.cache / "symlink")
        os.symlink("missing", symlink)
        os.utime(symlink, (100, 100), follow_symlinks=False)
        candidates = gather_files_to_move(self.config)
        walk_tasks = mover.build_tasks(candidates, self.config)
        self.assertEqual([task.func for task in walk_tasks],
                         [mover.move_file, mover.move_hardlinked_files, mover.move_symlink])

        self.config["Settings"]["MOVE_ORDER"] = "oldest"
        tasks = mover.build_tasks(candidates, self.config)
        self.assertEqual([task.func for task in tasks],
                         [mover.move_symlink, mover.move_hardlinked_files, mover.move_file])
        self.assertCountEqual(tasks[1].arg, [first_link, second_link])
        self.assertEqual(tasks[1].size, os.stat(first_link).st_blocks * 512)

    def test_remaining_hardlinks_keep_blocks_allocated(self):
        src = self.make_file("first", 100)
        second = str(self.cache / "second")
        os.link(src, second)
        os.link(src, self.cache.parent / "excluded")
        candidates = gather_files_to_move(self.config)
        self.assertEqual(mover.build_tasks(candidates, self.config)[0].size, 0)
        self.config["Settings"]["SKIP_HARDLINKED_FILES"] = True
        self.assertEqual(mover.build_tasks(gather_files_to_move(self.config), self.config), [])

    def test_hardlink_group_identity_includes_device(self):
        stats = [SimpleNamespace(st_dev=device, st_ino=1, st_nlink=2) for device in (1, 2)]
        with patch("cache_mover.filesystem.os.stat", side_effect=stats):
            self.assertEqual(get_hardlink_groups(["first", "second"]), {})

    def test_dry_run_previews_initial_batch_without_moving_files(self):
        recent = self.make_file("recent", 200)
        old = self.make_file("old", 100)
        self.config["Settings"]["MOVE_ORDER"] = "oldest"
        with patch.object(mover, "get_bytes_to_free", return_value=1) as bytes_to_free:
            with self.assertLogs(level="INFO") as logs:
                count, size, _, _, failures = mover.move_files_concurrently(
                    ([recent, old], {}, {}), self.config, dry_run=True
                )
        self.assertEqual((count, size, failures), (1, 4096, 0))
        self.assertTrue(any(record.msg.startswith("Would move") and record.src == old
                            for record in logs.records if hasattr(record, "src")))
        bytes_to_free.assert_called_once()
        self.assertEqual(len(list(self.cache.iterdir())), 2)
        self.assertEqual(list(self.backing.iterdir()), [])

    def test_replans_after_failure_and_stops_at_target(self):
        failed = self.make_file("failed", 100)
        second = self.make_file("second", 200)
        third = self.make_file("third", 300)
        with patch.object(mover, "move_file", side_effect=[OSError("copy failed"), (mover.MoveOutcome.MOVED, 4096)]) as move:
            with patch.object(mover, "get_bytes_to_free", side_effect=[1, 1, 0]):
                with self.assertLogs(level="ERROR"):
                    result = mover.move_files_concurrently(([failed, second, third], {}, {}), self.config)
        self.assertEqual(result[:2], (1, 4096))
        self.assertEqual([call.args[0] for call in move.call_args_list], [failed, second])

    def test_backing_space_failure_keeps_source(self):
        src = self.make_file("file", 100)
        with patch.object(mover, "get_fs_free_space", return_value=4095):
            with self.assertLogs(level="ERROR"):
                result = mover.move_file(src, str(self.backing), self.config)
        self.assertEqual(result, (mover.MoveOutcome.FAILED, 0))
        self.assertTrue(Path(src).exists())
        self.assertEqual(list(self.backing.iterdir()), [])

    def test_empty_cache_mode_moves_the_complete_hardlink_group(self):
        first = self.make_file("first", 100)
        second = str(self.cache / "second")
        os.link(first, second)
        self.config["Settings"].update(THRESHOLD_PERCENTAGE=0, TARGET_PERCENTAGE=0)
        result = mover.move_files_concurrently(gather_files_to_move(self.config), self.config)
        self.assertEqual(result[:2], (2, 4096))
        self.assertEqual(list(self.cache.iterdir()), [])
        self.assertTrue(os.path.samefile(self.backing / "first", self.backing / "second"))
