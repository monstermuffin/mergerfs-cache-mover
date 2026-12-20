import errno
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

if sys.platform == 'linux':
    from cache_mover.mover import makedirs_preserve_stats


@unittest.skipUnless(sys.platform == 'linux', 'the mover requires Linux')
class DirectoryMetadataTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.source = root / 'cache' / 'media'
        self.source.mkdir(parents=True)
        self.destination = root / 'backing' / 'media'
        self.destination.parent.mkdir()

    @unittest.skipUnless(shutil.which('setfacl') and shutil.which('getfacl'),
                         'requires setfacl and getfacl')
    def test_nested_directories_preserve_acls_and_xattrs(self):
        child = self.source / 'show'
        child.mkdir()
        attr = 'user.cache_mover_test'
        for offset, directory in enumerate((self.source, child), start=1):
            group = os.getgid() + offset
            directory.chmod(0o2770)
            subprocess.run(['setfacl', '-m', f'g:{group}:r-x,d:g:{group}:r-x', directory],
                           check=True)
            os.setxattr(directory, attr, directory.name.encode())

        makedirs_preserve_stats(child, self.destination / 'show')

        for source in (self.source, child):
            destination = self.destination / source.relative_to(self.source)
            with self.subTest(directory=source.name):
                expected_acl = subprocess.check_output(['getfacl', '-cnp', source])
                actual_acl = subprocess.check_output(['getfacl', '-cnp', destination])
                self.assertEqual(actual_acl, expected_acl)
                self.assertEqual(os.getxattr(destination, attr), os.getxattr(source, attr))
                self.assertEqual(stat.S_IMODE(destination.stat().st_mode), 0o2770)

    def test_xattr_io_failure_preserves_source_mode(self):
        self.source.chmod(0o2750)
        os.setxattr(self.source, 'user.cache_mover_test', b'value')

        with patch('os.setxattr', side_effect=OSError(errno.EIO, 'xattr I/O failure')):
            with self.assertLogs(level='WARNING') as logs:
                makedirs_preserve_stats(self.source, self.destination)

        self.assertIn('xattr I/O failure', logs.output[0])
        self.assertEqual(stat.S_IMODE(self.destination.stat().st_mode), 0o2750)

    def test_directory_created_during_move_keeps_its_metadata(self):
        self.source.chmod(0o2750)
        mkdir = os.mkdir

        def mkdir_after_other_creator(path, mode=0o777):
            mkdir(path, 0o700)
            mkdir(path, mode)

        with patch('os.mkdir', side_effect=mkdir_after_other_creator):
            makedirs_preserve_stats(self.source, self.destination)

        self.assertEqual(stat.S_IMODE(self.destination.stat().st_mode), 0o700)
