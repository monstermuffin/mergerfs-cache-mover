import errno
import fcntl
import os
import stat
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path


_LOCK_ROOT = Path('/var/tmp')


class InstanceAlreadyRunning(Exception):
    pass


def acquire_instance_lock(instance_id):
    lock_dir = _LOCK_ROOT / f'mergerfs-cache-mover-{os.geteuid()}'
    lock_dir.mkdir(mode=0o700, exist_ok=True)
    metadata = lock_dir.lstat()
    if (not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.geteuid()
            or stat.S_IMODE(metadata.st_mode) & 0o077):
        raise PermissionError(f'Expected a private lock directory owned by the current user: {lock_dir}')

    def lock(path, mode):
        # Keep the files in place so every contender locks the same inode.
        handle = locks.enter_context(path.open('a+b'))
        try:
            fcntl.flock(handle, mode | fcntl.LOCK_NB)
        except OSError as error:
            if error.errno in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
                raise InstanceAlreadyRunning from error
            raise

    with ExitStack() as locks:
        # Unnamed runs exclude everyone. Named runs share the global lock
        # and take an exclusive lock for their own ID.
        lock(lock_dir / 'global.lock', fcntl.LOCK_SH if instance_id else fcntl.LOCK_EX)
        if instance_id:
            key = sha256(str(instance_id).encode('utf-8')).hexdigest()
            lock(lock_dir / f'{key}.lock', fcntl.LOCK_EX)
        return locks.pop_all()
