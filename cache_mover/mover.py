import os
import shutil
import logging
import stat
import secrets
import string
from enum import Enum, auto
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import namedtuple
from time import time

from .filesystem import get_fs_free_space, get_file_mtime, _format_bytes
from .hardlink_manager import create_hardlink_safe

class MoveOutcome(Enum):
    MOVED = auto()
    SKIPPED = auto()
    FAILED = auto()


def generate_temp_filename(original_path):
    dir_name = os.path.dirname(original_path)
    base_name = os.path.basename(original_path)
    suffix = ''.join(secrets.choice(string.ascii_letters + string.digits) for _ in range(6))
    temp_name = f".{base_name}.{suffix}"
    return os.path.join(dir_name, temp_name)

def makedirs_preserve_stats(src_dir, dest_dir): # dir tree perm fix attempt v1.3.3
    if not src_dir or not dest_dir:
        logging.warning("Invalid directory paths provided")
        return
        
    if os.path.exists(dest_dir):
        return
        
    dirs_to_create = []
    current_dir = dest_dir
    while not os.path.exists(current_dir):
        dirs_to_create.append(current_dir)
        parent_dir = os.path.dirname(current_dir)
        if parent_dir == current_dir: # root dir reached
            break
        current_dir = parent_dir
    
    for new_dir in reversed(dirs_to_create):
        try:
            try:
                os.mkdir(new_dir)
            except FileExistsError:
                if os.path.isdir(new_dir):
                    continue
                raise
            
            try:
                rel_path = os.path.relpath(new_dir, os.path.dirname(dest_dir))
                src_path = os.path.normpath(os.path.join(os.path.dirname(src_dir), rel_path))
                
                if os.path.exists(src_path):
                    src_stat = os.stat(src_path)
                    os.chown(new_dir, src_stat.st_uid, src_stat.st_gid)
                    # copystat carries mode, timestamps and xattrs; on Linux the
                    # xattr copy is what preserves POSIX access + default ACLs.
                    try:
                        shutil.copystat(src_path, new_dir)
                    except OSError:
                        # copystat can fail before applying the source mode.
                        os.chmod(new_dir, stat.S_IMODE(src_stat.st_mode))
                        raise
                    logging.debug(f"Set permissions on {new_dir} from {src_path}")
                else:
                    logging.debug(f"Source directory does not exist: {src_path}")
            except (OSError, ValueError) as e:
                logging.warning(f"Failed to preserve directory metadata for {new_dir}: {e}")
        except OSError as e:
            logging.error(f"Failed to create or set permissions for {new_dir}: {e}")
            raise

def move_file(src, dest_base, config, dry_run=False, stop_event=None):
    if stop_event and stop_event.is_set():
        return MoveOutcome.SKIPPED, 0

    cache_path = config['Paths']['CACHE_PATH']
    backing_path = config['Paths']['BACKING_PATH']
    
    rel_path = os.path.relpath(src, cache_path)
    dest = os.path.join(dest_base, rel_path)
    dest_dir = os.path.dirname(dest)

    try:
        file_size = os.path.getsize(src)
        
        src_stat = os.stat(src)
        logging.debug(f"Source file {src} permissions: mode={oct(stat.S_IMODE(src_stat.st_mode))}, uid={src_stat.st_uid}, gid={src_stat.st_gid}")

        if not dry_run and not os.path.exists(dest_dir):
            makedirs_preserve_stats(os.path.dirname(src), dest_dir)

        if not dry_run and get_fs_free_space(backing_path) < file_size:
            logging.error(f"Not enough space in backing storage for {src}")
            return MoveOutcome.FAILED, 0

        if not dry_run:
            temp_dest = generate_temp_filename(dest)
            src_deleted = None
            logging.debug(f"Using temp file: {temp_dest}")
            
            try:
                shutil.copy2(src, temp_dest)
                
                temp_stat_after_copy = os.stat(temp_dest)
                logging.debug(f"Temp file {temp_dest} permissions after copy2: mode={oct(stat.S_IMODE(temp_stat_after_copy.st_mode))}, uid={temp_stat_after_copy.st_uid}, gid={temp_stat_after_copy.st_gid}")
                
                try:
                    os.chown(temp_dest, src_stat.st_uid, src_stat.st_gid)
                    os.chmod(temp_dest, stat.S_IMODE(src_stat.st_mode))
                    
                    temp_stat_final = os.stat(temp_dest)
                    logging.debug(f"Temp file {temp_dest} final permissions: mode={oct(stat.S_IMODE(temp_stat_final.st_mode))}, uid={temp_stat_final.st_uid}, gid={temp_stat_final.st_gid}")
                except OSError as e:
                    logging.warning(f"Failed to set ownership/permissions for {temp_dest}: {e}")
                
                if os.path.getsize(temp_dest) != file_size:
                    logging.error(f"Size mismatch after copying {src}")
                    try:
                        os.remove(temp_dest)
                    except OSError:
                        pass
                    return MoveOutcome.FAILED, 0
                
                # Mark source as deleted before final rename to prevent duplicates on crash
                src_deleted = src + ".deleted." + secrets.token_hex(3)
                os.rename(src, src_deleted)
                logging.debug(f"Marked source for deletion: {src_deleted}")
                
                try:
                    os.rename(temp_dest, dest)
                    logging.debug(f"Atomically moved to final destination: {dest}")
                except OSError as e:
                    logging.error(f"Failed to rename temp to dest: {e}")
                    os.rename(src_deleted, src)
                    os.remove(temp_dest)
                    return MoveOutcome.FAILED, 0
                
                try:
                    os.remove(src_deleted)
                    logging.debug(f"Removed deleted marker: {src_deleted}")
                except OSError as e:
                    logging.debug(f"Could not remove deleted marker (will be cleaned up later): {e}")
                    
            except OSError as e:
                logging.error(f"Error during atomic file operation for {src}: {e}")
                try:
                    if os.path.exists(temp_dest):
                        os.remove(temp_dest)
                except OSError:
                    pass
                if src_deleted and os.path.exists(src_deleted):
                    try:
                        os.rename(src_deleted, src)
                    except OSError:
                        pass
                return MoveOutcome.FAILED, 0

        log_record = logging.LogRecord(
            name='cache_mover',
            level=logging.INFO,
            pathname=__file__,
            lineno=0,
            msg=f"{'Would move' if dry_run else 'Moved'} {_format_bytes(file_size)}",
            args=(),
            exc_info=None
        )
        log_record.src = src
        log_record.dest = dest
        log_record.file_move = True
        logging.getLogger().handle(log_record)

        return MoveOutcome.MOVED, file_size
    except (OSError, IOError) as e:
        logging.error(f"Error moving file {src}: {e}")
        return MoveOutcome.FAILED, 0

def move_hardlinked_files(hardlink_group, dest_base, config, dry_run=False, stop_event=None):
    if stop_event and stop_event.is_set():
        return MoveOutcome.SKIPPED, 0

    cache_path = config['Paths']['CACHE_PATH']
    backing_path = config['Paths']['BACKING_PATH']
    
    try:
        src_first = hardlink_group[0]
        file_size = os.path.getsize(src_first)
        
        if not dry_run and get_fs_free_space(backing_path) < file_size:
            logging.error(f"Not enough space in backing storage for hardlinked files")
            return MoveOutcome.FAILED, 0

        src_stat = os.stat(src_first)
        first_dest_final = os.path.join(dest_base, os.path.relpath(hardlink_group[0], cache_path))
        first_temp_dest = None
        src_deleted_marker = None

        for src in hardlink_group:
            rel_path = os.path.relpath(src, cache_path)
            dest = os.path.join(dest_base, rel_path)
            dest_dir = os.path.dirname(dest)

            if not dry_run and not os.path.exists(dest_dir):
                makedirs_preserve_stats(os.path.dirname(src), dest_dir)

            if not dry_run:
                if src == hardlink_group[0]:
                    first_temp_dest = generate_temp_filename(dest)
                    logging.debug(f"Using temp file for hardlink group: {first_temp_dest}")
                    
                    shutil.copy2(src, first_temp_dest)
                    try:
                        os.chown(first_temp_dest, src_stat.st_uid, src_stat.st_gid)
                        os.chmod(first_temp_dest, stat.S_IMODE(src_stat.st_mode))
                    except OSError as e:
                        logging.info(f"Failed to set ownership/permissions for {first_temp_dest}: {e}")
                    
                    if os.path.getsize(first_temp_dest) != file_size:
                        logging.error(f"Size mismatch after copying hardlinked files")
                        try:
                            os.remove(first_temp_dest)
                        except OSError:
                            pass
                        return MoveOutcome.FAILED, 0
                    
                    # Mark first source as deleted before final rename to prevent duplicates
                    src_deleted_marker = src + ".deleted." + secrets.token_hex(3)
                    os.rename(src, src_deleted_marker)
                    logging.debug(f"Marked first hardlink source for deletion: {src_deleted_marker}")
                    
                    try:
                        os.rename(first_temp_dest, dest)
                        logging.debug(f"Atomically moved hardlink to final destination: {dest}")
                    except OSError as e:
                        logging.error(f"Failed to rename temp to dest for hardlink: {e}")
                        os.rename(src_deleted_marker, src)
                        os.remove(first_temp_dest)
                        return MoveOutcome.FAILED, 0
                else:
                    try:
                        if not create_hardlink_safe(first_dest_final, dest, backing_path):
                            logging.error(f"Failed to create hardlink for {src}")
                            return MoveOutcome.FAILED, 0
                    except Exception as e:
                        logging.error(f"Exception creating hardlink for {src}: {e}")
                        return MoveOutcome.FAILED, 0

        if not dry_run:
            if os.path.getsize(first_dest_final) == file_size:
                deleted_markers = []
                if src_deleted_marker:
                    deleted_markers.append(src_deleted_marker)
                
                for i, src in enumerate(hardlink_group[1:], 1):
                    try:
                        src_del = src + ".deleted." + secrets.token_hex(3)
                        os.rename(src, src_del)
                        deleted_markers.append(src_del)
                        logging.debug(f"Marked hardlink source {i+1} for deletion: {src_del}")
                    except OSError as e:
                        logging.error(f"Failed to mark source file {src} for deletion: {e}")
                        for marker in deleted_markers:
                            try:
                                original = marker.rsplit('.deleted.', 1)[0]
                                os.rename(marker, original)
                            except OSError:
                                pass
                        for dest_file in [os.path.join(dest_base, os.path.relpath(f, cache_path)) for f in hardlink_group]:
                            try:
                                os.remove(dest_file)
                            except OSError:
                                pass
                        return MoveOutcome.FAILED, 0
                
                for marker in deleted_markers:
                    try:
                        os.remove(marker)
                        logging.debug(f"Removed deleted marker: {marker}")
                    except OSError as e:
                        logging.debug(f"Could not remove deleted marker (will be cleaned up later): {e}")
            else:
                logging.error(f"Size mismatch after copying hardlinked files")
                for dest_file in [os.path.join(dest_base, os.path.relpath(f, cache_path)) for f in hardlink_group]:
                    try:
                        os.remove(dest_file)
                    except OSError:
                        pass
                if src_deleted_marker and os.path.exists(src_deleted_marker):
                    try:
                        original = src_deleted_marker.rsplit('.deleted.', 1)[0]
                        os.rename(src_deleted_marker, original)
                    except OSError:
                        pass
                return MoveOutcome.FAILED, 0

        log_record = logging.LogRecord(
            name='cache_mover',
            level=logging.INFO,
            pathname=__file__,
            lineno=0,
            msg=f"{'Would move' if dry_run else 'Moved'} hardlinked group ({len(hardlink_group)} files) {_format_bytes(file_size)}",
            args=(),
            exc_info=None
        )
        log_record.src = hardlink_group[0]
        log_record.dest = first_dest_final
        log_record.file_move = True
        logging.getLogger().handle(log_record)

        return MoveOutcome.MOVED, file_size
    except (OSError, IOError) as e:
        logging.error(f"Error moving hardlinked files: {e}")
        return MoveOutcome.FAILED, 0

def move_symlink(src, dest_base, config, dry_run=False, stop_event=None):
    if stop_event and stop_event.is_set():
        return MoveOutcome.SKIPPED, 0

    cache_path = config['Paths']['CACHE_PATH']
    backing_path = config['Paths']['BACKING_PATH']
    
    rel_path = os.path.relpath(src, cache_path)
    dest = os.path.join(dest_base, rel_path)
    dest_dir = os.path.dirname(dest)

    try:
        
        target = os.readlink(src)
        
        if not os.path.isabs(target):
            target = os.path.normpath(os.path.join(os.path.dirname(src), target))
        
        try:
            rel_target = os.path.relpath(target, cache_path)
            if not rel_target.startswith('..'):
                target = os.path.join(backing_path, rel_target)
                logging.debug(f"Symlink target {rel_target} is in cache, updating to point to backing storage: {target}")
        except ValueError:
            pass

        if not dry_run and not os.path.exists(dest_dir):
            makedirs_preserve_stats(os.path.dirname(src), dest_dir)

        if not dry_run:
            try:
                if os.path.lexists(dest):
                    os.remove(dest)
                
                os.symlink(target, dest)
                
                os.remove(src)
            except OSError as e:
                logging.error(f"Failed to move symlink {src}: {e}")
                if os.path.exists(dest):
                    try:
                        os.remove(dest)
                    except OSError:
                        pass
                return MoveOutcome.FAILED, 0

        log_record = logging.LogRecord(
            name='cache_mover',
            level=logging.INFO,
            pathname=__file__,
            lineno=0,
            msg=f"{'Would move' if dry_run else 'Moved'} symlink -> {target}",
            args=(),
            exc_info=None
        )
        log_record.src = src
        log_record.dest = dest
        log_record.file_move = True
        logging.getLogger().handle(log_record)

        return MoveOutcome.MOVED, 0
    except (OSError, IOError) as e:
        logging.error(f"Error moving symlink {src}: {e}")
        return MoveOutcome.FAILED, 0

# label: log name, func/arg: move call, path: file used for ordering, count: files it covers, size: bytes it frees on the cache
MoveTask = namedtuple('MoveTask', ['label', 'func', 'arg', 'path', 'count', 'size'])

def get_reclaimable_size(path, cache_device, link_count):
    try:
        file_stat = os.lstat(path)
        if file_stat.st_dev == cache_device and file_stat.st_nlink == link_count:
            return file_stat.st_blocks * 512
    except OSError as e:
        logging.warning(f"Error getting size of {path}: {e}")
    return 0

def get_bytes_to_free(config):
    threshold = config['Settings']['THRESHOLD_PERCENTAGE']
    target = config['Settings']['TARGET_PERCENTAGE']
    if threshold == 0 and target == 0:
        return float('inf')
    usage = shutil.disk_usage(config['Paths']['CACHE_PATH'])
    if (usage.used / usage.total) * 100 <= target:
        return 0
    return usage.used - usage.total * target / 100

def plan_moves(tasks, bytes_to_free):
    """Take tasks in order until their sizes add up to bytes_to_free."""
    planned = []
    planned_bytes = 0
    for task in tasks:
        if planned_bytes >= bytes_to_free:
            break
        planned.append(task)
        planned_bytes += task.size
    return planned

def build_tasks(files_to_move, config):
    regular_files, hardlink_groups, symlinks = files_to_move
    if not regular_files and not hardlink_groups and not symlinks:
        return []

    cache_device = os.stat(config['Paths']['CACHE_PATH']).st_dev
    tasks = [
        MoveTask(src, move_file, src, src, 1, get_reclaimable_size(src, cache_device, 1))
        for src in regular_files
    ]
    tasks += [
        MoveTask(f"hardlink_group_{identity}", move_hardlinked_files, group, group[0], len(group),
                 get_reclaimable_size(group[0], cache_device, len(group)))
        for identity, group in hardlink_groups.items()
    ]
    tasks += [MoveTask(f"symlink_{src}", move_symlink, src, src, 1, 0) for src in symlinks]

    if config['Settings'].get('MOVE_ORDER') == 'oldest':
        tasks.sort(key=lambda task: get_file_mtime(task.path, default=float('inf')))
        logging.info("Moving files oldest first (MOVE_ORDER: oldest)")
    return tasks

def move_files_concurrently(files_to_move, config, dry_run=False, stop_event=None, *, age_only=False):
    remaining = build_tasks(files_to_move, config)
    if not remaining:
        return 0, 0, 0, 0, 0

    backing_path = config['Paths']['BACKING_PATH']
    max_workers = config['Settings']['MAX_WORKERS']
    target_percentage = config['Settings']['TARGET_PERCENTAGE']

    moved_count = 0
    total_bytes_moved = 0
    failed_moves = 0
    start_time = time()

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        while remaining and not (stop_event and stop_event.is_set()):
            bytes_to_free = float('inf') if age_only else get_bytes_to_free(config)
            if bytes_to_free <= 0:
                logging.info(f"Target usage of {target_percentage}% reached.")
                break

            batch = plan_moves(remaining, bytes_to_free)
            remaining = remaining[len(batch):]
            planned_files = sum(task.count for task in batch)
            planned_bytes = sum(task.size for task in batch)
            if age_only:
                logging.info(f"Planned {planned_files} files that meet the age threshold")
            elif bytes_to_free == float('inf'):
                logging.info(f"Planned {planned_files} files ({_format_bytes(planned_bytes)}) to empty the cache")
            else:
                logging.info(
                    f"Planned {planned_files} files ({_format_bytes(planned_bytes)}) "
                    f"to free {_format_bytes(bytes_to_free)} (target {target_percentage}%)"
                )

            future_to_task = {
                executor.submit(task.func, task.arg, backing_path, config, dry_run, stop_event): task
                for task in batch
            }
            for future in as_completed(future_to_task):
                if stop_event and stop_event.is_set():
                    break
                task = future_to_task[future]
                try:
                    outcome, bytes_moved = future.result()
                    if outcome is MoveOutcome.MOVED:
                        moved_count += task.count
                        total_bytes_moved += bytes_moved
                    elif outcome is MoveOutcome.FAILED:
                        failed_moves += 1
                except Exception as e:
                    logging.error(f"Error processing {task.label}: {e}")
                    failed_moves += 1

            # Only the initial plan can be previewed without measuring actual space reclaimed.
            if dry_run:
                break

    stopped = stop_event and stop_event.is_set()
    if not age_only and not remaining and not dry_run and not stopped and 0 < get_bytes_to_free(config) < float('inf'):
        logging.warning(f"No files left to move, but cache usage is still above the {target_percentage}% target")

    elapsed_time = time() - start_time
    avg_speed = total_bytes_moved / elapsed_time if elapsed_time > 0 else 0

    if moved_count > 0:
        # Convert to MB/s for logging
        mb_per_second = avg_speed / (1024 * 1024)
        logging.info(
            f"{'Would move' if dry_run else 'Moved'} {moved_count} files ({_format_bytes(total_bytes_moved)}) "
            f"in {elapsed_time:.1f}s ({mb_per_second:.2f} MB/s)"
        )

    return moved_count, total_bytes_moved, elapsed_time, avg_speed, failed_moves
