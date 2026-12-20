#!/usr/bin/env python3

import argparse
import logging
import signal
import sys

from cache_mover.config import load_config
from cache_mover.logging_setup import setup_logging
from cache_mover.instance_lock import InstanceAlreadyRunning, acquire_instance_lock
from cache_mover.updater import auto_update
from cache_mover.notifications import NotificationManager
from cache_mover.cleanup import CleanupManager
from cache_mover.hook import run_post_move_command
from cache_mover.temp_file_cleanup import cleanup_orphaned_temp_files

def display_art():
    art = """
◢◤◢◤◢◤ ███╗░░░███╗░█████╗░███╗░░██╗░██████╗ ◢◤◢◤◢◤
◢◤◢◤◢◤ ████╗░████║██╔══██╗████╗░██║██╔════╝ ◢◤◢◤◢◤
◢◤◢◤◢◤ ██╔████╔██║███████║██╔██╗██║╚█████╗░ ◢◤◢◤◢◤
◢◤◢◤◢◤ ██║╚██╔╝██║██╔══██║██║╚████║░╚═══██╗ ◢◤◢◤◢◤
◢◤◢◤◢◤ ██║░╚═╝░██║██║░░██║██║░╚███║██████╔╝ ◢◤◢◤◢◤
◢◤◢◤◢◤ ╚═╝░░░░░╚═╝╚═╝░░╚═╝╚═╝░░╚══╝╚═════╝░ ◢◤◢◤◢◤
"""
    print(art)

def main():
    display_art()

    parser = argparse.ArgumentParser(description='MergerFS Cache Mover')
    parser.add_argument('--dry-run', action='store_true', help='Show what would be moved without moving')
    parser.add_argument('--console-log', action='store_true', help='Log to console in addition to file')
    parser.add_argument('--config', help='Path to config)')
    args = parser.parse_args()

    try:
        config = load_config(args.config)
    except Exception as e:
        print(f"Error loading configuration: {e}", file=sys.stderr)
        sys.exit(1)

    logger = setup_logging(config, args.console_log)

    instance_id = config['Settings'].get('INSTANCE_ID')
    try:
        lock = acquire_instance_lock(instance_id)
    except InstanceAlreadyRunning:
        if instance_id:
            logger.error("Another instance is already running and blocks instance ID %r", instance_id)
        else:
            logger.error("Another instance is already running")
        sys.exit(1)
    except OSError as error:
        logger.error("Unable to acquire the instance lock: %s", error)
        sys.exit(1)

    with lock:
        run_mover(config, args.dry_run, logger)


def run_mover(config, dry_run, logger):
    notification_mgr = NotificationManager(config)
    cleanup_mgr = CleanupManager(config, dry_run)

    if config['Settings'].get('AUTO_UPDATE', False):
        if not auto_update(config):
            logger.warning("Auto-update failed or was skipped")

    # Cleanup possible orphaned temp files from previous runs
    cleanup_orphaned_temp_files(
        config['Paths']['BACKING_PATH'],
        config['Settings']['EXCLUDED_DIRS'],
        dry_run=dry_run
    )

    try:
        current_usage, needs_cleanup = cleanup_mgr.check_usage()
        age_only = not needs_cleanup and cleanup_mgr.age_threshold_days > 0

        # Fix: Empty cache mode should still notify if NOTIFY_THRESHOLD
        empty_cache_mode = (cleanup_mgr.threshold == 0 and cleanup_mgr.target == 0)
        
        if not dry_run and not needs_cleanup and not age_only:
            logger.info("Cache usage below threshold")
            notification_mgr.notify_threshold_not_met(current_usage, cleanup_mgr.threshold)
            sys.exit(0)

        def signal_handler(signum, frame):
            logger.info("Received signal to stop")
            cleanup_mgr.stop()
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

        result = cleanup_mgr.run_cleanup(age_only=age_only)
        if not dry_run:
            if result:
                moved_count, final_usage, total_bytes, elapsed_time, avg_speed, failed_moves = result
                command = config['Settings']['POST_MOVE_COMMAND']
                if command and cleanup_mgr.stop_event.is_set():
                    logger.info("Skipping post-move command because the move was interrupted")
                elif command and failed_moves:
                    logger.warning("Skipping post-move command because %d move operations failed", failed_moves)
                elif command and moved_count:
                    run_post_move_command(command, cleanup_mgr.stop_event)
                notification_mgr.notify_completion(
                    moved_count=moved_count,
                    final_usage=final_usage,
                    total_bytes=total_bytes,
                    elapsed_time=elapsed_time,
                    avg_speed=avg_speed
                )
            elif empty_cache_mode:
                # Fix: Empty cache mode should still notify if NOTIFY_THRESHOLD
                logger.info("Empty cache mode: no files found to move")
                notification_mgr.notify_threshold_not_met(current_usage, cleanup_mgr.threshold)
            elif age_only:
                notification_mgr.notify_threshold_not_met(current_usage, cleanup_mgr.threshold)
        elif dry_run and result:
            logger.info("DRY RUN: Skipping notification")

    except Exception as e:
        logger.error(f"Error during execution: {e}")
        notification_mgr.notify_error(str(e))
        raise

if __name__ == '__main__':
    main()
