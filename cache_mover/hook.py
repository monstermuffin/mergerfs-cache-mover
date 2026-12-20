import logging
import os
import signal
import subprocess


def run_post_move_command(command, stop_event):
    if stop_event.is_set():
        return

    logging.info("Running post-move command")
    try:
        # Give the command its own process group so we can stop scripts and their children.
        with subprocess.Popen(command, start_new_session=True) as process:
            while not stop_event.is_set():
                try:
                    returncode = process.wait(timeout=0.25)
                    break
                except subprocess.TimeoutExpired:
                    continue

            if stop_event.is_set():
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                    process.wait(timeout=5)
                except ProcessLookupError:
                    pass
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                raise RuntimeError("Post-move command interrupted")

            if returncode:
                raise RuntimeError(f"Post-move command exited with status {returncode}")
    except OSError as e:
        raise RuntimeError(f"Could not execute post-move command: {e}") from e

    logging.info("Post-move command completed")
