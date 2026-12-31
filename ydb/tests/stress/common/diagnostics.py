"""Opt-in Python thread dumps for standalone stability workloads."""

from contextlib import contextmanager
import faulthandler
import os


@contextmanager
def timeout_diagnostics():
    path = os.getenv("YDB_STRESS_STACK_FILE")
    delay = os.getenv("YDB_STRESS_DUMP_AFTER")
    if not path or not delay:
        yield None
        return

    # The native watchdog can dump all Python threads even when the GIL is stuck.
    # Keep it armed through driver and pool shutdown. Never write to workload stderr.
    with open(path, "a") as output:
        faulthandler.dump_traceback_later(float(delay), file=output)
        try:
            yield output
        finally:
            faulthandler.cancel_dump_traceback_later()
