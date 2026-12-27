"""The real worker, with tasks that take the same time on any machine.

Faults only matter if they hit tasks half done. Getting that from computation alone made slow machines
exceed the execution limit, so the computation is small and most of the duration is waiting.
"""

import json
import time
from random import Random

from scheduler.worker import runtime
from scheduler.worker.workload import Cancelled, execute


def execute_slowly(payload, cancelled=lambda: False):
    # The same task always takes the same time, in any attempt. Long tasks are the ones that faults
    # interrupt; short ones finish between a cancellation and the heartbeat that announces it.
    random = Random(json.dumps(payload, sort_keys=True))
    duration = random.choice([random.uniform(0.05, 0.4), random.uniform(1, 3)])
    deadline = time.monotonic() + duration
    while time.monotonic() < deadline:
        if cancelled():
            raise Cancelled()
        time.sleep(0.02)
    return execute(payload, cancelled)


if __name__ == "__main__":
    runtime.execute = execute_slowly
    runtime.main()
