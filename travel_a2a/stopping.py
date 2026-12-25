"""Clean stops: `docker stop` and Ctrl+C let a program finish what it is doing first."""
from __future__ import annotations

import signal
import threading
from typing import Callable

# How long running work may take after the signal. The containers get longer (stop_grace_period).
FINISH_SECONDS = 25.0


def on_stop(callback: Callable[[], None]) -> None:
    """Call ``callback`` once, in a thread of its own, at the first SIGTERM or SIGINT. A second
    signal ends the program at once. Only works in the main thread."""
    def stop(signum: int, _frame: object) -> None:
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        signal.signal(signal.SIGINT, signal.default_int_handler)
        threading.Thread(target=callback, name="stopping", daemon=True).start()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
