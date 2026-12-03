"""Give each dashboard server one background pipeline shared across browsers."""

import atexit
import logging
import os
from pathlib import Path
from tempfile import gettempdir
from threading import Event, Thread

from .embedded import BOOTSTRAP, start_broker, stop_broker
from .pipeline import run_pipeline
from .store import initialize

LOG = logging.getLogger(__name__)


class LiveRuntime:
    def __init__(self) -> None:
        root = Path(os.getenv("COLDCHAIN_DATA_DIR", f"{gettempdir()}/ids706-coldchain"))
        self.path = root / "telemetry.sqlite3"
        self.error = None
        self.stop = Event()
        initialize(self.path)
        self.thread = Thread(target=self._run, args=(root,), name="coldchain-runtime", daemon=True)
        self.thread.start()
        atexit.register(self.close)

    def close(self) -> None:
        self.stop.set()
        self.thread.join(timeout=12)

    def _run(self, root: Path) -> None:
        external = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        if external:
            run_pipeline(external, self.path, self.stop)
            return

        while not self.stop.is_set():
            broker = None
            pipeline = None
            pipeline_stop = Event()
            try:
                broker = start_broker(root)
                self.error = None
                if self.stop.is_set():
                    return
                pipeline = Thread(
                    target=run_pipeline, args=(BOOTSTRAP, self.path, pipeline_stop), daemon=True
                )
                pipeline.start()
                while not self.stop.wait(1):
                    if broker.poll() is not None or not pipeline.is_alive():
                        raise RuntimeError("Kafka or its workers stopped. See broker.log.")
            except Exception as error:
                self.error = str(error)
                LOG.exception("Embedded pipeline stopped")
            finally:
                pipeline_stop.set()
                if pipeline:
                    pipeline.join(timeout=12)
                if broker:
                    stop_broker(broker)
            self.stop.wait(10)
