"""
X-Ray Background Worker

Handles async transmission of telemetry data to the X-Ray backend.
Implements fail-open design - never blocks or crashes the user's application.
"""

import threading
import queue
import time
import requests
import logging
from typing import Optional
from .models import IngestRequest, PipelineRun

logger = logging.getLogger("xray.sdk")


class BackgroundWorker:
    """
    Background worker thread for sending telemetry data.

    Features:
    - Non-blocking submission (uses queue)
    - Fail-open design (drops data if backend unavailable)
    - Configurable flush interval
    - Graceful shutdown with final flush
    - Queue size limits to prevent memory issues
    """

    def __init__(
        self,
        api_url: str,
        flush_interval_seconds: float = 1.0,
        max_queue_size: int = 1000,
        timeout_seconds: float = 1.0,
        max_retries: int = 2
    ):
        """
        Initialize the background worker.

        Args:
            api_url: Base URL of the X-Ray backend
            flush_interval_seconds: How often to flush the queue
            max_queue_size: Maximum items in queue (drops oldest if exceeded)
            timeout_seconds: HTTP request timeout
            max_retries: Number of retries for failed requests
        """
        self.api_url = api_url
        self.flush_interval = flush_interval_seconds
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries

        # Thread-safe queue
        self.queue: queue.Queue[PipelineRun] = queue.Queue(maxsize=max_queue_size)

        # Control flags
        self.stop_event = threading.Event()
        self.flush_event = threading.Event()  # For manual flush

        # Statistics
        self._stats = {
            "submitted": 0,
            "sent": 0,
            "dropped": 0,
            "errors": 0
        }
        self._stats_lock = threading.Lock()

        # Start the worker thread
        self.worker_thread = threading.Thread(target=self._run_loop, daemon=True, name="xray-worker")
        self.worker_thread.start()

        logger.debug(f"X-Ray worker started, sending to {api_url}")

    def submit(self, payload: PipelineRun) -> bool:
        """
        Submit a run update to the queue.

        Non-blocking. If queue is full, drops the oldest item and adds new one.

        Args:
            payload: PipelineRun to send

        Returns:
            True if submitted successfully, False if dropped
        """
        try:
            # Try to add to queue without blocking
            self.queue.put_nowait(payload)
            with self._stats_lock:
                self._stats["submitted"] += 1
            return True
        except queue.Full:
            # Queue is full - drop oldest and add new (fail-open behavior)
            try:
                self.queue.get_nowait()  # Remove oldest
                self.queue.put_nowait(payload)
                with self._stats_lock:
                    self._stats["dropped"] += 1
                    self._stats["submitted"] += 1
                logger.warning("X-Ray: Queue full, dropped oldest telemetry data")
                return True
            except queue.Empty:
                pass
            except queue.Full:
                logger.warning("X-Ray: Queue full, dropping telemetry data")
                with self._stats_lock:
                    self._stats["dropped"] += 1
                return False
        return False

    def flush_now(self) -> None:
        """Force an immediate flush of the queue."""
        self.flush_event.set()

    def shutdown(self, timeout: float = 2.0) -> None:
        """
        Gracefully shutdown the worker.

        Args:
            timeout: Maximum time to wait for shutdown
        """
        logger.debug("X-Ray worker shutting down...")
        self.stop_event.set()
        self.worker_thread.join(timeout=timeout)

        # Final flush attempt
        self._flush()
        logger.debug(f"X-Ray worker shutdown complete. Stats: {self.get_stats()}")

    def get_stats(self) -> dict:
        """Get worker statistics."""
        with self._stats_lock:
            return self._stats.copy()

    def _run_loop(self) -> None:
        """Main worker loop."""
        while not self.stop_event.is_set():
            # Wait for flush interval or manual flush
            self.flush_event.wait(timeout=self.flush_interval)
            self.flush_event.clear()

            self._flush()

    def _flush(self) -> None:
        """Flush all items in the queue."""
        if self.queue.empty():
            return

        # Deduplicate by run ID (keep latest version of each run)
        runs_to_send: dict[str, PipelineRun] = {}

        while not self.queue.empty():
            try:
                run_data = self.queue.get_nowait()
                runs_to_send[run_data.id] = run_data  # Latest wins
                self.queue.task_done()
            except queue.Empty:
                break

        # Send each unique run
        for run_id, run_data in runs_to_send.items():
            self._send_to_backend(run_data)

    def _send_to_backend(self, run_data: PipelineRun) -> bool:
        """
        Send a run to the backend.

        Args:
            run_data: PipelineRun to send

        Returns:
            True if successful, False otherwise
        """
        if not self.api_url:
            return False

        for attempt in range(self.max_retries + 1):
            try:
                payload = IngestRequest(run_update=run_data)
                json_data = payload.model_dump_json()

                response = requests.post(
                    f"{self.api_url}/ingest",
                    data=json_data,
                    headers={"Content-Type": "application/json"},
                    timeout=self.timeout_seconds
                )

                if response.status_code < 400:
                    with self._stats_lock:
                        self._stats["sent"] += 1
                    return True
                else:
                    logger.warning(f"X-Ray backend returned {response.status_code}: {response.text[:100]}")

            except requests.exceptions.Timeout:
                logger.debug(f"X-Ray request timeout (attempt {attempt + 1})")
            except requests.exceptions.ConnectionError:
                logger.debug(f"X-Ray connection error (attempt {attempt + 1})")
            except Exception as e:
                logger.debug(f"X-Ray ingestion error: {e}")
                break  # Don't retry on unknown errors

        with self._stats_lock:
            self._stats["errors"] += 1
        return False


class NoOpWorker:
    """A no-op worker for when X-Ray is disabled."""

    def submit(self, payload: PipelineRun) -> bool:
        return True

    def flush_now(self) -> None:
        pass

    def shutdown(self, timeout: float = 2.0) -> None:
        pass

    def get_stats(self) -> dict:
        return {"submitted": 0, "sent": 0, "dropped": 0, "errors": 0}
