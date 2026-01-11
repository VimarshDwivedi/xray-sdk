"""
X-Ray SDK Client

A lightweight, non-blocking SDK for capturing decision telemetry from multi-step pipelines.

Usage:
    from xray_system.sdk import xray, StepType, DecisionState

    # Start a pipeline run
    xray.start_run("my-pipeline", metadata={"input": "product_123"})

    # Track a step
    with xray.step("price_filter", StepType.FILTER, config={"max_price": 100}):
        for item in items:
            if item.price > 100:
                xray.record_decision(item.id, DecisionState.REJECTED, "PRICE_TOO_HIGH")
            else:
                xray.record_decision(item.id, DecisionState.KEPT, "PASS")

    # End the run
    xray.end_run()
"""

import logging
import uuid
import contextlib
import functools
import os
from datetime import datetime
from typing import Optional, Dict, Any, List, Callable, TypeVar, Union
from .models import (
    PipelineRun, RecordedStep, DecisionEvent, DecisionState,
    CaptureMode, StepType, Reason, StepStats, RunStatus,
    StepInput, StepOutput, ReasonHistogram
)
from .worker import BackgroundWorker

logger = logging.getLogger("xray.sdk")

# Type variable for decorator
F = TypeVar('F', bound=Callable[..., Any])


class XRayConfig:
    """Configuration for the X-Ray SDK."""

    def __init__(
        self,
        api_url: str = None,
        enabled: bool = True,
        default_capture_mode: CaptureMode = CaptureMode.FULL,
        flush_interval_seconds: float = 1.0,
        max_queue_size: int = 1000,
        sample_rate: float = 0.1,  # For SAMPLE mode
        timeout_seconds: float = 1.0,
        auto_end_on_error: bool = True,
        capture_inputs: bool = False,  # Whether to capture step inputs
        capture_outputs: bool = False,  # Whether to capture step outputs
    ):
        # Use environment variable if not provided
        self.api_url = api_url or os.environ.get("XRAY_API_URL", "http://localhost:8000")
        self.enabled = enabled and os.environ.get("XRAY_ENABLED", "true").lower() == "true"
        self.default_capture_mode = default_capture_mode
        self.flush_interval_seconds = flush_interval_seconds
        self.max_queue_size = max_queue_size
        self.sample_rate = sample_rate
        self.timeout_seconds = timeout_seconds
        self.auto_end_on_error = auto_end_on_error
        self.capture_inputs = capture_inputs
        self.capture_outputs = capture_outputs


class XRayClient:
    """
    Main X-Ray SDK client for instrumenting pipelines.

    Features:
    - Non-blocking telemetry (uses background thread)
    - Fail-open design (never crashes your app)
    - Multiple capture modes (FULL, SUMMARY, SAMPLE)
    - Decorator support for easy integration
    - Batch decision recording
    - Nested step support
    """

    def __init__(self, config: XRayConfig = None):
        """
        Initialize the X-Ray client.

        Args:
            config: XRayConfig object. If None, uses defaults with env vars.
        """
        self.config = config or XRayConfig()
        self._enabled = self.config.enabled

        # Initialize worker only if enabled
        self.worker = None
        if self._enabled:
            self.worker = BackgroundWorker(
                api_url=self.config.api_url,
                flush_interval_seconds=self.config.flush_interval_seconds,
                max_queue_size=self.config.max_queue_size,
                timeout_seconds=self.config.timeout_seconds
            )

        # State management
        self.current_run: Optional[PipelineRun] = None
        self.active_steps: List[RecordedStep] = []  # Stack for nested steps
        self._reason_counters: Dict[str, Dict[str, int]] = {}  # Step ID -> reason code -> count

    # Configuration

    def enable(self) -> None:
        """Enable X-Ray tracking."""
        self._enabled = True
        if not self.worker:
            self.worker = BackgroundWorker(
                api_url=self.config.api_url,
                flush_interval_seconds=self.config.flush_interval_seconds,
                max_queue_size=self.config.max_queue_size
            )
        logger.info("X-Ray SDK enabled")

    def disable(self) -> None:
        """Disable X-Ray tracking (no-op mode)."""
        self._enabled = False
        logger.info("X-Ray SDK disabled")

    def is_enabled(self) -> bool:
        """Check if X-Ray is enabled."""
        return self._enabled

    def configure(self, **kwargs) -> None:
        """Update configuration at runtime."""
        for key, value in kwargs.items():
            if hasattr(self.config, key):
                setattr(self.config, key, value)

    # Run Management

    def start_run(
        self,
        pipeline_name: str,
        metadata: Optional[Dict[str, Any]] = None,
        tags: Optional[List[str]] = None
    ) -> str:
        """
        Start a new pipeline run.

        Args:
            pipeline_name: Name of the pipeline (e.g., "competitor-discovery")
            metadata: Additional context (e.g., {"input_product": "MacBook"})
            tags: Tags for filtering (e.g., ["production", "v2"])

        Returns:
            Run ID (UUID string)

        Example:
            run_id = xray.start_run(
                "competitor-discovery",
                metadata={"input_product": "MacBook Pro Stand"},
                tags=["production"]
            )
        """
        if not self._enabled:
            return "disabled-run-id"

        run_id = str(uuid.uuid4())
        self.current_run = PipelineRun(
            id=run_id,
            pipeline_name=pipeline_name,
            start_time=datetime.utcnow(),
            metadata=metadata or {},
            tags=tags or []
        )
        self._sync()
        logger.debug(f"Started run {run_id} for pipeline '{pipeline_name}'")
        return run_id

    def end_run(
        self,
        status: Union[str, RunStatus] = RunStatus.COMPLETED,
        result: Optional[Dict[str, Any]] = None,
        error: Optional[str] = None
    ) -> None:
        """
        End the current pipeline run.

        Args:
            status: Final status (completed, failed, cancelled)
            result: Optional result data
            error: Error message if failed

        Example:
            xray.end_run(status="completed", result={"winner": "product_123"})
        """
        if not self.current_run:
            return

        self.current_run.end_time = datetime.utcnow()
        self.current_run.status = RunStatus(status) if isinstance(status, str) else status
        self.current_run.result = result
        self.current_run.error = error

        self._sync()
        logger.debug(f"Ended run {self.current_run.id} with status '{status}'")

    def get_current_run_id(self) -> Optional[str]:
        """Get the current run ID, if any."""
        return self.current_run.id if self.current_run else None

    # Step Management

    @contextlib.contextmanager
    def step(
        self,
        name: str,
        step_type: StepType,
        config: Dict[str, Any] = None,
        mode: CaptureMode = None,
        tags: Optional[List[str]] = None,
        capture_input: Optional[List[str]] = None  # List of candidate IDs entering
    ):
        """
        Context manager for tracking a pipeline step.

        Args:
            name: Step name (e.g., "price_filter")
            step_type: Type of step (FILTER, RANK, LLM, etc.)
            config: Step configuration (e.g., {"max_price": 100})
            mode: Capture mode (FULL, SUMMARY, SAMPLE)
            tags: Tags for this step
            capture_input: List of candidate IDs entering this step

        Example:
            with xray.step("price_filter", StepType.FILTER, config={"max_price": 100}):
                for item in items:
                    if item.price > 100:
                        xray.record_decision(item.id, DecisionState.REJECTED, "PRICE_TOO_HIGH")
                    else:
                        xray.record_decision(item.id, DecisionState.KEPT, "PASS")

        Yields:
            RecordedStep object (can be used for additional context)
        """
        step_obj = self._start_step_internal(name, step_type, config, mode, tags, capture_input)
        error_occurred = None
        try:
            yield step_obj
        except Exception as e:
            error_occurred = str(e)
            step_obj.error = error_occurred
            if self.config.auto_end_on_error:
                self.end_run(status=RunStatus.FAILED, error=error_occurred)
            raise
        finally:
            self._end_step_internal(step_obj, error_occurred)

    def _start_step_internal(
        self,
        name: str,
        step_type: StepType,
        config: Dict[str, Any],
        mode: CaptureMode,
        tags: Optional[List[str]],
        capture_input: Optional[List[str]]
    ) -> RecordedStep:
        """Internal: Start a step."""
        if not self.current_run:
            logger.warning("X-Ray: Attempted to start step without a run. Creating ad-hoc run.")
            self.start_run("ad-hoc-pipeline")

        effective_mode = mode or self.config.default_capture_mode

        step = RecordedStep(
            run_id=self.current_run.id,
            name=name,
            type=step_type,
            start_time=datetime.utcnow(),
            configuration={**(config or {}), "capture_mode": effective_mode.value},
            tags=tags or []
        )

        # Capture input if provided
        if capture_input:
            step.step_input = StepInput(
                candidate_ids=capture_input,
                total_count=len(capture_input)
            )

        self.active_steps.append(step)
        self._reason_counters[step.id] = {}

        return step

    def _end_step_internal(self, step: RecordedStep, error: Optional[str] = None) -> None:
        """Internal: End a step."""
        step.end_time = datetime.utcnow()
        step.stats.duration_ms = (step.end_time - step.start_time).total_seconds() * 1000

        # Build reason histogram
        if step.id in self._reason_counters:
            total = sum(self._reason_counters[step.id].values())
            step.reason_histogram = [
                ReasonHistogram(
                    reason_code=code,
                    count=count,
                    percentage=round(count / total * 100, 2) if total > 0 else 0
                )
                for code, count in sorted(
                    self._reason_counters[step.id].items(),
                    key=lambda x: x[1],
                    reverse=True
                )
            ]
            del self._reason_counters[step.id]

        # Remove from active steps
        if step in self.active_steps:
            self.active_steps.remove(step)

        # Add to run history
        self.current_run.steps.append(step)
        self._sync()

    # Decision Recording

    def record_decision(
        self,
        candidate_id: str,
        state: DecisionState,
        reason_code: str,
        reason_msg: Optional[str] = None,
        score: Optional[float] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> None:
        """
        Record a decision for a candidate.

        Args:
            candidate_id: Unique identifier for the candidate
            state: Decision state (KEPT, REJECTED, SELECTED, ERROR)
            reason_code: Machine-readable reason code (e.g., "PRICE_TOO_HIGH")
            reason_msg: Human-readable message (optional)
            score: Relevance/confidence score (optional)
            metadata: Additional context (optional)

        Example:
            xray.record_decision(
                "product_123",
                DecisionState.REJECTED,
                "PRICE_TOO_HIGH",
                "Price $150 exceeds max $100",
                metadata={"actual_price": 150}
            )
        """
        if not self._enabled or not self.active_steps:
            return

        current_step = self.active_steps[-1]
        mode = current_step.configuration.get("capture_mode", CaptureMode.FULL.value)

        # Always update counters
        current_step.stats.input_count += 1
        if state == DecisionState.SELECTED or state == DecisionState.KEPT:
            current_step.stats.output_count += 1
        elif state == DecisionState.ERROR:
            current_step.stats.error_count += 1
            current_step.stats.dropped_count += 1
        else:
            current_step.stats.dropped_count += 1

        # Track reason codes for histogram
        if current_step.id in self._reason_counters:
            self._reason_counters[current_step.id][reason_code] = \
                self._reason_counters[current_step.id].get(reason_code, 0) + 1

        # Determine if we should capture this decision
        should_capture = self._should_capture_decision(mode, state, candidate_id)

        if should_capture:
            decision = DecisionEvent(
                candidate_id=candidate_id,
                state=state,
                score=score,
                reason=Reason(code=reason_code, message=reason_msg, metadata=metadata or {}),
                metadata=metadata or {}
            )
            current_step.decisions.append(decision)

    def _should_capture_decision(self, mode: str, state: DecisionState, candidate_id: str) -> bool:
        """Determine if a decision should be captured based on mode."""
        if mode == CaptureMode.FULL.value:
            return True
        elif mode == CaptureMode.SUMMARY.value:
            return False  # Summary mode only wants stats
        elif mode == CaptureMode.SAMPLE.value:
            # Capture all SELECTED/KEPT, sample REJECTED
            if state in (DecisionState.SELECTED, DecisionState.KEPT):
                return True
            # Deterministic sampling based on candidate ID
            return (hash(candidate_id) % 100) < (self.config.sample_rate * 100)
        elif mode == CaptureMode.OFF.value:
            return False
        return True

    def record_decisions_batch(
        self,
        decisions: List[Dict[str, Any]]
    ) -> None:
        """
        Record multiple decisions at once.

        Args:
            decisions: List of decision dicts with keys:
                - candidate_id (required)
                - state (required)
                - reason_code (required)
                - reason_msg (optional)
                - score (optional)
                - metadata (optional)

        Example:
            xray.record_decisions_batch([
                {"candidate_id": "p1", "state": DecisionState.KEPT, "reason_code": "PASS"},
                {"candidate_id": "p2", "state": DecisionState.REJECTED, "reason_code": "PRICE_TOO_HIGH"},
            ])
        """
        for d in decisions:
            self.record_decision(
                candidate_id=d["candidate_id"],
                state=d["state"],
                reason_code=d["reason_code"],
                reason_msg=d.get("reason_msg"),
                score=d.get("score"),
                metadata=d.get("metadata")
            )

    def keep(self, candidate_id: str, reason_code: str = "PASS", **kwargs) -> None:
        """Shorthand for recording a KEPT decision."""
        self.record_decision(candidate_id, DecisionState.KEPT, reason_code, **kwargs)

    def reject(self, candidate_id: str, reason_code: str, reason_msg: str = None, **kwargs) -> None:
        """Shorthand for recording a REJECTED decision."""
        self.record_decision(candidate_id, DecisionState.REJECTED, reason_code, reason_msg, **kwargs)

    def select(self, candidate_id: str, reason_code: str = "SELECTED", **kwargs) -> None:
        """Shorthand for recording a SELECTED decision."""
        self.record_decision(candidate_id, DecisionState.SELECTED, reason_code, **kwargs)

    def error(self, candidate_id: str, reason_code: str, reason_msg: str = None, **kwargs) -> None:
        """Shorthand for recording an ERROR decision."""
        self.record_decision(candidate_id, DecisionState.ERROR, reason_code, reason_msg, **kwargs)

    # Decorators

    def track_step(
        self,
        name: str = None,
        step_type: StepType = StepType.OTHER,
        config: Dict[str, Any] = None,
        mode: CaptureMode = None
    ) -> Callable[[F], F]:
        """
        Decorator to track a function as a pipeline step.

        Args:
            name: Step name (defaults to function name)
            step_type: Type of step
            config: Step configuration
            mode: Capture mode

        Example:
            @xray.track_step("price_filter", StepType.FILTER, config={"max_price": 100})
            def filter_by_price(items, max_price=100):
                return [item for item in items if item.price <= max_price]
        """
        def decorator(func: F) -> F:
            @functools.wraps(func)
            def wrapper(*args, **kwargs):
                step_name = name or func.__name__
                with self.step(step_name, step_type, config, mode):
                    return func(*args, **kwargs)
            return wrapper
        return decorator

    def track_run(
        self,
        pipeline_name: str = None,
        metadata_extractor: Callable[..., Dict[str, Any]] = None
    ) -> Callable[[F], F]:
        """
        Decorator to track a function as a complete pipeline run.

        Args:
            pipeline_name: Name of the pipeline (defaults to function name)
            metadata_extractor: Function to extract metadata from args/kwargs

        Example:
            @xray.track_run("competitor-discovery")
            def run_pipeline(input_product: str):
                # ... pipeline logic ...
                return result
        """
        def decorator(func: F) -> F:
            @functools.wraps(func)
            def wrapper(*args, **kwargs):
                name = pipeline_name or func.__name__
                metadata = {}
                if metadata_extractor:
                    try:
                        metadata = metadata_extractor(*args, **kwargs)
                    except Exception:
                        pass

                self.start_run(name, metadata=metadata)
                try:
                    result = func(*args, **kwargs)
                    self.end_run(status=RunStatus.COMPLETED, result={"output": str(result)[:100]})
                    return result
                except Exception as e:
                    self.end_run(status=RunStatus.FAILED, error=str(e))
                    raise
            return wrapper
        return decorator

    # Internal

    def _sync(self) -> None:
        """Send current state to the background worker."""
        if self._enabled and self.worker and self.current_run:
            # Create a copy to avoid race conditions
            self.worker.submit(self.current_run.model_copy(deep=True))

    def flush(self) -> None:
        """Force flush all pending data to the backend."""
        if self.worker:
            self.worker.flush_now()

    def shutdown(self) -> None:
        """Gracefully shutdown the SDK."""
        if self.worker:
            self.worker.shutdown()

    # Context Helpers

    def add_run_metadata(self, key: str, value: Any) -> None:
        """Add metadata to the current run."""
        if self.current_run:
            self.current_run.metadata[key] = value

    def add_run_tag(self, tag: str) -> None:
        """Add a tag to the current run."""
        if self.current_run and tag not in self.current_run.tags:
            self.current_run.tags.append(tag)

    def get_current_step(self) -> Optional[RecordedStep]:
        """Get the current active step, if any."""
        return self.active_steps[-1] if self.active_steps else None


# Global Singleton

# Default configuration from environment
_default_config = XRayConfig()

# Global singleton instance
xray = XRayClient(config=_default_config)


# Convenience Functions

def configure(**kwargs) -> None:
    """Configure the global X-Ray instance."""
    xray.configure(**kwargs)


def enable() -> None:
    """Enable the global X-Ray instance."""
    xray.enable()


def disable() -> None:
    """Disable the global X-Ray instance."""
    xray.disable()
