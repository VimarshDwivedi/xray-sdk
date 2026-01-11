"""
X-Ray SDK - Decision Observability for Non-Deterministic Pipelines

A lightweight SDK for capturing and debugging decision-making in multi-step
pipelines, especially those involving LLMs, search, and ranking systems.

Quick Start:
    from xray_system.sdk import xray, StepType, DecisionState

    # Start tracking a pipeline run
    xray.start_run("my-pipeline", metadata={"input": "query"})

    # Track a filtering step
    with xray.step("price_filter", StepType.FILTER):
        for item in items:
            if item.price > 100:
                xray.reject(item.id, "PRICE_TOO_HIGH", f"${item.price} > $100")
            else:
                xray.keep(item.id)

    # End the run
    xray.end_run()

Configuration:
    # Via environment variables
    XRAY_API_URL=http://localhost:8000
    XRAY_ENABLED=true

    # Or programmatically
    from xray_system.sdk import xray, XRayConfig
    xray.configure(api_url="http://myserver:8000", default_capture_mode=CaptureMode.SUMMARY)
"""

# Main client
from .client import (
    XRayClient,
    XRayConfig,
    xray,
    configure,
    enable,
    disable,
)

# Data models
from .models import (
    # Enums
    StepType,
    DecisionState,
    CaptureMode,
    RunStatus,
    # Models
    Reason,
    DecisionEvent,
    StepStats,
    RecordedStep,
    PipelineRun,
    ReasonHistogram,
    StepInput,
    StepOutput,
    # API models
    IngestRequest,
    IngestResponse,
    QueryParams,
    StepQueryResult,
    PipelineStats,
)

# Version
__version__ = "0.1.0"

# Public API
__all__ = [
    # Client
    "XRayClient",
    "XRayConfig",
    "xray",
    "configure",
    "enable",
    "disable",
    # Enums
    "StepType",
    "DecisionState",
    "CaptureMode",
    "RunStatus",
    # Models
    "Reason",
    "DecisionEvent",
    "StepStats",
    "RecordedStep",
    "PipelineRun",
    "ReasonHistogram",
    "StepInput",
    "StepOutput",
    # API
    "IngestRequest",
    "IngestResponse",
    "QueryParams",
    "StepQueryResult",
    "PipelineStats",
    # Version
    "__version__",
]
