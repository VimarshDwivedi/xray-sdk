from enum import Enum
from typing import List, Dict, Optional, Any, Union
from pydantic import BaseModel, Field
from datetime import datetime
import uuid

# Enums

class StepType(str, Enum):
    """Types of pipeline steps that can be tracked."""
    FILTER = "filter"           # Hard filters (price, category, etc.)
    RANK = "rank"               # Scoring/ranking steps
    LLM = "llm"                 # LLM-based processing
    SELECT = "select"           # Final selection step
    GENERATOR = "generator"     # Content generation
    RETRIEVAL = "retrieval"     # Search/retrieval from database
    TRANSFORM = "transform"     # Data transformation
    VALIDATION = "validation"   # Input/output validation
    ENRICHMENT = "enrichment"   # Data enrichment
    AGGREGATION = "aggregation" # Combining multiple sources
    API_CALL = "api_call"       # External API calls
    OTHER = "other"             # Catch-all for custom steps


class DecisionState(str, Enum):
    """Possible states for a decision on a candidate."""
    KEPT = "kept"               # Candidate passed this step
    REJECTED = "rejected"       # Candidate was filtered out
    SELECTED = "selected"       # Candidate was chosen as final result
    DEFERRED = "deferred"       # Decision postponed to later step
    ERROR = "error"             # Error occurred processing this candidate


class CaptureMode(str, Enum):
    """Controls how much data is captured for a step."""
    FULL = "full"               # Capture all decisions (dev/debug)
    SUMMARY = "summary"         # Only stats + reason histogram (production)
    SAMPLE = "sample"           # Sample of decisions (balanced)
    OFF = "off"                 # No capture (disabled)


class RunStatus(str, Enum):
    """Status of a pipeline run."""
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


# Data Models

class Reason(BaseModel):
    """Structured reason for a decision."""
    code: str                                           # Machine-readable code (e.g., "PRICE_TOO_HIGH")
    message: Optional[str] = None                       # Human-readable message
    metadata: Dict[str, Any] = Field(default_factory=dict)  # Additional context

    class Config:
        json_schema_extra = {
            "example": {
                "code": "PRICE_TOO_HIGH",
                "message": "Price $150 exceeds max $100",
                "metadata": {"actual_price": 150, "max_price": 100}
            }
        }


class DecisionEvent(BaseModel):
    """A single decision made on a candidate."""
    candidate_id: str                                   # Unique identifier for the candidate
    state: DecisionState                                # What happened to this candidate
    score: Optional[float] = None                       # Optional relevance/confidence score
    reason: Optional[Reason] = None                     # Why this decision was made
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    metadata: Dict[str, Any] = Field(default_factory=dict)  # Additional candidate context

    class Config:
        json_schema_extra = {
            "example": {
                "candidate_id": "product_123",
                "state": "rejected",
                "score": 0.3,
                "reason": {"code": "LOW_RELEVANCE", "message": "Score below threshold"}
            }
        }


class ReasonHistogram(BaseModel):
    """Aggregated count of reason codes for SUMMARY mode."""
    reason_code: str
    count: int
    percentage: float


class StepStats(BaseModel):
    """Statistics for a pipeline step."""
    input_count: int = 0                    # Total candidates entering this step
    output_count: int = 0                   # Candidates that passed
    dropped_count: int = 0                  # Candidates that were rejected
    error_count: int = 0                    # Candidates that errored
    duration_ms: float = 0.0                # Time taken for this step

    # Computed properties
    @property
    def drop_rate(self) -> float:
        """Calculate the drop rate for this step."""
        if self.input_count == 0:
            return 0.0
        return round((self.input_count - self.output_count) / self.input_count, 4)

    @property
    def pass_rate(self) -> float:
        """Calculate the pass rate for this step."""
        return round(1 - self.drop_rate, 4)


class StepInput(BaseModel):
    """Captures the input to a step (for debugging)."""
    candidate_ids: List[str] = Field(default_factory=list)  # IDs of input candidates
    sample_data: Optional[Dict[str, Any]] = None            # Sample of actual data
    total_count: int = 0


class StepOutput(BaseModel):
    """Captures the output of a step (for debugging)."""
    candidate_ids: List[str] = Field(default_factory=list)  # IDs of output candidates
    sample_data: Optional[Dict[str, Any]] = None            # Sample of actual data
    total_count: int = 0


class RecordedStep(BaseModel):
    """A recorded pipeline step with all its decisions."""
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    run_id: str
    name: str                                               # Step name (e.g., "price_filter")
    type: StepType                                          # Step type
    start_time: datetime
    end_time: Optional[datetime] = None
    configuration: Dict[str, Any] = Field(default_factory=dict)  # Step config (thresholds, etc.)

    # Decision data (may be empty in SUMMARY mode)
    decisions: List[DecisionEvent] = Field(default_factory=list)

    # Statistics (always captured)
    stats: StepStats = Field(default_factory=StepStats)

    # Reason histogram (for SUMMARY mode)
    reason_histogram: List[ReasonHistogram] = Field(default_factory=list)

    # Optional input/output snapshots
    step_input: Optional[StepInput] = None
    step_output: Optional[StepOutput] = None

    # Tags for filtering
    tags: List[str] = Field(default_factory=list)

    # Error information if step failed
    error: Optional[str] = None

    class Config:
        json_schema_extra = {
            "example": {
                "name": "price_filter",
                "type": "filter",
                "configuration": {"max_price": 100},
                "stats": {"input_count": 100, "output_count": 75, "dropped_count": 25}
            }
        }


class PipelineRun(BaseModel):
    """A complete pipeline execution record."""
    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    pipeline_name: str                                      # Name of the pipeline
    start_time: datetime
    end_time: Optional[datetime] = None
    status: RunStatus = RunStatus.RUNNING

    # Metadata for filtering/context
    metadata: Dict[str, Any] = Field(default_factory=dict)
    tags: List[str] = Field(default_factory=list)

    # The steps in this run
    steps: List[RecordedStep] = Field(default_factory=list)

    # Final result (optional)
    result: Optional[Dict[str, Any]] = None

    # Error information if run failed
    error: Optional[str] = None

    # Computed properties
    @property
    def duration_ms(self) -> float:
        """Total duration of the run in milliseconds."""
        if self.end_time and self.start_time:
            return (self.end_time - self.start_time).total_seconds() * 1000
        return 0.0

    @property
    def total_input(self) -> int:
        """Total candidates that entered the first step."""
        if self.steps:
            return self.steps[0].stats.input_count
        return 0

    @property
    def total_output(self) -> int:
        """Total candidates that exited the last step."""
        if self.steps:
            return self.steps[-1].stats.output_count
        return 0

    class Config:
        json_schema_extra = {
            "example": {
                "pipeline_name": "competitor-discovery",
                "status": "completed",
                "metadata": {"input_product": "MacBook Pro Stand"}
            }
        }


# API Payloads

class IngestRequest(BaseModel):
    """Request payload for ingesting run data."""
    run_update: Optional[PipelineRun] = None


class IngestResponse(BaseModel):
    """Response from ingest endpoint."""
    status: str
    run_id: Optional[str] = None
    message: Optional[str] = None


class QueryParams(BaseModel):
    """Common query parameters."""
    pipeline_name: Optional[str] = None
    step_type: Optional[StepType] = None
    min_drop_rate: float = 0.0
    max_drop_rate: float = 1.0
    from_date: Optional[datetime] = None
    to_date: Optional[datetime] = None
    tags: List[str] = Field(default_factory=list)
    limit: int = 100
    offset: int = 0


class StepQueryResult(BaseModel):
    """Result from step query."""
    run_id: str
    pipeline: str
    step_name: str
    step_type: StepType
    input_count: int
    output_count: int
    drop_rate: float
    duration_ms: float
    top_reason: str
    timestamp: datetime


class PipelineStats(BaseModel):
    """Aggregated statistics for a pipeline."""
    pipeline_name: str
    total_runs: int
    avg_duration_ms: float
    avg_drop_rate: float
    success_rate: float
    common_failure_reasons: List[Dict[str, Any]]
