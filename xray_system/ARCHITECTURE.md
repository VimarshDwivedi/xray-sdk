# X-Ray: Architecture & Design

## 1. Core Problem & Philosophy
Modern usage of LLMs and multi-step pipelines has introduced **non-deterministic** failures.
Traditional tracing (OpenTelemetry) captures *latency* and *errors* (stack traces), but fails to capture *logic* and *outcomes*.

If a pipeline yields a "Bad Match", it is rarely an exception; it is a valid code path taken for the wrong reasons. X-Ray is designed to answer **WHY** a specific decision was made.

---

## 2. System Architecture Diagram

```
+------------------------------------------------------------------+
|                        DEVELOPER'S APPLICATION                    |
+------------------------------------------------------------------+
|                                                                    |
|   +------------------+    +------------------+    +-------------+  |
|   |   Step 1:        |    |   Step 2:        |    |  Step 3:    |  |
|   |   Keyword Gen    |--->|   Filter         |--->|  Rank/Select|  |
|   |   (LLM)          |    |   (Rules)        |    |  (LLM)      |  |
|   +--------+---------+    +--------+---------+    +------+------+  |
|            |                       |                     |         |
|            v                       v                     v         |
|   +----------------------------------------------------------+    |
|   |                     X-RAY SDK                             |    |
|   |  xray.start_run() -> xray.step() -> xray.keep/reject()   |    |
|   +---------------------------+------------------------------+    |
|                               |                                    |
+------------------------------------------------------------------+
                                | Background Thread (async, non-blocking)
                                v
+------------------------------------------------------------------+
|                        X-RAY BACKEND                              |
+------------------------------------------------------------------+
|   +------------------+    +------------------+    +-------------+  |
|   |   /ingest        |    |   In-Memory      |    |  /runs      |  |
|   |   (POST)         |--->|   Store          |--->|  /steps     |  |
|   |                  |    |                  |    |  /debug     |  |
|   +------------------+    +------------------+    +-------------+  |
+------------------------------------------------------------------+
                                |
                                v
+------------------------------------------------------------------+
|                     STREAMLIT DASHBOARD                           |
|   +------------------+    +------------------+    +-------------+  |
|   |   Funnel View    |    |   Step Analytics |    |  Candidate  |  |
|   |                  |    |                  |    |  Trace      |  |
|   +------------------+    +------------------+    +-------------+  |
+------------------------------------------------------------------+
```

---

## 3. Data Model

We model the world not as "spans" but as **Funnel Steps**.

### Core Entities

```
+-------------------+       +-------------------+       +-------------------+
|   PipelineRun     |       |   RecordedStep    |       |   DecisionEvent   |
+-------------------+       +-------------------+       +-------------------+
| id: UUID          |1     *| id: UUID          |1     *| candidate_id: str |
| pipeline_name     |------>| run_id: UUID      |------>| state: enum       |
| status: enum      |       | name: string      |       | score: float?     |
| start_time        |       | type: StepType    |       | reason: Reason    |
| end_time          |       | stats: StepStats  |       | timestamp         |
| metadata: dict    |       | decisions: []     |       | metadata: dict    |
| tags: []          |       | config: dict      |       +-------------------+
| steps: []         |       +-------------------+
+-------------------+
                                    |
                                    v
                            +-------------------+
                            |   StepStats       |
                            +-------------------+
                            | input_count: int  |
                            | output_count: int |
                            | dropped_count: int|
                            | duration_ms: float|
                            | drop_rate: float  | (computed)
                            +-------------------+
```

### State Transitions
```
                    +--------+
                    | KEPT   |  --> Passed this step
                    +--------+
                         ^
                         |
    Input -----> Decision Point
                         |
                         v
                    +----------+
                    | REJECTED |  --> Filtered out (with reason)
                    +----------+
                         |
                         v
                    +----------+
                    | SELECTED |  --> Final winner
                    +----------+
```

### Data Model Rationale

| Choice | Why | Alternative Considered |
|--------|-----|------------------------|
| Structured `reason_code` | Enables queries like `reason_code = 'PRICE_TOO_HIGH'` | Free-text logs (unqueryable) |
| Pre-computed `input/output` counts | O(1) drop-rate calculation | Counting from logs (O(N), slow) |
| `StepType` enum | Cross-pipeline queries possible | Free-text step names (inconsistent) |
| Separate `Decision` entities | Can trace individual items | Only aggregate stats (no tracing) |

---

## 4. Debugging Walkthrough

**Scenario:** A phone case is matched against a laptop stand.

**Investigation Steps:**

```
Step 1: Find the run
---------------------------------------------------------
GET /runs?pipeline_name=competitor-discovery&limit=10

Response: List of recent runs with run_ids

Step 2: View the funnel
---------------------------------------------------------
GET /debug/run/{run_id}/funnel

Response:
{
  "steps": [
    {"step_name": "keyword_gen", "input": 1, "output": 20, "drop_rate": 0},
    {"step_name": "retrieval", "input": 20, "output": 500, "drop_rate": 0},
    {"step_name": "price_filter", "input": 500, "output": 50, "drop_rate": 0.9},
    {"step_name": "category_filter", "input": 50, "output": 20, "drop_rate": 0.6},
    {"step_name": "llm_rank", "input": 20, "output": 1, "drop_rate": 0.95}
  ]
}

Step 3: Trace the bad candidate
---------------------------------------------------------
GET /debug/candidate/phone_case_123

Response:
{
  "decisions": [
    {"step": "price_filter", "state": "kept", "reason": "PRICE_OK"},
    {"step": "category_filter", "state": "kept", "reason": "CATEGORY_MATCH"},  <-- BUG HERE
    {"step": "llm_rank", "state": "selected", "score": 0.95, "reason": "LLM_HIGH_CONFIDENCE"}
  ]
}

Step 4: Root cause identified
---------------------------------------------------------
The category_filter incorrectly marked phone_case as CATEGORY_MATCH.
The category field was "Electronics" (too broad).

Action: Add stricter sub-category matching.
```

---

## 5. Performance & Scale

**The 5,000 Candidate Problem:**
Capturing full context for 5,000 candidates/step is expensive. A typical funnel might look like:
```
5000 candidates -> Filter A -> 2000 -> Filter B -> 500 -> Rank -> 30 -> Select -> 1
```
Recording all 5,000 decisions at every step = 5,000 x 4 steps = 20,000 decision records per run.

### Capture Modes

| Mode | What's Captured | Payload Size | Use Case |
|------|-----------------|--------------|----------|
| `FULL` | All decisions with full details | O(N) - can be large | Development/debugging |
| `SUMMARY` | Only stats + reason histogram | O(1) - ~1KB fixed | Production |
| `SAMPLE` | Stats + 10% random sample | O(N/10) | Balanced |
| `OFF` | Nothing captured | 0 | Disabled |

### How Developer Chooses CaptureMode

**Global Configuration (applies to all steps):**
```python
from xray_system.sdk import xray, CaptureMode

# Set default mode for production
xray.configure(default_capture_mode=CaptureMode.SUMMARY)
```

**Per-Step Configuration (override for specific steps):**
```python
# Use FULL mode only for the problematic step you're debugging
with xray.step("category_filter", StepType.FILTER, mode=CaptureMode.FULL):
    # This step captures all decisions
    pass

# Use SAMPLE mode for high-volume steps
with xray.step("retrieval", StepType.RETRIEVAL, mode=CaptureMode.SAMPLE):
    # This step captures 10% of decisions
    pass
```

**Environment Variable:**
```bash
XRAY_ENABLED=true   # Enable/disable globally
```

### The 5000 -> 30 Scenario

**Real Example:** E-commerce search funnel

```python
from xray_system.sdk import xray, StepType, CaptureMode

# Configure: SUMMARY by default, 10% sample rate
xray.configure(
    default_capture_mode=CaptureMode.SUMMARY,
    sample_rate=0.1  # 10% sampling when using SAMPLE mode
)

xray.start_run("product-search", metadata={"query": "laptop stand"})

# Step 1: Retrieval - 5000 candidates from search index
# Use SUMMARY mode (default) - only get stats, no individual decisions
with xray.step("retrieval", StepType.RETRIEVAL):
    candidates = search_index.query("laptop stand", limit=5000)
    for c in candidates:
        xray.keep(c.id)  # Stats updated, decision NOT stored
    # Result: stats.input_count=5000, stats.output_count=5000
    # Payload: ~100 bytes (just stats + histogram)

# Step 2: Price filter - 5000 -> 2000
# Use SAMPLE mode - capture 10% of decisions for debugging
with xray.step("price_filter", StepType.FILTER, mode=CaptureMode.SAMPLE):
    for c in candidates:
        if c.price > max_price:
            xray.reject(c.id, "PRICE_TOO_HIGH")
            # 10% chance this decision is stored
        else:
            xray.keep(c.id)
            # KEPT decisions always stored in SAMPLE mode
    # Result: stats accurate, ~500 decision samples stored
    # Payload: ~50KB (500 sampled decisions)

# Step 3: Category filter - 2000 -> 500
with xray.step("category_filter", StepType.FILTER, mode=CaptureMode.SAMPLE):
    # Similar sampling logic
    pass

# Step 4: LLM Ranking - 500 -> 30
# Use FULL mode - small enough to capture everything
with xray.step("llm_rank", StepType.RANK, mode=CaptureMode.FULL):
    for c in filtered_candidates:
        score = llm.score(c)
        if score > threshold:
            xray.keep(c.id, score=score)
        else:
            xray.reject(c.id, "LOW_SCORE", score=score)
    # Result: ALL 500 decisions stored with scores
    # Payload: ~50KB (500 decisions with LLM scores)

# Step 5: Final selection - 30 -> 1
with xray.step("selection", StepType.SELECT, mode=CaptureMode.FULL):
    winner = max(top_30, key=lambda x: x.score)
    xray.select(winner.id, reason_code="HIGHEST_SCORE", score=winner.score)
    # Result: All 30 candidates tracked
    # Payload: ~3KB

xray.end_run()
```

**Summary of Payload Sizes:**
```
Step            | Candidates | Mode    | Decisions Stored | Payload
----------------|------------|---------|------------------|--------
retrieval       | 5000       | SUMMARY | 0                | ~100B
price_filter    | 5000->2000 | SAMPLE  | ~300             | ~30KB
category_filter | 2000->500  | SAMPLE  | ~150             | ~15KB
llm_rank        | 500->30    | FULL    | 500              | ~50KB
selection       | 30->1      | FULL    | 30               | ~3KB
----------------|------------|---------|------------------|--------
TOTAL           | 5000->1    | Mixed   | ~980             | ~98KB
```

**Without CaptureMode (FULL everywhere):**
```
Total decisions: 5000 + 5000 + 2000 + 500 + 30 = 12,530
Estimated payload: ~1.2MB per run
```

**With Smart CaptureMode:**
```
Total decisions: 0 + 300 + 150 + 500 + 30 = 980
Estimated payload: ~98KB per run (92% reduction)
```

### Sampling Algorithm

```python
def _should_capture_decision(self, mode, state, candidate_id):
    if mode == "full":
        return True
    elif mode == "summary":
        return False  # Stats only
    elif mode == "sample":
        # Always capture KEPT/SELECTED (winners are important)
        if state in (DecisionState.KEPT, DecisionState.SELECTED):
            return True
        # Sample REJECTED decisions deterministically
        # Using hash ensures same candidate sampled consistently
        return (hash(candidate_id) % 100) < (sample_rate * 100)
    return False
```

### Fail-Open Design
```
SDK Call --> Queue (max 1000) --> Background Thread --> HTTP POST to /ingest
                |                        |
                |                        +--> If backend down: DROP silently
                |
                +--> If queue full: DROP oldest, add new

Result: User's pipeline NEVER blocks or crashes due to X-Ray
```

### Performance Guarantees

| Scenario | SDK Behavior | Impact on User's App |
|----------|--------------|----------------------|
| Backend online | Data sent async | Zero latency impact |
| Backend offline | Data silently dropped | Zero impact |
| Backend slow | Data queued (max 1000) | Zero blocking |
| SDK throws exception | Never (all errors caught) | Zero risk |
| Memory pressure | Queue auto-evicts old data | Bounded memory |

---

## 6. Queryability

**Cross-Pipeline Query Example:**
*"Show me all FILTER steps where drop_rate > 90%"*

```
GET /steps/query?step_type=filter&min_drop_rate=0.9

Response:
{
  "total": 15,
  "items": [
    {"pipeline": "competitor-discovery", "step": "price_filter", "drop_rate": 0.92},
    {"pipeline": "resume-screening", "step": "experience_filter", "drop_rate": 0.95},
    {"pipeline": "spam-detection", "step": "spam_score", "drop_rate": 0.98}
  ]
}
```

**Why this works:**
- `StepType` is standardized (FILTER, RANK, LLM, SELECT)
- `input_count` and `output_count` are first-class fields
- Queries don't depend on pipeline-specific logic

---

## 7. Developer Experience

### Minimal Instrumentation (3 lines)
```python
from xray_system.sdk import xray, StepType

xray.start_run("my-pipeline")
with xray.step("my_filter", StepType.FILTER):
    # existing code unchanged
    pass
xray.end_run()
```
*Captures: timing, step boundaries, basic stats*

### Full Instrumentation (decision-level)
```python
with xray.step("price_filter", StepType.FILTER, config={"max_price": 100}):
    for item in items:
        if item.price > 100:
            xray.reject(item.id, "PRICE_TOO_HIGH", f"${item.price} > $100")
        else:
            xray.keep(item.id)
            kept_items.append(item)
```
*Captures: every decision with reason codes*

### What Happens if Backend is Down?
```
Backend Status    | SDK Behavior           | User's Pipeline
------------------|------------------------|------------------
Online            | Data sent normally     | Unaffected
Offline           | Data dropped silently  | Unaffected
Slow              | Data queued (max 1000) | Unaffected
```

---

## 8. Real-World Application

**System:** E-commerce product recommendation engine

**Problem:** Users complained that recommendations were irrelevant. We had no way to understand why the model chose certain products over others.

**How X-Ray Would Help:**

| Stage | Without X-Ray | With X-Ray |
|-------|---------------|------------|
| Bug Report | "Recommendations are bad" | "Recommendations are bad" |
| Investigation | Check logs (nothing useful) | Query: `GET /debug/run/{id}/funnel` |
| Finding | "Model returned these items" | "Category filter dropped 95% of good matches" |
| Root Cause | Unknown, guesswork | `reason_code: CATEGORY_MISMATCH` on items that should have matched |
| Fix | Trial and error | Adjust category matching logic specifically |
| Time to Fix | Days of debugging | Hours with clear visibility |

**Retrofit Strategy:**
1. Add SDK import (1 line)
2. Wrap pipeline start/end (2 lines)
3. Add `with xray.step()` around each filter (5-10 lines)
4. Add `xray.keep/reject()` calls inside loops (10-20 lines)
5. Total: ~30 lines to instrument a complete pipeline

---

## 9. What Next? (Future Improvements)

| Priority | Feature | Why |
|----------|---------|-----|
| High | **PostgreSQL/TimescaleDB** | Persistent storage, survives restarts |
| High | **Authentication & Multi-tenancy** | Required for production deployment |
| Medium | **Prometheus Metrics Export** | Integration with existing monitoring |
| Medium | **Run Comparison View** | Compare two runs side-by-side |
| Medium | **Alerting on Drop Rates** | Notify when step drops >X% suddenly |
| Low | **TypeScript/Go SDKs** | Support other languages |
| Low | **Distributed Tracing Integration** | Link X-Ray runs to OpenTelemetry spans |

---

## 10. API Specification

### Base URL
```
http://localhost:8000
```

### Authentication
Currently none (add before production deployment).

---

### Ingestion Endpoint

#### POST /ingest
Receives telemetry data from the SDK.

**Request:**
```json
{
  "run_update": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "pipeline_name": "competitor-discovery",
    "status": "completed",
    "start_time": "2024-01-05T10:00:00Z",
    "end_time": "2024-01-05T10:00:05Z",
    "metadata": {
      "input_product": "MacBook Pro Stand",
      "user_id": "user_123"
    },
    "tags": ["production", "v2"],
    "steps": [
      {
        "id": "step-uuid-1",
        "run_id": "550e8400-e29b-41d4-a716-446655440000",
        "name": "price_filter",
        "type": "filter",
        "start_time": "2024-01-05T10:00:01Z",
        "end_time": "2024-01-05T10:00:02Z",
        "configuration": {
          "max_price": 100,
          "capture_mode": "full"
        },
        "stats": {
          "input_count": 100,
          "output_count": 30,
          "dropped_count": 70,
          "error_count": 0,
          "duration_ms": 1000
        },
        "decisions": [
          {
            "candidate_id": "product_001",
            "state": "kept",
            "reason": {"code": "PRICE_OK", "message": "Price $45 within limit"}
          },
          {
            "candidate_id": "product_002",
            "state": "rejected",
            "reason": {"code": "PRICE_TOO_HIGH", "message": "$150 > $100"},
            "metadata": {"actual_price": 150}
          }
        ],
        "reason_histogram": [
          {"reason_code": "PRICE_TOO_HIGH", "count": 50, "percentage": 71.4},
          {"reason_code": "PRICE_OK", "count": 20, "percentage": 28.6}
        ]
      }
    ]
  }
}
```

**Response (200 OK):**
```json
{
  "status": "ok",
  "run_id": "550e8400-e29b-41d4-a716-446655440000",
  "message": "Run updated successfully"
}
```

**Error Response (400 Bad Request):**
```json
{
  "status": "error",
  "message": "Invalid run_update payload"
}
```

---

### Query Endpoints

#### GET /runs
List pipeline runs with filters.

**Parameters:**
| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `pipeline_name` | string | No | Filter by pipeline name |
| `status` | string | No | Filter by status (running, completed, failed) |
| `limit` | int | No | Max results (default: 100) |
| `offset` | int | No | Pagination offset (default: 0) |

**Example Request:**
```
GET /runs?pipeline_name=competitor-discovery&status=completed&limit=10
```

**Response (200 OK):**
```json
{
  "total": 150,
  "items": [
    {
      "id": "550e8400-e29b-41d4-a716-446655440000",
      "pipeline_name": "competitor-discovery",
      "status": "completed",
      "start_time": "2024-01-05T10:00:00Z",
      "end_time": "2024-01-05T10:00:05Z",
      "step_count": 5,
      "total_input": 500,
      "total_output": 1,
      "duration_ms": 5000
    }
  ],
  "limit": 10,
  "offset": 0
}
```

---

#### GET /runs/{run_id}
Get full details of a specific run.

**Example Request:**
```
GET /runs/550e8400-e29b-41d4-a716-446655440000
```

**Response (200 OK):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "pipeline_name": "competitor-discovery",
  "status": "completed",
  "start_time": "2024-01-05T10:00:00Z",
  "end_time": "2024-01-05T10:00:05Z",
  "metadata": {"input_product": "MacBook Pro Stand"},
  "tags": ["production"],
  "steps": [
    {
      "name": "price_filter",
      "type": "filter",
      "stats": {"input_count": 100, "output_count": 30, "drop_rate": 0.7},
      "decisions": [...]
    }
  ],
  "result": {"winner": "product_001"}
}
```

**Error Response (404 Not Found):**
```json
{
  "detail": "Run not found"
}
```

---

#### GET /steps/query
Query steps across all runs.

**Parameters:**
| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `step_type` | string | No | Filter by step type (filter, rank, llm, select) |
| `min_drop_rate` | float | No | Minimum drop rate (0.0-1.0) |
| `max_drop_rate` | float | No | Maximum drop rate (0.0-1.0) |
| `pipeline_name` | string | No | Filter by pipeline |
| `limit` | int | No | Max results (default: 100) |
| `offset` | int | No | Pagination offset |

**Example Request:**
```
GET /steps/query?step_type=filter&min_drop_rate=0.5&limit=20
```

**Response (200 OK):**
```json
{
  "total": 45,
  "items": [
    {
      "run_id": "550e8400-e29b-41d4-a716-446655440000",
      "pipeline": "competitor-discovery",
      "step_name": "price_filter",
      "step_type": "filter",
      "input_count": 100,
      "output_count": 30,
      "drop_rate": 0.7,
      "duration_ms": 1000,
      "top_reason": "PRICE_TOO_HIGH",
      "timestamp": "2024-01-05T10:00:01Z"
    }
  ]
}
```

---

#### GET /decisions/query
Query individual decisions.

**Parameters:**
| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `candidate_id` | string | No | Filter by candidate ID |
| `state` | string | No | Filter by state (kept, rejected, selected) |
| `reason_code` | string | No | Filter by reason code |
| `limit` | int | No | Max results |

**Example Request:**
```
GET /decisions/query?reason_code=PRICE_TOO_HIGH&limit=50
```

**Response (200 OK):**
```json
{
  "total": 1250,
  "items": [
    {
      "run_id": "550e8400-e29b-41d4-a716-446655440000",
      "step_name": "price_filter",
      "candidate_id": "product_002",
      "state": "rejected",
      "reason": {
        "code": "PRICE_TOO_HIGH",
        "message": "$150 > $100"
      },
      "timestamp": "2024-01-05T10:00:01Z"
    }
  ]
}
```

---

#### GET /debug/run/{run_id}/funnel
Get funnel visualization data for a run.

**Example Request:**
```
GET /debug/run/550e8400-e29b-41d4-a716-446655440000/funnel
```

**Response (200 OK):**
```json
{
  "run_id": "550e8400-e29b-41d4-a716-446655440000",
  "pipeline_name": "competitor-discovery",
  "status": "completed",
  "total_duration_ms": 5000,
  "steps": [
    {
      "step_name": "keyword_gen",
      "step_type": "llm",
      "input": 1,
      "output": 20,
      "drop_rate": 0.0,
      "duration_ms": 500,
      "top_reason": null
    },
    {
      "step_name": "retrieval",
      "step_type": "retrieval",
      "input": 20,
      "output": 500,
      "drop_rate": 0.0,
      "duration_ms": 200,
      "top_reason": null
    },
    {
      "step_name": "price_filter",
      "step_type": "filter",
      "input": 500,
      "output": 150,
      "drop_rate": 0.7,
      "duration_ms": 100,
      "top_reason": "PRICE_TOO_HIGH"
    },
    {
      "step_name": "llm_rank",
      "step_type": "rank",
      "input": 150,
      "output": 30,
      "drop_rate": 0.8,
      "duration_ms": 3000,
      "top_reason": "LOW_RELEVANCE"
    },
    {
      "step_name": "selection",
      "step_type": "select",
      "input": 30,
      "output": 1,
      "drop_rate": 0.97,
      "duration_ms": 50,
      "top_reason": "NOT_TOP_RANKED"
    }
  ]
}
```

---

#### GET /debug/candidate/{candidate_id}
Trace a candidate's journey through all steps.

**Example Request:**
```
GET /debug/candidate/product_002
```

**Response (200 OK):**
```json
{
  "candidate_id": "product_002",
  "total_appearances": 3,
  "runs": [
    {
      "run_id": "550e8400-e29b-41d4-a716-446655440000",
      "pipeline": "competitor-discovery",
      "timestamp": "2024-01-05T10:00:00Z",
      "decisions": [
        {
          "step": "retrieval",
          "state": "kept",
          "reason": "RETRIEVED",
          "timestamp": "2024-01-05T10:00:01Z"
        },
        {
          "step": "price_filter",
          "state": "rejected",
          "reason": "PRICE_TOO_HIGH",
          "message": "$150 > $100",
          "timestamp": "2024-01-05T10:00:02Z"
        }
      ],
      "final_state": "rejected",
      "rejection_step": "price_filter"
    }
  ]
}
```

---

#### GET /analytics/pipelines
Get aggregated statistics for all pipelines.

**Example Request:**
```
GET /analytics/pipelines
```

**Response (200 OK):**
```json
[
  {
    "pipeline_name": "competitor-discovery",
    "total_runs": 150,
    "completed_runs": 145,
    "failed_runs": 5,
    "success_rate": 96.7,
    "avg_duration_ms": 4500,
    "avg_input_count": 500,
    "avg_output_count": 1,
    "avg_drop_rate": 0.998,
    "last_run": "2024-01-05T10:00:00Z"
  },
  {
    "pipeline_name": "resume-screening",
    "total_runs": 50,
    "completed_runs": 48,
    "failed_runs": 2,
    "success_rate": 96.0,
    "avg_duration_ms": 2000,
    "avg_input_count": 100,
    "avg_output_count": 5,
    "avg_drop_rate": 0.95,
    "last_run": "2024-01-05T09:00:00Z"
  }
]
```

---

#### GET /analytics/steps
Get aggregated statistics for steps across pipelines.

**Example Request:**
```
GET /analytics/steps?step_type=filter
```

**Response (200 OK):**
```json
[
  {
    "step_name": "price_filter",
    "step_type": "filter",
    "total_executions": 150,
    "avg_drop_rate": 0.65,
    "avg_duration_ms": 100,
    "top_rejection_reasons": [
      {"code": "PRICE_TOO_HIGH", "percentage": 70.5},
      {"code": "OUT_OF_STOCK", "percentage": 20.3},
      {"code": "DISCONTINUED", "percentage": 9.2}
    ]
  }
]
```

---

#### GET /health
System health check.

**Response (200 OK):**
```json
{
  "status": "healthy",
  "runs_count": 150,
  "steps_count": 750,
  "decisions_count": 25000,
  "uptime_seconds": 86400,
  "storage": "in-memory",
  "version": "1.0.0"
}
```

---

### Error Codes

| HTTP Code | Meaning |
|-----------|---------|
| 200 | Success |
| 400 | Bad Request - Invalid parameters |
| 404 | Not Found - Resource doesn't exist |
| 500 | Internal Server Error |

### Rate Limits
Currently none (add before production deployment).

---

## 11. SDK Reference

### Classes

#### XRayConfig
```python
XRayConfig(
    api_url: str = "http://localhost:8000",
    enabled: bool = True,
    default_capture_mode: CaptureMode = CaptureMode.FULL,
    flush_interval_seconds: float = 1.0,
    max_queue_size: int = 1000,
    sample_rate: float = 0.1,
    timeout_seconds: float = 1.0,
    auto_end_on_error: bool = True
)
```

#### XRayClient Methods

| Method | Description |
|--------|-------------|
| `start_run(pipeline_name, metadata, tags)` | Start tracking a pipeline run |
| `end_run(status, result, error)` | End the current run |
| `step(name, step_type, config, mode)` | Context manager for tracking a step |
| `keep(candidate_id, reason_code)` | Record a KEPT decision |
| `reject(candidate_id, reason_code, reason_msg)` | Record a REJECTED decision |
| `select(candidate_id, reason_code, score)` | Record a SELECTED decision |
| `record_decision(candidate_id, state, reason_code, ...)` | Full decision recording |
| `record_decisions_batch(decisions)` | Batch record multiple decisions |
| `configure(**kwargs)` | Update configuration at runtime |
| `enable()` / `disable()` | Enable/disable tracking |
| `flush()` | Force flush pending data |
| `shutdown()` | Gracefully shutdown |

### Enums

#### StepType
```python
StepType.FILTER      # Hard filters (price, availability)
StepType.RANK        # Scoring/ranking
StepType.LLM         # LLM-based processing
StepType.SELECT      # Final selection
StepType.RETRIEVAL   # Database/API retrieval
StepType.TRANSFORM   # Data transformation
StepType.VALIDATION  # Input/output validation
StepType.ENRICHMENT  # Data enrichment
StepType.AGGREGATION # Combining sources
StepType.API_CALL    # External API calls
StepType.OTHER       # Custom steps
```

#### DecisionState
```python
DecisionState.KEPT      # Passed this step
DecisionState.REJECTED  # Filtered out
DecisionState.SELECTED  # Final winner
DecisionState.DEFERRED  # Decision postponed
DecisionState.ERROR     # Error occurred
```

#### CaptureMode
```python
CaptureMode.FULL    # All decisions (development)
CaptureMode.SUMMARY # Stats only (production)
CaptureMode.SAMPLE  # 10% sampling (balanced)
CaptureMode.OFF     # Disabled
```
