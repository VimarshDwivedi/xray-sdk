# X-Ray SDK Integration Guide

This guide shows how to integrate the X-Ray SDK into **any** system to capture decision telemetry.

## Table of Contents
1. [Quick Start (5 minutes)](#quick-start)
2. [Installation](#installation)
3. [Basic Integration](#basic-integration)
4. [Advanced Integration](#advanced-integration)
5. [Integration Patterns](#integration-patterns)
6. [Production Configuration](#production-configuration)
7. [API Reference](#api-reference)

---

## Quick Start

### Minimal Example (3 lines of code)

```python
from xray_system.sdk import xray, StepType, DecisionState

# Your existing pipeline function
def my_pipeline(input_data):
    xray.start_run("my-pipeline", metadata={"input": input_data})

    # Your filtering logic
    with xray.step("my_filter", StepType.FILTER):
        for item in items:
            if should_keep(item):
                xray.keep(item.id)  # Shorthand for KEPT decision
            else:
                xray.reject(item.id, "REASON_CODE", "Human readable message")

    xray.end_run()
```

That's it! Your pipeline is now instrumented.

---

## Installation

### 1. Install Dependencies
```bash
pip install fastapi uvicorn requests pydantic
```

### 2. Start the X-Ray Backend
```bash
# From the xray_system directory
uvicorn xray_system.api.main:app --port 8000
```

### 3. Import the SDK
```python
from xray_system.sdk import xray, StepType, DecisionState, CaptureMode
```

---

## Basic Integration

### Step 1: Start a Run

Every pipeline execution should start with `start_run()`:

```python
run_id = xray.start_run(
    pipeline_name="competitor-discovery",  # Name of your pipeline
    metadata={                              # Any context you want to capture
        "input_product": "MacBook Pro Stand",
        "user_id": "user_123",
        "version": "2.0"
    },
    tags=["production", "v2"]              # Tags for filtering
)
```

### Step 2: Track Steps

Wrap each logical step in your pipeline:

```python
# Using context manager (recommended)
with xray.step("price_filter", StepType.FILTER, config={"max_price": 100}):
    for product in products:
        if product.price > 100:
            xray.reject(product.id, "PRICE_TOO_HIGH", f"${product.price} > $100")
        else:
            xray.keep(product.id)
```

### Step 3: Record Decisions

For each candidate, record what happened:

```python
# Full method
xray.record_decision(
    candidate_id="product_123",
    state=DecisionState.REJECTED,
    reason_code="PRICE_TOO_HIGH",      # Machine-readable (for queries)
    reason_msg="Price $150 > max $100", # Human-readable (for debugging)
    score=0.3,                          # Optional confidence score
    metadata={"actual_price": 150}      # Optional extra context
)

# Shorthand methods
xray.keep(product.id)                                    # Passed this step
xray.reject(product.id, "REASON", "message")            # Filtered out
xray.select(product.id)                                  # Final selection
xray.error(product.id, "ERROR_CODE", "error message")   # Error occurred
```

### Step 4: End the Run

```python
xray.end_run(
    status="completed",  # or "failed", "cancelled"
    result={"winner": "product_123"}  # Optional result data
)
```

---

## Advanced Integration

### Using Decorators

For cleaner code, use decorators:

```python
from xray_system.sdk import xray, StepType

# Track a function as a pipeline step
@xray.track_step("price_filter", StepType.FILTER, config={"max_price": 100})
def filter_by_price(products, max_price=100):
    results = []
    for p in products:
        if p.price <= max_price:
            xray.keep(p.id)
            results.append(p)
        else:
            xray.reject(p.id, "PRICE_TOO_HIGH")
    return results

# Track a function as a complete pipeline run
@xray.track_run("competitor-discovery")
def run_pipeline(input_product):
    candidates = fetch_candidates(input_product)
    filtered = filter_by_price(candidates)
    ranked = rank_candidates(filtered)
    return select_winner(ranked)
```

### Batch Recording

For high-performance scenarios:

```python
decisions = [
    {"candidate_id": "p1", "state": DecisionState.KEPT, "reason_code": "PASS"},
    {"candidate_id": "p2", "state": DecisionState.REJECTED, "reason_code": "PRICE_TOO_HIGH"},
    {"candidate_id": "p3", "state": DecisionState.REJECTED, "reason_code": "LOW_RATING"},
]

xray.record_decisions_batch(decisions)
```

### Capture Modes - The Key to Scale

Control how much data is captured per step. This is critical for high-volume pipelines.

```python
from xray_system.sdk import CaptureMode

# FULL: Capture every decision (default, for development)
with xray.step("filter", StepType.FILTER, mode=CaptureMode.FULL):
    pass

# SUMMARY: Only stats + reason histogram (for production)
with xray.step("filter", StepType.FILTER, mode=CaptureMode.SUMMARY):
    pass

# SAMPLE: All kept + 10% of rejected (balanced)
with xray.step("filter", StepType.FILTER, mode=CaptureMode.SAMPLE):
    pass

# OFF: Nothing captured
with xray.step("filter", StepType.FILTER, mode=CaptureMode.OFF):
    pass
```

### The 5000 -> 30 Scenario

Real-world pipelines often process thousands of candidates. Here's how to handle it efficiently:

```python
# Configure: SUMMARY by default, 10% sample rate
xray.configure(
    default_capture_mode=CaptureMode.SUMMARY,
    sample_rate=0.1  # 10% sampling for SAMPLE mode
)

xray.start_run("product-search", metadata={"query": "laptop stand"})

# Step 1: Retrieval (5000 candidates)
# Use SUMMARY - we only care about counts, not individual decisions
with xray.step("retrieval", StepType.RETRIEVAL):  # Uses default SUMMARY
    for c in search_results:
        xray.keep(c.id)  # Stats tracked, decision NOT stored
    # Payload: ~100 bytes

# Step 2: Price Filter (5000 -> 2000)
# Use SAMPLE - capture some decisions for debugging
with xray.step("price_filter", StepType.FILTER, mode=CaptureMode.SAMPLE):
    for c in candidates:
        if c.price > max_price:
            xray.reject(c.id, "PRICE_TOO_HIGH")  # 10% stored
        else:
            xray.keep(c.id)  # Always stored in SAMPLE mode
    # Payload: ~30KB

# Step 3: LLM Ranking (500 -> 30)
# Use FULL - small enough, and we want LLM scores for debugging
with xray.step("llm_rank", StepType.RANK, mode=CaptureMode.FULL):
    for c in filtered_candidates:
        score = llm.score(c)
        if score > threshold:
            xray.keep(c.id, score=score)
        else:
            xray.reject(c.id, "LOW_SCORE", score=score)
    # Payload: ~50KB (all 500 decisions with scores)

# Step 4: Final Selection (30 -> 1)
# Use FULL - we want to see exactly why winner was chosen
with xray.step("selection", StepType.SELECT, mode=CaptureMode.FULL):
    winner = max(top_30, key=lambda x: x.score)
    xray.select(winner.id, reason_code="HIGHEST_SCORE", score=winner.score)
    # Payload: ~3KB

xray.end_run()
```

**Payload Comparison:**
```
Without CaptureMode: ~1.2MB per run (12,500 decisions)
With Smart Modes:    ~98KB per run  (~980 decisions)
Reduction:           92%
```

### Switching Modes Dynamically

Debug a specific step without changing production settings:

```python
# Production default
xray.configure(default_capture_mode=CaptureMode.SUMMARY)

# Later, when debugging the category_filter issue:
with xray.step("category_filter", StepType.FILTER, mode=CaptureMode.FULL):
    # Now captures ALL decisions for just this step
    pass
```

### Adding Runtime Context

```python
# Add metadata during execution
xray.add_run_metadata("processing_time_ms", 1234)
xray.add_run_tag("slow_run")

# Access current context
run_id = xray.get_current_run_id()
current_step = xray.get_current_step()
```

---

## Integration Patterns

### Pattern 1: E-Commerce Product Filtering

```python
from xray_system.sdk import xray, StepType, DecisionState

class ProductPipeline:
    def run(self, query: str):
        xray.start_run("product-search", metadata={"query": query})

        try:
            # Step 1: Search
            with xray.step("search", StepType.RETRIEVAL):
                products = self.search_products(query)
                for p in products:
                    xray.keep(p.id, reason_code="RETRIEVED")

            # Step 2: Filter by availability
            with xray.step("availability_filter", StepType.FILTER):
                available = []
                for p in products:
                    if p.in_stock:
                        xray.keep(p.id)
                        available.append(p)
                    else:
                        xray.reject(p.id, "OUT_OF_STOCK")

            # Step 3: Rank by relevance
            with xray.step("relevance_ranking", StepType.RANK):
                for p in available:
                    score = self.calculate_relevance(query, p)
                    if score > 0.5:
                        xray.keep(p.id, score=score)
                    else:
                        xray.reject(p.id, "LOW_RELEVANCE", score=score)

            xray.end_run(status="completed")

        except Exception as e:
            xray.end_run(status="failed", error=str(e))
            raise
```

### Pattern 2: LLM-Based Classification

```python
from xray_system.sdk import xray, StepType, DecisionState

def classify_document(doc_id: str, text: str):
    xray.start_run("document-classification", metadata={"doc_id": doc_id})

    # Step 1: Extract features
    with xray.step("feature_extraction", StepType.TRANSFORM):
        features = extract_features(text)
        xray.record_decision(doc_id, DecisionState.KEPT, "FEATURES_EXTRACTED",
                           metadata={"feature_count": len(features)})

    # Step 2: LLM Classification
    with xray.step("llm_classify", StepType.LLM, config={"model": "gpt-4"}):
        result = llm.classify(text)
        confidence = result["confidence"]

        if confidence > 0.8:
            xray.record_decision(doc_id, DecisionState.SELECTED, "HIGH_CONFIDENCE",
                               score=confidence,
                               metadata={"category": result["category"]})
        else:
            xray.record_decision(doc_id, DecisionState.DEFERRED, "LOW_CONFIDENCE",
                               score=confidence)

    xray.end_run()
    return result
```

### Pattern 3: Multi-Stage Recommendation

```python
from xray_system.sdk import xray, StepType

class RecommendationEngine:

    @xray.track_run("user-recommendations")
    def get_recommendations(self, user_id: str, limit: int = 10):
        xray.add_run_metadata("user_id", user_id)
        xray.add_run_metadata("requested_limit", limit)

        # Stage 1: Candidate Generation
        candidates = self.generate_candidates(user_id)

        # Stage 2: Filtering
        filtered = self.apply_filters(candidates, user_id)

        # Stage 3: Ranking
        ranked = self.rank_candidates(filtered, user_id)

        # Stage 4: Selection
        return self.select_top(ranked, limit)

    @xray.track_step("candidate_generation", StepType.GENERATOR)
    def generate_candidates(self, user_id):
        candidates = self.db.get_popular_items()
        for c in candidates:
            xray.keep(c.id, reason_code="POPULAR_ITEM")
        return candidates

    @xray.track_step("business_rules", StepType.FILTER)
    def apply_filters(self, candidates, user_id):
        user = self.get_user(user_id)
        filtered = []

        for c in candidates:
            # Check age restriction
            if c.age_restricted and user.age < 18:
                xray.reject(c.id, "AGE_RESTRICTED")
                continue

            # Check region availability
            if user.region not in c.available_regions:
                xray.reject(c.id, "REGION_UNAVAILABLE")
                continue

            # Check if already purchased
            if c.id in user.purchased_items:
                xray.reject(c.id, "ALREADY_PURCHASED")
                continue

            xray.keep(c.id)
            filtered.append(c)

        return filtered
```

---

## Production Configuration

### Environment Variables

```bash
# X-Ray API endpoint
export XRAY_API_URL="http://xray-server:8000"

# Enable/disable X-Ray (useful for local development)
export XRAY_ENABLED="true"
```

### Programmatic Configuration

```python
from xray_system.sdk import xray, XRayConfig, CaptureMode

# Custom configuration
config = XRayConfig(
    api_url="http://xray-server:8000",
    enabled=True,
    default_capture_mode=CaptureMode.SUMMARY,  # Use SUMMARY in production
    flush_interval_seconds=2.0,                 # How often to send data
    max_queue_size=5000,                        # Queue size before dropping
    sample_rate=0.1,                            # 10% sampling for SAMPLE mode
    timeout_seconds=1.0,                        # HTTP timeout
    auto_end_on_error=True                      # Auto-end run on exception
)

# Apply configuration
from xray_system.sdk.client import XRayClient
xray_client = XRayClient(config=config)
```

### Disable for Tests

```python
import os

# In test setup
os.environ["XRAY_ENABLED"] = "false"

# Or programmatically
from xray_system.sdk import disable
disable()
```

### Graceful Shutdown

```python
import atexit
from xray_system.sdk import xray

# Ensure data is flushed on shutdown
atexit.register(xray.shutdown)
```

---

## API Reference

### Core Methods

| Method | Description |
|--------|-------------|
| `xray.start_run(name, metadata, tags)` | Start a new pipeline run |
| `xray.end_run(status, result, error)` | End the current run |
| `xray.step(name, type, config, mode)` | Context manager for a step |
| `xray.record_decision(...)` | Record a decision |

### Shorthand Methods

| Method | Equivalent |
|--------|------------|
| `xray.keep(id, reason_code)` | `record_decision(id, KEPT, reason_code)` |
| `xray.reject(id, reason_code, msg)` | `record_decision(id, REJECTED, ...)` |
| `xray.select(id, reason_code)` | `record_decision(id, SELECTED, ...)` |
| `xray.error(id, reason_code, msg)` | `record_decision(id, ERROR, ...)` |

### Configuration Methods

| Method | Description |
|--------|-------------|
| `xray.enable()` | Enable X-Ray tracking |
| `xray.disable()` | Disable X-Ray tracking |
| `xray.configure(**kwargs)` | Update configuration |
| `xray.flush()` | Force flush pending data |
| `xray.shutdown()` | Graceful shutdown |

### Step Types

| StepType | Use For |
|----------|---------|
| `FILTER` | Hard filters (price, availability) |
| `RANK` | Scoring/ranking |
| `LLM` | LLM-based processing |
| `SELECT` | Final selection |
| `GENERATOR` | Content generation |
| `RETRIEVAL` | Database/API retrieval |
| `TRANSFORM` | Data transformation |
| `VALIDATION` | Input/output validation |
| `ENRICHMENT` | Data enrichment |
| `AGGREGATION` | Combining sources |
| `API_CALL` | External API calls |
| `OTHER` | Custom steps |

### Decision States

| State | Meaning |
|-------|---------|
| `KEPT` | Candidate passed this step |
| `REJECTED` | Candidate was filtered out |
| `SELECTED` | Candidate was chosen as final result |
| `DEFERRED` | Decision postponed |
| `ERROR` | Error occurred |

### Capture Modes

| Mode | Captures | Use Case |
|------|----------|----------|
| `FULL` | All decisions | Development |
| `SUMMARY` | Stats + histogram only | Production |
| `SAMPLE` | All kept + 10% rejected | Balanced |
| `OFF` | Nothing | Disabled |

---

## Querying the API

Once your pipeline is instrumented, query the API:

```bash
# List all runs
curl http://localhost:8000/runs

# Find high drop-rate steps
curl "http://localhost:8000/steps/query?min_drop_rate=0.5"

# Find all LLM steps
curl "http://localhost:8000/steps/query?type=llm"

# Get pipeline analytics
curl http://localhost:8000/analytics/pipelines

# Get funnel view for a run
curl "http://localhost:8000/debug/run/{run_id}/funnel"

# Trace a specific candidate
curl "http://localhost:8000/debug/candidate/{candidate_id}"
```

---

## FAQ

### What happens if the X-Ray backend is down?
The SDK is designed to fail silently. Your pipeline continues to work normally, and telemetry data is simply dropped.

### Does X-Ray slow down my pipeline?
No. All data is sent asynchronously via a background thread. The SDK adds < 1ms overhead per step.

### How much data does X-Ray capture?
It depends on your capture mode:
- **FULL**: All decisions (~1KB per candidate)
- **SUMMARY**: Just stats (~1KB per step, regardless of candidates)
- **SAMPLE**: ~10% of rejected decisions

### Can I use X-Ray with async code?
Yes! The SDK is thread-safe. Just use it normally in async functions.
