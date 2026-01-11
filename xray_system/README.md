# X-Ray Decision Observability System

A lightweight SDK and API for debugging non-deterministic, multi-step pipelines (LLMs, Search, Ranking).

## The Problem

Traditional observability tools capture *latency* and *errors*, but fail to capture *logic* and *decisions*.

When your LLM pipeline returns a wrong result, there's no exception - just a valid code path taken for the wrong reasons. **X-Ray answers: "WHY did this happen?"**

## Quick Start (5 minutes)

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```

### 2. Start the Backend
```bash
uvicorn xray_system.api.main:app --port 8000 --reload
```

### 3. Instrument Your Pipeline
```python
from xray_system.sdk import xray, StepType, DecisionState

# Start tracking
xray.start_run("my-pipeline", metadata={"input": "MacBook Pro"})

# Track a filtering step
with xray.step("price_filter", StepType.FILTER, config={"max_price": 100}):
    for item in items:
        if item.price > 100:
            xray.reject(item.id, "PRICE_TOO_HIGH", f"${item.price} > $100")
        else:
            xray.keep(item.id)

# End tracking
xray.end_run()
```

### 4. Launch the Dashboard UI
```bash
streamlit run xray_system/ui/app.py
```

Open http://localhost:8501 in your browser to see the dashboard.

### 5. Query via API (Optional)
```bash
# List all runs
curl http://localhost:8000/runs

# Find steps with >50% drop rate
curl "http://localhost:8000/steps/query?min_drop_rate=0.5"

# Get run funnel view
curl "http://localhost:8000/debug/run/{run_id}/funnel"
```

## Project Structure

```
xray_system/
├── sdk/                      # Python SDK
│   ├── __init__.py           # Public exports
│   ├── client.py             # XRayClient class
│   ├── models.py             # Data models
│   └── worker.py             # Background worker
├── api/                      # FastAPI Backend
│   ├── main.py               # API endpoints
│   └── store.py              # In-memory store
├── ui/                       # Streamlit Dashboard
│   └── app.py                # Web UI application
├── demo/                     # Demo pipeline
│   └── pipeline.py           # Competitor discovery example
├── examples/                 # Integration examples
│   └── simple_integration.py # Minimal example
├── test_system.py            # System verification script
├── INTEGRATION_GUIDE.md      # How to integrate
├── ARCHITECTURE.md           # System design
└── README.md                 # This file
```

## SDK Features

| Feature | Description |
|---------|-------------|
| **Context Manager** | `with xray.step(...)` for tracking steps |
| **Shorthand Methods** | `xray.keep()`, `xray.reject()`, `xray.select()` |
| **Decorators** | `@xray.track_step()`, `@xray.track_run()` |
| **Batch Recording** | `xray.record_decisions_batch([...])` |
| **Capture Modes** | FULL, SUMMARY, SAMPLE for performance tuning |
| **Fail-Open Design** | Never crashes your app, even if backend is down |
| **Non-Blocking** | Background thread for async data transmission |

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `POST /ingest` | Receive telemetry from SDK |
| `GET /runs` | List runs with filters and pagination |
| `GET /runs/{id}` | Get full run details |
| `GET /steps/query` | Query steps across all runs |
| `GET /decisions/query` | Query individual decisions |
| `GET /analytics/pipelines` | Pipeline statistics |
| `GET /analytics/steps` | Step statistics |
| `GET /debug/run/{id}/funnel` | Funnel visualization |
| `GET /debug/candidate/{id}` | Trace a candidate |

## Running the Demo

```bash
# Without LLM (uses mock responses)
python -m xray_system.demo.pipeline

# With real LLM (requires Groq API key)
export GROQ_API_KEY="your_key"
python -m xray_system.run_demo
```

## Configuration

### Environment Variables
```bash
XRAY_API_URL=http://localhost:8000  # Backend URL
XRAY_ENABLED=true                    # Enable/disable SDK
GROQ_API_KEY=your_key                # For demo LLM (optional)
```

### Programmatic Configuration
```python
from xray_system.sdk import xray, CaptureMode

xray.configure(
    api_url="http://myserver:8000",
    default_capture_mode=CaptureMode.SUMMARY  # For production
)
```

## Key Concepts

### Step Types
- `FILTER` - Hard filters (price, availability)
- `RANK` - Scoring/ranking steps
- `LLM` - LLM-based processing
- `SELECT` - Final selection
- `RETRIEVAL` - Database/API retrieval
- `TRANSFORM` - Data transformation

### Decision States
- `KEPT` - Candidate passed this step
- `REJECTED` - Candidate was filtered out
- `SELECTED` - Final winner
- `ERROR` - Error occurred

### Capture Modes
- `FULL` - All decisions (development)
- `SUMMARY` - Stats only (production)
- `SAMPLE` - 10% sampling (balanced)

## Documentation

- [INTEGRATION_GUIDE.md](INTEGRATION_GUIDE.md) - How to integrate into your system
- [ARCHITECTURE.md](ARCHITECTURE.md) - System design and rationale
- [API Docs](http://localhost:8000/docs) - Interactive API documentation

## Known Limitations

1. **In-Memory Storage** - Data is lost on restart (use for development)
2. **No Authentication** - Add auth before production use
3. **Single Instance** - No horizontal scaling support yet

## Future Improvements

1. PostgreSQL/TimescaleDB persistence
2. API authentication and multi-tenancy
3. Prometheus metrics export
4. Run comparison views
5. TypeScript/Go SDKs
