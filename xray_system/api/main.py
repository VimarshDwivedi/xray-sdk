"""
X-Ray API Backend

REST API for receiving telemetry and querying decision data.
"""

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from typing import Optional, List
from datetime import datetime

from ..sdk.models import (
    IngestRequest, IngestResponse, PipelineRun,
    StepType, RunStatus, DecisionState
)
from .store import db

# App Setup

app = FastAPI(
    title="X-Ray Decision Observability API",
    description="""
    API for debugging non-deterministic, multi-step pipelines.

    ## Features
    - **Ingest**: Receive telemetry from the X-Ray SDK
    - **Query**: Search and filter pipeline runs, steps, and decisions
    - **Analytics**: Get aggregated statistics and insights

    ## Use Cases
    - Debug LLM-based pipelines
    - Understand why a specific decision was made
    - Find bottlenecks in filtering/ranking steps
    - Monitor pipeline health and success rates
    """,
    version="0.1.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# CORS middleware for frontend access
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Health & Info

@app.get("/", tags=["Health"])
async def root():
    """Health check and API info."""
    return {
        "service": "X-Ray Decision Observability API",
        "status": "running",
        "version": "0.1.0",
        "endpoints": {
            "docs": "/docs",
            "ingest": "POST /ingest",
            "runs": "GET /runs",
            "steps": "GET /steps/query",
            "decisions": "GET /decisions/query",
            "analytics": "GET /analytics/pipelines"
        }
    }


@app.get("/health", tags=["Health"])
async def health_check():
    """Detailed health check."""
    return {
        "status": "healthy",
        "runs_count": db.get_run_count(),
        "pipelines": db.get_pipeline_names()
    }


# Ingestion

@app.post("/ingest", response_model=IngestResponse, tags=["Ingestion"])
async def ingest_run(payload: IngestRequest):
    """
    Receive telemetry data from the X-Ray SDK.

    This endpoint accepts pipeline run updates from the SDK.
    The SDK sends incremental updates as steps complete.
    """
    if payload.run_update:
        db.upsert_run(payload.run_update)
        return IngestResponse(
            status="ok",
            run_id=payload.run_update.id,
            message="Run updated successfully"
        )
    return IngestResponse(status="ok", message="No data to ingest")


# Runs

@app.get("/runs", tags=["Runs"])
async def list_runs(
    pipeline: Optional[str] = Query(None, description="Filter by pipeline name"),
    status: Optional[RunStatus] = Query(None, description="Filter by status"),
    from_date: Optional[datetime] = Query(None, description="Filter by start time (>=)"),
    to_date: Optional[datetime] = Query(None, description="Filter by start time (<=)"),
    tags: Optional[str] = Query(None, description="Filter by tags (comma-separated)"),
    limit: int = Query(100, ge=1, le=1000, description="Max results"),
    offset: int = Query(0, ge=0, description="Skip count")
):
    """
    List all pipeline runs with filtering and pagination.

    ## Example Queries
    - All runs: `GET /runs`
    - By pipeline: `GET /runs?pipeline=competitor-discovery`
    - Failed runs: `GET /runs?status=failed`
    - With pagination: `GET /runs?limit=10&offset=20`
    """
    tag_list = tags.split(",") if tags else None

    result = db.list_runs(
        pipeline_name=pipeline,
        status=status,
        from_date=from_date,
        to_date=to_date,
        tags=tag_list,
        limit=limit,
        offset=offset
    )

    return result


@app.get("/runs/{run_id}", response_model=PipelineRun, tags=["Runs"])
async def get_run(run_id: str):
    """
    Get full details of a specific pipeline run.

    Returns the complete run including all steps and decisions.
    """
    run = db.get_run(run_id)
    if not run:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    return run


@app.delete("/runs/{run_id}", tags=["Runs"])
async def delete_run(run_id: str):
    """Delete a specific pipeline run."""
    if db.delete_run(run_id):
        return {"status": "ok", "message": f"Run {run_id} deleted"}
    raise HTTPException(status_code=404, detail=f"Run {run_id} not found")


# Steps Query

@app.get("/steps/query", tags=["Query"])
async def query_steps(
    type: Optional[StepType] = Query(None, description="Filter by step type"),
    name: Optional[str] = Query(None, description="Filter by step name (partial match)"),
    pipeline: Optional[str] = Query(None, description="Filter by pipeline name"),
    min_drop_rate: float = Query(0.0, ge=0.0, le=1.0, description="Minimum drop rate"),
    max_drop_rate: float = Query(1.0, ge=0.0, le=1.0, description="Maximum drop rate"),
    reason: Optional[str] = Query(None, description="Filter by reason code"),
    limit: int = Query(100, ge=1, le=1000, description="Max results"),
    offset: int = Query(0, ge=0, description="Skip count")
):
    """
    Query steps across all pipeline runs.

    This is the most powerful debugging endpoint. Use it to find:
    - Steps with high drop rates
    - Steps that consistently reject candidates
    - Patterns across different pipelines

    ## Example Queries
    - High drop rate filters: `GET /steps/query?type=filter&min_drop_rate=0.5`
    - All LLM steps: `GET /steps/query?type=llm`
    - Steps with specific reason: `GET /steps/query?reason=PRICE_TOO_HIGH`

    ## Response Fields
    - `drop_rate`: Percentage of candidates dropped (0.0 - 1.0)
    - `top_reason`: Most common rejection reason
    - `reason_histogram`: Distribution of all reason codes
    """
    result = db.query_steps(
        step_type=type,
        step_name=name,
        pipeline_name=pipeline,
        min_drop_rate=min_drop_rate,
        max_drop_rate=max_drop_rate,
        reason_code=reason,
        limit=limit,
        offset=offset
    )

    return result


# Decisions Query

@app.get("/decisions/query", tags=["Query"])
async def query_decisions(
    run_id: Optional[str] = Query(None, description="Filter by run ID"),
    step: Optional[str] = Query(None, description="Filter by step name"),
    candidate: Optional[str] = Query(None, description="Filter by candidate ID (partial match)"),
    state: Optional[DecisionState] = Query(None, description="Filter by decision state"),
    reason: Optional[str] = Query(None, description="Filter by reason code"),
    min_score: Optional[float] = Query(None, description="Minimum score"),
    max_score: Optional[float] = Query(None, description="Maximum score"),
    limit: int = Query(100, ge=1, le=1000, description="Max results"),
    offset: int = Query(0, ge=0, description="Skip count")
):
    """
    Query individual decisions.

    Use this to drill down into specific candidate decisions.

    ## Example Queries
    - Find a candidate: `GET /decisions/query?candidate=product_123`
    - All rejections: `GET /decisions/query?state=rejected`
    - High-scoring decisions: `GET /decisions/query?min_score=0.8`
    - Specific reason: `GET /decisions/query?reason=PRICE_TOO_HIGH`
    """
    result = db.query_decisions(
        run_id=run_id,
        step_name=step,
        candidate_id=candidate,
        state=state,
        reason_code=reason,
        min_score=min_score,
        max_score=max_score,
        limit=limit,
        offset=offset
    )

    return result


# Analytics

@app.get("/analytics/pipelines", tags=["Analytics"])
async def get_pipeline_analytics(
    pipeline: Optional[str] = Query(None, description="Filter by pipeline name")
):
    """
    Get aggregated statistics per pipeline.

    Returns:
    - Total runs and success rate
    - Average duration
    - Average drop rate
    - Top rejection reasons

    ## Example
    `GET /analytics/pipelines?pipeline=competitor-discovery`
    """
    return db.get_pipeline_stats(pipeline_name=pipeline)


@app.get("/analytics/steps", tags=["Analytics"])
async def get_step_analytics(
    type: Optional[StepType] = Query(None, description="Filter by step type")
):
    """
    Get aggregated statistics per step type/name.

    Returns:
    - Occurrence count across all runs
    - Average input/output counts
    - Average drop rate
    - Top rejection reasons

    ## Example
    `GET /analytics/steps?type=filter`
    """
    return db.get_step_stats(step_type=type)


@app.get("/analytics/summary", tags=["Analytics"])
async def get_summary():
    """
    Get overall system summary.

    Provides a high-level overview of all data in the system.
    """
    pipeline_stats = db.get_pipeline_stats()
    step_stats = db.get_step_stats()

    total_runs = sum(p["total_runs"] for p in pipeline_stats)
    total_completed = sum(p["completed_runs"] for p in pipeline_stats)
    total_failed = sum(p["failed_runs"] for p in pipeline_stats)

    # Find most problematic step
    worst_step = step_stats[0] if step_stats else None

    return {
        "total_runs": total_runs,
        "completed_runs": total_completed,
        "failed_runs": total_failed,
        "overall_success_rate": round(total_completed / total_runs * 100, 2) if total_runs > 0 else 0,
        "pipelines_count": len(pipeline_stats),
        "pipelines": [p["pipeline_name"] for p in pipeline_stats],
        "most_problematic_step": {
            "name": worst_step["step_name"] if worst_step else None,
            "type": worst_step["step_type"] if worst_step else None,
            "avg_drop_rate": worst_step["avg_drop_rate"] if worst_step else 0
        } if worst_step else None
    }


# Debugging Helpers

@app.get("/debug/run/{run_id}/funnel", tags=["Debug"])
async def get_run_funnel(run_id: str):
    """
    Get a funnel view of a specific run.

    Shows how candidates flow through each step,
    making it easy to identify where candidates are being dropped.
    """
    run = db.get_run(run_id)
    if not run:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")

    funnel = []
    for step in run.steps:
        funnel.append({
            "step_name": step.name,
            "step_type": step.type.value,
            "input": step.stats.input_count,
            "output": step.stats.output_count,
            "dropped": step.stats.dropped_count,
            "drop_rate": round(
                (step.stats.input_count - step.stats.output_count) / step.stats.input_count, 4
            ) if step.stats.input_count > 0 else 0,
            "duration_ms": step.stats.duration_ms,
            "top_reason": db._get_top_reason(step)
        })

    return {
        "run_id": run_id,
        "pipeline": run.pipeline_name,
        "status": run.status.value,
        "total_duration_ms": sum(s["duration_ms"] for s in funnel),
        "initial_candidates": funnel[0]["input"] if funnel else 0,
        "final_candidates": funnel[-1]["output"] if funnel else 0,
        "overall_drop_rate": round(
            (funnel[0]["input"] - funnel[-1]["output"]) / funnel[0]["input"], 4
        ) if funnel and funnel[0]["input"] > 0 else 0,
        "steps": funnel
    }


@app.get("/debug/candidate/{candidate_id}", tags=["Debug"])
async def trace_candidate(
    candidate_id: str,
    run_id: Optional[str] = Query(None, description="Specific run ID")
):
    """
    Trace a specific candidate through all steps.

    Shows every decision made about this candidate across all runs
    (or a specific run if run_id is provided).
    """
    result = db.query_decisions(
        run_id=run_id,
        candidate_id=candidate_id,
        limit=1000
    )

    # Group by run
    by_run = {}
    for decision in result["items"]:
        rid = decision["run_id"]
        if rid not in by_run:
            by_run[rid] = {
                "run_id": rid,
                "pipeline": decision["pipeline"],
                "decisions": []
            }
        by_run[rid]["decisions"].append({
            "step": decision["step_name"],
            "state": decision["state"],
            "score": decision["score"],
            "reason": decision["reason_code"],
            "message": decision["reason_message"]
        })

    return {
        "candidate_id": candidate_id,
        "runs_found": len(by_run),
        "runs": list(by_run.values())
    }


# Admin

@app.delete("/admin/clear", tags=["Admin"])
async def clear_all_data():
    """Clear all data from the store. Use with caution!"""
    db.clear()
    return {"status": "ok", "message": "All data cleared"}
