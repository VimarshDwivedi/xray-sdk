"""
X-Ray In-Memory Store

Simple in-memory storage for pipeline runs.
In production, this would be replaced with a proper database.
"""

from typing import List, Dict, Optional, Any
from datetime import datetime
from collections import defaultdict
from ..sdk.models import PipelineRun, StepType, RunStatus, DecisionState


class InMemoryStore:
    """
    In-memory storage for X-Ray data.

    Features:
    - CRUD operations for pipeline runs
    - Cross-pipeline analytics queries
    - Filtering and pagination
    - Aggregation statistics
    """

    def __init__(self):
        self._runs: Dict[str, PipelineRun] = {}
        self._runs_by_pipeline: Dict[str, List[str]] = defaultdict(list)  # pipeline_name -> [run_ids]

    # CRUD Operations

    def upsert_run(self, run: PipelineRun) -> None:
        """
        Insert or update a pipeline run.

        Args:
            run: PipelineRun to store
        """
        is_new = run.id not in self._runs
        self._runs[run.id] = run

        # Track by pipeline name
        if is_new:
            self._runs_by_pipeline[run.pipeline_name].append(run.id)

    def get_run(self, run_id: str) -> Optional[PipelineRun]:
        """Get a specific run by ID."""
        return self._runs.get(run_id)

    def delete_run(self, run_id: str) -> bool:
        """Delete a run by ID."""
        if run_id in self._runs:
            run = self._runs[run_id]
            del self._runs[run_id]
            if run_id in self._runs_by_pipeline[run.pipeline_name]:
                self._runs_by_pipeline[run.pipeline_name].remove(run_id)
            return True
        return False

    # List & Query

    def list_runs(
        self,
        pipeline_name: Optional[str] = None,
        status: Optional[RunStatus] = None,
        from_date: Optional[datetime] = None,
        to_date: Optional[datetime] = None,
        tags: Optional[List[str]] = None,
        limit: int = 100,
        offset: int = 0
    ) -> Dict[str, Any]:
        """
        List pipeline runs with filtering and pagination.

        Args:
            pipeline_name: Filter by pipeline name
            status: Filter by status
            from_date: Filter by start time (>=)
            to_date: Filter by start time (<=)
            tags: Filter by tags (any match)
            limit: Maximum results to return
            offset: Number of results to skip

        Returns:
            Dict with 'items', 'total', 'limit', 'offset'
        """
        # Start with all runs or filtered by pipeline
        if pipeline_name:
            run_ids = self._runs_by_pipeline.get(pipeline_name, [])
            runs = [self._runs[rid] for rid in run_ids if rid in self._runs]
        else:
            runs = list(self._runs.values())

        # Apply filters
        if status:
            runs = [r for r in runs if r.status == status]

        if from_date:
            runs = [r for r in runs if r.start_time >= from_date]

        if to_date:
            runs = [r for r in runs if r.start_time <= to_date]

        if tags:
            runs = [r for r in runs if any(t in r.tags for t in tags)]

        # Sort by start time (newest first)
        runs = sorted(runs, key=lambda r: r.start_time, reverse=True)

        total = len(runs)

        # Apply pagination
        runs = runs[offset:offset + limit]

        return {
            "items": runs,
            "total": total,
            "limit": limit,
            "offset": offset
        }

    def query_steps(
        self,
        step_type: Optional[StepType] = None,
        step_name: Optional[str] = None,
        min_drop_rate: float = 0.0,
        max_drop_rate: float = 1.0,
        pipeline_name: Optional[str] = None,
        reason_code: Optional[str] = None,
        limit: int = 100,
        offset: int = 0
    ) -> Dict[str, Any]:
        """
        Query steps across all runs.

        Args:
            step_type: Filter by step type
            step_name: Filter by step name (partial match)
            min_drop_rate: Minimum drop rate (0.0 - 1.0)
            max_drop_rate: Maximum drop rate (0.0 - 1.0)
            pipeline_name: Filter by pipeline name
            reason_code: Filter by presence of reason code
            limit: Maximum results
            offset: Skip count

        Returns:
            Dict with 'items', 'total', 'limit', 'offset'
        """
        results = []

        for run in self._runs.values():
            # Filter by pipeline
            if pipeline_name and run.pipeline_name != pipeline_name:
                continue

            for step in run.steps:
                # Filter by step type
                if step_type and step.type != step_type:
                    continue

                # Filter by step name
                if step_name and step_name.lower() not in step.name.lower():
                    continue

                # Calculate drop rate
                input_c = step.stats.input_count
                output_c = step.stats.output_count

                if input_c == 0:
                    continue

                drop_rate = (input_c - output_c) / input_c

                # Filter by drop rate
                if drop_rate < min_drop_rate or drop_rate > max_drop_rate:
                    continue

                # Filter by reason code
                if reason_code:
                    reason_codes = [d.reason.code for d in step.decisions if d.reason]
                    if reason_code not in reason_codes:
                        continue

                # Get top reason
                top_reason = self._get_top_reason(step)

                results.append({
                    "run_id": run.id,
                    "pipeline": run.pipeline_name,
                    "step_id": step.id,
                    "step_name": step.name,
                    "step_type": step.type.value,
                    "input_count": input_c,
                    "output_count": output_c,
                    "dropped_count": step.stats.dropped_count,
                    "drop_rate": round(drop_rate, 4),
                    "duration_ms": step.stats.duration_ms,
                    "top_reason": top_reason,
                    "reason_histogram": [
                        {"code": rh.reason_code, "count": rh.count, "percentage": rh.percentage}
                        for rh in step.reason_histogram
                    ] if step.reason_histogram else [],
                    "timestamp": step.start_time.isoformat() if step.start_time else None
                })

        # Sort by drop rate (highest first)
        results = sorted(results, key=lambda x: x["drop_rate"], reverse=True)

        total = len(results)
        results = results[offset:offset + limit]

        return {
            "items": results,
            "total": total,
            "limit": limit,
            "offset": offset
        }

    def query_decisions(
        self,
        run_id: Optional[str] = None,
        step_name: Optional[str] = None,
        candidate_id: Optional[str] = None,
        state: Optional[DecisionState] = None,
        reason_code: Optional[str] = None,
        min_score: Optional[float] = None,
        max_score: Optional[float] = None,
        limit: int = 100,
        offset: int = 0
    ) -> Dict[str, Any]:
        """
        Query individual decisions.

        Args:
            run_id: Filter by run ID
            step_name: Filter by step name
            candidate_id: Filter by candidate ID (partial match)
            state: Filter by decision state
            reason_code: Filter by reason code
            min_score: Minimum score
            max_score: Maximum score
            limit: Maximum results
            offset: Skip count

        Returns:
            Dict with 'items', 'total', 'limit', 'offset'
        """
        results = []

        runs = [self._runs[run_id]] if run_id and run_id in self._runs else self._runs.values()

        for run in runs:
            for step in run.steps:
                if step_name and step_name.lower() not in step.name.lower():
                    continue

                for decision in step.decisions:
                    # Filter by candidate ID
                    if candidate_id and candidate_id.lower() not in decision.candidate_id.lower():
                        continue

                    # Filter by state
                    if state and decision.state != state:
                        continue

                    # Filter by reason code
                    if reason_code and (not decision.reason or decision.reason.code != reason_code):
                        continue

                    # Filter by score
                    if min_score is not None and (decision.score is None or decision.score < min_score):
                        continue
                    if max_score is not None and (decision.score is None or decision.score > max_score):
                        continue

                    results.append({
                        "run_id": run.id,
                        "pipeline": run.pipeline_name,
                        "step_name": step.name,
                        "step_type": step.type.value,
                        "candidate_id": decision.candidate_id,
                        "state": decision.state.value,
                        "score": decision.score,
                        "reason_code": decision.reason.code if decision.reason else None,
                        "reason_message": decision.reason.message if decision.reason else None,
                        "timestamp": decision.timestamp.isoformat() if decision.timestamp else None
                    })

        total = len(results)
        results = results[offset:offset + limit]

        return {
            "items": results,
            "total": total,
            "limit": limit,
            "offset": offset
        }

    # Analytics

    def get_pipeline_stats(self, pipeline_name: Optional[str] = None) -> List[Dict[str, Any]]:
        """
        Get aggregated statistics per pipeline.

        Args:
            pipeline_name: Optional filter for specific pipeline

        Returns:
            List of pipeline statistics
        """
        # Group runs by pipeline
        pipelines: Dict[str, List[PipelineRun]] = defaultdict(list)

        for run in self._runs.values():
            if pipeline_name and run.pipeline_name != pipeline_name:
                continue
            pipelines[run.pipeline_name].append(run)

        results = []
        for name, runs in pipelines.items():
            total_runs = len(runs)
            completed = sum(1 for r in runs if r.status == RunStatus.COMPLETED)
            failed = sum(1 for r in runs if r.status == RunStatus.FAILED)

            # Calculate average duration
            durations = []
            for r in runs:
                if r.end_time and r.start_time:
                    durations.append((r.end_time - r.start_time).total_seconds() * 1000)
            avg_duration = sum(durations) / len(durations) if durations else 0

            # Calculate overall drop rate
            total_input = sum(r.steps[0].stats.input_count if r.steps else 0 for r in runs)
            total_output = sum(r.steps[-1].stats.output_count if r.steps else 0 for r in runs)
            avg_drop_rate = (total_input - total_output) / total_input if total_input > 0 else 0

            # Find common failure reasons
            reason_counts: Dict[str, int] = defaultdict(int)
            for run in runs:
                for step in run.steps:
                    for decision in step.decisions:
                        if decision.state in (DecisionState.REJECTED, DecisionState.ERROR):
                            if decision.reason:
                                reason_counts[decision.reason.code] += 1

            top_reasons = sorted(reason_counts.items(), key=lambda x: x[1], reverse=True)[:5]

            results.append({
                "pipeline_name": name,
                "total_runs": total_runs,
                "completed_runs": completed,
                "failed_runs": failed,
                "success_rate": round(completed / total_runs * 100, 2) if total_runs > 0 else 0,
                "avg_duration_ms": round(avg_duration, 2),
                "avg_drop_rate": round(avg_drop_rate, 4),
                "top_rejection_reasons": [{"code": code, "count": count} for code, count in top_reasons]
            })

        return sorted(results, key=lambda x: x["total_runs"], reverse=True)

    def get_step_stats(self, step_type: Optional[StepType] = None) -> List[Dict[str, Any]]:
        """
        Get aggregated statistics per step type.

        Args:
            step_type: Optional filter for specific step type

        Returns:
            List of step type statistics
        """
        step_data: Dict[str, Dict] = defaultdict(lambda: {
            "count": 0,
            "total_input": 0,
            "total_output": 0,
            "total_duration": 0,
            "reason_counts": defaultdict(int)
        })

        for run in self._runs.values():
            for step in run.steps:
                if step_type and step.type != step_type:
                    continue

                key = f"{step.type.value}:{step.name}"
                data = step_data[key]
                data["type"] = step.type.value
                data["name"] = step.name
                data["count"] += 1
                data["total_input"] += step.stats.input_count
                data["total_output"] += step.stats.output_count
                data["total_duration"] += step.stats.duration_ms

                for decision in step.decisions:
                    if decision.reason:
                        data["reason_counts"][decision.reason.code] += 1

        results = []
        for key, data in step_data.items():
            avg_drop_rate = (
                (data["total_input"] - data["total_output"]) / data["total_input"]
                if data["total_input"] > 0 else 0
            )
            avg_duration = data["total_duration"] / data["count"] if data["count"] > 0 else 0

            top_reasons = sorted(data["reason_counts"].items(), key=lambda x: x[1], reverse=True)[:5]

            results.append({
                "step_type": data.get("type"),
                "step_name": data.get("name"),
                "occurrence_count": data["count"],
                "avg_input_count": round(data["total_input"] / data["count"], 2) if data["count"] > 0 else 0,
                "avg_output_count": round(data["total_output"] / data["count"], 2) if data["count"] > 0 else 0,
                "avg_drop_rate": round(avg_drop_rate, 4),
                "avg_duration_ms": round(avg_duration, 2),
                "top_reasons": [{"code": code, "count": count} for code, count in top_reasons]
            })

        return sorted(results, key=lambda x: x["avg_drop_rate"], reverse=True)

    # Helpers

    def _get_top_reason(self, step) -> str:
        """Get the most common reason code for a step."""
        # First check histogram
        if step.reason_histogram:
            return step.reason_histogram[0].reason_code if step.reason_histogram else "N/A"

        # Fallback to counting decisions
        if not step.decisions:
            return "N/A"

        reasons: Dict[str, int] = {}
        for d in step.decisions:
            if d.reason:
                reasons[d.reason.code] = reasons.get(d.reason.code, 0) + 1

        if not reasons:
            return "N/A"

        return max(reasons, key=reasons.get)

    def get_run_count(self) -> int:
        """Get total number of runs."""
        return len(self._runs)

    def get_pipeline_names(self) -> List[str]:
        """Get list of all pipeline names."""
        return list(self._runs_by_pipeline.keys())

    def clear(self) -> None:
        """Clear all data."""
        self._runs.clear()
        self._runs_by_pipeline.clear()


# Global store instance
db = InMemoryStore()
