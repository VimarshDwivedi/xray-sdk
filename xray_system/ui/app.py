"""
X-Ray Dashboard - Streamlit UI

A simple web interface for viewing pipeline runs, steps, and analytics.

Usage:
    1. Start the backend: uvicorn xray_system.api.main:app --port 8000
    2. Run the UI: streamlit run xray_system/ui/app.py
"""

import streamlit as st
import requests
import pandas as pd
from datetime import datetime
import json

# Configuration
API_BASE_URL = "http://localhost:8000"

# Page config
st.set_page_config(
    page_title="X-Ray Dashboard",
    page_icon="🔍",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .metric-card {
        background-color: #f0f2f6;
        border-radius: 10px;
        padding: 20px;
        margin: 10px 0;
    }
    .success { color: #28a745; }
    .warning { color: #ffc107; }
    .danger { color: #dc3545; }
    .step-box {
        border: 1px solid #ddd;
        border-radius: 8px;
        padding: 15px;
        margin: 10px 0;
        background-color: #fafafa;
    }
</style>
""", unsafe_allow_html=True)


def check_backend_health():
    """Check if the backend is running."""
    try:
        resp = requests.get(f"{API_BASE_URL}/health", timeout=2)
        if resp.status_code == 200:
            return resp.json()
        return None
    except:
        return None


def fetch_runs(limit=50, offset=0, pipeline_name=None, status=None):
    """Fetch pipeline runs from the API."""
    params = {"limit": limit, "offset": offset}
    if pipeline_name:
        params["pipeline_name"] = pipeline_name
    if status:
        params["status"] = status

    try:
        resp = requests.get(f"{API_BASE_URL}/runs", params=params, timeout=5)
        if resp.status_code == 200:
            return resp.json()
        return None
    except:
        return None


def fetch_run_details(run_id):
    """Fetch details for a specific run."""
    try:
        resp = requests.get(f"{API_BASE_URL}/runs/{run_id}", timeout=5)
        if resp.status_code == 200:
            return resp.json()
        return None
    except:
        return None


def fetch_funnel(run_id):
    """Fetch funnel view for a run."""
    try:
        resp = requests.get(f"{API_BASE_URL}/debug/run/{run_id}/funnel", timeout=5)
        if resp.status_code == 200:
            return resp.json()
        return None
    except:
        return None


def fetch_steps_query(min_drop_rate=0.0, max_drop_rate=1.0, step_type=None, limit=100):
    """Query steps across all runs."""
    params = {
        "min_drop_rate": min_drop_rate,
        "max_drop_rate": max_drop_rate,
        "limit": limit
    }
    if step_type:
        params["step_type"] = step_type

    try:
        resp = requests.get(f"{API_BASE_URL}/steps/query", params=params, timeout=5)
        if resp.status_code == 200:
            return resp.json()
        return None
    except:
        return None


def fetch_pipeline_analytics():
    """Fetch pipeline analytics."""
    try:
        resp = requests.get(f"{API_BASE_URL}/analytics/pipelines", timeout=5)
        if resp.status_code == 200:
            return resp.json()
        return None
    except:
        return None


def fetch_candidate_trace(candidate_id):
    """Trace a candidate through the pipeline."""
    try:
        resp = requests.get(f"{API_BASE_URL}/debug/candidate/{candidate_id}", timeout=5)
        if resp.status_code == 200:
            return resp.json()
        return None
    except:
        return None


# Sidebar
st.sidebar.title("🔍 X-Ray Dashboard")
st.sidebar.markdown("---")

# Check backend health
health = check_backend_health()
if health:
    st.sidebar.success(f"✅ Backend Online")
    st.sidebar.caption(f"Runs: {health.get('runs_count', 0)} | Steps: {health.get('steps_count', 0)}")
else:
    st.sidebar.error("❌ Backend Offline")
    st.sidebar.caption("Start: `uvicorn xray_system.api.main:app --port 8000`")

st.sidebar.markdown("---")

# Navigation
page = st.sidebar.radio(
    "Navigation",
    ["📊 Overview", "🏃 Pipeline Runs", "📈 Step Analytics", "🔎 Candidate Trace", "📚 API Docs"]
)

st.sidebar.markdown("---")
st.sidebar.caption("X-Ray Decision Observability System")


# Main content based on selected page
if page == "📊 Overview":
    st.title("📊 X-Ray Overview")
    st.markdown("Decision observability for your multi-step pipelines.")

    if not health:
        st.warning("⚠️ Backend is not running. Please start it first.")
        st.code("uvicorn xray_system.api.main:app --port 8000", language="bash")
    else:
        # Summary metrics
        col1, col2, col3, col4 = st.columns(4)

        with col1:
            st.metric("Total Runs", health.get("runs_count", 0))
        with col2:
            st.metric("Total Steps", health.get("steps_count", 0))
        with col3:
            st.metric("Total Decisions", health.get("decisions_count", 0))
        with col4:
            st.metric("Status", "🟢 Online")

        st.markdown("---")

        # Pipeline Analytics
        st.subheader("📈 Pipeline Statistics")
        analytics = fetch_pipeline_analytics()

        if analytics:
            for pipeline in analytics:
                with st.expander(f"📦 {pipeline['pipeline_name']}", expanded=True):
                    pcol1, pcol2, pcol3, pcol4 = st.columns(4)
                    with pcol1:
                        st.metric("Total Runs", pipeline['total_runs'])
                    with pcol2:
                        st.metric("Success Rate", f"{pipeline['success_rate']}%")
                    with pcol3:
                        st.metric("Avg Duration", f"{pipeline['avg_duration_ms']:.0f}ms")
                    with pcol4:
                        st.metric("Avg Drop Rate", f"{pipeline['avg_drop_rate']*100:.1f}%")

                    if pipeline.get('common_failure_reasons'):
                        st.caption("Common Failure Reasons:")
                        for reason in pipeline['common_failure_reasons'][:3]:
                            st.text(f"  • {reason.get('code', 'Unknown')}: {reason.get('count', 0)} occurrences")
        else:
            st.info("No pipeline data available yet. Run some pipelines first!")

        st.markdown("---")

        # Recent Runs
        st.subheader("🕐 Recent Runs")
        runs_data = fetch_runs(limit=5)

        if runs_data and runs_data.get("items"):
            for run in runs_data["items"]:
                status_icon = "✅" if run["status"] == "completed" else "❌" if run["status"] == "failed" else "🔄"

                with st.container():
                    col1, col2, col3, col4 = st.columns([3, 2, 2, 1])
                    with col1:
                        st.text(f"{status_icon} {run['pipeline_name']}")
                    with col2:
                        st.caption(f"ID: {run['id'][:8]}...")
                    with col3:
                        st.caption(f"Steps: {run.get('step_count', len(run.get('steps', [])))}")
                    with col4:
                        if st.button("View", key=f"view_{run['id']}"):
                            st.session_state.selected_run = run['id']
                            st.rerun()
        else:
            st.info("No runs recorded yet.")


elif page == "🏃 Pipeline Runs":
    st.title("🏃 Pipeline Runs")

    if not health:
        st.warning("⚠️ Backend is not running.")
    else:
        # Filters
        col1, col2, col3 = st.columns(3)
        with col1:
            filter_pipeline = st.text_input("Filter by Pipeline Name", "")
        with col2:
            filter_status = st.selectbox("Filter by Status", ["All", "completed", "failed", "running"])
        with col3:
            limit = st.number_input("Results per page", min_value=5, max_value=100, value=20)

        # Fetch runs
        status_filter = None if filter_status == "All" else filter_status
        runs_data = fetch_runs(
            limit=limit,
            pipeline_name=filter_pipeline if filter_pipeline else None,
            status=status_filter
        )

        if runs_data and runs_data.get("items"):
            st.caption(f"Showing {len(runs_data['items'])} of {runs_data['total']} runs")

            for run in runs_data["items"]:
                status_icon = "✅" if run["status"] == "completed" else "❌" if run["status"] == "failed" else "🔄"

                with st.expander(f"{status_icon} {run['pipeline_name']} - {run['id'][:12]}...", expanded=False):
                    # Run details
                    dcol1, dcol2, dcol3 = st.columns(3)
                    with dcol1:
                        st.text(f"Status: {run['status']}")
                        st.text(f"Run ID: {run['id']}")
                    with dcol2:
                        st.text(f"Start: {run.get('start_time', 'N/A')}")
                        st.text(f"End: {run.get('end_time', 'N/A')}")
                    with dcol3:
                        if run.get('tags'):
                            st.text(f"Tags: {', '.join(run['tags'])}")
                        if run.get('metadata'):
                            st.text(f"Metadata: {json.dumps(run['metadata'])[:50]}...")

                    # Funnel view
                    st.markdown("#### Funnel View")
                    funnel = fetch_funnel(run['id'])

                    if funnel and funnel.get('steps'):
                        # Create funnel visualization
                        funnel_data = []
                        for step in funnel['steps']:
                            funnel_data.append({
                                "Step": step['step_name'],
                                "Input": step['input'],
                                "Output": step['output'],
                                "Drop Rate": f"{step['drop_rate']*100:.1f}%",
                                "Top Reason": step.get('top_reason', '-')
                            })

                        st.dataframe(pd.DataFrame(funnel_data), use_container_width=True)

                        # Visual funnel
                        st.markdown("##### Visual Flow")
                        flow_text = ""
                        for i, step in enumerate(funnel['steps']):
                            drop_pct = step['drop_rate'] * 100
                            bar_width = max(5, int(step['output'] / max(1, funnel['steps'][0]['input']) * 50))
                            bar = "█" * bar_width

                            if drop_pct > 50:
                                flow_text += f"🔴 {step['step_name']}: {step['input']} → {step['output']} ({drop_pct:.0f}% drop)\n"
                            elif drop_pct > 20:
                                flow_text += f"🟡 {step['step_name']}: {step['input']} → {step['output']} ({drop_pct:.0f}% drop)\n"
                            else:
                                flow_text += f"🟢 {step['step_name']}: {step['input']} → {step['output']} ({drop_pct:.0f}% drop)\n"

                        st.code(flow_text, language=None)

                    # Full run details
                    if st.button("Load Full Details", key=f"full_{run['id']}"):
                        full_run = fetch_run_details(run['id'])
                        if full_run:
                            st.json(full_run)
        else:
            st.info("No runs found matching the filters.")


elif page == "📈 Step Analytics":
    st.title("📈 Step Analytics")

    if not health:
        st.warning("⚠️ Backend is not running.")
    else:
        st.markdown("Analyze steps across all pipeline runs.")

        # Filters
        col1, col2, col3 = st.columns(3)
        with col1:
            min_drop = st.slider("Minimum Drop Rate", 0.0, 1.0, 0.0, 0.05)
        with col2:
            max_drop = st.slider("Maximum Drop Rate", 0.0, 1.0, 1.0, 0.05)
        with col3:
            step_type = st.selectbox(
                "Step Type",
                ["All", "filter", "rank", "llm", "select", "retrieval", "transform", "validation"]
            )

        # Fetch steps
        type_filter = None if step_type == "All" else step_type
        steps_data = fetch_steps_query(
            min_drop_rate=min_drop,
            max_drop_rate=max_drop,
            step_type=type_filter
        )

        if steps_data and steps_data.get("items"):
            st.caption(f"Found {steps_data['total']} matching steps")

            # Convert to DataFrame
            df_data = []
            for step in steps_data["items"]:
                df_data.append({
                    "Pipeline": step["pipeline"],
                    "Step": step["step_name"],
                    "Type": step["step_type"],
                    "Input": step["input_count"],
                    "Output": step["output_count"],
                    "Drop Rate": f"{step['drop_rate']*100:.1f}%",
                    "Duration (ms)": f"{step['duration_ms']:.1f}",
                    "Top Reason": step.get("top_reason", "-")
                })

            df = pd.DataFrame(df_data)
            st.dataframe(df, use_container_width=True)

            # Summary stats
            st.markdown("---")
            st.subheader("📊 Summary")

            scol1, scol2, scol3 = st.columns(3)
            with scol1:
                avg_drop = sum(s['drop_rate'] for s in steps_data['items']) / len(steps_data['items']) * 100
                st.metric("Average Drop Rate", f"{avg_drop:.1f}%")
            with scol2:
                high_drop_count = sum(1 for s in steps_data['items'] if s['drop_rate'] > 0.5)
                st.metric("High Drop Steps (>50%)", high_drop_count)
            with scol3:
                total_dropped = sum(s['input_count'] - s['output_count'] for s in steps_data['items'])
                st.metric("Total Items Dropped", total_dropped)

            # Top reasons chart
            st.markdown("---")
            st.subheader("🔝 Top Drop Reasons")

            reason_counts = {}
            for step in steps_data['items']:
                reason = step.get('top_reason', 'Unknown')
                if reason and reason != '-':
                    reason_counts[reason] = reason_counts.get(reason, 0) + 1

            if reason_counts:
                reason_df = pd.DataFrame([
                    {"Reason": k, "Count": v}
                    for k, v in sorted(reason_counts.items(), key=lambda x: -x[1])[:10]
                ])
                st.bar_chart(reason_df.set_index("Reason"))
            else:
                st.info("No reason data available.")
        else:
            st.info("No steps found matching the filters.")


elif page == "🔎 Candidate Trace":
    st.title("🔎 Candidate Trace")
    st.markdown("Trace a specific candidate through the pipeline to see what happened to it.")

    if not health:
        st.warning("⚠️ Backend is not running.")
    else:
        candidate_id = st.text_input("Enter Candidate ID", placeholder="e.g., product_123")

        if candidate_id:
            if st.button("Trace Candidate"):
                trace = fetch_candidate_trace(candidate_id)

                if trace and trace.get("decisions"):
                    st.success(f"Found {len(trace['decisions'])} decisions for candidate `{candidate_id}`")

                    # Timeline view
                    st.markdown("### Decision Timeline")

                    for decision in trace["decisions"]:
                        state = decision.get("state", "unknown")

                        if state == "kept":
                            icon = "✅"
                            color = "success"
                        elif state == "rejected":
                            icon = "❌"
                            color = "danger"
                        elif state == "selected":
                            icon = "🏆"
                            color = "success"
                        else:
                            icon = "❓"
                            color = "warning"

                        with st.container():
                            st.markdown(f"""
                            **{icon} Step: {decision.get('step_name', 'Unknown')}** ({decision.get('step_type', 'N/A')})
                            - State: `{state}`
                            - Reason: {decision.get('reason', {}).get('code', 'N/A')} - {decision.get('reason', {}).get('message', 'N/A')}
                            - Score: {decision.get('score', 'N/A')}
                            - Run: {decision.get('run_id', 'N/A')[:12]}...
                            """)
                            st.markdown("---")
                else:
                    st.warning(f"No decisions found for candidate `{candidate_id}`")
        else:
            st.info("Enter a candidate ID to trace its journey through the pipeline.")

            st.markdown("""
            ### Example Candidate IDs

            If you've run the test script or demo, try searching for:
            - `p1`, `p2`, `p3`, etc. (from test_system.py)
            - Product IDs from your pipeline runs
            """)


elif page == "📚 API Docs":
    st.title("📚 API Documentation")

    st.markdown("""
    The X-Ray API provides endpoints for ingesting telemetry data and querying pipeline information.

    ### Interactive Documentation

    Visit the auto-generated API docs:
    - **Swagger UI**: [http://localhost:8000/docs](http://localhost:8000/docs)
    - **ReDoc**: [http://localhost:8000/redoc](http://localhost:8000/redoc)

    ---

    ### Key Endpoints

    | Endpoint | Method | Description |
    |----------|--------|-------------|
    | `/health` | GET | Health check |
    | `/ingest` | POST | Receive telemetry from SDK |
    | `/runs` | GET | List runs with filters |
    | `/runs/{id}` | GET | Get run details |
    | `/steps/query` | GET | Query steps across runs |
    | `/decisions/query` | GET | Query individual decisions |
    | `/analytics/pipelines` | GET | Pipeline statistics |
    | `/debug/run/{id}/funnel` | GET | Funnel visualization |
    | `/debug/candidate/{id}` | GET | Trace a candidate |

    ---

    ### Example API Calls
    """)

    st.code("""
# List all runs
curl http://localhost:8000/runs

# Get run details
curl http://localhost:8000/runs/{run_id}

# Find steps with >50% drop rate
curl "http://localhost:8000/steps/query?min_drop_rate=0.5"

# Get funnel view
curl "http://localhost:8000/debug/run/{run_id}/funnel"

# Trace a candidate
curl "http://localhost:8000/debug/candidate/product_123"
    """, language="bash")

    st.markdown("""
    ---

    ### SDK Usage

    ```python
    from xray_system.sdk import xray, StepType

    # Start tracking
    xray.start_run("my-pipeline", metadata={"input": "data"})

    # Track a step
    with xray.step("my_filter", StepType.FILTER):
        for item in items:
            if should_keep(item):
                xray.keep(item.id)
            else:
                xray.reject(item.id, "REASON_CODE", "message")

    # End tracking
    xray.end_run()
    ```
    """)


# Footer
st.markdown("---")
st.caption("X-Ray Decision Observability System | Built with Streamlit")
