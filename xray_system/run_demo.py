import subprocess
import time
import sys
import os
import requests
import json

# Ensure we can import the package
sys.path.append(os.getcwd())

def main():
    print(">>> [1/4] Starting X-Ray Backend (FastAPI)...")
    # Start the backend in a subprocess
    backend_process = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "xray_system.api.main:app", "--port", "8000", "--log-level", "error"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE
    ) # quiet mode

    try:
        # Give it time to boot
        time.sleep(3)
        
        # Health check
        try:
            r = requests.get("http://localhost:8000/")
            if r.status_code != 200:
                print("!!! Backend failed to start.")
                return
            print(">>> Backend is UP.")
        except Exception:
             print("!!! Backend not reachable.")
             return

        print("\n>>> [2/4] Running Competitor Discovery Pipeline (5 times)...")
        from xray_system.demo.pipeline import CompetitorDiscoveryPipeline
        
        pipeline = CompetitorDiscoveryPipeline()
        
        products = [
            "MacBook Pro Stand",    # Should match well
            "Gaming Laptop Stand",  # Should match well
            "Unknown Gadget",       # Might fail LLM
            "Phone Case",           # Should be filtered out
            "Cheap Plastic Stand"   # Price filter might catch it
        ]

        for p in products:
            try:
                pipeline.run(p)
                time.sleep(0.5) # Space out runs
            except Exception as e:
                print(f"Pipeline run failed: {e}")

        # Wait for async worker to flush
        print(">>> Waiting for telemetry to flush...")
        time.sleep(2)

        print("\n>>> [3/4] Querying X-Ray for Insights...")
        print("    Query: 'Show me steps that drop > 50% of candidates'")
        
        response = requests.get("http://localhost:8000/steps/query?min_drop_rate=0.5")
        results = response.json()
        
        print(f"\nFound {len(results)} problematic steps:\n")
        print(json.dumps(results, indent=2))
        
        print("\n>>> [4/4] Fetching full trace for a single run...")
        runs = requests.get("http://localhost:8000/runs").json()
        runs_response = requests.get("http://localhost:8000/runs").json()
        if runs_response.get("items"):
            last_run_id = runs_response["items"][0]['id']
            full_run = requests.get(f"http://localhost:8000/runs/{last_run_id}").json()
            print(f"Run ID: {last_run_id}")
            print(f"Steps: {[s['name'] for s in full_run['steps']]}")
            print("Decisions captured successfully.")
        
    finally:
        print("\n>>> Shutting down Backend.")
        backend_process.terminate()

if __name__ == "__main__":
    main()
