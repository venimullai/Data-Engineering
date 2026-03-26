"""
Challenge 8 — The Clock: Orchestration
Full pipeline runner with dependency ordering, retries, SLA tracking,
and failure alerting (console-first; prod would page via PagerDuty/OpsGenie).

Dependency DAG:
  generate_data (one-time setup)
      ↓
  batch_ingest + rest_api_ingest (parallel)
      ↓
  silver_transform (all sources)
      ↓
  quality_checks  (gate: FAIL breaks pipeline)
      ↓
  gold_customer_mastering
      ↓
  contract_tests

Run: python orchestration/run_pipeline.py [--full | --skip-generate]
"""

import os
import sys
import time
import json
import subprocess
import logging
from datetime import datetime, timezone

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG_DIR = os.path.join(BASE, "orchestration", "logs")
os.makedirs(LOG_DIR, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            os.path.join(LOG_DIR, f"pipeline_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.log")
        ),
    ],
)
log = logging.getLogger("orchestrator")


# ─── Task runner ──────────────────────────────────────────────────────────────

class PipelineTask:
    def __init__(self, name: str, module: str, sla_seconds: int = 300, max_retries: int = 2):
        self.name = name
        self.module = module
        self.sla_seconds = sla_seconds
        self.max_retries = max_retries

    def run(self) -> dict:
        start = time.time()
        last_error = None

        for attempt in range(1, self.max_retries + 2):
            try:
                log.info(f"[{self.name}] Starting (attempt {attempt})")
                result = subprocess.run(
                    [sys.executable, "-m", self.module],
                    capture_output=True, text=True,
                    cwd=BASE, timeout=self.sla_seconds * 2,
                )
                elapsed = time.time() - start

                if result.returncode == 0:
                    sla_breach = elapsed > self.sla_seconds
                    if sla_breach:
                        log.warning(f"[{self.name}] ⚠ SLA BREACH: {elapsed:.1f}s > {self.sla_seconds}s")
                        _alert(f"SLA breach: {self.name} took {elapsed:.1f}s (SLA: {self.sla_seconds}s)")
                    else:
                        log.info(f"[{self.name}] ✓ Completed in {elapsed:.1f}s")

                    if result.stdout:
                        for line in result.stdout.strip().split("\n"):
                            log.info(f"  {line}")
                    return {"status": "success", "elapsed": elapsed, "sla_breach": sla_breach}

                else:
                    last_error = result.stderr or result.stdout
                    log.warning(f"[{self.name}] Failed (exit {result.returncode}): {last_error[-500:]}")
                    if attempt <= self.max_retries:
                        wait = 2 ** attempt
                        log.info(f"[{self.name}] Retrying in {wait}s...")
                        time.sleep(wait)

            except subprocess.TimeoutExpired:
                last_error = f"Timeout after {self.sla_seconds * 2}s"
                log.error(f"[{self.name}] TIMEOUT")
                if attempt <= self.max_retries:
                    time.sleep(5)

        elapsed = time.time() - start
        _alert(f"PIPELINE FAILURE: {self.name} failed after {self.max_retries + 1} attempts\n{last_error}")
        return {"status": "failed", "elapsed": elapsed, "error": last_error}


def _alert(message: str):
    """
    In production: call PagerDuty/OpsGenie API or send Slack webhook.
    Here: just log prominently and write to alerts file.
    """
    log.error(f"🚨 ALERT: {message}")
    alert_path = os.path.join(LOG_DIR, "alerts.jsonl")
    with open(alert_path, "a") as f:
        f.write(json.dumps({
            "ts": datetime.now(timezone.utc).isoformat(),
            "message": message,
        }) + "\n")


# ─── Pipeline definition ──────────────────────────────────────────────────────

PIPELINE_STAGES = [
    # Stage 1: Ingestion (batch sources)
    [
        PipelineTask("batch_ingestor",    "ingestion.batch_ingestor",    sla_seconds=120),
        PipelineTask("rest_api_ingestor", "ingestion.rest_api_ingestor", sla_seconds=180, max_retries=3),
    ],
    # Stage 2: Silver transform
    [
        PipelineTask("silver_transform", "pipeline.silver_transform", sla_seconds=120),
    ],
    # Stage 3: Quality gate (FAIL exits pipeline)
    [
        PipelineTask("data_quality", "quality.data_quality", sla_seconds=60),
    ],
    # Stage 4: Gold — customer mastering
    [
        PipelineTask("gold_customer", "pipeline.gold_customer", sla_seconds=180),
    ],
]


def run_pipeline(skip_generate: bool = False):
    log.info("=" * 60)
    log.info("Fabrikam Data Pipeline — Starting")
    log.info(f"Run time: {datetime.now(timezone.utc).isoformat()}")
    log.info("=" * 60)

    pipeline_start = time.time()
    run_results = {}

    # Optional: generate source data
    if not skip_generate:
        gen_task = PipelineTask("generate_source_data", "data.generate_source_data", sla_seconds=60)
        result = gen_task.run()
        run_results["generate_source_data"] = result
        if result["status"] == "failed":
            log.error("Source data generation failed. Aborting pipeline.")
            _alert("Pipeline aborted: source data generation failed")
            return run_results

    # Run staged pipeline
    for i, stage in enumerate(PIPELINE_STAGES, 1):
        log.info(f"\n── Stage {i}: {', '.join(t.name for t in stage)} ──")

        # Run tasks in stage (in-process sequential for POC; prod would parallel with ThreadPoolExecutor)
        for task in stage:
            result = task.run()
            run_results[task.name] = result

            # Quality gate: FAIL on data_quality breaks the pipeline
            if task.name == "data_quality" and result["status"] == "failed":
                log.error("Quality gate FAILED. Pipeline halted to prevent bad data in Gold layer.")
                _alert("Pipeline halted at quality gate. Data quality checks failed.")
                break

        if any(run_results.get(t.name, {}).get("status") == "failed"
               for t in stage if t.name == "data_quality"):
            break

    total_elapsed = time.time() - pipeline_start
    failures = [k for k, v in run_results.items() if v.get("status") == "failed"]
    sla_breaches = [k for k, v in run_results.items() if v.get("sla_breach")]

    log.info(f"\n{'=' * 60}")
    log.info(f"Pipeline {'FAILED' if failures else 'SUCCEEDED'} in {total_elapsed:.1f}s")
    if failures:
        log.error(f"  Failed tasks: {failures}")
    if sla_breaches:
        log.warning(f"  SLA breaches: {sla_breaches}")

    # Write run summary
    summary = {
        "run_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_seconds": round(total_elapsed, 2),
        "overall": "FAILED" if failures else "SUCCESS",
        "tasks": run_results,
    }
    summary_path = os.path.join(
        LOG_DIR, f"run_summary_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json"
    )
    with open(summary_path, "w") as f:
        json.dump(summary, f, indent=2, default=str)
    log.info(f"  Summary: {summary_path}")

    return run_results


if __name__ == "__main__":
    skip = "--skip-generate" in sys.argv
    run_pipeline(skip_generate=skip)
