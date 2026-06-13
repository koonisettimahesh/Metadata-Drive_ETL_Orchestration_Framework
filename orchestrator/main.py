import os
import uvicorn
from fastapi import FastAPI, BackgroundTasks
from dotenv import load_dotenv
import logging
from typing import List, Dict, Any

load_dotenv()

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("orchestrator")

from orchestrator.db import database
from orchestrator.db.database import get_engine, init_db, ETLControl
from orchestrator.dag.dependency_graph import DependencyGraph
from orchestrator.services.audit_service import AuditService
from orchestrator.services.watermark_service import WatermarkService
from orchestrator.services.pipeline_executor import PipelineExecutor

app = FastAPI(title="ETL Orchestrator")

# Global state to keep track of runs
execution_running = False

def run_orchestration(exclude_cycles: bool = True) -> Dict[str, Any]:
    global execution_running
    if execution_running:
        logger.warning("Orchestration is already running.")
        return {"status": "skipped", "message": "Orchestration is already running."}
        
    execution_running = True
    logger.info("Starting ETL Orchestration execution...")
    
    engine = get_engine()
    init_db(engine)
    session = database.SessionLocal()
    
    try:
        # 1. Fetch active pipelines
        pipelines = session.query(ETLControl).filter(ETLControl.is_active == True).all()
        pipelines_data = []
        for p in pipelines:
            pipelines_data.append({
                "pipeline_name": p.pipeline_name,
                "source_type": p.source_type,
                "source_options": p.source_options,
                "destination_table": p.destination_table,
                "load_type": p.load_type,
                "incremental_key": p.incremental_key,
                "dependencies": p.dependencies or [],
                "is_active": p.is_active
            })
            
        # 2. Build Dependency DAG
        dag = DependencyGraph()
        dag.build_from_pipelines(pipelines_data)
        
        # 3. Detect cycles and get execution order
        cycles = dag.detect_cycles()
        if cycles:
            logger.error(f"Cycles detected in dependency graph: {cycles}")
            # If exclude_cycles is True, we strip cycle-involved nodes
            execution_order = dag.get_execution_order(exclude_cycles=exclude_cycles)
            logger.info(f"Execution order after cycle exclusion: {execution_order}")
        else:
            execution_order = dag.get_execution_order(exclude_cycles=False)
            logger.info(f"Execution order: {execution_order}")
            
        # 4. Run pipelines in order
        audit_service = AuditService(database.SessionLocal)
        watermark_service = WatermarkService(database.SessionLocal)
        executor = PipelineExecutor(engine, audit_service, watermark_service)
        
        pipeline_by_name = {p["pipeline_name"]: p for p in pipelines_data}
        failed_pipelines = set()
        skipped_pipelines = set()
        successful_pipelines = set()
        
        for name in execution_order:
            pipeline = pipeline_by_name[name]
            
            # Check dependencies
            deps = pipeline.get("dependencies") or []
            parent_failed = any(dep in failed_pipelines or dep in skipped_pipelines for dep in deps)
            if parent_failed:
                logger.warning(f"Skipping pipeline '{name}' because upstream dependencies failed or skipped.")
                skipped_pipelines.add(name)
                
                # Register skipped state in audit log
                run_id = audit_service.start_audit(name)
                audit_service.end_audit(
                    run_id=run_id,
                    status="SKIPPED",
                    rows_read=0,
                    rows_written=0,
                    duration_ms=0,
                    error_message="Upstream dependency failed or skipped"
                )
                continue
                
            # Execute pipeline
            success = executor.execute(pipeline)
            if success:
                successful_pipelines.add(name)
            else:
                failed_pipelines.add(name)
                
        return {
            "status": "success",
            "executed": execution_order,
            "successful": list(successful_pipelines),
            "failed": list(failed_pipelines),
            "skipped": list(skipped_pipelines),
            "excluded_cycles": cycles
        }
    except Exception as e:
        logger.exception(f"Orchestrator failed during execution setup: {e}")
        return {"status": "failed", "error": str(e)}
    finally:
        session.close()
        execution_running = False

@app.get("/health")
def health():
    return {"status": "healthy"}

@app.post("/trigger")
def trigger(background_tasks: BackgroundTasks):
    background_tasks.add_task(run_orchestration)
    return {"status": "triggered", "message": "Orchestration job run started in background"}

@app.post("/trigger/sync")
def trigger_sync():
    res = run_orchestration(exclude_cycles=True)
    return res

if __name__ == "__main__":
    # Start API server
    port = int(os.getenv("ORCHESTRATOR_PORT", "8000"))
    
    # Run orchestration once on startup if TRIGGER_ON_STARTUP is set
    if os.getenv("TRIGGER_ON_STARTUP", "false").lower() == "true":
        logger.info("TRIGGER_ON_STARTUP is true, running startup orchestration sync...")
        try:
            run_orchestration(exclude_cycles=True)
        except Exception as e:
            logger.error(f"Startup execution failed: {e}")
            
    logger.info(f"Starting uvicorn server on port {port}...")
    uvicorn.run(app, host="0.0.0.0", port=port)
