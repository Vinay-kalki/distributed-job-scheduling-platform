from fastapi.responses import FileResponse
from pathlib import Path
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from typing import Literal, Any, Dict, Optional
from datetime import datetime
import json

from app.database import get_connection
from app.scheduler import get_next_job, claim_next_job
from app.monitor import (
    get_job_statistics,
    get_recent_jobs,
    get_jobs_by_status,
    get_workflow_recovery_analytics
)
from app.worker_registry import (
    get_worker_health,
    start_health_monitor,
    get_worker_workload
)
from app.execution_history import (
    get_job_execution_history,
    get_performance_metrics
)


app = FastAPI(
    title="Distributed Job Scheduling Platform",
    version="1.0.0"
)


# --------------------------------------------------
# WORKFLOW STATUS SYNCHRONIZATION
# --------------------------------------------------

def refresh_workflow_status(cursor, workflow_id):

    cursor.execute("""
        SELECT STATUS
        FROM job
        WHERE WORKFLOW_ID = %s
    """, (workflow_id,))

    jobs = cursor.fetchall()

    if not jobs:
        new_status = "PENDING"
    else:
        statuses = [
            str(job["STATUS"]).upper()
            for job in jobs
        ]

        if "FAILED" in statuses:
            new_status = "FAILED"

        elif "BLOCKED" in statuses:
            new_status = "BLOCKED"

        elif "CANCELLED" in statuses:
            new_status = "CANCELLED"

        elif "RUNNING" in statuses:
            new_status = "RUNNING"

        elif all(status == "COMPLETED" for status in statuses):
            new_status = "COMPLETED"

        else:
            new_status = "PENDING"

    if new_status in (
        "COMPLETED",
        "FAILED",
        "BLOCKED",
        "CANCELLED"
    ):
        cursor.execute("""
            UPDATE workflows
            SET STATUS = %s,
                COMPLETED_AT = COALESCE(COMPLETED_AT, NOW())
            WHERE ID = %s
        """, (new_status, workflow_id))

    else:
        cursor.execute("""
            UPDATE workflows
            SET STATUS = %s,
                COMPLETED_AT = NULL
            WHERE ID = %s
        """, (new_status, workflow_id))

    return new_status


def refresh_workflow_for_job(cursor, job_id):

    cursor.execute("""
        SELECT WORKFLOW_ID
        FROM job
        WHERE ID = %s
    """, (job_id,))

    result = cursor.fetchone()

    if result and result["WORKFLOW_ID"] is not None:
        return refresh_workflow_status(
            cursor,
            result["WORKFLOW_ID"]
        )

    return None


# --------------------------------------------------
# DASHBOARD
# --------------------------------------------------

@app.get("/dashboard")
def dashboard():
    dashboard_path = Path(__file__).parent.parent / "dashboard.html"
    return FileResponse(dashboard_path)


# --------------------------------------------------
# PYDANTIC MODELS
# --------------------------------------------------

class JobCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    priority: int = Field(default=3, ge=1, le=5)

    task_type: Literal[
        "DEMO",
        "ADD",
        "MULTIPLY",
        "TEXT_LENGTH"
    ] = "DEMO"

    payload: Optional[Dict[str, Any]] = None
    scheduled_at: Optional[datetime] = None


class WorkflowJob(BaseModel):
    name: str
    priority: int = Field(default=3, ge=1, le=5)

    task_type: Literal[
        "DEMO",
        "ADD",
        "MULTIPLY",
        "TEXT_LENGTH"
    ] = "DEMO"

    payload: Optional[Dict[str, Any]] = None
    depends_on: list[int] = Field(default_factory=list)


class WorkflowCreate(BaseModel):
    name: str
    jobs: list[WorkflowJob]
    dependencies: list[tuple[int, int]] = Field(
        default_factory=list
    )


class JobStatusUpdate(BaseModel):
    status: Literal[
        "PENDING",
        "RUNNING",
        "COMPLETED",
        "FAILED"
    ]


# --------------------------------------------------
# HOME API
# --------------------------------------------------

@app.get("/")
def home():
    return {
        "message": "Welcome to Distributed Job Scheduler",
        "status": "running",
        "version": "1.0.0"
    }


# --------------------------------------------------
# HEALTH CHECK
# --------------------------------------------------

@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "job-scheduler"
    }


# --------------------------------------------------
# CREATE JOB
# --------------------------------------------------

@app.post("/jobs", status_code=201)
def create_job(job: JobCreate):

    connection = get_connection()
    cursor = connection.cursor()

    try:
        query = """
            INSERT INTO job
            (
                NAME,
                PRIORITY,
                STATUS,
                TASK_TYPE,
                PAYLOAD,
                SCHEDULED_AT
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """

        values = (
            job.name,
            job.priority,
            "PENDING",
            job.task_type,
            json.dumps(job.payload)
            if job.payload is not None else None,
            job.scheduled_at
        )

        cursor.execute(query, values)
        job_id = cursor.lastrowid

        connection.commit()

        return {
            "message": "Job created successfully",
            "job_id": job_id,
            "name": job.name,
            "priority": job.priority,
            "task_type": job.task_type,
            "payload": job.payload,
            "scheduled_at": job.scheduled_at,
            "status": "PENDING"
        }

    except Exception:
        connection.rollback()
        raise

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# CREATE WORKFLOW
# --------------------------------------------------

@app.post("/workflows", status_code=201)
def create_workflow(workflow: WorkflowCreate):

    if not workflow.jobs:
        raise HTTPException(
            status_code=400,
            detail="Workflow must contain at least one job"
        )

    job_count = len(workflow.jobs)

    graph = {i: [] for i in range(job_count)}
    all_dependencies = []
    seen = set()

    for job_index, dependency_index in workflow.dependencies:
        all_dependencies.append((job_index, dependency_index))

    for job_index, job in enumerate(workflow.jobs):
        for dependency_index in job.depends_on:
            all_dependencies.append((job_index, dependency_index))

    for job_index, dependency_index in all_dependencies:

        if not (0 <= job_index < job_count):
            raise HTTPException(
                status_code=400,
                detail="Invalid dependent job index"
            )

        if not (0 <= dependency_index < job_count):
            raise HTTPException(
                status_code=400,
                detail="Invalid dependency job index"
            )

        if job_index == dependency_index:
            raise HTTPException(
                status_code=400,
                detail="A job cannot depend on itself"
            )

        if (job_index, dependency_index) in seen:
            raise HTTPException(
                status_code=400,
                detail="Duplicate dependency"
            )

        seen.add((job_index, dependency_index))
        graph[job_index].append(dependency_index)

    visited = set()
    active = set()

    def has_cycle(node):

        if node in active:
            return True

        if node in visited:
            return False

        active.add(node)

        for dependency in graph[node]:
            if has_cycle(dependency):
                return True

        active.remove(node)
        visited.add(node)

        return False

    for node in range(job_count):
        if has_cycle(node):
            raise HTTPException(
                status_code=400,
                detail="Circular workflow dependency detected"
            )

    connection = get_connection()
    cursor = connection.cursor()

    try:
        connection.start_transaction()

        cursor.execute("""
            INSERT INTO workflows (NAME, STATUS)
            VALUES (%s, 'PENDING')
        """, (workflow.name,))

        workflow_id = cursor.lastrowid
        created_job_ids = []

        for job in workflow.jobs:

            cursor.execute("""
                INSERT INTO job
                (
                    NAME,
                    PRIORITY,
                    STATUS,
                    TASK_TYPE,
                    PAYLOAD,
                    WORKFLOW_ID
                )
                VALUES (%s, %s, 'PENDING', %s, %s, %s)
            """, (
                job.name,
                job.priority,
                job.task_type,
                json.dumps(job.payload)
                if job.payload is not None else None,
                workflow_id
            ))

            created_job_ids.append(cursor.lastrowid)

        for job_index, dependency_index in all_dependencies:

            cursor.execute("""
                INSERT INTO job_dependencies
                (JOB_ID, DEPENDS_ON_JOB_ID)
                VALUES (%s, %s)
            """, (
                created_job_ids[job_index],
                created_job_ids[dependency_index]
            ))

        connection.commit()

        return {
            "message": "Workflow created successfully",
            "workflow_id": workflow_id,
            "workflow_name": workflow.name,
            "jobs": created_job_ids,
            "total_jobs": len(created_job_ids),
            "total_dependencies": len(all_dependencies),
            "status": "PENDING"
        }

    except Exception:
        connection.rollback()
        raise

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# RETRY COMPLETE WORKFLOW WITH HISTORY
# --------------------------------------------------

@app.post("/workflows/{workflow_id}/retry")
def retry_workflow(workflow_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        connection.start_transaction()

        cursor.execute("""
            SELECT ID, NAME, STATUS
            FROM workflows
            WHERE ID = %s
            FOR UPDATE
        """, (workflow_id,))

        workflow = cursor.fetchone()

        if not workflow:
            raise HTTPException(
                status_code=404,
                detail="Workflow not found"
            )

        cursor.execute("""
            SELECT ID, STATUS
            FROM job
            WHERE WORKFLOW_ID = %s
            ORDER BY ID
            FOR UPDATE
        """, (workflow_id,))

        jobs = cursor.fetchall()

        if not jobs:
            raise HTTPException(
                status_code=400,
                detail="Workflow contains no jobs"
            )

        statuses = [
            str(job["STATUS"]).upper()
            for job in jobs
        ]

        if "RUNNING" in statuses:
            raise HTTPException(
                status_code=409,
                detail="Cannot retry workflow while jobs are running"
            )

        retryable_statuses = ("FAILED", "BLOCKED")

        jobs_to_retry = [
            job for job in jobs
            if str(job["STATUS"]).upper() in retryable_statuses
        ]

        if not jobs_to_retry:
            raise HTTPException(
                status_code=400,
                detail="No failed or blocked jobs found in this workflow"
            )

        retry_job_ids = [
            job["ID"] for job in jobs_to_retry
        ]

        previous_status = workflow["STATUS"]

        cursor.execute("""
            UPDATE job
            SET STATUS = 'PENDING',
                RETRY_COUNT = 0,
                STARTED_AT = NULL,
                NEXT_RETRY_AT = NULL
            WHERE WORKFLOW_ID = %s
              AND UPPER(STATUS) IN ('FAILED', 'BLOCKED')
        """, (workflow_id,))

        retried_count = cursor.rowcount

        new_status = refresh_workflow_status(
            cursor,
            workflow_id
        )

        cursor.execute("""
            SELECT COALESCE(MAX(RECOVERY_ATTEMPT), 0) + 1
                AS NEXT_ATTEMPT
            FROM workflow_recovery_history
            WHERE WORKFLOW_ID = %s
        """, (workflow_id,))

        attempt_data = cursor.fetchone()
        recovery_attempt = attempt_data["NEXT_ATTEMPT"]

        cursor.execute("""
            INSERT INTO workflow_recovery_history
            (
                WORKFLOW_ID,
                PREVIOUS_STATUS,
                NEW_STATUS,
                RECOVERED_JOB_IDS,
                RECOVERED_JOBS_COUNT,
                RECOVERY_ATTEMPT
            )
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            workflow_id,
            previous_status,
            new_status,
            json.dumps(retry_job_ids),
            retried_count,
            recovery_attempt
        ))

        recovery_id = cursor.lastrowid

        connection.commit()

        return {
            "message": "Workflow recovery started successfully",
            "workflow_id": workflow_id,
            "workflow_name": workflow["NAME"],
            "previous_status": previous_status,
            "new_status": new_status,
            "recovery_id": recovery_id,
            "recovery_attempt": recovery_attempt,
            "retried_jobs": retry_job_ids,
            "retried_jobs_count": retried_count,
            "preserved_completed_jobs": len(jobs) - retried_count,
            "details": (
                "Failed and blocked jobs have been reset to PENDING. "
                "Existing dependencies will control execution order."
            )
        }

    except HTTPException:
        connection.rollback()
        raise

    except Exception as error:
        connection.rollback()
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# GET WORKFLOW RECOVERY HISTORY
# --------------------------------------------------

@app.get("/workflows/{workflow_id}/recovery-history")
def get_workflow_recovery_history(workflow_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT ID, NAME, STATUS
            FROM workflows
            WHERE ID = %s
        """, (workflow_id,))

        workflow = cursor.fetchone()

        if not workflow:
            raise HTTPException(
                status_code=404,
                detail="Workflow not found"
            )

        cursor.execute("""
            SELECT
                ID,
                WORKFLOW_ID,
                PREVIOUS_STATUS,
                NEW_STATUS,
                RECOVERED_JOB_IDS,
                RECOVERED_JOBS_COUNT,
                RECOVERY_ATTEMPT,
                RECOVERY_TIME
            FROM workflow_recovery_history
            WHERE WORKFLOW_ID = %s
            ORDER BY RECOVERY_TIME DESC, ID DESC
        """, (workflow_id,))

        history = cursor.fetchall()

        for record in history:
            job_ids = record["RECOVERED_JOB_IDS"]

            if isinstance(job_ids, str):
                try:
                    record["RECOVERED_JOB_IDS"] = json.loads(job_ids)
                except (json.JSONDecodeError, TypeError):
                    record["RECOVERED_JOB_IDS"] = []

        return {
            "workflow_id": workflow["ID"],
            "workflow_name": workflow["NAME"],
            "current_status": workflow["STATUS"],
            "total_recovery_attempts": len(history),
            "recovery_history": history
        }

    except HTTPException:
        raise

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# WORKFLOW RECOVERY ANALYTICS
# --------------------------------------------------

@app.get("/workflows/recovery-analytics")
def workflow_recovery_analytics():

    try:
        analytics = get_workflow_recovery_analytics()

        return {
            "message": "Workflow recovery analytics retrieved successfully",
            "analytics": analytics
        }

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=str(e)
        )


# --------------------------------------------------
# GET WORKFLOW
# --------------------------------------------------

@app.get("/workflows/{workflow_id}")
def get_workflow(workflow_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT *
            FROM workflows
            WHERE ID = %s
        """, (workflow_id,))

        workflow = cursor.fetchone()

        if workflow is None:
            raise HTTPException(
                status_code=404,
                detail="Workflow not found"
            )

        refreshed_status = refresh_workflow_status(
            cursor,
            workflow_id
        )

        connection.commit()

        cursor.execute("""
            SELECT *
            FROM workflows
            WHERE ID = %s
        """, (workflow_id,))

        workflow = cursor.fetchone()

        cursor.execute("""
            SELECT
                ID,
                NAME,
                PRIORITY,
                STATUS,
                TASK_TYPE,
                RETRY_COUNT,
                MAX_RETRIES,
                CREATED_AT
            FROM job
            WHERE WORKFLOW_ID = %s
            ORDER BY ID
        """, (workflow_id,))

        jobs = cursor.fetchall()

        for job in jobs:

            cursor.execute("""
                SELECT
                    p.ID,
                    p.NAME,
                    p.STATUS
                FROM job_dependencies d
                JOIN job p
                    ON p.ID = d.DEPENDS_ON_JOB_ID
                WHERE d.JOB_ID = %s
            """, (job["ID"],))

            job["depends_on"] = cursor.fetchall()

        return {
            "workflow": workflow,
            "workflow_status": refreshed_status,
            "total_jobs": len(jobs),
            "jobs": jobs
        }

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# WORKFLOW STATISTICS
# --------------------------------------------------

@app.get("/workflows/{workflow_id}/stats")
def get_workflow_stats(workflow_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute(
            "SELECT ID FROM workflows WHERE ID = %s",
            (workflow_id,)
        )

        workflow = cursor.fetchone()

        if not workflow:
            raise HTTPException(
                status_code=404,
                detail="Workflow not found"
            )

        refresh_workflow_status(cursor, workflow_id)
        connection.commit()

        cursor.execute("""
            SELECT
                COUNT(*) AS total_jobs,

                SUM(CASE WHEN UPPER(STATUS) = 'COMPLETED'
                    THEN 1 ELSE 0 END) AS completed_jobs,

                SUM(CASE WHEN UPPER(STATUS) = 'FAILED'
                    THEN 1 ELSE 0 END) AS failed_jobs,

                SUM(CASE WHEN UPPER(STATUS) = 'BLOCKED'
                    THEN 1 ELSE 0 END) AS blocked_jobs,

                SUM(CASE WHEN UPPER(STATUS) = 'PENDING'
                    THEN 1 ELSE 0 END) AS pending_jobs,

                SUM(CASE WHEN UPPER(STATUS) = 'RUNNING'
                    THEN 1 ELSE 0 END) AS running_jobs,

                SUM(CASE WHEN UPPER(STATUS) = 'CANCELLED'
                    THEN 1 ELSE 0 END) AS cancelled_jobs

            FROM job
            WHERE WORKFLOW_ID = %s
        """, (workflow_id,))

        stats = cursor.fetchone()

        cursor.execute("""
            SELECT
                ID,
                NAME,
                STATUS,
                CREATED_AT,
                COMPLETED_AT,
                TIMESTAMPDIFF(
                    SECOND,
                    CREATED_AT,
                    COALESCE(COMPLETED_AT, NOW())
                ) AS duration_seconds
            FROM workflows
            WHERE ID = %s
        """, (workflow_id,))

        workflow_details = cursor.fetchone()

        total = stats["total_jobs"] or 0
        completed = stats["completed_jobs"] or 0

        progress = round(
            (completed / total) * 100, 2
        ) if total > 0 else 0

        return {
            "workflow": workflow_details,
            "statistics": {
                "total_jobs": total,
                "completed_jobs": completed,
                "failed_jobs": stats["failed_jobs"] or 0,
                "blocked_jobs": stats["blocked_jobs"] or 0,
                "pending_jobs": stats["pending_jobs"] or 0,
                "running_jobs": stats["running_jobs"] or 0,
                "cancelled_jobs": stats["cancelled_jobs"] or 0,
                "progress_percentage": progress,
                "duration_seconds": workflow_details["duration_seconds"]
            }
        }

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# GET ALL JOBS
# --------------------------------------------------

@app.get("/jobs")
def get_jobs():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                ID,
                NAME,
                PRIORITY,
                STATUS,
                TASK_TYPE,
                PAYLOAD,
                CREATED_AT,
                SCHEDULED_AT,
                RESULT,
                RETRY_COUNT,
                MAX_RETRIES
            FROM job
            ORDER BY ID DESC
        """)

        jobs = cursor.fetchall()

        return {
            "total_jobs": len(jobs),
            "jobs": jobs
        }

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# JOB STATISTICS
# --------------------------------------------------

@app.get("/jobs/stats")
def job_statistics():
    return get_job_statistics()


# --------------------------------------------------
# RECENT JOBS
# --------------------------------------------------

@app.get("/jobs/recent")
def recent_jobs():
    return get_recent_jobs()


# --------------------------------------------------
# PERFORMANCE METRICS
# --------------------------------------------------

@app.get("/jobs/performance")
def performance_metrics():
    return get_performance_metrics()


# --------------------------------------------------
# FILTER JOBS
# --------------------------------------------------

@app.get("/jobs/filter/{status}")
def filter_jobs(status: str):
    return get_jobs_by_status(status)


# --------------------------------------------------
# ADD JOB DEPENDENCY
# --------------------------------------------------

@app.post("/jobs/{job_id}/dependencies/{depends_on_job_id}")
def add_job_dependency(job_id: int, depends_on_job_id: int):

    if job_id == depends_on_job_id:
        raise HTTPException(
            status_code=400,
            detail="A job cannot depend on itself"
        )

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT ID, STATUS
            FROM job
            WHERE ID IN (%s, %s)
        """, (job_id, depends_on_job_id))

        jobs = cursor.fetchall()
        job_map = {
            job["ID"]: job for job in jobs
        }

        if job_id not in job_map:
            raise HTTPException(
                status_code=404,
                detail=f"Job {job_id} not found"
            )

        if depends_on_job_id not in job_map:
            raise HTTPException(
                status_code=404,
                detail=f"Job {depends_on_job_id} not found"
            )

        if job_map[job_id]["STATUS"].upper() != "PENDING":
            raise HTTPException(
                status_code=400,
                detail="Dependencies can only be added to pending jobs"
            )

        cursor.execute("""
            SELECT JOB_ID, DEPENDS_ON_JOB_ID
            FROM job_dependencies
        """)

        dependencies = cursor.fetchall()
        graph = {}

        for dependency in dependencies:
            graph.setdefault(
                dependency["JOB_ID"], set()
            ).add(dependency["DEPENDS_ON_JOB_ID"])

        visited = set()
        stack = [depends_on_job_id]

        while stack:

            current = stack.pop()

            if current == job_id:
                raise HTTPException(
                    status_code=400,
                    detail="Circular dependency detected"
                )

            if current not in visited:
                visited.add(current)
                stack.extend(
                    graph.get(current, set())
                )

        cursor.execute("""
            SELECT ID
            FROM job_dependencies
            WHERE JOB_ID = %s
              AND DEPENDS_ON_JOB_ID = %s
        """, (job_id, depends_on_job_id))

        if cursor.fetchone():
            raise HTTPException(
                status_code=400,
                detail="This dependency already exists"
            )

        cursor.execute("""
            INSERT INTO job_dependencies
            (JOB_ID, DEPENDS_ON_JOB_ID)
            VALUES (%s, %s)
        """, (job_id, depends_on_job_id))

        connection.commit()

        return {
            "message": "Job dependency added successfully",
            "job_id": job_id,
            "depends_on_job_id": depends_on_job_id
        }

    except HTTPException:
        connection.rollback()
        raise

    except Exception as error:
        connection.rollback()
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# GET JOB DEPENDENCIES
# --------------------------------------------------

@app.get("/jobs/{job_id}/dependencies")
def get_job_dependencies(job_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute(
            "SELECT ID FROM job WHERE ID = %s",
            (job_id,)
        )

        if not cursor.fetchone():
            raise HTTPException(
                status_code=404,
                detail="Job not found"
            )

        cursor.execute("""
            SELECT
                p.ID,
                p.NAME,
                p.STATUS
            FROM job_dependencies d
            JOIN job p
                ON p.ID = d.DEPENDS_ON_JOB_ID
            WHERE d.JOB_ID = %s
        """, (job_id,))

        depends_on = cursor.fetchall()

        cursor.execute("""
            SELECT
                c.ID,
                c.NAME,
                c.STATUS
            FROM job_dependencies d
            JOIN job c
                ON c.ID = d.JOB_ID
            WHERE d.DEPENDS_ON_JOB_ID = %s
        """, (job_id,))

        dependent_jobs = cursor.fetchall()

        return {
            "job_id": job_id,
            "depends_on": depends_on,
            "dependent_jobs": dependent_jobs
        }

    except HTTPException:
        raise

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# JOB EXECUTION HISTORY
# --------------------------------------------------

@app.get("/jobs/{job_id}/history")
def job_history(job_id: int):
    return get_job_execution_history(job_id)


# --------------------------------------------------
# GET JOB BY ID
# --------------------------------------------------

@app.get("/jobs/{job_id}")
def get_job_by_id(job_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                ID,
                NAME,
                PRIORITY,
                STATUS,
                TASK_TYPE,
                PAYLOAD,
                CREATED_AT,
                RESULT
            FROM job
            WHERE ID = %s
        """, (job_id,))

        job = cursor.fetchone()

        if job is None:
            raise HTTPException(
                status_code=404,
                detail="Job not found"
            )

        return job

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# UPDATE JOB STATUS
# --------------------------------------------------

@app.put("/jobs/{job_id}/status")
def update_job_status(job_id: int, update: JobStatusUpdate):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT ID
            FROM job
            WHERE ID = %s
        """, (job_id,))

        existing_job = cursor.fetchone()

        if existing_job is None:
            raise HTTPException(
                status_code=404,
                detail="Job not found"
            )

        cursor.execute("""
            UPDATE job
            SET STATUS = %s
            WHERE ID = %s
        """, (update.status, job_id))

        workflow_status = refresh_workflow_for_job(
            cursor,
            job_id
        )

        connection.commit()

        return {
            "message": "Job status updated successfully",
            "job_id": job_id,
            "new_status": update.status,
            "workflow_status": workflow_status
        }

    except Exception:
        connection.rollback()
        raise

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# DELETE JOB
# --------------------------------------------------

@app.delete("/jobs/{job_id}")
def delete_job(job_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT WORKFLOW_ID
            FROM job
            WHERE ID = %s
        """, (job_id,))

        job = cursor.fetchone()

        if job is None:
            raise HTTPException(
                status_code=404,
                detail="Job not found"
            )

        workflow_id = job["WORKFLOW_ID"]

        cursor.execute("""
            DELETE FROM job
            WHERE ID = %s
        """, (job_id,))

        if workflow_id is not None:
            refresh_workflow_status(
                cursor,
                workflow_id
            )

        connection.commit()

        return {
            "message": "Job deleted successfully",
            "job_id": job_id
        }

    except Exception:
        connection.rollback()
        raise

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# GET NEXT AVAILABLE JOB
# --------------------------------------------------

@app.get("/scheduler/next")
def next_job():

    job = get_next_job()

    if job is None:
        return {
            "message": "No pending jobs available",
            "job": None
        }

    return {
        "message": "Next job selected",
        "job": job
    }
# --------------------------------------------------
# CLAIM JOB
# --------------------------------------------------

@app.post("/scheduler/claim")
def claim_job():

    job = claim_next_job()

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT DISTINCT WORKFLOW_ID
            FROM job
            WHERE STATUS = 'BLOCKED'
              AND WORKFLOW_ID IS NOT NULL
        """)

        workflow_ids = cursor.fetchall()

        for workflow in workflow_ids:
            refresh_workflow_status(
                cursor,
                workflow["WORKFLOW_ID"]
            )

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        cursor.close()
        connection.close()

    if job is None:
        return {
            "message": "No pending jobs available",
            "job": None
        }

    return {
        "message": "Job claimed successfully",
        "job": job
    }


# --------------------------------------------------
# WORKER HEALTH
# --------------------------------------------------

@app.get("/workers/health")
def worker_health():
    return get_worker_health()


# --------------------------------------------------
# START HEALTH MONITORING
# --------------------------------------------------

@app.on_event("startup")
def startup_monitor():
    app.state.monitor_stop = start_health_monitor()


# --------------------------------------------------
# STOP HEALTH MONITORING
# --------------------------------------------------

@app.on_event("shutdown")
def shutdown_monitor():

    if hasattr(app.state, "monitor_stop"):
        app.state.monitor_stop.set()


# --------------------------------------------------
# WORKER WORKLOAD
# --------------------------------------------------

@app.get("/workers/workload")
def worker_workload():

    try:
        return get_worker_workload()

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )


# --------------------------------------------------
# MANUAL JOB RETRY
# --------------------------------------------------

@app.post("/jobs/{job_id}/retry")
def retry_job(job_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                ID,
                STATUS,
                RETRY_COUNT,
                MAX_RETRIES
            FROM job
            WHERE ID = %s
        """, (job_id,))

        job = cursor.fetchone()

        if not job:
            raise HTTPException(
                status_code=404,
                detail="Job not found"
            )

        if job["STATUS"].upper() != "FAILED":
            raise HTTPException(
                status_code=400,
                detail="Only failed jobs can be retried"
            )

        cursor.execute("""
            UPDATE job
            SET STATUS = 'PENDING',
                RETRY_COUNT = 0,
                STARTED_AT = NULL,
                NEXT_RETRY_AT = NULL
            WHERE ID = %s
        """, (job_id,))

        workflow_status = refresh_workflow_for_job(
            cursor,
            job_id
        )

        connection.commit()

        return {
            "message": "Job successfully queued for retry",
            "job_id": job_id,
            "status": "PENDING",
            "workflow_status": workflow_status
        }

    except HTTPException:
        connection.rollback()
        raise

    except Exception as error:
        connection.rollback()
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# CANCEL JOB
# --------------------------------------------------

@app.put("/jobs/{job_id}/cancel")
def cancel_job(job_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT ID, STATUS
            FROM job
            WHERE ID = %s
        """, (job_id,))

        job = cursor.fetchone()

        if not job:
            raise HTTPException(
                status_code=404,
                detail="Job not found"
            )

        if job["STATUS"].upper() != "PENDING":
            raise HTTPException(
                status_code=400,
                detail="Only pending jobs can be cancelled"
            )

        cursor.execute("""
            UPDATE job
            SET STATUS = 'CANCELLED'
            WHERE ID = %s
        """, (job_id,))

        workflow_status = refresh_workflow_for_job(
            cursor,
            job_id
        )

        connection.commit()

        return {
            "message": "Job cancelled successfully",
            "job_id": job_id,
            "status": "CANCELLED",
            "workflow_status": workflow_status
        }

    except HTTPException:
        connection.rollback()
        raise

    except Exception as error:
        connection.rollback()
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()
# --------------------------------------------------
# DEAD-LETTER QUEUE
# --------------------------------------------------

def resolve_completed_dlq_entries(cursor, job_id=None):
    """
    Mark manually retried DLQ entries as RESOLVED when their jobs
    have completed successfully.
    """

    if job_id is None:
        cursor.execute("""
            UPDATE dead_letter_queue dlq
            JOIN job j ON j.ID = dlq.JOB_ID
            SET dlq.DLQ_STATUS = 'RESOLVED',
                dlq.RESOLVED_AT = COALESCE(dlq.RESOLVED_AT, NOW())
            WHERE dlq.DLQ_STATUS = 'RETRIED'
              AND UPPER(j.STATUS) = 'COMPLETED'
        """)

    else:
        cursor.execute("""
            UPDATE dead_letter_queue dlq
            JOIN job j ON j.ID = dlq.JOB_ID
            SET dlq.DLQ_STATUS = 'RESOLVED',
                dlq.RESOLVED_AT = COALESCE(dlq.RESOLVED_AT, NOW())
            WHERE dlq.JOB_ID = %s
              AND dlq.DLQ_STATUS = 'RETRIED'
              AND UPPER(j.STATUS) = 'COMPLETED'
        """, (job_id,))


# --------------------------------------------------
# GET ALL DEAD-LETTER QUEUE RECORDS
# --------------------------------------------------

@app.get("/dead-letter-queue")
def get_dead_letter_queue():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        resolve_completed_dlq_entries(cursor)
        connection.commit()

        cursor.execute("""
            SELECT
                dlq.ID AS DLQ_ID,
                dlq.JOB_ID,
                dlq.FAILURE_REASON,
                dlq.TOTAL_ATTEMPTS,
                dlq.FAILED_AT,
                dlq.DLQ_STATUS,
                dlq.LAST_EXECUTION_ID,
                dlq.RESOLVED_AT,
                j.NAME AS JOB_NAME,
                j.STATUS AS JOB_STATUS,
                j.TASK_TYPE,
                j.PRIORITY,
                j.RETRY_COUNT,
                j.MAX_RETRIES,
                j.CREATED_AT
            FROM dead_letter_queue dlq
            JOIN job j ON j.ID = dlq.JOB_ID
            ORDER BY
                CASE dlq.DLQ_STATUS
                    WHEN 'OPEN' THEN 1
                    WHEN 'RETRIED' THEN 2
                    WHEN 'RESOLVED' THEN 3
                    ELSE 4
                END,
                dlq.FAILED_AT DESC,
                dlq.ID DESC
        """)

        records = cursor.fetchall()

        cursor.execute("""
            SELECT
                COUNT(*) AS total_records,
                SUM(CASE WHEN DLQ_STATUS = 'OPEN'
                    THEN 1 ELSE 0 END) AS open_records,
                SUM(CASE WHEN DLQ_STATUS = 'RETRIED'
                    THEN 1 ELSE 0 END) AS retried_records,
                SUM(CASE WHEN DLQ_STATUS = 'RESOLVED'
                    THEN 1 ELSE 0 END) AS resolved_records
            FROM dead_letter_queue
        """)

        statistics = cursor.fetchone()

        for key in (
            "total_records",
            "open_records",
            "retried_records",
            "resolved_records"
        ):
            statistics[key] = statistics[key] or 0

        return {
            "message": "Dead-letter queue retrieved successfully",
            "statistics": statistics,
            "total_records": len(records),
            "records": records
        }

    except Exception as error:
        connection.rollback()
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# GET DEAD-LETTER JOB DETAILS
# --------------------------------------------------

@app.get("/dead-letter-queue/{job_id}")
def get_dead_letter_job_details(job_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        resolve_completed_dlq_entries(cursor, job_id)
        connection.commit()

        cursor.execute("""
            SELECT
                dlq.ID AS DLQ_ID,
                dlq.JOB_ID,
                dlq.FAILURE_REASON,
                dlq.TOTAL_ATTEMPTS,
                dlq.FAILED_AT,
                dlq.DLQ_STATUS,
                dlq.LAST_EXECUTION_ID,
                dlq.RESOLVED_AT,
                j.NAME AS JOB_NAME,
                j.STATUS AS JOB_STATUS,
                j.TASK_TYPE,
                j.PRIORITY,
                j.PAYLOAD,
                j.RESULT,
                j.RETRY_COUNT,
                j.MAX_RETRIES,
                j.CREATED_AT,
                j.SCHEDULED_AT,
                j.WORKFLOW_ID
            FROM dead_letter_queue dlq
            JOIN job j ON j.ID = dlq.JOB_ID
            WHERE dlq.JOB_ID = %s
        """, (job_id,))

        record = cursor.fetchone()

        if not record:
            raise HTTPException(
                status_code=404,
                detail="No dead-letter record found for this job"
            )

        cursor.execute("""
            SELECT *
            FROM job_execution_history
            WHERE JOB_ID = %s
            ORDER BY EXECUTION_ID DESC
        """, (job_id,))

        execution_history = cursor.fetchall()

        return {
            "message": "Dead-letter job details retrieved successfully",
            "dead_letter_record": record,
            "total_executions": len(execution_history),
            "execution_history": execution_history
        }

    except HTTPException:
        raise

    except Exception as error:
        connection.rollback()
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# MANUALLY RETRY DEAD-LETTER JOB
# --------------------------------------------------

@app.post("/dead-letter-queue/{job_id}/retry")
def retry_dead_letter_job(job_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        connection.start_transaction()

        cursor.execute("""
            SELECT
                dlq.ID AS DLQ_ID,
                dlq.DLQ_STATUS,
                j.ID AS JOB_ID,
                j.NAME,
                j.STATUS AS JOB_STATUS,
                j.WORKFLOW_ID
            FROM dead_letter_queue dlq
            JOIN job j ON j.ID = dlq.JOB_ID
            WHERE dlq.JOB_ID = %s
            FOR UPDATE
        """, (job_id,))

        record = cursor.fetchone()

        if not record:
            raise HTTPException(
                status_code=404,
                detail="No dead-letter record found for this job"
            )

        if record["DLQ_STATUS"] == "RETRIED":
            raise HTTPException(
                status_code=409,
                detail=(
                    "This dead-letter job has already been "
                    "queued for retry"
                )
            )

        if record["DLQ_STATUS"] == "RESOLVED":
            raise HTTPException(
                status_code=409,
                detail="This dead-letter job is already resolved"
            )

        if str(record["JOB_STATUS"]).upper() != "FAILED":
            raise HTTPException(
                status_code=409,
                detail=(
                    "Only jobs with FAILED status can be retried. "
                    f"Current job status: {record['JOB_STATUS']}"
                )
            )

        cursor.execute("""
            UPDATE job
            SET STATUS = 'PENDING',
                RETRY_COUNT = 0,
                STARTED_AT = NULL,
                NEXT_RETRY_AT = NULL
            WHERE ID = %s
        """, (job_id,))

        cursor.execute("""
            UPDATE dead_letter_queue
            SET DLQ_STATUS = 'RETRIED',
                RESOLVED_AT = NULL
            WHERE JOB_ID = %s
        """, (job_id,))

        workflow_status = refresh_workflow_for_job(
            cursor,
            job_id
        )

        connection.commit()

        return {
            "message": "Dead-letter job queued for manual retry",
            "job_id": job_id,
            "job_name": record["NAME"],
            "previous_status": record["JOB_STATUS"],
            "new_status": "PENDING",
            "dlq_status": "RETRIED",
            "workflow_status": workflow_status,
            "details": (
                "The retry counter has been reset. "
                "The worker can now claim this job."
            )
        }

    except HTTPException:
        connection.rollback()
        raise

    except Exception as error:
        connection.rollback()
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()


# --------------------------------------------------
# DAY 30 - JOB PERFORMANCE ANALYTICS
# --------------------------------------------------

@app.get("/analytics/job-performance")
def job_performance_analytics():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                COUNT(*) AS total_executions,

                SUM(
                    CASE WHEN UPPER(STATUS) = 'COMPLETED'
                    THEN 1 ELSE 0 END
                ) AS successful_executions,

                SUM(
                    CASE WHEN UPPER(STATUS) = 'FAILED'
                    THEN 1 ELSE 0 END
                ) AS failed_executions,

                SUM(
                    CASE WHEN UPPER(STATUS) = 'RUNNING'
                    THEN 1 ELSE 0 END
                ) AS running_executions,

                ROUND(AVG(EXECUTION_TIME_MS), 2)
                    AS average_execution_time_ms,

                ROUND(AVG(
                    CASE WHEN UPPER(STATUS) = 'COMPLETED'
                    THEN EXECUTION_TIME_MS END
                ), 2) AS average_success_time_ms,

                ROUND(AVG(
                    CASE WHEN UPPER(STATUS) = 'FAILED'
                    THEN EXECUTION_TIME_MS END
                ), 2) AS average_failure_time_ms,

                MIN(EXECUTION_TIME_MS)
                    AS fastest_execution_ms,

                MAX(EXECUTION_TIME_MS)
                    AS slowest_execution_ms,

                COUNT(DISTINCT WORKER_ID)
                    AS total_workers

            FROM job_execution_history
        """)

        stats = cursor.fetchone()

        total = stats["total_executions"] or 0
        successful = stats["successful_executions"] or 0
        failed = stats["failed_executions"] or 0

        success_rate = (
            round((successful / total) * 100, 2)
            if total else 0
        )

        failure_rate = (
            round((failed / total) * 100, 2)
            if total else 0
        )

        return {
            "message": "Job performance analytics retrieved successfully",

            "overview": {
                "total_executions": total,
                "successful_executions": successful,
                "failed_executions": failed,
                "running_executions": stats["running_executions"] or 0,
                "total_workers": stats["total_workers"] or 0
            },

            "execution_rates": {
                "success_rate_percentage": success_rate,
                "failure_rate_percentage": failure_rate
            },

            "execution_time": {
                "average_execution_time_ms":
                    stats["average_execution_time_ms"],

                "average_success_time_ms":
                    stats["average_success_time_ms"],

                "average_failure_time_ms":
                    stats["average_failure_time_ms"],

                "fastest_execution_ms":
                    stats["fastest_execution_ms"],

                "slowest_execution_ms":
                    stats["slowest_execution_ms"]
            }
        }

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()
# --------------------------------------------------
# DAY 30 - WORKER PERFORMANCE ANALYTICS
# --------------------------------------------------

@app.get("/analytics/worker-performance")
def worker_performance_analytics():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                WORKER_ID,

                COUNT(*) AS TOTAL_EXECUTIONS,

                SUM(
                    CASE
                        WHEN UPPER(STATUS) = 'COMPLETED'
                        THEN 1 ELSE 0
                    END
                ) AS SUCCESSFUL_EXECUTIONS,

                SUM(
                    CASE
                        WHEN UPPER(STATUS) = 'FAILED'
                        THEN 1 ELSE 0
                    END
                ) AS FAILED_EXECUTIONS,

                ROUND(
                    AVG(EXECUTION_TIME_MS), 2
                ) AS AVERAGE_EXECUTION_TIME_MS

            FROM job_execution_history

            GROUP BY WORKER_ID

            ORDER BY TOTAL_EXECUTIONS DESC
        """)

        workers = cursor.fetchall()

        for worker in workers:

            total = worker["TOTAL_EXECUTIONS"] or 0
            successful = worker["SUCCESSFUL_EXECUTIONS"] or 0

            worker["SUCCESS_RATE_PERCENTAGE"] = (
                round((successful / total) * 100, 2)
                if total else 0
            )

        return {
            "message": "Worker performance analytics retrieved successfully",
            "total_workers": len(workers),
            "workers": workers
        }

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()

# --------------------------------------------------
# DAY 30 - RETRY AND FAILURE ANALYTICS
# --------------------------------------------------

@app.get("/analytics/retry-statistics")
def retry_failure_analytics():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                COUNT(*) AS TOTAL_JOBS,

                SUM(
                    CASE WHEN RETRY_COUNT > 0
                    THEN 1 ELSE 0 END
                ) AS JOBS_WITH_RETRIES,

                COALESCE(SUM(RETRY_COUNT), 0)
                    AS TOTAL_RETRIES,

                COALESCE(MAX(RETRY_COUNT), 0)
                    AS MAX_RETRIES_USED,

                SUM(
                    CASE WHEN UPPER(STATUS) = 'COMPLETED'
                    THEN 1 ELSE 0 END
                ) AS COMPLETED_JOBS,

                SUM(
                    CASE WHEN UPPER(STATUS) = 'FAILED'
                    THEN 1 ELSE 0 END
                ) AS FAILED_JOBS,

                SUM(
                    CASE
                        WHEN UPPER(STATUS) = 'COMPLETED'
                        AND RETRY_COUNT > 0
                        THEN 1 ELSE 0
                    END
                ) AS RECOVERED_JOBS,

                SUM(
                    CASE
                        WHEN UPPER(STATUS) = 'FAILED'
                        AND RETRY_COUNT > 0
                        THEN 1 ELSE 0
                    END
                ) AS FAILED_AFTER_RETRIES

            FROM job
        """)

        summary = cursor.fetchone()

        cursor.execute("""
            SELECT
                ATTEMPT_NUMBER,

                COUNT(*) AS TOTAL_EXECUTIONS,

                SUM(
                    CASE WHEN UPPER(STATUS) = 'COMPLETED'
                    THEN 1 ELSE 0 END
                ) AS SUCCESSFUL_EXECUTIONS,

                SUM(
                    CASE WHEN UPPER(STATUS) = 'FAILED'
                    THEN 1 ELSE 0 END
                ) AS FAILED_EXECUTIONS

            FROM job_execution_history

            GROUP BY ATTEMPT_NUMBER

            ORDER BY ATTEMPT_NUMBER
        """)

        attempt_distribution = cursor.fetchall()

        total_jobs = summary["TOTAL_JOBS"] or 0
        jobs_with_retries = summary["JOBS_WITH_RETRIES"] or 0

        retry_percentage = (
            round((jobs_with_retries / total_jobs) * 100, 2)
            if total_jobs else 0
        )

        return {
            "message": "Retry and failure analytics retrieved successfully",

            "job_summary": {
                "total_jobs": total_jobs,
                "jobs_with_retries": jobs_with_retries,
                "total_retries": summary["TOTAL_RETRIES"],
                "maximum_retries_used": summary["MAX_RETRIES_USED"],
                "retry_percentage": retry_percentage,
                "completed_jobs": summary["COMPLETED_JOBS"] or 0,
                "failed_jobs": summary["FAILED_JOBS"] or 0,
                "recovered_jobs": summary["RECOVERED_JOBS"] or 0,
                "failed_after_retries": summary["FAILED_AFTER_RETRIES"] or 0
            },

            "attempt_distribution": attempt_distribution
        }

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()
# --------------------------------------------------
# DAY 30 - DAILY JOB EXECUTION TRENDS
# --------------------------------------------------

@app.get("/analytics/daily-trends")
def daily_job_trends():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                DATE(STARTED_AT) AS EXECUTION_DATE,

                COUNT(*) AS TOTAL_EXECUTIONS,

                SUM(
                    CASE WHEN UPPER(STATUS) = 'COMPLETED'
                    THEN 1 ELSE 0 END
                ) AS SUCCESSFUL_EXECUTIONS,

                SUM(
                    CASE WHEN UPPER(STATUS) = 'FAILED'
                    THEN 1 ELSE 0 END
                ) AS FAILED_EXECUTIONS,

                ROUND(
                    AVG(EXECUTION_TIME_MS), 2
                ) AS AVERAGE_EXECUTION_TIME_MS

            FROM job_execution_history

            GROUP BY DATE(STARTED_AT)

            ORDER BY EXECUTION_DATE ASC
        """)

        trends = cursor.fetchall()

        for trend in trends:
            if trend["EXECUTION_DATE"]:
                trend["EXECUTION_DATE"] = (
                    trend["EXECUTION_DATE"].isoformat()
                )

        return {
            "message": "Daily job trends retrieved successfully",
            "total_days": len(trends),
            "daily_trends": trends
        }

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )

    finally:
        cursor.close()
        connection.close()