
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from typing import Literal, Any, Dict, Optional

from app.database import get_connection
from app.scheduler import get_next_job, claim_next_job
from app.monitor import (
    get_job_statistics,
    get_recent_jobs,
    get_jobs_by_status
)
from app.worker_registry import (
    get_worker_health,
    start_health_monitor
)
from app.execution_history import (
    get_job_execution_history,
    get_performance_metrics
)


# Create FastAPI application
app = FastAPI(
    title="Distributed Job Scheduling Platform",
    version="1.0.0"
)


# Job creation model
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


# Job status update model
class JobStatusUpdate(BaseModel):
    status: Literal[
        "PENDING",
        "RUNNING",
        "COMPLETED",
        "FAILED"
    ]


# Home API
@app.get("/")
def home():
    return {
        "message": "Welcome to Distributed Job Scheduler",
        "status": "running",
        "version": "1.0.0"
    }


# Health Check API
@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "job-scheduler"
    }


# Create a new job
@app.post("/jobs", status_code=201)
def create_job(job: JobCreate):

    import json

    connection = get_connection()
    cursor = connection.cursor()

    try:
        query = """
            INSERT INTO job
            (NAME, PRIORITY, STATUS, TASK_TYPE, PAYLOAD)
            VALUES (%s, %s, %s, %s, %s)
        """

        values = (
            job.name,
            job.priority,
            "PENDING",
            job.task_type,
            json.dumps(job.payload) if job.payload is not None else None
        )

        cursor.execute(query, values)
        connection.commit()

        return {
            "message": "Job created successfully",
            "job_id": cursor.lastrowid,
            "name": job.name,
            "priority": job.priority,
            "task_type": job.task_type,
            "payload": job.payload,
            "status": "PENDING"
        }

    finally:
        cursor.close()
        connection.close()


# Get all jobs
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
                RESULT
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


# Job statistics
@app.get("/jobs/stats")
def job_statistics():
    return get_job_statistics()


# Recent jobs
@app.get("/jobs/recent")
def recent_jobs():
    return get_recent_jobs()


# Performance metrics
@app.get("/jobs/performance")
def performance_metrics():
    return get_performance_metrics()


# Filter jobs by status
@app.get("/jobs/filter/{status}")
def filter_jobs(status: str):
    return get_jobs_by_status(status)


# Get job execution history
@app.get("/jobs/{job_id}/history")
def job_history(job_id: int):
    return get_job_execution_history(job_id)


# Get job by ID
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


# Update job status
@app.put("/jobs/{job_id}/status")
def update_job_status(job_id: int, update: JobStatusUpdate):

    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute(
            "SELECT ID FROM job WHERE ID = %s",
            (job_id,)
        )

        existing_job = cursor.fetchone()

        if existing_job is None:
            raise HTTPException(
                status_code=404,
                detail="Job not found"
            )

        cursor.execute(
            "UPDATE job SET STATUS = %s WHERE ID = %s",
            (update.status, job_id)
        )

        connection.commit()

        return {
            "message": "Job status updated successfully",
            "job_id": job_id,
            "new_status": update.status
        }

    finally:
        cursor.close()
        connection.close()


# Delete job
@app.delete("/jobs/{job_id}")
def delete_job(job_id: int):

    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute(
            "DELETE FROM job WHERE ID = %s",
            (job_id,)
        )

        if cursor.rowcount == 0:
            raise HTTPException(
                status_code=404,
                detail="Job not found"
            )

        connection.commit()

        return {
            "message": "Job deleted successfully",
            "job_id": job_id
        }

    finally:
        cursor.close()
        connection.close()


# Get next available job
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


# Claim a job
@app.post("/scheduler/claim")
def claim_job():

    job = claim_next_job()

    if job is None:
        return {
            "message": "No pending jobs available",
            "job": None
        }

    return {
        "message": "Job claimed successfully",
        "job": job
    }


# Worker health
@app.get("/workers/health")
def worker_health():
    return get_worker_health()


# Start health monitoring
@app.on_event("startup")
def startup_monitor():
    app.state.monitor_stop = start_health_monitor()


# Stop health monitoring
@app.on_event("shutdown")
def shutdown_monitor():
    if hasattr(app.state, "monitor_stop"):
        app.state.monitor_stop.set()
