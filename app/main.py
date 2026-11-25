

from fastapi import FastAPI, HTTPException
from app.scheduler import get_next_job
from app.scheduler import get_next_job, claim_next_job
from app.monitor import (
    get_job_statistics,
    get_recent_jobs,
    get_jobs_by_status
)
from app.worker_registry import get_worker_health
from app.worker_registry import (
    get_worker_health,
    start_health_monitor
)
from app.execution_history import (
    record_execution_start,
    record_execution_end
)
from app.execution_history import get_job_execution_history
from app.execution_history import get_performance_metrics


# Create the FastAPI application
app = FastAPI(
    title="Distributed Job Scheduling Platform",
    version="1.0.0"
)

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

@app.get("/jobs")
def get_jobs():

    # Step 1: Connect to MySQL
    connection = get_connection()

    # Step 2: Create a cursor
    cursor = connection.cursor(dictionary=True)

    try:
        # Step 3: Fetch jobs from MySQL
        cursor.execute("""
            SELECT ID, NAME, PRIORITY, STATUS, CREATED_AT
            FROM job
            ORDER BY ID DESC
        """)

        # Step 4: Get all records
        jobs = cursor.fetchall()

        # Step 5: Return the response
        return {
            "total_jobs": len(jobs),
            "jobs": jobs
        }

    finally:
        cursor.close()
        connection.close()
from pydantic import BaseModel, Field
from app.database import get_connection
class JobCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    priority: int = Field(default=3, ge=1, le=5)


@app.post("/jobs", status_code=201)
def create_job(job: JobCreate):
    connection = get_connection()
    cursor = connection.cursor()

    try:
        query = """
        INSERT INTO job (name, priority, status)
        VALUES (%s, %s, %s)
        """

        values = (job.name, job.priority, "pending")

        cursor.execute(query, values)
        connection.commit()

        return {
            "message": "Job created successfully",
            "job_id": cursor.lastrowid,
            "name": job.name,
            "priority": job.priority,
            "status": "pending"
        }

    finally:
        cursor.close()
        connection.close()
class JobCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    priority: int = Field(default=3, ge=1, le=5)


class JobCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    priority: int = Field(default=3, ge=1, le=5)


@app.post("/jobs", status_code=201)
def create_job(job: JobCreate):
    connection = get_connection()
    cursor = connection.cursor()

    try:
        query = """
        INSERT INTO job (NAME, PRIORITY, STATUS)
        VALUES (%s, %s, %s)
        """

        values = (job.name, job.priority, "PENDING")

        cursor.execute(query, values)
        connection.commit()

        return {
            "message": "Job created successfully",
            "job_id": cursor.lastrowid,
            "name": job.name,
            "priority": job.priority,
            "status": "PENDING"
        }

    finally:
        cursor.close()
        connection.close()
@app.get("/jobs/stats")
def job_statistics():
    return get_job_statistics()
@app.get("/jobs/recent")
def recent_jobs():
    return get_recent_jobs()
@app.get("/jobs/performance")
def performance_metrics():
    return get_performance_metrics()
@app.get("/jobs/{job_id}")
def get_job_by_id(job_id: int):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        query = """
            SELECT ID, NAME, PRIORITY, STATUS, CREATED_AT
            FROM job
            WHERE ID = %s
        """

        cursor.execute(query, (job_id,))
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
from typing import Literal


class JobStatusUpdate(BaseModel):
    status: Literal[
        "PENDING",
        "RUNNING",
        "COMPLETED",
        "FAILED"
    ]


@app.put("/jobs/{job_id}/status")
def update_job_status(job_id: int, update: JobStatusUpdate):

    connection = get_connection()
    cursor = connection.cursor()

    try:
        # Check whether the job exists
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

        # Update the job status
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
@app.get("/workers/health")
def worker_health():
    return get_worker_health()

@app.on_event("startup")
def startup_monitor():
    app.state.monitor_stop = start_health_monitor()


@app.on_event("shutdown")
def shutdown_monitor():
    app.state.monitor_stop.set()

@app.get("/jobs/{job_id}/history")
def job_history(job_id: int):
    return get_job_execution_history(job_id)


