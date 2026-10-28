

from fastapi import FastAPI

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
    return {
        "total_jobs": 0,
        "jobs": [],
        "message": "No jobs submitted yet"
    }
