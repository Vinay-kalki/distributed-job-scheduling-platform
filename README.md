
# Distributed Job Scheduling Platform

A distributed job scheduling and execution platform built using Python, FastAPI, MySQL and a web-based monitoring dashboard.

## Project Overview

The platform schedules and executes background jobs across multiple worker processes. It supports priority-based scheduling, concurrent execution, workload balancing, automatic retries, worker crash recovery and workflow dependencies.

## Key Features

- REST API using FastAPI
- MySQL database integration
- Priority-based job scheduling
- Priority aging to reduce starvation
- Multiple worker execution
- Worker workload monitoring and load balancing
- Automatic retry with exponential backoff
- Worker timeout detection and recovery
- Job dependencies and workflow management
- Workflow retry and recovery history
- Dead-Letter Queue (DLQ)
- Execution history and performance analytics
- Interactive web dashboard

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Backend development |
| FastAPI | REST API |
| MySQL | Persistent data storage |
| HTML, CSS, JavaScript | Monitoring dashboard |
| SQL | Scheduling and transaction management |
| Uvicorn | ASGI server |

## Project Structure

```text
distributed-job-scheduler/
│
├── app/
│   ├── main.py
│   ├── database.py
│   ├── scheduler.py
│   ├── worker.py
│   ├── monitor.py
│   ├── worker_registry.py
│   ├── execution_history.py
│   ├── tasks.py
│   └── __init__.py
│
├── dashboard.html
├── requirements.txt
├── .env
├── .gitignore
└── README.md
```

## Setup Instructions

### 1. Clone the repository

```bash
git clone YOUR_GITHUB_REPOSITORY_URL
cd distributed-job-scheduler
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

### 3. Activate the environment

Windows:

```cmd
.venv\Scripts\activate
```

### 4. Install dependencies

```bash
pip install -r requirements.txt
```

### 5. Configure environment variables

Create a `.env` file:

```env
DB_HOST=127.0.0.1
DB_PORT=3306
DB_USER=your_database_user
DB_PASSWORD=your_database_password
DB_NAME=distributive_job_scheduler
```

Never upload your `.env` file to GitHub.

### 6. Create the MySQL database

```sql
CREATE DATABASE distributive_job_scheduler;
```

Create the remaining application tables using the SQL schema from the project.

### 7. Start the API

```bash
python -m uvicorn app.main:app --reload --port 8001
```

### 8. Start workers

Open additional terminals and run:

```bash
python -m app.worker
```

Run multiple worker processes to test distributed execution.

## Access the Application

- API documentation: http://127.0.0.1:8001/docs
- Monitoring dashboard: http://127.0.0.1:8001/dashboard

## Scheduling and Reliability

The scheduler uses database transactions and row locking to coordinate job claiming. Workers execute jobs independently and report execution status.

Failed jobs can be retried with exponential backoff. Jobs that exhaust their retry allowance are moved to the Dead-Letter Queue. Timed-out executions are recovered by the scheduler.

## Analytics

The platform provides analytics for:

- Job execution success and failure rates
- Average execution time
- Worker performance
- Retry and failure statistics
- Daily execution trends

## Project Status

Version 1.0 – Core development completed.

## Author

Vinayak S G

KLE Technological University
