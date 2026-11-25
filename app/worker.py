
import time
from datetime import datetime, timedelta

from app.database import get_connection
from app.scheduler import claim_next_job, recover_timed_out_jobs

from app.worker_registry import (
    generate_worker_id,
    register_worker,
    start_heartbeat
)

from app.execution_history import (
    record_execution_start,
    record_execution_end
)


def execute_next_job(worker_id):

    # Claim the next available job
    job = claim_next_job()

    if job is None:
        return None

    job_id = job["ID"]
    job_name = job["NAME"]

    # Retrieve the current retry count
    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT RETRY_COUNT
            FROM job
            WHERE ID = %s
        """, (job_id,))

        retry_info = cursor.fetchone()

    finally:
        cursor.close()
        connection.close()

    if retry_info is None:
        return None

    attempt_number = retry_info["RETRY_COUNT"] + 1

    # Record execution start
    execution_id = record_execution_start(
        job_id,
        worker_id,
        attempt_number
    )

    print(f"Starting job {job_id}: {job_name}")
    print(f"Attempt number: {attempt_number}")

    try:
        # Simulate job execution
        time.sleep(3)

        # Simulate a failure for testing
        if job_name == "FAIL_TEST":
            raise RuntimeError("Simulated job failure")

    except Exception as error:

        print(f"Job {job_id} failed: {error}")

        # Record failed execution
        record_execution_end(
            execution_id,
            "FAILED",
            str(error)
        )

        connection = get_connection()
        cursor = connection.cursor(dictionary=True)

        try:
            cursor.execute("""
                SELECT RETRY_COUNT, MAX_RETRIES
                FROM job
                WHERE ID = %s
            """, (job_id,))

            retry_info = cursor.fetchone()

            if retry_info is None:
                raise RuntimeError("Job not found")

            new_retry_count = retry_info["RETRY_COUNT"] + 1
            max_retries = retry_info["MAX_RETRIES"]

            if new_retry_count <= max_retries:

                new_status = "PENDING"

                delay = 2 ** new_retry_count

                next_retry = (
                    datetime.now()
                    + timedelta(seconds=delay)
                )

                print(
                    f"Job {job_id} will retry "
                    f"after {delay} seconds"
                )

            else:

                new_status = "FAILED"
                next_retry = None

                print(
                    f"Job {job_id} exceeded retry limit"
                )

            cursor.execute("""
                UPDATE job
                SET RETRY_COUNT = %s,
                    STATUS = %s,
                    NEXT_RETRY_AT = %s
                WHERE ID = %s
                  AND STATUS = 'RUNNING'
            """, (
                new_retry_count,
                new_status,
                next_retry,
                job_id
            ))

            connection.commit()

        finally:
            cursor.close()
            connection.close()

    else:

        # Mark job as completed
        connection = get_connection()
        cursor = connection.cursor()

        try:
            cursor.execute("""
                UPDATE job
                SET STATUS = 'COMPLETED'
                WHERE ID = %s
                  AND STATUS = 'RUNNING'
            """, (job_id,))

            updated = cursor.rowcount
            connection.commit()

        finally:
            cursor.close()
            connection.close()

        if updated == 1:

            # Record successful execution
            record_execution_end(
                execution_id,
                "COMPLETED"
            )

            print(f"Job {job_id} completed successfully")

        else:

            record_execution_end(
                execution_id,
                "FAILED",
                "Job no longer in RUNNING state"
            )

    return job_id


def run_worker(worker_id):

    print("Worker started. Waiting for jobs...")

    try:
        while True:

            # Recover timed-out jobs
            recovered = recover_timed_out_jobs(
                timeout_minutes=5
            )

            if recovered > 0:
                print(
                    f"Recovered {recovered} timed-out job(s)"
                )

            # Execute next available job
            job_id = execute_next_job(worker_id)

            # Wait if no job is available
            if job_id is None:
                print("No pending jobs. Checking again...")
                time.sleep(5)

    except KeyboardInterrupt:
        print("\nWorker stopped.")


if __name__ == "__main__":

    worker_id = generate_worker_id()

    register_worker(worker_id)

    heartbeat_stop_event = start_heartbeat(worker_id)

    try:
        run_worker(worker_id)

    finally:
        heartbeat_stop_event.set()
