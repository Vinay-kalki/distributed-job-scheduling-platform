
import time
import json
from datetime import datetime, timedelta

from app.database import get_connection
from app.scheduler import claim_next_job, recover_timed_out_jobs

from app.worker_registry import (
    generate_worker_id,
    register_worker,
    start_heartbeat,
    mark_worker_offline
)

from app.execution_history import record_execution_end
from app.tasks import execute_task


def update_workflow_status(job_id):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT WORKFLOW_ID
            FROM job
            WHERE ID = %s
        """, (job_id,))

        job = cursor.fetchone()

        if job is None or job["WORKFLOW_ID"] is None:
            return

        workflow_id = job["WORKFLOW_ID"]

        cursor.execute("""
            SELECT STATUS, COUNT(*) AS TOTAL
            FROM job
            WHERE WORKFLOW_ID = %s
            GROUP BY STATUS
        """, (workflow_id,))

        status_counts = {
            row["STATUS"].upper(): row["TOTAL"]
            for row in cursor.fetchall()
        }

        total_jobs = sum(status_counts.values())

        if status_counts.get("FAILED", 0) > 0:
            workflow_status = "FAILED"

        elif status_counts.get("BLOCKED", 0) > 0:
            workflow_status = "BLOCKED"

        elif status_counts.get("CANCELLED", 0) > 0:
            workflow_status = "CANCELLED"

        elif status_counts.get("RUNNING", 0) > 0:
            workflow_status = "RUNNING"

        elif (
            total_jobs > 0
            and status_counts.get("COMPLETED", 0) == total_jobs
        ):
            workflow_status = "COMPLETED"

        else:
            workflow_status = "PENDING"

        cursor.execute("""
            UPDATE workflows
            SET STATUS = %s,
                COMPLETED_AT = CASE
                    WHEN %s IN (
                        'COMPLETED',
                        'FAILED',
                        'BLOCKED',
                        'CANCELLED'
                    )
                    THEN COALESCE(COMPLETED_AT, NOW())
                    ELSE NULL
                END
            WHERE ID = %s
        """, (
            workflow_status,
            workflow_status,
            workflow_id
        ))

        connection.commit()

    finally:
        cursor.close()
        connection.close()


def execute_next_job(worker_id):

    job = claim_next_job(worker_id)

    if job is None:
        return None

    job_id = job["ID"]
    job_name = job["NAME"]

    update_workflow_status(job_id)

    attempt_number = job["ATTEMPT_NUMBER"]
    execution_id = job["EXECUTION_ID"]

    task_type = job["TASK_TYPE"]
    payload = job["PAYLOAD"]

    if isinstance(payload, str):
        payload = json.loads(payload)

    if payload is None:
        payload = {}

    print(f"Starting job {job_id}: {job_name}")
    print(f"Task type: {task_type}")
    print(f"Attempt number: {attempt_number}")

    try:

        if job_name == "FAIL_TEST":
            raise RuntimeError("Simulated job failure")

        elif task_type == "DEMO":
            time.sleep(3)
            result = "Demo task completed"

        else:
            result = execute_task(task_type, payload)

        print(f"Task result: {result}")

    except Exception as error:

        failure_reason = str(error)

        print(f"Job {job_id} failed: {failure_reason}")

        record_execution_end(
            execution_id,
            "FAILED",
            failure_reason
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

                next_retry = datetime.now() + timedelta(
                    seconds=delay
                )

                print(
                    f"Job {job_id} will retry after {delay} seconds"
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

            if new_status == "FAILED":

                # Insert or refresh the dead-letter record
                cursor.execute("""
                    INSERT INTO dead_letter_queue (
                        JOB_ID,
                        FAILURE_REASON,
                        TOTAL_ATTEMPTS,
                        FAILED_AT,
                        DLQ_STATUS,
                        LAST_EXECUTION_ID,
                        RESOLVED_AT
                    )
                    VALUES (
                        %s, %s, %s, NOW(),
                        'OPEN', %s, NULL
                    )
                    ON DUPLICATE KEY UPDATE
                        FAILURE_REASON = VALUES(FAILURE_REASON),
                        TOTAL_ATTEMPTS = VALUES(TOTAL_ATTEMPTS),
                        FAILED_AT = NOW(),
                        DLQ_STATUS = 'OPEN',
                        LAST_EXECUTION_ID = VALUES(LAST_EXECUTION_ID),
                        RESOLVED_AT = NULL
                """, (
                    job_id,
                    failure_reason,
                    attempt_number,
                    execution_id
                ))

                print(
                    f"Job {job_id} added to Dead-Letter Queue"
                )

            connection.commit()

        except Exception:
            connection.rollback()
            raise

        finally:
            cursor.close()
            connection.close()

        update_workflow_status(job_id)

    else:

        connection = get_connection()
        cursor = connection.cursor()

        try:

            cursor.execute("""
                UPDATE job
                SET STATUS = 'COMPLETED',
                    RESULT = %s
                WHERE ID = %s
                  AND STATUS = 'RUNNING'
            """, (
                json.dumps(result),
                job_id
            ))

            updated = cursor.rowcount

            connection.commit()

        finally:
            cursor.close()
            connection.close()

        if updated == 1:

            record_execution_end(
                execution_id,
                "COMPLETED"
            )

            print(
                f"Job {job_id} completed successfully"
            )

            update_workflow_status(job_id)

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

            recovered = recover_timed_out_jobs(
                timeout_minutes=5
            )

            if recovered > 0:
                print(
                    f"Recovered {recovered} timed-out job(s)"
                )

            job_id = execute_next_job(worker_id)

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
        mark_worker_offline(worker_id)
