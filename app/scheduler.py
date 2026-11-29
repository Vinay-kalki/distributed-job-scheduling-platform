
from app.database import get_connection


# Find the next pending job
def get_next_job():
    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT ID, NAME, PRIORITY, STATUS,
                   CREATED_AT, RETRY_COUNT,
                   MAX_RETRIES, NEXT_RETRY_AT, STARTED_AT
            FROM job
            WHERE UPPER(STATUS) = 'PENDING'
              AND (
                  NEXT_RETRY_AT IS NULL
                  OR NEXT_RETRY_AT <= NOW()
              )
            ORDER BY PRIORITY ASC, CREATED_AT ASC, ID ASC
            LIMIT 1
        """)

        return cursor.fetchone()

    finally:
        cursor.close()
        connection.close()


# Claim the next available job
def claim_next_job():
    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        connection.start_transaction()

        # Step 1: Select and lock an available job
        cursor.execute("""
            SELECT ID, NAME, PRIORITY, STATUS,
            RETRY_COUNT, MAX_RETRIES,
            TASK_TYPE, PAYLOAD
            FROM job
            WHERE STATUS = 'PENDING'
                AND (NEXT_RETRY_AT IS NULL OR NEXT_RETRY_AT <= NOW())
            ORDER BY PRIORITY ASC, CREATED_AT ASC
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """)

        job = cursor.fetchone()

        if job is None:
            connection.commit()
            return None

        # Step 2: Get the selected job ID
        job_id = job["ID"]

        # Step 3: Mark it RUNNING and record start time
        cursor.execute("""
            UPDATE job
            SET STATUS = %s,
                STARTED_AT = NOW(),
                NEXT_RETRY_AT = NULL
            WHERE ID = %s
        """, ("RUNNING", job_id))

        # Step 4: Save changes
        connection.commit()

        job["STATUS"] = "RUNNING"

        print(f"Job {job_id} claimed successfully")
        print(f"Job {job_id} execution started")

        return job

    except Exception as error:
        connection.rollback()
        print(f"Scheduler error: {error}")
        raise

    finally:
        cursor.close()
        connection.close()

def recover_timed_out_jobs(timeout_minutes=5):
    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        connection.start_transaction()

        # Find jobs that exceeded the timeout
        cursor.execute("""
            SELECT ID, NAME, RETRY_COUNT, MAX_RETRIES
            FROM job
            WHERE UPPER(STATUS) = 'RUNNING'
              AND STARTED_AT IS NOT NULL
              AND STARTED_AT < DATE_SUB(
                  NOW(), INTERVAL %s MINUTE
              )
            FOR UPDATE SKIP LOCKED
        """, (timeout_minutes,))

        jobs = cursor.fetchall()

        for job in jobs:
            job_id = job["ID"]
            retry_count = job["RETRY_COUNT"]
            max_retries = job["MAX_RETRIES"]
            cursor.execute("""
                UPDATE job_execution_history
                SET STATUS = 'FAILED',
                    COMPLETED_AT = NOW(),
                    EXECUTION_TIME_MS =
                        TIMESTAMPDIFF(MICROSECOND, STARTED_AT, NOW()) DIV 1000,
                    ERROR_MESSAGE = 'Worker timed out or stopped responding'
                WHERE JOB_ID = %s
                    AND STATUS = 'RUNNING'
            """, (job_id,))

            if retry_count < max_retries:
                new_retry_count = retry_count + 1
                delay = 2 ** new_retry_count

                cursor.execute("""
                    UPDATE job
                    SET STATUS = 'PENDING',
                        RETRY_COUNT = %s,
                        NEXT_RETRY_AT =
                            DATE_ADD(NOW(), INTERVAL %s SECOND),
                        STARTED_AT = NULL
                    WHERE ID = %s
                """, (new_retry_count, delay, job_id))

                print(
                    f"Job {job_id} timed out. "
                    f"Retry {new_retry_count}/{max_retries} "
                    f"scheduled after {delay} seconds."
                )

            else:
                cursor.execute("""
                    UPDATE job
                    SET STATUS = 'FAILED',
                        NEXT_RETRY_AT = NULL
                    WHERE ID = %s
                """, (job_id,))

                print(
                    f"Job {job_id} exceeded retry limit. "
                    "Marked FAILED."
                )

        connection.commit()
        return len(jobs)

    except Exception:
        connection.rollback()
        raise

    finally:
        cursor.close()
        connection.close()

