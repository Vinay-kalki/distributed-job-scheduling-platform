
from app.database import get_connection
from app.worker_registry import MAX_JOBS_PER_WORKER


# Priority aging configuration
# Every 30 seconds, a waiting job improves by one priority level.
PRIORITY_AGING_INTERVAL_SECONDS = 30


# Find the next pending job
def get_next_job():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                ID,
                NAME,
                PRIORITY,
                GREATEST(
                    1,
                    COALESCE(PRIORITY, 3) -
                    FLOOR(
                        GREATEST(
                            0,
                            TIMESTAMPDIFF(
                                SECOND,
                                COALESCE(CREATED_AT, NOW()),
                                NOW()
                            )
                        ) / %s
                    )
                ) AS EFFECTIVE_PRIORITY,
                STATUS,
                CREATED_AT,
                RETRY_COUNT,
                MAX_RETRIES,
                NEXT_RETRY_AT,
                STARTED_AT
            FROM job
            WHERE UPPER(STATUS) = 'PENDING'
              AND (
                  NEXT_RETRY_AT IS NULL
                  OR NEXT_RETRY_AT <= NOW()
              )
            ORDER BY
                EFFECTIVE_PRIORITY ASC,
                CREATED_AT ASC,
                ID ASC
            LIMIT 1
        """, (PRIORITY_AGING_INTERVAL_SECONDS,))

        return cursor.fetchone()

    finally:
        cursor.close()
        connection.close()


# Claim the next available job for a worker
def claim_next_job(worker_id=None):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        connection.start_transaction()

        # Step 1: Block jobs with failed dependencies
        while True:

            cursor.execute("""
                UPDATE job child
                JOIN job_dependencies d
                    ON d.JOB_ID = child.ID
                JOIN job parent
                    ON parent.ID = d.DEPENDS_ON_JOB_ID
                SET child.STATUS = 'BLOCKED'
                WHERE child.STATUS = 'PENDING'
                  AND UPPER(parent.STATUS) IN (
                      'FAILED',
                      'CANCELLED',
                      'BLOCKED'
                  )
            """)

            if cursor.rowcount == 0:
                break

        # Step 2: Check worker availability and capacity
        if worker_id is not None:

            cursor.execute("""
                SELECT WORKER_ID
                FROM workers
                WHERE WORKER_ID = %s
                  AND STATUS = 'ACTIVE'
                FOR UPDATE
            """, (worker_id,))

            worker = cursor.fetchone()

            if worker is None:
                connection.commit()
                return None

            cursor.execute("""
                SELECT COUNT(*) AS ACTIVE_JOBS
                FROM job_execution_history
                WHERE WORKER_ID = %s
                  AND STATUS = 'RUNNING'
            """, (worker_id,))

            workload = cursor.fetchone()

            if workload["ACTIVE_JOBS"] >= MAX_JOBS_PER_WORKER:
                connection.commit()
                return None

        # Step 3: Find and lock the next available job
        # Priority aging is applied during job selection.
        cursor.execute("""
            SELECT
                j.ID,
                j.NAME,
                j.PRIORITY,
                GREATEST(
                    1,
                    COALESCE(j.PRIORITY, 3) -
                    FLOOR(
                        GREATEST(
                            0,
                            TIMESTAMPDIFF(
                                SECOND,
                                COALESCE(j.CREATED_AT, NOW()),
                                NOW()
                            )
                        ) / %s
                    )
                ) AS EFFECTIVE_PRIORITY,
                j.RETRY_COUNT,
                j.MAX_RETRIES,
                j.TASK_TYPE,
                j.PAYLOAD
            FROM job j
            WHERE j.STATUS = 'PENDING'

              AND (
                  j.NEXT_RETRY_AT IS NULL
                  OR j.NEXT_RETRY_AT <= NOW()
              )

              AND (
                  j.SCHEDULED_AT IS NULL
                  OR j.SCHEDULED_AT <= NOW()
              )

              AND NOT EXISTS (
                  SELECT 1
                  FROM job_dependencies d
                  JOIN job parent
                    ON parent.ID = d.DEPENDS_ON_JOB_ID
                  WHERE d.JOB_ID = j.ID
                    AND UPPER(parent.STATUS) <> 'COMPLETED'
              )

            ORDER BY
                EFFECTIVE_PRIORITY ASC,
                j.CREATED_AT ASC,
                j.ID ASC

            LIMIT 1
            FOR UPDATE SKIP LOCKED
        """, (PRIORITY_AGING_INTERVAL_SECONDS,))

        job = cursor.fetchone()

        if job is None:
            connection.commit()
            return None

        job_id = job["ID"]
        attempt_number = job["RETRY_COUNT"] + 1

        # Step 4: Mark the job as RUNNING
        cursor.execute("""
            UPDATE job
            SET STATUS = 'RUNNING',
                STARTED_AT = NOW(),
                NEXT_RETRY_AT = NULL
            WHERE ID = %s
              AND STATUS = 'PENDING'
        """, (job_id,))

        if cursor.rowcount != 1:
            connection.rollback()
            return None

        # Step 5: Create execution history
        if worker_id is not None:

            cursor.execute("""
                INSERT INTO job_execution_history
                    (
                        JOB_ID,
                        WORKER_ID,
                        ATTEMPT_NUMBER,
                        STATUS,
                        STARTED_AT
                    )
                VALUES
                    (%s, %s, %s, 'RUNNING', NOW(6))
            """, (job_id, worker_id, attempt_number))

            job["EXECUTION_ID"] = cursor.lastrowid
            job["ATTEMPT_NUMBER"] = attempt_number

        connection.commit()

        job["STATUS"] = "RUNNING"

        print(
            f"Job {job_id} claimed successfully "
            f"(Original Priority: {job['PRIORITY']}, "
            f"Effective Priority: {job['EFFECTIVE_PRIORITY']})"
        )

        return job

    except Exception as error:
        connection.rollback()
        print(f"Scheduler error: {error}")
        raise

    finally:
        cursor.close()
        connection.close()



# Recover jobs that exceeded their execution timeout
def recover_timed_out_jobs(timeout_minutes=5):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        connection.start_transaction()

        # Step 1: Block jobs whose dependencies have failed
        while True:

            cursor.execute("""
                UPDATE job child
                JOIN job_dependencies d
                    ON d.JOB_ID = child.ID
                JOIN job parent
                    ON parent.ID = d.DEPENDS_ON_JOB_ID
                SET child.STATUS = 'BLOCKED'
                WHERE child.STATUS = 'PENDING'
                  AND UPPER(parent.STATUS) IN (
                      'FAILED',
                      'CANCELLED',
                      'BLOCKED'
                  )
            """)

            if cursor.rowcount == 0:
                break

        # Step 2: Find jobs that exceeded the timeout
        cursor.execute("""
            SELECT
                ID,
                NAME,
                RETRY_COUNT,
                MAX_RETRIES
            FROM job
            WHERE UPPER(STATUS) = 'RUNNING'
              AND STARTED_AT IS NOT NULL
              AND STARTED_AT < DATE_SUB(
                  NOW(), INTERVAL %s MINUTE
              )
            FOR UPDATE SKIP LOCKED
        """, (timeout_minutes,))

        jobs = cursor.fetchall()

        # Step 3: Recover each timed-out job
        for job in jobs:

            job_id = job["ID"]
            retry_count = job["RETRY_COUNT"]
            max_retries = job["MAX_RETRIES"]

            cursor.execute("""
                UPDATE job_execution_history
                SET STATUS = 'FAILED',
                    COMPLETED_AT = NOW(),
                    EXECUTION_TIME_MS =
                        TIMESTAMPDIFF(
                            MICROSECOND,
                            STARTED_AT,
                            NOW()
                        ) DIV 1000,
                    ERROR_MESSAGE =
                        'Worker timed out or stopped responding'
                WHERE JOB_ID = %s
                  AND STATUS = 'RUNNING'
            """, (job_id,))

            # Initial attempt + MAX_RETRIES additional attempts
            if retry_count < max_retries:

                new_retry_count = retry_count + 1
                delay = 2 ** new_retry_count

                cursor.execute("""
                    UPDATE job
                    SET STATUS = 'PENDING',
                        RETRY_COUNT = %s,
                        NEXT_RETRY_AT =
                            DATE_ADD(
                                NOW(),
                                INTERVAL %s SECOND
                            ),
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
                        NEXT_RETRY_AT = NULL,
                        STARTED_AT = NULL
                    WHERE ID = %s
                """, (job_id,))

                failure_reason = (
                    "Worker timed out or stopped responding"
                )

                # Find the latest failed execution
                cursor.execute("""
                    SELECT EXECUTION_ID
                    FROM job_execution_history
                    WHERE JOB_ID = %s
                      AND STATUS = 'FAILED'
                    ORDER BY EXECUTION_ID DESC
                    LIMIT 1
                """, (job_id,))

                last_execution = cursor.fetchone()

                last_execution_id = (
                    last_execution["EXECUTION_ID"]
                    if last_execution else None
                )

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
                        %s, %s, %s, NOW(), 'OPEN', %s, NULL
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
                    retry_count + 1,
                    last_execution_id
                ))

                print(
                    f"Job {job_id} exceeded retry limit. "
                    "Marked FAILED and added to Dead-Letter Queue."
                )

        connection.commit()

        return len(jobs)

    except Exception:
        connection.rollback()
        raise

    finally:
        cursor.close()
        connection.close()
