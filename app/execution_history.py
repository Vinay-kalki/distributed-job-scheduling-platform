
from app.database import get_connection


def record_execution_start(job_id, worker_id, attempt_number):

    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute("""
            INSERT INTO job_execution_history
                (JOB_ID, WORKER_ID, ATTEMPT_NUMBER,
                 STATUS, STARTED_AT)
            VALUES
                (%s, %s, %s, 'RUNNING', NOW(6))
        """, (job_id, worker_id, attempt_number))

        execution_id = cursor.lastrowid

        connection.commit()

        print(f"Execution {execution_id} started")

        return execution_id

    finally:
        cursor.close()
        connection.close()\

def record_execution_end(execution_id, status, error_message=None):

    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute("""
            UPDATE job_execution_history
            SET STATUS = %s,
                COMPLETED_AT = NOW(6),
                EXECUTION_TIME_MS = TIMESTAMPDIFF(
                    MICROSECOND,
                    STARTED_AT,
                    NOW(6)
                ) DIV 1000,
                ERROR_MESSAGE = %s
            WHERE EXECUTION_ID = %s
              AND STATUS = 'RUNNING'
        """, (status, error_message, execution_id))

        connection.commit()

        print(f"Execution {execution_id}: {status}")

    finally:
        cursor.close()
        connection.close()

def get_job_execution_history(job_id):

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT EXECUTION_ID,
                   JOB_ID,
                   WORKER_ID,
                   ATTEMPT_NUMBER,
                   STATUS,
                   STARTED_AT,
                   COMPLETED_AT,
                   EXECUTION_TIME_MS,
                   ERROR_MESSAGE
            FROM job_execution_history
            WHERE JOB_ID = %s
            ORDER BY ATTEMPT_NUMBER ASC,
                     EXECUTION_ID ASC
        """, (job_id,))

        history = cursor.fetchall()

        return {
            "job_id": job_id,
            "total_attempts": len(history),
            "execution_history": history
        }

    finally:
        cursor.close()
        connection.close()

def get_performance_metrics():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                COUNT(*) AS total_executions,

                COUNT(CASE WHEN STATUS = 'COMPLETED'
                      THEN 1 END) AS successful_executions,

                COUNT(CASE WHEN STATUS = 'FAILED'
                      THEN 1 END) AS failed_executions,

                COUNT(CASE WHEN STATUS = 'RUNNING'
                      THEN 1 END) AS running_executions,

                AVG(EXECUTION_TIME_MS) AS avg_execution_time_ms,

                MIN(EXECUTION_TIME_MS) AS min_execution_time_ms,

                MAX(EXECUTION_TIME_MS) AS max_execution_time_ms

            FROM job_execution_history
            WHERE WORKER_ID != 'TEST_WORKER'
        """)

        metrics = cursor.fetchone()

        completed = metrics["successful_executions"]
        failed = metrics["failed_executions"]

        finished = completed + failed

        metrics["success_rate"] = (
            round((completed / finished) * 100, 2)
            if finished > 0 else 0
        )

        metrics["failure_rate"] = (
            round((failed / finished) * 100, 2)
            if finished > 0 else 0
        )

        cursor.execute("""
            SELECT COUNT(*) AS recent_executions
            FROM job_execution_history
            WHERE STATUS IN ('COMPLETED', 'FAILED')
            AND COMPLETED_AT >= NOW() - INTERVAL 1 MINUTE
            AND WORKER_ID != 'TEST_WORKER'
        """)

        throughput = cursor.fetchone()

        metrics["executions_per_minute"] = (
            throughput["recent_executions"]
        )

        return metrics

    finally:
        cursor.close()
        connection.close()


