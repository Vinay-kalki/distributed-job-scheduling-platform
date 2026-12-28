
from app.database import get_connection


def get_job_statistics():
    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT UPPER(STATUS) AS STATUS,
                   COUNT(*) AS TOTAL
            FROM job
            GROUP BY UPPER(STATUS)
        """)

        results = cursor.fetchall()

        stats = {
            "total_jobs": 0,
            "completed": 0,
            "failed": 0,
            "pending": 0,
            "running": 0
        }

        for row in results:
            status = row["STATUS"]
            count = row["TOTAL"]

            stats["total_jobs"] += count

            if status in ("COMPLETED", "FAILED", "PENDING", "RUNNING"):
                stats[status.lower()] = count

        # Calculate success and failure rates
        finished_jobs = stats["completed"] + stats["failed"]

        if finished_jobs > 0:
            stats["success_rate"] = round(
                (stats["completed"] / finished_jobs) * 100, 2
            )

            stats["failure_rate"] = round(
                (stats["failed"] / finished_jobs) * 100, 2
            )
        else:
            stats["success_rate"] = 0.0
            stats["failure_rate"] = 0.0

        return stats

    finally:
        cursor.close()
        connection.close()


def get_recent_jobs():
    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                ID,
                NAME,
                PRIORITY,
                STATUS,
                RETRY_COUNT,
                MAX_RETRIES,
                CREATED_AT,
                STARTED_AT,
                NEXT_RETRY_AT,
                SCHEDULED_AT
            FROM job
            ORDER BY ID DESC
            LIMIT 10
        """)

        jobs = cursor.fetchall()

        return {
            "total_returned": len(jobs),
            "recent_jobs": jobs
        }

    finally:
        cursor.close()
        connection.close()


def get_jobs_by_status(status):
    connection = get_connection()
    cursor = connection.cursor(dictionary=True)
    status = status.upper()

    try:
        cursor.execute("""
            SELECT ID, NAME, PRIORITY, STATUS,
                   RETRY_COUNT, MAX_RETRIES,
                   CREATED_AT, STARTED_AT,
                   NEXT_RETRY_AT
            FROM job
            WHERE UPPER(STATUS) = %s
            ORDER BY ID DESC
        """, (status,))

        jobs = cursor.fetchall()

        return {
            "status": status,
            "total_jobs": len(jobs),
            "jobs": jobs
        }

    finally:
        cursor.close()
        connection.close()


def get_workflow_recovery_analytics():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:

        # Total recovery attempts
        cursor.execute("""
            SELECT
                COUNT(*) AS total_recovery_attempts,
                COUNT(DISTINCT WORKFLOW_ID) AS recovered_workflows
            FROM workflow_recovery_history
        """)

        overview = cursor.fetchone()

        # Successful and failed recoveries
        cursor.execute("""
            SELECT
                COUNT(*) AS total_attempts,

                SUM(
                    CASE
                        WHEN w.STATUS = 'COMPLETED'
                        THEN 1
                        ELSE 0
                    END
                ) AS successful_recoveries,

                SUM(
                    CASE
                        WHEN w.STATUS = 'FAILED'
                        THEN 1
                        ELSE 0
                    END
                ) AS failed_recoveries

            FROM workflow_recovery_history r

            JOIN workflows w
                ON r.WORKFLOW_ID = w.ID
        """)

        recovery_status = cursor.fetchone()

        # Most frequently recovered workflows
        cursor.execute("""
            SELECT
                w.ID AS workflow_id,
                w.NAME AS workflow_name,
                COUNT(r.ID) AS recovery_attempts,
                w.STATUS AS current_status

            FROM workflow_recovery_history r

            JOIN workflows w
                ON r.WORKFLOW_ID = w.ID

            GROUP BY
                w.ID,
                w.NAME,
                w.STATUS

            ORDER BY recovery_attempts DESC

            LIMIT 10
        """)

        most_recovered = cursor.fetchall()

        # Average recovery duration
        cursor.execute("""
            SELECT
                AVG(
                    TIMESTAMPDIFF(
                        SECOND,
                        r.RECOVERY_TIME,
                        w.COMPLETED_AT
                    )
                ) AS average_recovery_duration_seconds

            FROM workflow_recovery_history r

            JOIN workflows w
                ON r.WORKFLOW_ID = w.ID

            WHERE w.STATUS = 'COMPLETED'
              AND w.COMPLETED_AT IS NOT NULL
        """)

        duration = cursor.fetchone()

        total = recovery_status["total_attempts"] or 0
        successful = recovery_status["successful_recoveries"] or 0
        failed = recovery_status["failed_recoveries"] or 0

        success_rate = (
            round((successful / total) * 100, 2)
            if total > 0
            else 0
        )

        return {
            "overview": {
                "total_recovery_attempts":
                    overview["total_recovery_attempts"] or 0,

                "recovered_workflows":
                    overview["recovered_workflows"] or 0,

                "successful_recoveries": successful,
                "failed_recoveries": failed,
                "recovery_success_rate": success_rate
            },

            "average_recovery_duration_seconds":
                round(
                    duration["average_recovery_duration_seconds"] or 0,
                    2
                ),

            "most_recovered_workflows": most_recovered
        }

    finally:
        cursor.close()
        connection.close()
