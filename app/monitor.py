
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
def get_recent_jobs():
    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT ID, NAME, PRIORITY, STATUS,
                   RETRY_COUNT, MAX_RETRIES,
                   CREATED_AT, STARTED_AT,
                   NEXT_RETRY_AT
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

        connection.close()

def get_jobs_by_status(status):
    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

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

