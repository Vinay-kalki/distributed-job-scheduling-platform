
import uuid
from app.database import get_connection
MAX_JOBS_PER_WORKER = 2


# Generate a unique ID for each worker process
def generate_worker_id():
    return f"worker-{uuid.uuid4().hex[:12]}"


# Register a worker in MySQL
def register_worker(worker_id):
    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute("""
            INSERT INTO workers
                (WORKER_ID, STATUS, LAST_HEARTBEAT)
            VALUES
                (%s, 'ACTIVE', NOW())
        """, (worker_id,))

        connection.commit()

        print(f"Worker {worker_id} registered successfully")

    finally:
        cursor.close()
        connection.close()

import threading
import time


def update_heartbeat(worker_id):
    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute("""
            UPDATE workers
            SET LAST_HEARTBEAT = NOW(),
                STATUS = 'ACTIVE'
            WHERE WORKER_ID = %s
        """, (worker_id,))

        connection.commit()

    finally:
        cursor.close()
        connection.close()


def heartbeat_loop(worker_id, stop_event):
    while not stop_event.wait(10):
        try:
            update_heartbeat(worker_id)
            print(f"Heartbeat sent: {worker_id}")

        except Exception as error:
            print(f"Heartbeat failed: {error}")


def start_heartbeat(worker_id):
    stop_event = threading.Event()

    thread = threading.Thread(
        target=heartbeat_loop,
        args=(worker_id, stop_event),
        daemon=True
    )

    thread.start()
    return stop_event

def detect_offline_workers():
    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute("""
            UPDATE workers
            SET STATUS = 'OFFLINE'
            WHERE STATUS = 'ACTIVE'
              AND LAST_HEARTBEAT < NOW() - INTERVAL 30 SECOND
        """)

        offline_count = cursor.rowcount

        connection.commit()

        return offline_count

    finally:
        cursor.close()
        connection.close()

def detect_offline_workers():
    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute("""
            UPDATE workers
            SET STATUS = 'OFFLINE'
            WHERE STATUS = 'ACTIVE'
              AND LAST_HEARTBEAT < NOW() - INTERVAL 30 SECOND
        """)

        offline_count = cursor.rowcount

        connection.commit()

        return offline_count

    finally:
        cursor.close()
        connection.close()

def get_worker_health():

    detect_offline_workers()

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT WORKER_ID, STATUS,
                   STARTED_AT, LAST_HEARTBEAT,
                   TIMESTAMPDIFF(
                       SECOND, LAST_HEARTBEAT, NOW()
                   ) AS SECONDS_SINCE_HEARTBEAT
            FROM workers
            ORDER BY LAST_HEARTBEAT DESC
        """)

        workers = cursor.fetchall()

        active = 0
        offline = 0

        for worker in workers:
            if worker["STATUS"] == "ACTIVE":
                active += 1
            elif worker["STATUS"] == "OFFLINE":
                offline += 1

        return {
            "total_workers": len(workers),
            "active_workers": active,
            "offline_workers": offline,
            "workers": workers
        }

    finally:
        cursor.close()
        connection.close()

def health_monitor_loop(stop_event):
    while not stop_event.is_set():
        try:
            count = detect_offline_workers()

            if count > 0:
                print(f"{count} worker(s) marked OFFLINE")

        except Exception as error:
            print(f"Health monitor error: {error}")

        stop_event.wait(10)


def start_health_monitor():
    stop_event = threading.Event()

    thread = threading.Thread(
        target=health_monitor_loop,
        args=(stop_event,),
        daemon=True
    )

    thread.start()

    print("Worker health monitor started")

    return stop_event

def get_worker_workload():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                w.WORKER_ID,
                w.STATUS AS WORKER_STATUS,

                COUNT(
                    CASE WHEN h.STATUS = 'RUNNING'
                    THEN 1 END
                ) AS ACTIVE_JOBS,

                COUNT(
                    CASE WHEN h.STATUS = 'COMPLETED'
                    THEN 1 END
                ) AS COMPLETED_JOBS,

                COUNT(
                    CASE WHEN h.STATUS = 'FAILED'
                    THEN 1 END
                ) AS FAILED_JOBS

            FROM workers w

            LEFT JOIN job_execution_history h
                ON w.WORKER_ID = h.WORKER_ID

            GROUP BY
                w.WORKER_ID,
                w.STATUS

            ORDER BY ACTIVE_JOBS ASC
        """)

        workers = cursor.fetchall()

        return {
            "total_workers": len(workers),
            "workers": workers
        }

    finally:
        cursor.close()
        connection.close()
def get_least_loaded_worker():

    connection = get_connection()
    cursor = connection.cursor(dictionary=True)

    try:
        cursor.execute("""
            SELECT
                w.WORKER_ID,
                w.STATUS,
                COUNT(
                    CASE
                        WHEN h.STATUS = 'RUNNING' THEN 1
                    END
                ) AS ACTIVE_JOBS

            FROM workers w

            LEFT JOIN job_execution_history h
                ON w.WORKER_ID = h.WORKER_ID

            WHERE w.STATUS = 'ACTIVE'

            GROUP BY w.WORKER_ID, w.STATUS

            HAVING ACTIVE_JOBS < %s

            ORDER BY ACTIVE_JOBS ASC, w.WORKER_ID ASC

            LIMIT 1
        """, (MAX_JOBS_PER_WORKER,))

        return cursor.fetchone()

    finally:
        cursor.close()
        connection.close()
def mark_worker_offline(worker_id):

    connection = get_connection()
    cursor = connection.cursor()

    try:
        cursor.execute("""
            UPDATE workers
            SET STATUS = 'OFFLINE',
                LAST_HEARTBEAT = NOW()
            WHERE WORKER_ID = %s
        """, (worker_id,))

        connection.commit()

        print(f"Worker {worker_id} marked OFFLINE")

    finally:
        cursor.close()
        connection.close()