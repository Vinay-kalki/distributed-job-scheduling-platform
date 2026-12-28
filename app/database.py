
import os
from pathlib import Path

import mysql.connector
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent

load_dotenv(BASE_DIR / ".env", override=True)


def get_connection():

    host = os.getenv("DB_HOST")
    port = int(os.getenv("DB_PORT", "3306"))
    username = os.getenv("DB_USER")
    password = os.getenv("DB_PASSWORD")
    database = os.getenv("DB_NAME")

    required_settings = {
        "DB_HOST": host,
        "DB_USER": username,
        "DB_PASSWORD": password,
        "DB_NAME": database
    }

    missing = [
        key for key, value in required_settings.items()
        if not value
    ]

    if missing:
        raise ValueError(
            f"Missing database configuration: {', '.join(missing)}"
        )

    connection = mysql.connector.connect(
        host=host,
        port=port,
        user=username,
        password=password,
        database=database,
        connection_timeout=10,
        use_pure=True
    )

    return connection
