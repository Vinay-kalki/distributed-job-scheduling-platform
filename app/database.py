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

    print("Connecting to host:", host)
    print("Connecting as user:", username)
    print("Password provided:", bool(password))

    connection = mysql.connector.connect(
        host=host,
        port=port,
        user=username,
        password=password,
        database=database,
        use_pure=True
    )

    return connection