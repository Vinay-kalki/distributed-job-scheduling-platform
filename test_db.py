from app.database import get_connection

try:
    connection = get_connection()
    cursor = connection.cursor()

    cursor.execute("SELECT DATABASE()")
    print("Connected database:", cursor.fetchone()[0])

    cursor.execute("SHOW TABLES")
    print("Available tables:", cursor.fetchall())

    cursor.close()
    connection.close()

except Exception as error:
    print("Database connection failed:", error)