from databricks import sql
import os

with sql.connect(
    server_hostname=os.getenv("DATABRICKS_SERVER_HOSTNAME"),
    http_path=os.getenv("DATABRICKS_HTTP_PATH"),
    access_token=os.getenv("DATABRICKS_TOKEN"),
    ignore_transactions=False,
) as connection:

    with connection.cursor() as cursor:
        created_tables = []
        try:
            # DDL requires autocommit mode.
            cursor.execute(
                "CREATE TABLE accounts (id int, balance int) USING DELTA "
                "TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')"
            )
            created_tables.append("accounts")
            cursor.execute(
                "CREATE TABLE transfers (from_id int, to_id int, amount int) "
                "USING DELTA TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')"
            )
            created_tables.append("transfers")

            connection.autocommit = False
            try:
                # Start a new transaction - transfer money between accounts
                cursor.execute("INSERT INTO accounts VALUES (1, 1000), (2, 500)")
                cursor.execute(
                    "UPDATE accounts SET balance = balance - 100 WHERE id = 1"
                )
                cursor.execute(
                    "UPDATE accounts SET balance = balance + 100 WHERE id = 2"
                )
                cursor.execute("INSERT INTO transfers VALUES (1, 2, 100)")

                # Commit the transaction - all changes succeed together
                connection.commit()
                print("Transaction committed successfully")

            except Exception as e:
                # Roll back on error - all changes are discarded
                connection.rollback()
                print(f"Transaction rolled back due to error: {e}")
                raise

            finally:
                # Restore autocommit to default state
                connection.autocommit = True

            # Verify the results
            cursor.execute("SELECT * FROM accounts ORDER BY id")
            print("Accounts:", cursor.fetchall())

            cursor.execute("SELECT * FROM transfers")
            print("Transfers:", cursor.fetchall())

        finally:
            for table in reversed(created_tables):
                cursor.execute(f"DROP TABLE {table}")
