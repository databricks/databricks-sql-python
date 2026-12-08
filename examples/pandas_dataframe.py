"""
This example shows how to get the result of a query as a pandas DataFrame.

There are two ways to do it:

1. cursor.fetchall_arrow().to_pandas() converts the Arrow table that the connector returns.
   This needs PyArrow, which is optional: pip install "databricks-sql-connector[pyarrow]"
   Without PyArrow, on the Thrift backend, fetchall_arrow() returns a connector object that has
   no to_pandas() method, so this example skips this option when PyArrow is not installed.
2. pandas.DataFrame(rows, columns=...) builds the DataFrame from cursor.fetchall(), using the
   column names in cursor.description. This does not need PyArrow.

The query is a literal SELECT over a few rows, so it does not read any tables.
Replace it with your own query.
"""

import os

import pandas
from databricks import sql

try:
    import pyarrow
except ImportError:
    pyarrow = None

QUERY = """
SELECT * FROM VALUES
  (
    1,
    'alpha',
    CAST(12.34 AS DECIMAL(10, 2)),
    TIMESTAMP '2026-01-02 03:04:05',
    DATE '2026-01-02',
    CAST(NULL AS STRING)
  ),
  (
    2,
    'beta',
    CAST(-0.50 AS DECIMAL(10, 2)),
    TIMESTAMP '2026-02-03 04:05:06',
    DATE '2026-02-03',
    'note'
  ),
  (
    CAST(NULL AS INT),
    CAST(NULL AS STRING),
    CAST(NULL AS DECIMAL(10, 2)),
    CAST(NULL AS TIMESTAMP),
    CAST(NULL AS DATE),
    CAST(NULL AS STRING)
  )
  AS t(id, name, amount, created_at, created_on, note)
"""

with sql.connect(
    server_hostname=os.getenv("DATABRICKS_SERVER_HOSTNAME"),
    http_path=os.getenv("DATABRICKS_HTTP_PATH"),
    access_token=os.getenv("DATABRICKS_TOKEN"),
) as connection:

    with connection.cursor() as cursor:
        if pyarrow is not None:
            # Option 1: Arrow table to pandas. Requires PyArrow.
            cursor.execute(QUERY)
            df_arrow = cursor.fetchall_arrow().to_pandas()
            print(df_arrow)
            print(df_arrow.dtypes)

        # Option 2: rows and column names from cursor.description. No PyArrow needed.
        # In the DataFrame, DECIMAL values are decimal.Decimal objects and DATE values are
        # datetime.date objects.
        cursor.execute(QUERY)
        columns = [column[0] for column in cursor.description]
        df_rows = pandas.DataFrame(cursor.fetchall(), columns=columns)
        print(df_rows)
        print(df_rows.dtypes)
