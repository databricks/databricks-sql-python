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
Replace it with your own query. Two things to know when you do:

- By default pandas stores an integer column that contains a NULL as float64, which cannot
  hold every BIGINT exactly (values above 2**53 are rounded). Option 1 below maps integer
  columns to pandas' nullable integer types to avoid that. For Option 2, pass dtype=object
  to pandas.DataFrame() if you need exact large integers.
- Give every result column a unique name (alias duplicate names, such as an id column from
  each side of a join). With older PyArrow and pandas versions, to_pandas() raises
  "Found non-unique column index" otherwise.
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
            # The types_mapper keeps integer columns that contain NULLs as nullable integers
            # (Int32, Int64) instead of float64.
            nullable_integers = {
                pyarrow.int32(): pandas.Int32Dtype(),
                pyarrow.int64(): pandas.Int64Dtype(),
            }
            cursor.execute(QUERY)
            table = cursor.fetchall_arrow()
            df_arrow = table.to_pandas(types_mapper=nullable_integers.get)
            print(df_arrow)
            print(df_arrow.dtypes)

        # Option 2: rows and column names from cursor.description. No PyArrow needed.
        # In the DataFrame, DECIMAL values are decimal.Decimal objects and DATE values are
        # datetime.date objects. The id column is float64 here because it contains a NULL.
        cursor.execute(QUERY)
        columns = [column[0] for column in cursor.description]
        df_rows = pandas.DataFrame(cursor.fetchall(), columns=columns)
        print(df_rows)
        print(df_rows.dtypes)
