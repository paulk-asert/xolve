"""Xolve over Arrow Flight SQL from Python: ADBC directly, then SQLAlchemy through the xolve dialect
(what Apache Superset uses), against pandas computing the same answers from the Parquet files.

Usage: python check_flight_sql.py <port> /path/to/sales
Exits 1 on any difference beyond float rounding.
"""
import sys

import adbc_driver_flightsql.dbapi as flight_sql
import pandas as pd
import pyarrow.dataset as ds
import sqlalchemy as sa

port, data = int(sys.argv[1]), sys.argv[2]
sales = ds.dataset(data, format="parquet").to_table().to_pandas()
failures = 0


def check(name, actual, expected, rtol=1e-5):
    global failures
    actual, expected = actual.reset_index(drop=True), expected.reset_index(drop=True)
    try:
        pd.testing.assert_frame_equal(actual, expected, check_dtype=False, rtol=rtol, check_exact=False)
        print(f"  {name}: same {len(expected)} rows")
    except AssertionError as e:
        failures += 1
        print(f"  {name}: DIFFERENT\n{e}")


s = sales[(sales.price > 20) & sales.qty.notna()]
expected = (s.assign(revenue=s.price.astype("float64") * s.qty.astype("float64"))
            .groupby("region").agg(revenue=("revenue", "sum"), n=("revenue", "size")).reset_index())

print("ADBC (Apache Arrow's Flight SQL driver):")
with flight_sql.connect(f"grpc://localhost:{port}") as conn, conn.cursor() as cur:
    cur.execute("SELECT region, SUM(price * qty) AS revenue, COUNT(*) AS n FROM sales "
                "WHERE price > 20 AND qty IS NOT NULL GROUP BY region")
    check("GROUP BY", cur.fetch_arrow_table().to_pandas().sort_values("region"), expected)
    info = conn.adbc_get_info()
    print(f"  server: {info.get('vendor_name')} {info.get('vendor_version')}")

print("SQLAlchemy, through the xolve dialect:")
engine = sa.create_engine(f"xolve://localhost:{port}")
inspector = sa.inspect(engine)
tables = inspector.get_table_names()
columns = [(c["name"], type(c["type"]).__name__) for c in inspector.get_columns("sales")]
print(f"  tables {tables}; sales: {columns}")
if tables != ["sales"] or [c[0] for c in columns] != ["id", "region", "price", "qty", "tax", "category", "review"]:
    failures += 1
    print("  DIFFERENT metadata")
# a query shaped like Superset's: a virtual dataset as a subquery, GROUP BY, quoted aliases (the dialect quotes
# every identifier: "count" is reserved in Calcite), ORDER BY, LIMIT
quoted = engine.dialect.identifier_preparer.quote("count")
if quoted != '"count"':
    failures += 1
    print(f"  the dialect quotes count as {quoted}")
superset_like = sa.text(
    'SELECT "region" AS "region", SUM("revenue") AS "SUM(revenue)", COUNT(*) AS "count" '
    "FROM (SELECT region, price * qty AS revenue FROM sales WHERE price > 20 AND qty IS NOT NULL) AS virtual_table "
    'GROUP BY region ORDER BY "SUM(revenue)" DESC LIMIT 10000')
with engine.connect() as c:   # rows through SQLAlchemy (pandas 3 only takes SQLAlchemy 2 connections)
    result = c.execute(superset_like)
    got = pd.DataFrame(result.fetchall(), columns=list(result.keys()))
check("Superset-shaped query", got.sort_values("region")[["region", "SUM(revenue)", "count"]],
      expected.rename(columns={"revenue": "SUM(revenue)", "n": "count"}))
print("all the same" if failures == 0 else f"{failures} difference(s)")
sys.exit(1 if failures else 0)
