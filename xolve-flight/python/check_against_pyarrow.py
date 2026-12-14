# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Xolve over Flight against pyarrow and pandas computing the same answers from the Parquet files.

Usage: python check_against_pyarrow.py grpc://localhost:8815 /path/to/sales
Exits 1 on any difference beyond float rounding.
"""
import sys

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from xolve_flight import Xolve

location, data = sys.argv[1], sys.argv[2]
x = Xolve(location)
sales = ds.dataset(data, format="parquet").to_table().to_pandas()   # float32 columns stay float32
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


print("Xolve over Flight vs pyarrow + pandas on the same Parquet files:")

# GROUP BY with SUM, COUNT, AVG, MIN, MAX
xolve = x.query("""SELECT region, SUM(price * qty * (1 + tax)) AS revenue, COUNT(*) AS n, AVG(price) AS avg_price,
                          MIN(qty) AS lo, MAX(price) AS hi
                   FROM sales WHERE price > 20 AND qty IS NOT NULL GROUP BY region""").to_pandas().sort_values("region")
s = sales[(sales.price > 20) & sales.qty.notna()]
s = s.assign(revenue=(s.price * s.qty * (np.float32(1) + s.tax)).astype("float32"))
expected = s.groupby("region").agg(revenue=("revenue", "sum"), n=("revenue", "size"), avg_price=("price", "mean"),
                                   lo=("qty", "min"), hi=("price", "max")).reset_index()
check("GROUP BY region", xolve, expected)

# rows out, strings passed through
xolve = x.query("SELECT id, category, price * qty AS revenue FROM sales WHERE qty >= 19 AND price > 190").to_pandas().sort_values("id")
s = sales[(sales.qty >= 19) & (sales.price > 190)]
expected = pd.DataFrame({"id": s.id, "category": s.category, "revenue": (s.price * s.qty).astype("float32")}).sort_values("id")
check("filter + computed column", xolve, expected, rtol=0)

# NULLs and a global aggregate
xolve = x.query("SELECT COUNT(*) AS n, COUNT(qty) AS nq, SUM(price) AS s FROM sales WHERE tax > 0").to_pandas()
s = sales[sales.tax > 0]
expected = pd.DataFrame({"n": [len(s)], "nq": [s.qty.notna().sum()], "s": [s.price.astype("float64").sum()]})
check("global aggregate with NULLs", xolve, expected)

sys.exit(1 if failures else 0)
