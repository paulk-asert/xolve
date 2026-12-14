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

"""Runs the sales dataflow with Apache Hamilton against a Xolve Flight service.

Usage: python run_hamilton.py grpc://localhost:8815
"""
import sys
import time

from hamilton import base, driver

import sales_dataflow

location = sys.argv[1] if len(sys.argv) > 1 else "grpc://localhost:8815"
dr = driver.Builder().with_modules(sales_dataflow).with_adapters(base.DictResult()).build()
inputs = {"xolve_location": location, "min_price": 20.0, "min_qty": 19.0}
outputs = ["revenue_by_region", "revenue_share", "big_orders", "big_orders_by_category"]

print("Hamilton DAG:", ", ".join(sorted(n.name for n in dr.list_available_variables())))
for run in range(3):
    start = time.perf_counter()
    result = dr.execute(outputs, inputs=inputs)
    took = (time.perf_counter() - start) * 1000
print(f"dataflow run: {took:.0f} ms (warm, Xolve queries over Flight included)")
print("\nrevenue_by_region (from Xolve):")
print(result["revenue_by_region"].to_string(index=False))
print("\nrevenue_share (pandas):")
print(result["revenue_share"].round(4).to_string())
print(f"\nbig_orders (from Xolve): {len(result['big_orders'])} rows")
print("big_orders_by_category (pandas):")
print(result["big_orders_by_category"].round(2).to_string())
print("\nXolve's plan for revenue_by_region:")
x = sales_dataflow.xolve(location)
print(x.explain("SELECT region, SUM(price * qty * (1 + tax)) AS revenue, COUNT(*) AS orders "
                "FROM sales WHERE price > 20.0 AND qty IS NOT NULL GROUP BY region"))

# a large result: the columnar path, compacted on Arrow memory and streamed as record batches
sql = "SELECT id, price, qty, price * qty AS revenue FROM sales WHERE price > 20"
for run in range(3):
    start = time.perf_counter()
    table = x.query(sql)
    took = time.perf_counter() - start
print(f"\nlarge result over Flight: {table.num_rows:,} rows, {table.nbytes / 1e6:.0f} MB in {took * 1000:.0f} ms "
      f"({table.num_rows / took / 1e6:.1f} M rows/s, {table.nbytes / took / 1e6:.0f} MB/s), {table.to_batches().__len__()} batches")
