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

"""
Sales analytics as an Apache Hamilton dataflow. Each function is a node; its parameters name the
nodes (or inputs) it depends on. The SQL-shaped nodes run in Xolve over Arrow Flight, where the
filter, the arithmetic and the GROUP BY fuse into one kernel pipeline, so only results cross into
Python. The rest is ordinary pandas.
"""
import pandas as pd

from xolve_flight import Xolve


def xolve(xolve_location: str) -> Xolve:
    """A connection to the Xolve Flight service."""
    return Xolve(xolve_location)


def revenue_by_region(xolve: Xolve, min_price: float) -> pd.DataFrame:
    """In Xolve: filter, revenue arithmetic and GROUP BY, fused. 8 rows come back."""
    return xolve.query(f"""
        SELECT region, SUM(price * qty * (1 + tax)) AS revenue, COUNT(*) AS orders
        FROM sales WHERE price > {min_price} AND qty IS NOT NULL
        GROUP BY region""").to_pandas().sort_values("region").reset_index(drop=True)


def big_orders(xolve: Xolve, min_qty: float) -> pd.DataFrame:
    """In Xolve: a filter and a computed column. Only the matching rows come back."""
    return xolve.query(f"""
        SELECT id, category, price * qty AS revenue
        FROM sales WHERE qty >= {min_qty} AND price > 190""").to_pandas()


def revenue_share(revenue_by_region: pd.DataFrame) -> pd.Series:
    """In pandas: each region's share of the revenue."""
    revenue = revenue_by_region.set_index("region")["revenue"]
    return revenue / revenue.sum()


def big_orders_by_category(big_orders: pd.DataFrame) -> pd.Series:
    """In pandas: the big orders' revenue by category."""
    return big_orders.groupby("category")["revenue"].sum().sort_values(ascending=False)
