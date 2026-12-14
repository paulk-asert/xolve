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

"""The fraud-scoring analytics three ways from Python, checked to agree:

1. Python does it all: pyarrow reads the Parquet files, numpy runs the network (float32), pandas groups.
2. Xolve exports the model's inputs over Arrow Flight; numpy scores, pandas groups (export, score, aggregate).
3. Xolve does it all (features, network, GROUP BY in its SQL front end) and Python receives 8 rows.

Usage: python fraud_python.py grpc://host:port /path/to/transactions model.json by_region.sql [runs]
"""
import json
import sys
import time

import numpy as np
import pandas as pd
import pyarrow.dataset as ds

from xolve_flight import Xolve

location, data, model_path, sql_path = sys.argv[1:5]
runs = int(sys.argv[5]) if len(sys.argv) > 5 else 5
model = json.load(open(model_path))
W1 = np.array(model["w1"], dtype=np.float32)          # [hidden, 7]
b1 = np.array(model["b1"], dtype=np.float32)
w2 = np.array(model["w2"], dtype=np.float32)
b2 = np.float32(model["b2"])
by_region_sql = open(sql_path).read()
INPUTS = ["region", "amount", "distance", "merchant_risk", "hour_of_day", "txns_24h", "account_age"]
K = np.float32(0.2617994)


def score_and_group(t) -> pd.DataFrame:
    """features, the network and the GROUP BY, vectorized in numpy and pandas (float32, as Xolve)"""
    amount = t["amount"].to_numpy()
    keep = amount > 0
    amount = amount[keep]
    col = lambda name: t[name].to_numpy()[keep]
    hour = col("hour_of_day").astype(np.float32)
    f = np.stack([np.log(amount + np.float32(1)), np.log(col("distance") + np.float32(1)), col("merchant_risk"),
                  np.cos(hour * K), np.sin(hour * K), np.log(col("txns_24h").astype(np.float32) + np.float32(1)),
                  np.log(col("account_age") + np.float32(1))], axis=1)
    z = np.tanh(f @ W1.T + b1) @ w2 + b2
    score = np.float32(1) / (np.float32(1) + np.exp(-z))
    df = pd.DataFrame({"region": col("region"), "amount": amount.astype(np.float64), "score": score.astype(np.float64)})
    df["at_risk"] = df.amount * df.score
    return (df.groupby("region").agg(n=("amount", "size"), total=("amount", "sum"),
                                     expected_frauds=("score", "sum"), at_risk=("at_risk", "sum"))
            .reset_index().sort_values("region").reset_index(drop=True))


def python_does_it_all():
    return score_and_group(ds.dataset(data, format="parquet").to_table(columns=INPUTS))


x = Xolve(location)


def xolve_exports_python_scores():
    return score_and_group(x.query(f"SELECT {', '.join(INPUTS)} FROM tx WHERE amount > 0"))


def xolve_does_it_all():
    return x.query(by_region_sql).to_pandas().sort_values("region").reset_index(drop=True)


paths = {
    "Python does it all (pyarrow, numpy, pandas)": python_does_it_all,
    "Xolve exports the inputs over Flight, numpy scores, pandas groups": xolve_exports_python_scores,
    "Xolve does it all (its SQL front end), 8 rows over Flight": xolve_does_it_all,
}
results, times = {}, {}
for name, fn in paths.items():
    best = None
    for _ in range(runs):
        start = time.perf_counter()
        results[name] = fn()
        took = (time.perf_counter() - start) * 1000
        best = took if best is None else min(best, took)
    times[name] = best

reference = results[next(iter(paths))]
failures = 0
for name, df in results.items():
    try:
        pd.testing.assert_frame_equal(df[reference.columns], reference, check_dtype=False, rtol=1e-4, check_exact=False)
    except AssertionError as e:
        failures += 1
        print(f"DIFFERENT: {name}\n{e}")
print(f"the same per-region answers from all {len(paths)} paths" if failures == 0 else f"{failures} path(s) differ")
rows = ds.dataset(data, format="parquet").count_rows()
print(f"\nbest of {runs}:")
for name, ms in times.items():
    print(f"  {name:<68} {ms:>8,.0f} ms  ({rows / ms / 1000:,.1f} M rows/s)")
sys.exit(1 if failures else 0)
