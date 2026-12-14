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

"""Apache Superset's engine spec for Xolve: its name, and what its SQL front end does and doesn't do."""
from superset.db_engine_specs.base import BaseEngineSpec


class XolveEngineSpec(BaseEngineSpec):
    engine = "xolve"
    engine_name = "Xolve (Arrow Flight SQL)"
    default_driver = "adbc"
    sqlalchemy_uri_placeholder = "xolve://host:32010"
    # Xolve's SQL front end: filters, projections, GROUP BY, HAVING, ORDER BY, LIMIT, and equi-joins
    # on integer and string keys (inner, outer one side, IN and EXISTS)
    allows_joins = True
    allows_subqueries = True
    allows_alias_in_select = True
    allows_alias_in_orderby = True
    supports_dynamic_schema = False
    # a week starts on its Monday; a DATE column takes the grains from a day up
    _time_grain_expressions = {
        None: "{col}",
        "PT1S": "XOLVE_DATE_TRUNC('second', {col})",
        "PT1M": "XOLVE_DATE_TRUNC('minute', {col})",
        "PT1H": "XOLVE_DATE_TRUNC('hour', {col})",
        "P1D": "XOLVE_DATE_TRUNC('day', {col})",
        "P1W": "XOLVE_DATE_TRUNC('week', {col})",
        "P1M": "XOLVE_DATE_TRUNC('month', {col})",
        "P3M": "XOLVE_DATE_TRUNC('quarter', {col})",
        "P1Y": "XOLVE_DATE_TRUNC('year', {col})",
    }

    @classmethod
    def convert_dttm(cls, target_type, dttm, db_extra=None):
        """a time range's ends, as Xolve SQL writes them"""
        kind = target_type.upper()
        if kind.startswith("DATE") and not kind.startswith("DATETIME"):
            return f"DATE '{dttm.date().isoformat()}'"
        if kind.startswith(("DATETIME", "TIMESTAMP")):
            return f"TIMESTAMP '{dttm.isoformat(sep=' ', timespec='microseconds')}'"
        return None
