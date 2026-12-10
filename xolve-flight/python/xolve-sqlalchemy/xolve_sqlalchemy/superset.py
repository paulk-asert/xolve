"""Apache Superset's engine spec for Xolve: its name, and what its SQL front end does and doesn't do."""
from superset.db_engine_specs.base import BaseEngineSpec


class XolveEngineSpec(BaseEngineSpec):
    engine = "xolve"
    engine_name = "Xolve (Arrow Flight SQL)"
    default_driver = "adbc"
    sqlalchemy_uri_placeholder = "xolve://host:32010"
    # Xolve's SQL front end: filters, projections, GROUP BY, HAVING, ORDER BY, LIMIT, and equi-joins
    # on integer and string keys (inner, outer one side, IN and EXISTS); no time types yet (so no time grains)
    allows_joins = True
    allows_subqueries = True
    allows_alias_in_select = True
    allows_alias_in_orderby = True
    supports_dynamic_schema = False
    _time_grain_expressions = {None: "{col}"}
