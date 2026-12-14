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

"""A SQLAlchemy dialect for Xolve's Arrow Flight SQL service, through ADBC's Flight SQL driver
(Apache Arrow ADBC). URLs: xolve://host:port (default port 32010).

Xolve is read-only and has no transactions, catalogs or schemas: tables sit at the top level.
Table and column metadata come from Flight SQL's GetTables (ADBC's get_objects and
get_table_schema); SQL goes to Xolve's SQL front end as written.
"""
import pyarrow as pa
from sqlalchemy import types as sqltypes
from sqlalchemy.engine import default
from sqlalchemy.sql import compiler


def _sqla_type(t):
    if pa.types.is_int64(t):
        return sqltypes.BigInteger()
    if pa.types.is_integer(t):
        return sqltypes.Integer()
    if pa.types.is_float32(t):
        return sqltypes.REAL()
    if pa.types.is_floating(t):
        return sqltypes.Float(precision=53)
    if pa.types.is_boolean(t):
        return sqltypes.Boolean()
    if pa.types.is_date(t):
        return sqltypes.Date()
    if pa.types.is_timestamp(t):
        return sqltypes.DateTime()
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return sqltypes.String()
    return sqltypes.NullType()


class XolvePreparer(compiler.IdentifierPreparer):
    """Quotes every identifier: Calcite (Xolve's SQL parser) reserves more words than SQLAlchemy knows
    (COUNT, HOUR, VALUE...: Superset labels a COUNT(*) metric "count"), and Xolve SQL matches quoted
    identifiers case-insensitively, so quoting is always safe."""

    def _requires_quotes(self, value):
        return True


class XolveDialect(default.DefaultDialect):
    name = "xolve"
    preparer = XolvePreparer
    driver = "adbc"
    supports_statement_cache = True
    supports_alter = False
    supports_sequences = False
    supports_native_boolean = True
    supports_native_decimal = False
    supports_unicode_statements = True
    supports_unicode_binds = True
    returns_unicode_strings = True
    supports_simple_order_by_label = True
    postfetch_lastrowid = False
    default_paramstyle = "qmark"

    @classmethod
    def dbapi(cls):  # SQLAlchemy 1.4
        import adbc_driver_flightsql.dbapi as module
        return module

    @classmethod
    def import_dbapi(cls):  # SQLAlchemy 2
        return cls.dbapi()

    def create_connect_args(self, url):
        return [f"grpc://{url.host or 'localhost'}:{url.port or 32010}"], {"autocommit": True}

    # no transactions
    def do_begin(self, dbapi_connection):
        pass

    def do_commit(self, dbapi_connection):
        pass

    def do_rollback(self, dbapi_connection):
        pass

    def do_ping(self, dbapi_connection):
        """a metadata call, so a ping runs no query"""
        dbapi_connection.adbc_get_info()
        return True

    def _get_server_version_info(self, connection):
        return (0, 1)

    def _get_default_schema_name(self, connection):
        return None

    @staticmethod
    def _adbc(connection):
        """the ADBC DB-API connection under a SQLAlchemy connection"""
        fairy = connection.connection
        return getattr(fairy, "driver_connection", None) or fairy.connection

    def get_schema_names(self, connection, **kw):
        return []

    def get_table_names(self, connection, schema=None, **kw):
        objects = self._adbc(connection).adbc_get_objects(depth="tables").read_all().to_pylist()
        return sorted(t["table_name"]
                      for catalog in objects
                      for db_schema in (catalog["catalog_db_schemas"] or [])
                      for t in (db_schema["db_schema_tables"] or []))

    def get_view_names(self, connection, schema=None, **kw):
        return []

    def has_table(self, connection, table_name, schema=None, **kw):
        return table_name in self.get_table_names(connection)

    def get_columns(self, connection, table_name, schema=None, **kw):
        arrow = self._adbc(connection).adbc_get_table_schema(table_name)
        return [{"name": f.name, "type": _sqla_type(f.type), "nullable": f.nullable, "default": None} for f in arrow]

    def get_pk_constraint(self, connection, table_name, schema=None, **kw):
        return {"constrained_columns": [], "name": None}

    def get_foreign_keys(self, connection, table_name, schema=None, **kw):
        return []

    def get_indexes(self, connection, table_name, schema=None, **kw):
        return []

    def get_unique_constraints(self, connection, table_name, schema=None, **kw):
        return []

    def get_check_constraints(self, connection, table_name, schema=None, **kw):
        return []

    def get_table_comment(self, connection, table_name, schema=None, **kw):
        return {"text": None}
