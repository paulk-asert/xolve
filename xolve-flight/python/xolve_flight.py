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

"""A Python client for Xolve's Arrow Flight service: SQL in, a pyarrow Table out."""
import pyarrow as pa
import pyarrow.flight as flight


class Xolve:
    def __init__(self, location: str = "grpc://localhost:8815"):
        self.client = flight.connect(location)

    def query(self, sql: str) -> pa.Table:
        """Runs SQL in Xolve (fused kernels on the GPU or the CPU) and returns the result as Arrow."""
        info = self.client.get_flight_info(flight.FlightDescriptor.for_command(sql))
        return self.client.do_get(info.endpoints[0].ticket).read_all()

    def explain(self, sql: str) -> str:
        """Calcite's plan and Xolve's plan for the query."""
        results = self.client.do_action(flight.Action("explain", sql.encode()))
        return b"".join(r.body.to_pybytes() for r in results).decode()

    def tables(self) -> dict:
        """table name -> Arrow schema"""
        return {f.descriptor.command.decode().split('"')[1]: f.schema for f in self.client.list_flights()}
