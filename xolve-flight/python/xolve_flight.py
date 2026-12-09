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
