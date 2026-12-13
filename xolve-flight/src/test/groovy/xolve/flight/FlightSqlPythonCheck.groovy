package xolve.flight

import xolve.Query
import xolve.exec.CpuBackend
import xolve.expr.Cast
import xolve.expr.Col
import xolve.expr.Lit
import xolve.expr.LongArith
import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path

/**
 * Starts Xolve's Flight SQL service over sales data and runs check_flight_sql.py against it (ADBC,
 * then SQLAlchemy through the xolve dialect). Exits with the check's status.
 * Usage: FlightSqlPythonCheck python [rows=N] [files=N]
 */
class FlightSqlPythonCheck {
    static void main(String[] argv) {
        String python = argv[0]
        def opts = argv.drop(1).collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '100000') as int, files = (opts.files ?: '2') as int
        Path data = Path.of("build/flight-sql-sales-$rows-$files").toAbsolutePath()
        if (!Files.exists(data)) SalesData.write(data, rows, files)
        Path times = Path.of("$data-times.parquet")
        if (!Files.exists(times)) {
            // a time for every row, 1.234567 s apart
            def micros = new LongArith('+', new LongArith('*', new Cast(new Col('id'), 'long'), new Lit(1_234_567L, 'long')), new Lit(1_767_225_600_000_000L, 'long'))
            Query.parquet(data).project(id: 'id', ts: new Cast(micros, 'timestamp')).write(times, new CpuBackend())
        }
        def server = XolveFlightSqlServer.start('localhost', 0, [sales: data.toString(), times: times.toString()], 'cpu')
        int code
        try {
            def proc = new ProcessBuilder([python, 'check_flight_sql.py', server.port.toString(), data.toString()])
                    .directory(new File('python')).redirectErrorStream(true).start()
            proc.inputStream.eachLine { println it }
            code = proc.waitFor()
        } finally {
            server.close()
        }
        System.exit(code)
    }
}
