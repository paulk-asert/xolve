/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package xolve.flight

import xolve.io.SalesData

import java.nio.file.Files
import java.nio.file.Path

/**
 * Starts the Xolve Flight service, then runs the Python side against it: the Apache Hamilton
 * dataflow, and the check against pyarrow + pandas. Exits with the check's status.
 * <p>
 * Usage: PythonDemo python [rows=N] [files=N] [backend=cpu|gpu|auto]
 */
class PythonDemo {
    static void main(String[] argv) {
        String python = argv[0]
        def opts = argv.drop(1).collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, files = (opts.files ?: '4') as int
        Path data = Path.of("build/flight-sales-$rows-$files").toAbsolutePath()
        if (!Files.exists(data)) SalesData.write(data, rows, files)
        def server = XolveFlightServer.start(0, [sales: data.toString()], (String) (opts.backend ?: 'auto'))
        String location = server.location.uri.toString()
        println "Xolve Flight service at $location over ${String.format('%,d', rows * files)} rows\n"
        int status = 0
        try {
            ['run_hamilton.py': [location], 'check_against_pyarrow.py': [location, data.toString()]].each { String script, List<String> args ->
                println "=== python $script"
                def proc = new ProcessBuilder([python, script] + args).directory(new File('python')).redirectErrorStream(true).start()
                proc.inputStream.eachLine { println it }
                int code = proc.waitFor()
                if (code != 0) { println "($script exited with $code)"; status = code }
                println()
            }
        } finally {
            server.close()
        }
        System.exit(status)
    }
}
