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

import xolve.ai.FraudModel
import xolve.ai.TransactionData

import java.nio.file.Files
import java.nio.file.Path

/**
 * The Python side of the analytics + AI demo: starts the Xolve Flight service over the transactions
 * and runs fraud_python.py against it (Python alone, Xolve exporting to Python, Xolve alone).
 * Usage: FraudPythonDemo python [rows=N] [files=N] [runs=N] [backend=cpu|gpu|auto]
 */
class FraudPythonDemo {
    static void main(String[] argv) {
        String python = argv[0]
        def opts = argv.drop(1).collectEntries { String a -> def kv = a.split('=', 2); [kv[0], kv.length > 1 ? kv[1] : 'true'] }
        int rows = (opts.rows ?: '1000000') as int, files = (opts.files ?: '4') as int
        Path data = Path.of("build/fraud-$rows-$files").toAbsolutePath()
        if (!Files.exists(data)) TransactionData.write(data, rows, files)
        def model = FraudModel.load()
        Path json = Files.createTempFile('fraud-mlp', '.json'), sql = Files.createTempFile('by-region', '.sql')
        Files.writeString(json, model.toJson())
        Files.writeString(sql, model.byRegionSql('tx'))
        def server = XolveFlightServer.start(0, [tx: data.toString()], (String) (opts.backend ?: 'auto'))
        String location = server.location.uri.toString()
        println "Xolve Flight service at $location over ${String.format('%,d', (long) rows * files)} transactions\n"
        int code
        try {
            def proc = new ProcessBuilder([python, 'fraud_python.py', location, data.toString(), json.toString(), sql.toString(),
                                           (String) (opts.runs ?: '5')]).directory(new File('python')).redirectErrorStream(true).start()
            proc.inputStream.eachLine { println it }
            code = proc.waitFor()
        } finally {
            server.close()
            Files.deleteIfExists(json); Files.deleteIfExists(sql)
        }
        System.exit(code)
    }
}
