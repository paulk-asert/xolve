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
package xolve.dolphinscheduler

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import xolve.Query
import xolve.ai.FraudModel
import xolve.ai.TransactionData
import xolve.exec.CpuBackend

import java.nio.file.DirectoryNotEmptyException
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption

import static xolve.ops.HashAggregate.sum

/**
 * The fraud-scoring workflow's tasks, each a JVM a DolphinScheduler Shell task starts:
 * <pre>
 *   java -cp 'lib/*' xolve.dolphinscheduler.FraudJob generate &lt;dir&gt; &lt;rowsPerFile&gt; &lt;files&gt;
 *   java -cp 'lib/*' xolve.dolphinscheduler.FraudJob score &lt;transactions dir&gt; &lt;out.json&gt;
 *   java -cp 'lib/*' xolve.dolphinscheduler.FraudJob report &lt;transactions dir&gt; &lt;scores.json&gt;
 * </pre>
 * A task hands values to the next by printing ${setValue(name=value)}, DolphinScheduler's output
 * parameters (Airflow's XCom): paths and numbers, never batches, as each task is its own JVM.
 */
class FraudJob {
    static void out(String name, Object value) { println "\${setValue($name=$value)}" }

    /** writes the transactions unless they are there; atomically, so a retry or a concurrent run never sees half */
    static void generate(Path dir, int rowsPerFile, int files) {
        long t = System.nanoTime()
        if (!(Files.isDirectory(dir) && Query.parquet(dir).files.size() == files)) {
            if (Files.exists(dir)) throw new IllegalStateException("$dir exists but doesn't hold $files Parquet files: remove it")
            Files.createDirectories(dir.parent)
            Path tmp = Files.createTempDirectory(dir.parent, dir.fileName.toString() + '.tmp-')
            try {
                TransactionData.write(tmp, rowsPerFile, files)
                Files.move(tmp, dir, StandardCopyOption.ATOMIC_MOVE)
            } catch (FileAlreadyExistsException | DirectoryNotEmptyException ignored) {
                // another run got there first
            } finally {
                if (Files.exists(tmp)) tmp.toFile().deleteDir()
            }
        }
        printf 'transactions: %,d rows in %d files at %s (%.1f s)%n', (long) rowsPerFile * files, files, dir, (System.nanoTime() - t) / 1e9d
        out('transactions', dir.toAbsolutePath())
        out('rows', (long) rowsPerFile * files)
    }

    /** the fraud model and the analytics around it, one fused Xolve query; per-region results as JSON */
    static void score(Path dir, Path json) {
        def model = FraudModel.load()
        def result = model.byRegionQuery(dir).execute(new CpuBackend())
        println "Xolve's plan:"
        result.profile.each { println '  ' + it.replaceAll(/\[(.{60}).{200,}\]/) { all, head -> "[$head ...]" } }
        printf 'scored in %.0f ms%n', result.nanos / 1e6d
        Files.createDirectories(json.parent)
        Files.writeString(json, JsonOutput.toJson(result.rows))
        out('scores', json.toAbsolutePath())
        out('expected_frauds', String.format('%.0f', result.rows.sum { it.expected_frauds as double }))
    }

    /** expected frauds per region against the labels; fails if the model is far off overall */
    static void report(Path dir, Path json) {
        List<Map> scores = (List<Map>) new JsonSlurper().parse(json.toFile())
        Map<Integer, Double> actual = Query.parquet(dir).project(region: 'region', fraud: 'fraud')
                .aggregate(['region'], sum('fraud', 'frauds')).execute(new CpuBackend()).rows
                .collectEntries { [(it.region): (it.frauds as double)] }
        printf '%-9s %12s %16s %14s %16s%n', 'region', 'transactions', 'expected frauds', 'actual frauds', 'amount at risk'
        scores.sort { -(it.at_risk as double) }.each { Map r ->
            printf '%-9s %,12d %,16.0f %,14.0f %,16.0f%n', TransactionData.REGIONS[r.region as int], r.n as long,
                    r.expected_frauds as double, actual[r.region as int], r.at_risk as double
        }
        double expected = scores.sum { it.expected_frauds as double } as double, labelled = actual.values().sum() as double
        double off = Math.abs(expected - labelled) / labelled
        printf 'model expects %,.0f frauds, the labels show %,.0f (%.1f%% apart)%n', expected, labelled, 100 * off
        def worst = scores.max { Math.abs((actual[it.region as int] - (it.expected_frauds as double)) / actual[it.region as int]) }
        printf 'largest gap: %s, %.0f%% more fraud than the model expects%n', TransactionData.REGIONS[worst.region as int],
                100 * (actual[worst.region as int] / (worst.expected_frauds as double) - 1)
        out('labelled_frauds', String.format('%.0f', labelled))
        if (off > 0.25) throw new IllegalStateException("the model is ${String.format('%.0f', 100 * off)}% off overall: retrain it")
    }

    static void main(String[] args) {
        switch (args[0]) {
            case 'generate': generate(Path.of(args[1]), args[2] as int, args[3] as int); break
            case 'score': score(Path.of(args[1]), Path.of(args[2])); break
            case 'report': report(Path.of(args[1]), Path.of(args[2])); break
            default: throw new IllegalArgumentException("unknown step ${args[0]}: generate, score or report")
        }
    }
}
