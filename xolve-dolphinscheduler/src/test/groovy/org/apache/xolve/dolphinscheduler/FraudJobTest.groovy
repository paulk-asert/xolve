package org.apache.xolve.dolphinscheduler

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/** the workflow's three steps, without a scheduler: what each prints for the next */
class FraudJobTest {
    @TempDir
    static Path dir

    static List<String> capture(Closure c) {
        def buffer = new ByteArrayOutputStream()
        def old = System.out
        System.out = new PrintStream(buffer, true)
        try { c() } finally { System.out = old }
        buffer.toString().readLines()
    }

    static String param(List<String> lines, String name) {
        lines.findResult { String l -> (l =~ /^\$\{setValue\($name=(.*)\)\}$/).with { it.matches() ? it.group(1) : null } }
    }

    @Test
    void generateScoreReport() {
        Path tx = dir.resolve('tx'), scores = dir.resolve('out/scores.json')
        def g = capture { FraudJob.generate(tx, 20_000, 2) }
        assert param(g, 'transactions') == tx.toAbsolutePath().toString()
        assert param(g, 'rows') == '40000'
        assert capture { FraudJob.generate(tx, 20_000, 2) }.any { it.contains('40,000 rows') }   // a rerun reuses the files
        def s = capture { FraudJob.score(tx, scores) }
        assert s.any { it.contains('FusedAggregate') }
        assert param(s, 'scores') == scores.toAbsolutePath().toString()
        def r = capture { FraudJob.report(tx, scores) }
        assert r.any { it.startsWith('islands') }
        assert (param(r, 'labelled_frauds') as int) > 0
    }
}
