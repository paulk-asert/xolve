package org.apache.xolve.ossie

import org.apache.xolve.Query
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/**
 * Ossie's own compliance suite for the Wide Table Query Interface. A case passes with the expected rows
 * or error; one that returns rows may be declined (the specification's section 9); anything else is wrong.
 */
class WideTableComplianceTest {
    /** cases that Xolve declines: none now, so that a change shows */
    static final Set<String> DECLINED = [] as Set

    @Test
    void theSuite(@TempDir Path dir) {
        def tables = Suite.tables(Suite.ROOT.resolve('retail/retail.sql'), dir) + Suite.tables(Suite.ROOT.resolve('stores/stores.sql'), dir)
        Map<String, String> outcome = [:]
        Suite.cases().each { c ->
            def ossie = new XolveOssie(OssieModel.load(Suite.ROOT.resolve(c.model)))
            ossie.backend = Query.backend('cpu')
            tables.each { source, path -> ossie.table(source, path) }
            try {
                def a = ossie.query(c.query)
                outcome[c.name] = c.error ? "WRONG: answered, expected $c.error" :
                        a.columns == c.columns && Suite.same(a.rows, c.rows) ? 'passed' : "WRONG: $a.columns $a.rows, expected $c.columns $c.rows"
            } catch (OssieException e) {
                outcome[c.name] = e.code == c.error ? 'passed' : !c.error && e.code == OssieException.DECLINED ? "declined: ${e.message.readLines()[0]}" : "WRONG: $e.message, expected ${c.error ?: 'rows'}"
            }
        }
        def wrong = outcome.findAll { it.value.startsWith('WRONG') }, declined = outcome.findAll { it.value.startsWith('declined') }
        println "Ossie's wide table suite: ${outcome.size()} cases, ${outcome.size() - wrong.size() - declined.size()} passed, ${declined.size()} declined, ${wrong.size()} wrong"
        (declined + wrong).each { println "  $it.key  $it.value" }
        assert !wrong
        assert outcome.size() == 53
        assert declined.keySet() == DECLINED
    }
}
