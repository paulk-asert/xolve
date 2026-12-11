package org.apache.xolve.agent

import groovy.json.JsonSlurper
import org.apache.xolve.Query
import org.apache.xolve.exec.CpuBackend
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/** The demo's reviews carry the patterns the agent is asked about, and its tools' schemas are JSON. */
class ReviewDataTest {
    @TempDir
    Path dir

    @Test
    void theComplaintsConcentrateWhereTheyShould() {
        def file = ReviewData.write(dir.resolve('reviews.parquet'))
        def byRegion = { String cat ->
            Query.parquet(file).filter("category == '$cat' && stars <= 2").aggregate(['region'], org.apache.xolve.ops.HashAggregate.count())
                    .execute(new CpuBackend()).rows.collectEntries { [it.region, it.count] }
        }
        def garden = byRegion('garden'), books = byRegion('books')
        assert garden.max { it.value }.key == 3 && books.max { it.value }.key == 5
        assert Query.parquet(file).aggregate([], org.apache.xolve.ops.HashAggregate.count()).execute(new CpuBackend()).rows[0].count == 1500
    }

    @Test
    void theToolSchemasAreJson() {
        new AgentLoopDemo().tools().each { def t ->
            def schema = new JsonSlurper().parseText(t.parametersJsonSchema())
            assert schema.type == 'object' && t.name() in ['search_reviews', 'list_tables', 'query']
        }
    }
}
