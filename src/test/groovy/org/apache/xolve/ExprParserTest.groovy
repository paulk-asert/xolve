package org.apache.xolve

import org.apache.xolve.exec.CpuBackend
import org.apache.xolve.expr.ExprParser
import org.apache.xolve.expr.Not
import org.apache.xolve.io.SalesData
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

class ExprParserTest {
    @TempDir
    static Path dir

    /**
     * Groovy's NotExpression is a BooleanExpression: the parser used to take the BooleanExpression
     * case first and drop the negation, so filter('!(x > 1)') selected the rows of x > 1
     */
    @Test
    void negationIsKept() {
        assert ExprParser.parse('!(price > 10)') instanceof Not
        assert ExprParser.parse('!(price > 10)').toString() == 'NOT (price > 10)'
        assert ExprParser.parse('!(price > 10) && qty != null').toString().contains('NOT')

        SalesData.write(dir, 5_000, 1)
        def ids = { String f -> Query.parquet(dir).filter(f).project(id: 'id').execute(new CpuBackend()).rows.collect { it.id } as Set }
        def all = ids('id >= 0'), big = ids('price > 100'), notBig = ids('!(price > 100)')
        assert !big.isEmpty() && !notBig.isEmpty()
        assert big.intersect(notBig).isEmpty()
        assert big + notBig == all   // price has no NULLs: NOT is the complement
    }
}
