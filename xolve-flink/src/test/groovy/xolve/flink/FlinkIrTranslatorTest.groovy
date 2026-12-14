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
package xolve.flink

import org.apache.flink.table.accelerator.*
import org.apache.flink.table.types.logical.*
import xolve.expr.Cast
import xolve.expr.Call
import org.junit.jupiter.api.Test

import static org.junit.jupiter.api.Assertions.assertThrows

class FlinkIrTranslatorTest {
    static final RowType INPUT = RowType.of([new IntType(false), new FloatType(true), new DoubleType(false), new VarCharType(true, 10)] as LogicalType[],
            ['id', 'price', 'lat', 'name'] as String[])

    static AccelInputRef ref(int i) { new AccelInputRef(i, INPUT.getTypeAt(i)) }

    static AccelCall call(AccelFunction f, LogicalType out, AccelExpression... ops) { new AccelCall(f, ops.toList(), out) }

    static AccelNode project(List<AccelExpression> ps, AccelExpression filter = null) {
        AccelNode in = new AccelInput(INPUT)
        if (filter) in = new AccelFilter(filter, in, INPUT)
        new AccelProject(ps, in, RowType.of(ps.collect { it.outputType() } as LogicalType[]))
    }

    @Test
    void typesFollowFlink() {
        // SQRT(FLOAT) is DOUBLE in Flink: computed in double, the float argument widened first
        def t = FlinkIrTranslator.translate(project([ref(0), call(AccelFunction.SQRT, new DoubleType(true), ref(1))]))
        assert t.passthrough == [0, -1]
        def sqrt = (Call) t.computed.o1
        assert sqrt.type == 'double' && sqrt.args[0] == new Cast(new xolve.expr.Col('f1'), 'double')
        assert t.deviceInputs == [1: 'float']
    }

    @Test
    void decimalLiteralsAreDoubles() {
        def minus = call(AccelFunction.MINUS, new DoubleType(false), ref(2), new AccelLiteral(new BigDecimal('51.5'), new DecimalType(false, 3, 1)))
        def t = FlinkIrTranslator.translate(project([minus]))
        assert t.computed.o0.toString() == '(f2 - 51.5:double)'
    }

    @Test
    void refusesWhatWouldDiffer() {
        def intPlus = call(AccelFunction.PLUS, new IntType(false), ref(0), new AccelLiteral(1, new IntType(false)))
        def e = assertThrows(FlinkIrTranslator.Refused) { FlinkIrTranslator.translate(project([intPlus])) }
        assert e.message.contains('INT')

        def sinFilter = call(AccelFunction.GREATER_THAN, new BooleanType(true),
                call(AccelFunction.SIN, new DoubleType(true), ref(1)), new AccelLiteral(0.5d, new DoubleType(false)))
        e = assertThrows(FlinkIrTranslator.Refused) { FlinkIrTranslator.translate(project([ref(0)], sinFilter)) }
        assert e.message.contains('SIN')

        def onString = call(AccelFunction.IS_NULL, new BooleanType(false), ref(3))
        assertThrows(FlinkIrTranslator.Refused) { FlinkIrTranslator.translate(project([onString])) }
    }

    @Test
    void nullableInputsAreAccepted() {
        def isNull = call(AccelFunction.IS_NULL, new BooleanType(false), ref(1))
        def t = FlinkIrTranslator.translate(project([ref(3)], isNull))
        assert t.filter.toString() == '(f1 IS NULL)' && t.deviceSchema().f1.nullable
    }
}
