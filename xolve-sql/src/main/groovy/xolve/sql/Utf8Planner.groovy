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
package xolve.sql

import groovy.transform.CompileStatic
import org.apache.calcite.adapter.java.JavaTypeFactory
import org.apache.calcite.jdbc.JavaTypeFactoryImpl
import org.apache.calcite.plan.RelOptUtil
import org.apache.calcite.prepare.PlannerImpl
import org.apache.calcite.rel.RelNode
import org.apache.calcite.rel.type.RelDataTypeSystem
import org.apache.calcite.sql.SqlCharStringLiteral
import org.apache.calcite.sql.SqlLiteral
import org.apache.calcite.sql.SqlNode
import org.apache.calcite.sql.util.SqlShuttle
import org.apache.calcite.tools.FrameworkConfig
import org.apache.calcite.util.NlsString

import java.nio.charset.Charset
import java.nio.charset.StandardCharsets

/**
 * Calcite's planner, with strings in UTF-8. Calcite takes a string to be in ISO-8859-1 unless told
 * otherwise, and refuses a constant that isn't ({@code WHERE name = '日本'}). Its own setting for that is a
 * property of the whole JVM, read once, which isn't Xolve's to change inside Spark or an application that
 * uses Calcite too. The planner gets the character set from its type factory, so this one has another.
 */
@CompileStatic
class Utf8Planner extends PlannerImpl {
    private final JavaTypeFactory types

    Utf8Planner(FrameworkConfig config) {
        super(config)
        types = new Types(config.typeSystem)
    }

    @Override
    JavaTypeFactory getTypeFactory() { types }

    /** constants that name a character set (_UTF8'...', U&'...') are the same strings without it */
    @Override
    SqlNode validate(SqlNode sql) {
        super.validate(sql.accept(new SqlShuttle() {
            @Override
            SqlNode visit(SqlLiteral literal) {
                if (!(literal instanceof SqlCharStringLiteral)) return literal
                def s = literal.getValueAs(NlsString)
                s.charsetName == null ? literal : SqlLiteral.createCharString(s.value, literal.parserPosition)
            }
        }))
    }

    /** a plan as text, without the character set Calcite puts by each constant and type when it isn't its default */
    static String describe(RelNode rel) {
        // a constant whole, so that nothing inside one is taken for Calcite's
        RelOptUtil.toString(rel).replaceAll(/(?:_UTF-8)?('(?:[^']|'')*')| CHARACTER SET "UTF-8"/) { List<String> m -> m[1] ?: '' }
    }

    @CompileStatic
    private static class Types extends JavaTypeFactoryImpl {
        Types(RelDataTypeSystem system) { super(system) }

        @Override
        Charset getDefaultCharset() { StandardCharsets.UTF_8 }
    }
}
