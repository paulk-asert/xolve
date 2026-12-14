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
package xolve.kyuubi

import org.apache.kyuubi.engine.jdbc.connection.JdbcConnectionProvider
import org.apache.kyuubi.engine.jdbc.dialect.JdbcDialect
import org.junit.jupiter.api.Test

/** Kyuubi's JDBC engine finds Xolve's dialect and connection provider as it finds its own: ServiceLoader, by name. */
class XolvePluginTest {
    @Test
    void kyuubiFindsXolvesDialect() {
        def dialects = ServiceLoader.load(JdbcDialect).collectEntries { [it.name(), it] }
        assert dialects.xolve instanceof XolveDialect
        assert dialects.doris != null                       // beside Kyuubi's own
        def dialect = (XolveDialect) dialects.xolve
        assert dialect.TRowSetGenerator != null && dialect.schemaHelper != null
    }

    @Test
    void kyuubiFindsXolvesConnectionProvider() {
        def providers = ServiceLoader.load(JdbcConnectionProvider).collectEntries { [it.name(), it] }
        def engine = (JdbcConnectionProvider) providers.xolve
        assert engine instanceof XolveConnectionProvider
        assert engine.canHandle('org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver')
    }
}
