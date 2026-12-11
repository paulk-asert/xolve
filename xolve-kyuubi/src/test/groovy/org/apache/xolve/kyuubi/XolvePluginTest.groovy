package org.apache.xolve.kyuubi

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
        def xolve = (JdbcConnectionProvider) providers.xolve
        assert xolve instanceof XolveConnectionProvider
        assert xolve.canHandle('org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver')
    }
}
