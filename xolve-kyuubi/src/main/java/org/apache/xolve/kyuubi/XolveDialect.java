package org.apache.xolve.kyuubi;

import org.apache.kyuubi.engine.jdbc.dialect.JdbcDialect;
import org.apache.kyuubi.engine.jdbc.schema.DefaultJdbcTRowSetGenerator;
import org.apache.kyuubi.engine.jdbc.schema.JdbcTRowSetGenerator;
import org.apache.kyuubi.engine.jdbc.schema.SchemaHelper;

/**
 * Xolve as an Apache Kyuubi JDBC engine ({@code kyuubi.engine.jdbc.type=xolve}): Kyuubi's JDBC engine
 * reaches Xolve's Arrow Flight SQL service through Arrow's Flight SQL JDBC driver. Results come back
 * with standard JDBC types (INTEGER, BIGINT, REAL, DOUBLE, VARCHAR...), so Kyuubi's default
 * row-set generator and schema mapping serve; Kyuubi finds this class through ServiceLoader.
 */
public class XolveDialect extends JdbcDialect {
    @Override
    public String name() { return "xolve"; }

    @Override
    public JdbcTRowSetGenerator getTRowSetGenerator() { return new DefaultJdbcTRowSetGenerator(); }

    @Override
    public SchemaHelper getSchemaHelper() { return new SchemaHelper() {}; }
}
