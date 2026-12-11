package org.apache.xolve.kyuubi;

import org.apache.kyuubi.engine.jdbc.connection.JdbcConnectionProvider;

/**
 * Connections to Xolve's Arrow Flight SQL service for Kyuubi's JDBC engine, through Arrow's Flight SQL
 * JDBC driver ({@code jdbc:arrow-flight-sql://host:port/?useEncryption=false}).
 */
public class XolveConnectionProvider extends JdbcConnectionProvider {
    @Override
    public String name() { return "xolve"; }

    @Override
    public String driverClass() { return "org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver"; }
}
