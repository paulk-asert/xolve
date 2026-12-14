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
package xolve.kyuubi;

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
