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
package xolve.iceberg

import groovy.transform.CompileStatic
import org.apache.iceberg.BaseTable
import org.apache.iceberg.Table
import org.apache.iceberg.catalog.Catalog
import org.apache.iceberg.catalog.Namespace
import org.apache.iceberg.catalog.SupportsNamespaces
import org.apache.iceberg.catalog.TableIdentifier
import org.apache.iceberg.exceptions.ForbiddenException
import org.apache.iceberg.exceptions.NoSuchNamespaceException
import org.apache.iceberg.exceptions.NoSuchTableException
import org.apache.iceberg.rest.RESTCatalog
import xolve.sql.FileTable
import xolve.sql.TableCatalog

import java.util.function.Supplier

/**
 * The tables of an Iceberg catalog, for Xolve: by name, and in SQL.
 * <pre>
 *   def lake = IcebergCatalog.polaris('http://localhost:8181/api/catalog', 'lake', 'client-id:client-secret')
 *   lake.load('sales.orders').query('price &gt; 20').execute()
 *   new XolveSql().catalog('lake', lake).execute('SELECT COUNT(*) FROM lake.sales.orders')
 * </pre>
 * {@link #rest} is for any catalog with Iceberg's REST API, and {@link #of} for one that Iceberg's library has already
 * opened. The catalog says which tables there are and who may read them, and can hand out credentials for a table's
 * files ({@link PathFileIO}). Reading them is {@link XolveIceberg}'s, as for a table opened by its location.
 */
@CompileStatic
class IcebergCatalog implements TableCatalog, Closeable {
    final Catalog catalog

    /** a table ready for SQL, and the metadata file it was made from */
    @CompileStatic
    private static class Ready {
        final String metadata
        final FileTable table

        Ready(String metadata, FileTable table) {
            this.metadata = metadata
            this.table = table
        }
    }

    /** those used last: a table that hasn't changed since isn't planned, nor its files' footers read, again */
    private final Map<TableIdentifier, Ready> ready = new LinkedHashMap<TableIdentifier, Ready>(16, 0.75f, true) {
        protected boolean removeEldestEntry(Map.Entry<TableIdentifier, Ready> eldest) { size() > 100 }
    }

    private IcebergCatalog(Catalog catalog) { this.catalog = catalog }

    /** a catalog of Iceberg's own (its Hive, JDBC and Glue ones, say), already initialized */
    static IcebergCatalog of(Catalog catalog) { new IcebergCatalog(catalog) }

    /**
     * A catalog with Iceberg's REST API. The settings are Iceberg's: {@code warehouse}, {@code credential} (an id and a
     * secret, as {@code id:secret}) or {@code token}, {@code scope}, {@code header.*} and so on.
     */
    static IcebergCatalog rest(String uri, Map<String, ?> settings = [:]) {
        Map<String, String> all = ['header.X-Iceberg-Access-Delegation': 'vended-credentials', 'io-impl': PathFileIO.name]
        settings.each { String k, Object v -> if (v != null) all[k] = v.toString() }
        all.uri = uri
        def c = new RESTCatalog()
        c.initialize(all.warehouse ?: 'rest', all)
        new IcebergCatalog(c)
    }

    /** a catalog of Apache Polaris, with all the roles the client has: {@code uri} ends in {@code /api/catalog} */
    static IcebergCatalog polaris(String uri, String name, String credential, Map<String, ?> settings = [:]) {
        Map<String, Object> all = [warehouse: name, credential: credential, scope: 'PRINCIPAL_ROLE:ALL', 'oauth2-server-uri': uri + '/v1/oauth/tokens'] as Map<String, Object>
        all.putAll(settings)
        rest(uri, all)
    }

    /** a table by its name in the catalog, {@code namespace.table}, as it is now */
    XolveIceberg load(String name) { new XolveIceberg(fresh(TableIdentifier.parse(name))) }

    /** a query's rows as a new snapshot of a table (see {@link IcebergWrites#append}) */
    IcebergWrites.Appended append(Map<String, Object> options = [:], String name, xolve.Query query) { load(name).append(options, query) }

    /**
     * A new table with the query's columns, and its rows. {@code partitionBy}: what makes its partitions, each a column
     * or one of Iceberg's transforms of one, {@code day(ts)} or {@code bucket(16, id)} ({@link IcebergWrites#specOf}); {@code properties}: the table's. The other options are {@link #append}'s.
     */
    IcebergWrites.Appended create(Map<String, Object> options = [:], String name, xolve.Query query) {
        def opts = new LinkedHashMap<String, Object>(options)
        def by = (List<String>) opts.remove('partitionBy') ?: []
        def properties = (Map<String, String>) opts.remove('properties') ?: [:]
        def schema = IcebergWrites.schemaOf(query)
        catalog.createTable(TableIdentifier.parse(name), schema, IcebergWrites.specOf(schema, by), properties)
        append(opts, name, query)
    }

    private Table fresh(TableIdentifier id) {
        def table = catalog.loadTable(id)
        def io = table.io()
        if (io instanceof PathFileIO) {
            ((PathFileIO) io).renewal = { (PathFileIO) catalog.loadTable(id).io() } as Supplier<PathFileIO>
        }
        table
    }

    private static Namespace namespace(List<String> levels) { Namespace.of(levels as String[]) }

    List<String> namespaces(List<String> parent) {
        if (!(catalog instanceof SupportsNamespaces)) return []
        def all = (SupportsNamespaces) catalog
        try {
            return (parent ? all.listNamespaces(namespace(parent)) : all.listNamespaces()).collect { Namespace n -> n.level(n.length() - 1) }
        } catch (NoSuchNamespaceException ignored) {
            return []
        } catch (ForbiddenException ignored) {
            return null
        }
    }

    List<String> tables(List<String> namespace) {
        if (!namespace) return []                    // a table is always in one
        try {
            return catalog.listTables(IcebergCatalog.namespace(namespace)).collect { it.name() }
        } catch (NoSuchNamespaceException ignored) {
            return []
        } catch (ForbiddenException ignored) {
            return null
        }
    }

    FileTable table(List<String> namespace, String name) {
        if (!namespace) return null
        def id = TableIdentifier.of(IcebergCatalog.namespace(namespace), name)
        Table table
        try {
            // asked for every time: the catalog says whether it may still be read, and which snapshot is the current one
            table = fresh(id)
        } catch (NoSuchTableException | NoSuchNamespaceException ignored) {
            return null
        }
        String metadata = table instanceof BaseTable ? ((BaseTable) table).operations().current().metadataFileLocation() : null
        if (metadata != null) {
            synchronized (ready) {
                def before = ready[id]
                if (before?.metadata == metadata) return before.table
            }
        }
        FileTable made = new XolveIceberg(table).sqlTable()
        if (metadata != null) synchronized (ready) { ready[id] = new Ready(metadata, made) }
        made
    }

    void close() { if (catalog instanceof Closeable) ((Closeable) catalog).close() }
}
