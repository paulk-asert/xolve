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
import org.apache.calcite.schema.Schema
import org.apache.calcite.schema.SchemaVersion
import org.apache.calcite.schema.Table
import org.apache.calcite.schema.impl.AbstractSchema
import org.apache.calcite.schema.lookup.LikePattern
import org.apache.calcite.schema.lookup.Lookup
import org.apache.calcite.schema.lookup.Named

/**
 * Tables that a catalog has (an Iceberg REST catalog such as Apache Polaris, for one), which Xolve SQL asks for as
 * queries name them: {@link XolveSql#catalog}. Nothing is listed or read until then.
 */
@CompileStatic
interface TableCatalog {
    /** the namespaces in one ({@code []}: the top ones), by their own names; null if they may not be listed, as tables in them may still be read */
    List<String> namespaces(List<String> parent)

    /** the names of the tables in a namespace; null if they may not be listed */
    List<String> tables(List<String> namespace)

    /** a table as it is now, or null if there is none of that name */
    FileTable table(List<String> namespace, String name)
}

/** A namespace of a catalog as a Calcite schema. A statement sees each table as it was when the statement first named it. */
@CompileStatic
class CatalogSchema extends AbstractSchema {
    final TableCatalog catalog
    final List<String> namespace
    private final ThreadLocal<Map<List<String>, Optional<Object>>> seen

    /** {@code seen}: what the statement that a thread is running has looked up, or null if it runs none */
    CatalogSchema(TableCatalog catalog, List<String> namespace, ThreadLocal<Map<List<String>, Optional<Object>>> seen) {
        this.catalog = catalog
        this.namespace = namespace
        this.seen = seen
    }

    private Object once(String what, String name, Closure<?> look) {
        def known = seen.get()
        if (known == null) return look.call()
        List<String> key = [Integer.toString(System.identityHashCode(catalog)), what] + namespace + [name]
        def found = known[key]
        if (found == null) known[key] = found = Optional.ofNullable((Object) look.call())
        found.orElse(null)
    }

    /** names as the catalog has them; one written in another case is looked for in the list */
    @CompileStatic
    private class Names<T> implements Lookup<T> {
        final String what
        final Closure<List<String>> list
        final Closure<T> load

        Names(String what, Closure<List<String>> list, Closure<T> load) {
            this.what = what
            this.list = list
            this.load = load
        }

        private List<String> all() { (List<String>) once(what + 's', '', { list.call() }) ?: [] as List<String> }

        T get(String name) { (T) once(what, name, { load.call(name) }) }

        Named<T> getIgnoreCase(String name) {
            T exact = get(name)
            if (exact != null) return new Named<T>(name, exact)
            def others = all().findAll { it.equalsIgnoreCase(name) && it != name }
            if (others.size() > 1) throw new RexToXolve.Refused("$what $name: the catalog has ${others.join(' and ')}")
            T other = others ? get(others[0]) : null
            other == null ? null : new Named<T>(others[0], other)
        }

        Set<String> getNames(LikePattern pattern) {
            def matches = pattern.matcher()
            all().findAll { matches.apply(it) } as Set<String>
        }
    }

    Lookup<Table> tables() {
        new Names<Table>('table', { catalog.tables(namespace) }, { String name -> (Table) catalog.table(namespace, name) })
    }

    Lookup<? extends Schema> subSchemas() {
        new Names<Schema>('namespace', { catalog.namespaces(namespace) },
                { String name ->
                    def there = (List<String>) once('namespaces', '', { catalog.namespaces(namespace) })
                    // one that can't be listed is there unless a table has the name (Calcite asks for a namespace first): whether
                    // there is a table in it of the name a query gives, the catalog will say
                    boolean is = there == null ? tables().get(name) == null : name in there
                    is ? (Schema) new CatalogSchema(catalog, namespace + [name], seen) : null
                })
    }

    Schema snapshot(SchemaVersion version) { this }
}
