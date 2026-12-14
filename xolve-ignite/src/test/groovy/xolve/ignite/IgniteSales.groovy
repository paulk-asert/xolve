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
package xolve.ignite

import groovy.transform.CompileStatic
import org.apache.ignite.Ignite
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.configuration.CacheConfiguration

/** Sales rows in an Ignite cache, the same values for the same ids, readable by Ignite's SQL too. */
@CompileStatic
class IgniteSales {
    static final List<String> CATEGORIES = ['books', 'games', 'garden', 'kitchen', 'music']

    static Map<String, Object> row(int id) {
        def r = new Random(id * 31L)
        [id: id, region: r.nextInt(8), price: (float) (1 + r.nextInt(20000) / 100f), qty: r.nextInt(10) == 0 ? null : (float) (1 + r.nextInt(20)),
         lat: 50 + r.nextDouble() * 5, category: id % 97 == 0 ? null : CATEGORIES[r.nextInt(5)], placed: id * 1000L] as Map<String, Object>
    }

    static void create(Ignite ignite, int rows, int backups = 0, int parallelism = 1) {
        def entity = new QueryEntity(Integer.name, 'Sale')
        entity.tableName = 'SALES'
        entity.fields = new LinkedHashMap<String, String>([id: Integer.name, region: Integer.name, price: Float.name, qty: Float.name,
                                                           lat: Double.name, category: String.name, placed: Long.name])
        def c = new CacheConfiguration<Object, Object>('sales')
        c.backups = backups
        c.queryParallelism = parallelism                    // the threads H2 gives a query on each node
        c.sqlSchema = 'PUBLIC'
        c.setQueryEntities([entity])
        ignite.createCache(c)
        ignite.dataStreamer('sales').withCloseable { s ->
            s.keepBinary(true)
            (0..<rows).each { int id ->
                def b = ignite.binary().builder('Sale')
                row(id).each { String k, Object v ->
                    if (v != null) b.setField(k, v) else b.setField(k, null, k == 'qty' ? Float : String)
                }
                s.addData(id, b.build())
            }
        }
    }
}
