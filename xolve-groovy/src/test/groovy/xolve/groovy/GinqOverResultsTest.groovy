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
package xolve.groovy

import xolve.io.SalesData
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir

import java.nio.file.Path

/** GINQ over a Xolve result gives what plain Groovy over the same rows gives. */
class GinqOverResultsTest {
    @TempDir static Path dir

    @Test
    void ginqShapesXolvesAnswer() {
        SalesData.write(dir, 200_000, 2)
        def totals = GinqExample.totals(dir)
        assert totals.size() == 8
        def ginq = GinqExample.top3(totals).toList()
        def names = GinqExample.REGIONS.collectEntries { [it.id, it] }
        def expected = totals.findAll { (it.count as long) > 100_000 }.sort { -(it.sum_revenue as double) }.take(3)
        assert ginq.size() == expected.size()
        [ginq, expected].transpose().each { g, e ->
            assert g.name == names[e.region].name && g.manager == names[e.region].manager
            assert g.revenue == Math.round(e.sum_revenue as double) && g.orders == e.count
        }
    }
}
